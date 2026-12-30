// Copyright 2026 PingCAP, Inc.
// Modifications Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package sqltarget

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/sink/writecounter"
	"github.com/pingcap/ticdc/pkg/writelease"
	"go.uber.org/zap"
)

const (
	retryBackoffBase = 100 * time.Millisecond
	retryBackoffMax  = 5 * time.Second
)

type statement struct {
	sql      string
	args     []any
	apply    func(context.Context, *sql.Tx) error
	target   *TargetTable
	snapshot bool
}

// Writer writes batches of row changes, each batch in one target
// transaction.
//
// Every statement is idempotent: rows are deleted by key and written by
// upsert. A batch that a crash cut off, or that TiCDC sends again after a
// restart, therefore leaves the same rows when it runs again, and the
// writer needs neither safe mode nor duplicate-key handling.
type Writer struct {
	ctx          context.Context
	changefeedID common.ChangeFeedID
	db           *sql.DB
	dialect      Dialect
	cfg          *Config
	plans        *planCache
	stats        *metrics.Statistics
	writeGate    *writelease.Gate
}

// newWriter creates a writer.
func newWriter(ctx context.Context, changefeedID common.ChangeFeedID, db *sql.DB, d Dialect,
	cfg *Config, plans *planCache, stats *metrics.Statistics,
) *Writer {
	return &Writer{ctx: ctx, changefeedID: changefeedID, db: db, dialect: d, cfg: cfg, plans: plans, stats: stats}
}

// SetWriteGate installs the capture write admission gate.
func (w *Writer) SetWriteGate(gate *writelease.Gate) {
	w.writeGate = gate
}

// grantWrite waits for a valid capture write lease. It returns false only
// when the writer is shutting down.
func (w *Writer) grantWrite() bool {
	if w.writeGate == nil {
		metrics.CaptureLastWriteAdmissionTimestamp.SetToCurrentTime()
		return true
	}
	for {
		if err := w.writeGate.WaitUntilWritable(w.ctx); err != nil {
			return false
		}
		if w.writeGate.IsWritable() {
			metrics.CaptureLastWriteAdmissionTimestamp.SetToCurrentTime()
			return true
		}
	}
}

// Flush writes events in one transaction and calls their PostFlush.
//
// A row TiCDC sends again after a restart may collide on a secondary unique
// key with a row the target already has from a later transaction. When the
// batch fails so, it runs again in replace mode, which first deletes the
// rows that hold the unique values of the new rows. Existing-baseline feeds
// must instead return the error: there is no proof those rows belong to us.
func (w *Writer) Flush(events []*commonEvent.DMLEvent) error {
	err := w.flush(events, false)
	if err != nil && !w.cfg.IncrementalOnly && w.dialect.IsDuplicateKey(errors.Cause(err)) {
		log.Info("SQL target unique key collision, write the batch again in replace mode",
			zap.Stringer("changefeed", w.changefeedID), zap.Error(err))
		err = w.flush(events, true)
	}
	if err != nil {
		w.plans.clearAfterWriteError()
		return err
	}
	for _, event := range events {
		event.PostFlush()
	}
	return nil
}

func (w *Writer) flush(events []*commonEvent.DMLEvent, replace bool) error {
	stmts, rows, size, err := w.prepare(events, replace)
	if err != nil || len(stmts) == 0 {
		return err
	}
	for _, counter := range writecounter.Statements(events, false, 0) {
		stmts = append(stmts, statement{sql: counter.SQL, args: counter.Args})
	}
	err = w.stats.RecordBatchExecution(func() (int, int64, error) {
		return rows, size, w.execWithRetry(stmts)
	})
	if err == nil {
		w.stats.RecordNativeDML(events)
	}
	return err
}

// prepare turns events into statements. Within an event, the old rows of
// deletes and of key-changing updates go first and the new rows after, so
// that rows of one upstream transaction may trade key values.
func (w *Writer) prepare(events []*commonEvent.DMLEvent, replace bool) ([]statement, int, int64, error) {
	var (
		stmts  []statement
		guards []statement
		rows   int
		size   int64
	)
	guarded := make(map[*tablePlan]bool)
	for _, event := range events {
		if event.Len() == 0 {
			continue
		}
		plan, err := w.plans.get(w.ctx, w.dialect, w.db, event.TableInfo)
		if err != nil {
			return nil, 0, 0, err
		}
		if plan.target.VerifyWrite != nil && !guarded[plan] {
			guarded[plan] = true
			guards = append(guards, statement{apply: plan.target.VerifyWrite})
		}
		if names := w.plans.ignoreTargetColumns[event.TableInfo.TableName.Schema+"."+event.TableInfo.TableName.Table]; len(names) > 0 && replace {
			return nil, 0, 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unique key collision on a table with downstream-maintained columns")
		}
		columns := event.TableInfo.GetColumns()
		writeCols, dstCols := allColumns(plan), plan.dstCols
		if event.ExternalWrite != nil {
			writeCols, dstCols = nil, nil
			for i, c := range plan.cols {
				if !event.ExternalWrite.IgnoreColumns[strings.ToLower(plan.target.Columns[c.dstIdx].Name)] {
					writeCols, dstCols = append(writeCols, i), append(dstCols, c.dstIdx)
				}
			}
			if replace {
				return nil, 0, 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unique key collision on a platform-managed table; resolve the conflicting target row before retrying")
			}
		}
		var dels, ups [][]any
		firstStatement := len(stmts)
		snapshot := event.ExternalSnapshot
		for {
			row, ok := event.GetNextRow()
			if !ok {
				break
			}
			rows++
			if opts := event.ExternalWrite; opts != nil && opts.MoveRowKey {
				if row.RowType != common.RowTypeUpdate {
					event.Rewind()
					return nil, 0, 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("content key move requires an old and new row")
				}
				old, err := plan.bindRow(w.dialect, &row.PreRow, plan.key, snapshot)
				if err != nil {
					event.Rewind()
					return nil, 0, 0, err
				}
				next, err := plan.bindRow(w.dialect, &row.Row, writeCols, snapshot)
				if err != nil {
					event.Rewind()
					return nil, 0, 0, err
				}
				stmts = append(stmts, w.contentKeyMove(plan, dstCols, old, next, opts))
				continue
			}
			switch row.RowType {
			case common.RowTypeDelete:
				args, err := plan.bindRow(w.dialect, &row.PreRow, plan.key, snapshot)
				if err != nil {
					event.Rewind()
					return nil, 0, 0, err
				}
				dels = append(dels, args)
			case common.RowTypeInsert:
				args, err := plan.bindRow(w.dialect, &row.Row, writeCols, snapshot)
				if err != nil {
					event.Rewind()
					return nil, 0, 0, err
				}
				ups = append(ups, args)
			case common.RowTypeUpdate:
				if event.ExternalWrite == nil && plan.uniqueChanged(&row.PreRow, &row.Row, columns) {
					args, err := plan.bindRow(w.dialect, &row.PreRow, plan.key, snapshot)
					if err != nil {
						event.Rewind()
						return nil, 0, 0, err
					}
					dels = append(dels, args)
				}
				args, err := plan.bindRow(w.dialect, &row.Row, writeCols, snapshot)
				if err != nil {
					event.Rewind()
					return nil, 0, 0, err
				}
				ups = append(ups, args)
			}
		}
		event.Rewind()
		size += event.GetSize()
		if opts := event.ExternalWrite; opts != nil && opts.SoftDeleteColumn != "" && opts.HardDelete {
			// a row the source deleted stays, marked
			for _, args := range dels {
				stmts = append(stmts, statement{sql: LiveDeleteSQL(w.dialect, plan.target, plan.dstKey, opts.SoftDeleteColumn), args: append(args, opts.SoftDeleteValue)})
			}
		} else if opts := event.ExternalWrite; opts != nil && opts.SoftDeleteColumn != "" {
			// Bind in textual order, including drivers with anonymous placeholders.
			for _, args := range dels {
				stmts = append(stmts, statement{sql: SoftDeleteSQL(w.dialect, plan.target, plan.dstKey, opts.SoftDeleteColumn), args: append([]any{opts.SoftDeleteValue}, args...)})
			}
		} else {
			stmts = w.appendBatches(stmts, dels, len(plan.dstKey), func(n int) string {
				return w.dialect.DeleteSQL(plan.target, plan.dstKey, n)
			})
		}
		if replace {
			for _, key := range plan.extraKeys {
				keyRows := make([][]any, 0, len(ups))
				for _, up := range ups {
					vals := make([]any, len(key))
					for i, c := range key {
						vals[i] = up[c]
					}
					keyRows = append(keyRows, vals)
				}
				dstKey := make([]int, len(key))
				for i, c := range key {
					dstKey[i] = plan.cols[c].dstIdx
				}
				stmts = w.appendBatches(stmts, keyRows, len(key), func(n int) string {
					return w.dialect.DeleteSQL(plan.target, dstKey, n)
				})
			}
		}
		stmts = w.appendBatches(stmts, ups, len(dstCols), func(n int) string {
			return w.dialect.UpsertSQL(plan.target, dstCols, plan.dstKey, n)
		})
		for i := firstStatement; i < len(stmts); i++ {
			if stmts[i].apply == nil {
				stmts[i].target, stmts[i].snapshot = plan.target, snapshot
			}
		}
		if opts := event.ExternalWrite; opts != nil && opts.ApplyRowKeyState != nil {
			stmts = append(stmts, statement{apply: opts.ApplyRowKeyState})
		}
	}
	return append(guards, stmts...), rows, size, nil
}

func allColumns(p *tablePlan) []int {
	out := make([]int, len(p.cols))
	for i := range out {
		out[i] = i
	}
	return out
}

// appendBatches splits rows into multi-row statements within the
// parameter limit of the dialect, or binds them as an array to the
// statement of one row (RowBatcher).
func (w *Writer) appendBatches(stmts []statement, rows [][]any, width int, sqlFor func(int) string) []statement {
	if len(rows) == 0 {
		return stmts
	}
	if b, ok := w.dialect.(RowBatcher); ok && len(rows) > 1 {
		if arg, ok := b.BatchArg(rows); ok {
			return append(stmts, statement{sql: sqlFor(1), args: []any{arg}})
		}
	}
	per := min(w.dialect.MaxParams()/width, w.dialect.MaxRows())
	if per < 1 {
		per = 1
	}
	for start := 0; start < len(rows); start += per {
		end := min(start+per, len(rows))
		args := make([]any, 0, (end-start)*width)
		for _, r := range rows[start:end] {
			args = append(args, r...)
		}
		stmts = append(stmts, statement{sql: sqlFor(end - start), args: args})
	}
	return stmts
}

func (w *Writer) execWithRetry(stmts []statement) error {
	backoff := retryBackoffBase
	for attempt := 1; ; attempt++ {
		if !w.grantWrite() {
			return errors.Trace(w.ctx.Err())
		}
		err := w.execTxn(stmts)
		if err == nil {
			return nil
		}
		if !w.dialect.IsRetryable(err) || attempt >= w.cfg.MaxRetry {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "write rows")
		}
		log.Warn("SQL target transaction failed, retry",
			zap.Stringer("changefeed", w.changefeedID),
			zap.Int("attempt", attempt),
			zap.Error(err))
		select {
		case <-w.ctx.Done():
			return errors.Trace(w.ctx.Err())
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, retryBackoffMax)
	}
}

func (w *Writer) execTxn(stmts []statement) error {
	tx, err := w.db.BeginTx(w.ctx, nil)
	if err != nil {
		return err
	}
	for _, s := range stmts {
		if s.apply != nil {
			err = s.apply(w.ctx, tx)
		} else {
			_, err = tx.ExecContext(w.ctx, s.sql, s.args...)
		}
		if err != nil {
			if rbErr := tx.Rollback(); rbErr != nil {
				log.Warn("SQL target rollback failed",
					zap.Stringer("changefeed", w.changefeedID), zap.Error(rbErr))
			}
			return w.targetWriteError(err, s)
		}
	}
	if err := tx.Commit(); err != nil {
		return w.targetWriteError(err, statement{})
	}
	return nil
}

func (w *Writer) targetWriteError(err error, s statement) error {
	err = withCause(err)
	if classifier, ok := w.dialect.(interface {
		ClassifyWriteError(error, *TargetTable) (string, error)
	}); ok {
		column, safeRejection := classifier.ClassifyWriteError(err, s.target)
		if safeRejection != nil {
			err = errors.WrapError(errors.ErrSQLTargetInvalidConfig, safeRejection, "SQL Server rejected target DML")
		}
		if s.target != nil {
			return &TargetWriteError{Schema: s.target.Schema, Table: s.target.Name,
				Column: column, Snapshot: s.snapshot, err: err}
		}
	}
	return err
}

// withCause adds to err the message of the error it wraps when its own
// hides it, as a fatal SQL Server error does ("SQL Server had internal
// error").
func withCause(err error) error {
	cause := stderrors.Unwrap(err)
	if cause == nil || strings.Contains(err.Error(), cause.Error()) {
		return err
	}
	return fmt.Errorf("%w: %s", err, cause.Error())
}
