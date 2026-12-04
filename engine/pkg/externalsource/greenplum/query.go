// Copyright 2026 TenSafe, Inc.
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

package greenplum

import (
	"context"
	"database/sql"
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// WatermarkStore keeps the watermarks of ModeQuery in a table of the
// target, next to the checkpoint: by source table, the incremental value
// that the next poll after a restart starts from. A watermark is saved once
// the checkpoint covers the rows read up to it, so it never passes a row
// that did not reach the target; a restart reads some rows again, which
// converges.
type WatermarkStore struct {
	db      *sql.DB
	table   string
	applier string
}

// NewWatermarkStore creates the table of the watermarks when it is missing.
func NewWatermarkStore(ctx context.Context, db *sql.DB, schema, applier string) (*WatermarkStore, error) {
	s := &WatermarkStore{db: db, table: common.QuoteSchema(schema, "external_source_gp_watermarks"), applier: applier}
	if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+s.table+` (
  applier_name VARCHAR(128) NOT NULL,
  source_table VARCHAR(255) NOT NULL,
  watermark TEXT NOT NULL,
  PRIMARY KEY (applier_name, source_table))`); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create the Greenplum watermark table")
	}
	return s, nil
}

// Load returns the watermarks by source table; an empty watermark polls
// the whole table.
func (s *WatermarkStore) Load(ctx context.Context) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT source_table, watermark FROM "+s.table+" WHERE applier_name = ?", s.applier)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load the Greenplum watermarks")
	}
	defer rows.Close()
	marks := make(map[string]string)
	for rows.Next() {
		var table, mark string
		if err := rows.Scan(&table, &mark); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load the Greenplum watermarks")
		}
		marks[table] = mark
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load the Greenplum watermarks")
	}
	return marks, nil
}

// Save stores watermarks; reset first removes those of every table.
func (s *WatermarkStore) Save(ctx context.Context, marks map[string]string, reset bool) error {
	wrap := func(err error) error {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save the Greenplum watermarks")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return wrap(err)
	}
	defer func() { _ = tx.Rollback() }()
	if reset {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.table+" WHERE applier_name = ?", s.applier); err != nil {
			return wrap(err)
		}
	}
	for table, mark := range marks {
		if _, err := tx.ExecContext(ctx, "REPLACE INTO "+s.table+" (applier_name, source_table, watermark) VALUES (?, ?, ?)",
			s.applier, table, mark); err != nil {
			return wrap(err)
		}
	}
	return wrap(tx.Commit())
}

// CurrentWatermarks returns the largest incremental value of every table,
// where a capture without a snapshot starts polling.
func CurrentWatermarks(ctx context.Context, cfg *pgconn.Config, tables []*Table) (map[string]string, error) {
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	marks := make(map[string]string, len(tables))
	for _, t := range tables {
		rows, err := query(ctx, conn, "SELECT max("+quoteIdent(t.PollColumn)+")::text FROM "+t.quoted())
		if err != nil {
			return nil, err
		}
		marks[t.Source] = rows[0][0]
	}
	return marks, nil
}

// pendingMark is the watermark of a table after the transaction of seq.
type pendingMark struct {
	seq    uint64
	source string
	mark   string
}

// poller reads the changed rows of the tables of ModeQuery.
type poller struct {
	cfg       Config
	conn      *pgconn.PgConn
	tables    []*Table
	baseTypes map[uint32]uint32
	sink      externalsource.TxnSink
	durable   persisted
	store     *WatermarkStore
	// marks are the watermarks the next poll starts from; saved are those
	// in the store.
	marks, saved map[string]string
	pending      []pendingMark
	seq          uint64
	// deletes scans the target for deleted rows, nil when it is off.
	deletes *deleteScan
	// views are the Views refreshed as a whole, by source name.
	views     map[string]*viewState
	nextCheck time.Time
	// orca tells whether the server has GPORCA, once known.
	orca *bool
}

// run polls every PollInterval until ctx is done. A poll reads the rows of
// a table whose incremental column is at least its watermark, less
// PollLookback for a time column, in the order of the column and the key,
// in pages of SnapshotBatchRows rows, each applied as one transaction.
// The rows are applied whole, as upserts, so reading a row again converges:
// a row is read again while its value stays within the lookback, which
// covers the transactions that commit later than rows with larger values.
func (p *poller) run(ctx context.Context) (err error) {
	defer func() {
		if ctx.Err() != nil {
			err = nil
		}
	}()
	for _, t := range p.tables {
		if _, ok := p.marks[t.Source]; !ok && !t.Whole {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
				"no watermark of " + t.Source + "; delete the checkpoint and restart to take a new snapshot")
		}
	}
	if p.deletes == nil {
		log.Warn("greenplum query capture reads inserted and updated rows by their incremental columns; "+
			"it captures no deletes and no change that leaves the incremental column as it was",
			zap.Int("tables", len(p.tables)), zap.Duration("pollInterval", p.cfg.PollInterval),
			zap.Duration("lookback", p.cfg.PollLookback))
	} else {
		log.Info("greenplum query capture reads inserted and updated rows by their incremental columns, "+
			"and finds deleted rows by scanning the target keys",
			zap.Int("tables", len(p.tables)), zap.Duration("pollInterval", p.cfg.PollInterval),
			zap.Duration("lookback", p.cfg.PollLookback), zap.Duration("deleteScanInterval", p.deletes.interval),
			zap.Int("deleteScanRows", p.deletes.rows))
	}
	for {
		if err := p.saveMarks(ctx); err != nil {
			return err
		}
		if !time.Now().Before(p.nextCheck) {
			if err := p.checkViews(ctx); err != nil {
				return err
			}
			p.nextCheck = time.Now().Add(tableCheckInterval)
		}
		read := 0
		for _, t := range p.tables {
			if t.Whole {
				continue
			}
			n, err := p.poll(ctx, t)
			if err != nil {
				return err
			}
			read += n
		}
		if err := p.scanDeletes(ctx); err != nil {
			return err
		}
		if err := p.refreshViews(ctx); err != nil {
			return err
		}
		if read == 0 {
			// The checkpoint moves while nothing changes.
			p.seq++
			if _, err := p.sink.Apply(ctx, &externalsource.Txn{CommitSeq: p.seq, Position: queryPosition(p.seq)}); err != nil {
				return err
			}
		}
		if err := externalsource.Wait(ctx, p.cfg.PollInterval); err != nil {
			return nil
		}
	}
}

// saveMarks saves the watermarks that the durable checkpoint covers.
func (p *poller) saveMarks(ctx context.Context) error {
	persisted := p.durable.Persisted()
	if persisted.Position.File != queryPositionFile {
		return nil
	}
	next := maps.Clone(p.saved)
	i := 0
	for ; i < len(p.pending) && p.pending[i].seq <= persisted.CommitSeq; i++ {
		next[p.pending[i].source] = p.pending[i].mark
	}
	p.pending = p.pending[i:]
	if maps.Equal(next, p.saved) {
		return nil
	}
	if err := p.store.Save(ctx, next, false); err != nil {
		return err
	}
	p.saved = next
	return nil
}

// poll reads the changed rows of a table and returns how many it read.
func (p *poller) poll(ctx context.Context, t *Table) (int, error) {
	order := append([]string{t.PollColumn}, t.Key...)
	for i := 1; i < len(order); i++ {
		if order[i] == t.PollColumn {
			order = append(order[:i], order[i+1:]...)
			break
		}
	}
	at := make([]int, len(order))
	for i, name := range order {
		for j, c := range t.Columns {
			if c.Name == name {
				at[i] = j
			}
		}
	}
	read := 0
	var after []string
	for {
		stmt, args := pollStatement(t, order, p.marks[t.Source], p.cfg.PollLookback, after, p.cfg.SnapshotBatchRows)
		params := make([][]byte, len(args))
		for i, a := range args {
			params[i] = []byte(a)
		}
		rr := p.conn.ExecParams(ctx, stmt, params, nil, nil, []int16{0})
		fields := rr.FieldDescriptions()
		var (
			rows []externalsource.RowChange
			last []string
		)
		for rr.NextRow() {
			values := rr.Values()
			cols, err := rowColumns(t, fields, values, p.baseTypes)
			if err != nil {
				_, _ = rr.Close()
				return read, err
			}
			rows = append(rows, externalsource.RowChange{SourceTable: t.Source, Op: externalsource.OpInsert, After: cols})
			last = last[:0]
			for _, j := range at {
				last = append(last, string(values[j]))
			}
		}
		if _, err := rr.Close(); err != nil {
			return read, err
		}
		if len(rows) == 0 {
			return read, nil
		}
		p.seq++
		if _, err := p.sink.Apply(ctx, &externalsource.Txn{CommitSeq: p.seq, Position: queryPosition(p.seq), Rows: rows}); err != nil {
			return read, err
		}
		read += len(rows)
		p.marks[t.Source] = last[0]
		p.pending = append(p.pending, pendingMark{seq: p.seq, source: t.Source, mark: last[0]})
		if len(rows) < p.cfg.SnapshotBatchRows {
			return read, nil
		}
		after = append(after[:0], last...)
	}
}

// pollStatement builds the statement of one page of a poll: the first page
// from the watermark, which it reads again, less lookback for a time
// column, and the next pages after the incremental value and key of the
// last row read. The arguments are text in the session settings of
// ConnConfig, as the server printed them.
func pollStatement(t *Table, order []string, mark string, lookback time.Duration, after []string, limit int,
) (string, []string) {
	types := make(map[string]string, len(t.Columns))
	for _, c := range t.Columns {
		types[c.Name] = c.Type
	}
	quoted := make([]string, len(order))
	for i, name := range order {
		quoted[i] = quoteIdent(name)
	}
	col := quoted[0]
	var (
		cond string
		args []string
	)
	switch {
	case after != nil:
		params := make([]string, len(order))
		for i, name := range order {
			params[i] = "$" + strconv.Itoa(i+1) + "::" + types[name]
		}
		cond = "(" + strings.Join(quoted, ", ") + ") > (" + strings.Join(params, ", ") + ")"
		args = after
	case mark == "":
		cond = col + " IS NOT NULL"
	case lookback > 0 && isTimeType(t.columnOIDs[t.PollColumn]):
		cond = col + " >= $1::" + types[t.PollColumn] + " - $2::interval"
		args = []string{mark, strconv.FormatInt(int64(lookback/time.Microsecond), 10) + " microseconds"}
	default:
		cond = col + " >= $1::" + types[t.PollColumn]
		args = []string{mark}
	}
	names := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		names[i] = quoteIdent(c.Name)
	}
	return "SELECT " + strings.Join(names, ", ") + " FROM " + t.quoted() + " WHERE " + cond +
		" ORDER BY " + strings.Join(quoted, ", ") + " LIMIT " + strconv.Itoa(limit), args
}

// isTimeType reports whether a type is a date or a timestamp.
func isTimeType(oid uint32) bool {
	return oid == oidDate || oid == oidTimestamp || oid == oidTimestamptz
}
