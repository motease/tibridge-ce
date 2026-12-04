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
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// progressSaveInterval is how often the snapshot saves the progress of its
// splits that the durable checkpoint covers.
var progressSaveInterval = time.Second

// split is a part of a table that a snapshot worker reads on its own: the
// rows of the table on one primary segment, read there in utility mode, or
// all its rows, read through the coordinator (segment -1).
type split struct {
	table   *Table
	segment int
	conn    *pgconn.Config
	// order is the chunk key: the key columns in the order of an index
	// that starts with them, by which the split is read in chunks, after
	// the chunk key values after. Without one, the split is read whole.
	order []string
	after []string
}

func (s *split) id() SplitID { return SplitID{Source: s.table.Source, Segment: s.segment} }

// snapshotChunk is rows a snapshot worker read from a split.
type snapshotChunk struct {
	split *split
	rows  []externalsource.RowChange
	// last is the chunk key of the last row read of a split read in
	// chunks; done marks the last chunk of the split.
	last []string
	done bool
}

// pendingSplit is the progress of a split after the transaction of seq.
type pendingSplit struct {
	seq   uint64
	id    SplitID
	state SplitState
}

// snapshot copies the tables and applies their rows as transactions
// numbered after seq. It returns the last number and, in ModeQuery, the
// watermarks the polls start from.
//
// A table is read in splits: by default one, through the coordinator, on
// which Greenplum reads every segment at once; with SnapshotFromSegments,
// one for every primary segment, read there in utility mode, bypassing the
// coordinator. SnapshotWorkers splits are read at a time, each in a session
// of its own. A split of a table with an index that starts with its key is
// read in chunks of SnapshotBatchRows rows by that key, each chunk in a
// statement of its own, so that nothing holds a long transaction; the
// progress of the splits is kept in SnapshotProgress once the durable
// checkpoint covers it, and a restarted snapshot resumes after it. Other
// splits are read in one REPEATABLE READ transaction through a cursor, and
// again from their start after a restart.
//
// The snapshot needs no point consistent across the tables, nor across the
// chunks: in ModeWAL the slots were created before it, and streaming
// starts at their consistent points, so the transactions that committed
// meanwhile are applied again; their rows carry whole values and converge.
// In ModeQuery a table is polled from the largest incremental value it had
// when the snapshot started, which is kept with the progress.
func snapshot(ctx context.Context, cfg Config, tables []*Table, baseTypes map[uint32]uint32, seq uint64,
	position externalsource.Position, sink externalsource.TxnSink, durable persisted,
) (uint64, map[string]string, map[string]viewRows, error) {
	conn, err := pgconn.ConnectConfig(ctx, cfg.Conn)
	if err != nil {
		return 0, nil, nil, err
	}
	splits, watermarks, estimated, err := planSnapshot(ctx, conn, cfg, tables)
	conn.Close(context.WithoutCancel(ctx))
	if err != nil {
		return 0, nil, nil, err
	}
	workers := min(max(cfg.SnapshotWorkers, 1), max(len(splits), 1))
	log.Info("greenplum snapshot started", zap.Int("tables", len(tables)), zap.Int("splits", len(splits)),
		zap.Bool("fromSegments", cfg.SnapshotFromSegments), zap.Int("workers", workers),
		zap.Int64("estimatedRows", estimated))

	// cancelWorkers stops the workers when the sink fails.
	wctx, cancelWorkers := context.WithCancel(ctx)
	defer cancelWorkers()
	g, gctx := errgroup.WithContext(wctx)
	queue := make(chan *split, len(splits))
	left := make(map[*Table]int)
	for _, s := range splits {
		queue <- s
		left[s.table]++
	}
	close(queue)
	chunks := make(chan snapshotChunk, workers)
	for range workers {
		g.Go(func() error {
			conns := make(map[int]*pgconn.PgConn)
			// orca tells whether the server of a connection has GPORCA
			orca := make(map[int]bool)
			defer func() {
				for _, c := range conns {
					c.Close(context.WithoutCancel(gctx))
				}
			}()
			first := true
			for s := range queue {
				if !first {
					if err := cfg.SnapshotPacer.BetweenObjects(gctx); err != nil {
						return err
					}
				}
				first = false
				conn := conns[s.segment]
				if conn == nil {
					var err error
					if conn, err = pgconn.ConnectConfig(gctx, s.conn); err != nil {
						return err
					}
					conns[s.segment] = conn
					if orca[s.segment], err = hasORCA(gctx, conn); err != nil {
						return err
					}
				}
				if err := readSplit(gctx, conn, orca[s.segment], cfg, s, baseTypes, chunks); err != nil {
					return err
				}
			}
			return nil
		})
	}
	// the rows of the Views refreshed as a whole, which their first
	// refresh compares with
	views := make(map[string]viewRows)
	go func() {
		_ = g.Wait()
		close(chunks)
	}()
	var (
		start      = time.Now()
		lastLogged = start
		lastSaved  = start
		read       int64
		tableRows  = make(map[*Table]int64)
		pending    []pendingSplit
	)
	for c := range chunks {
		t := c.split.table
		if t.Whole {
			rows := views[t.Source]
			if rows == nil {
				rows = make(viewRows)
				views[t.Source] = rows
			}
			for _, r := range c.rows {
				text, key, hash := fingerprint(t, r.After)
				rows[text] = viewRow{hash: hash, key: key}
			}
		}
		if len(c.rows) > 0 {
			seq++
			// gctx ends once the workers have read everything
			txn := &externalsource.Txn{CommitSeq: seq, Position: position, Rows: c.rows, Snapshot: true}
			if _, err := sink.Apply(ctx, txn); err != nil {
				return 0, nil, nil, drain(chunks, g, cancelWorkers, err)
			}
			read += int64(len(c.rows))
			tableRows[t] += int64(len(c.rows))
			if err := cfg.SnapshotPacer.AfterBatch(ctx); err != nil {
				return 0, nil, nil, drain(chunks, g, cancelWorkers, err)
			}
		}
		if cfg.SnapshotProgress != nil && (c.done || c.last != nil) {
			pending = append(pending, pendingSplit{
				seq: seq, id: c.split.id(),
				state: SplitState{Columns: c.split.order, After: c.last, Done: c.done},
			})
		}
		if cfg.SnapshotProgress != nil && time.Since(lastSaved) >= progressSaveInterval {
			var err error
			if pending, err = saveProgress(ctx, cfg.SnapshotProgress, durable, pending); err != nil {
				return 0, nil, nil, drain(chunks, g, cancelWorkers, err)
			}
			lastSaved = time.Now()
		}
		if c.done {
			if left[t]--; left[t] == 0 {
				log.Info("greenplum snapshot copied a table", zap.Stringer("table", t.Table),
					zap.Int64("rows", tableRows[t]), zap.String("watermark", watermarks[t.Source]))
			}
		}
		if cfg.Progress > 0 && time.Since(lastLogged) >= cfg.Progress {
			log.Info("greenplum snapshot progress", zap.Int64("rowsRead", read), zap.Int64("estimatedRows", estimated),
				zap.Int64("rowsPerSecond", int64(float64(read)/time.Since(start).Seconds())))
			lastLogged = time.Now()
		}
	}
	if err := g.Wait(); err != nil {
		return 0, nil, nil, err
	}
	log.Info("greenplum snapshot finished", zap.Int("tables", len(tables)), zap.Int64("rows", read),
		zap.Duration("duration", time.Since(start).Round(time.Second)))
	for source, mark := range watermarks {
		if mark == "" {
			delete(watermarks, source)
		}
	}
	return seq, watermarks, views, nil
}

// planSnapshot returns the splits left to read of the tables, resumed from
// SnapshotProgress, and in ModeQuery the watermarks of the tables: those
// that Watermarks kept when the snapshot started, or else their largest
// incremental values now, which it keeps. It also estimates the rows.
func planSnapshot(ctx context.Context, conn *pgconn.PgConn, cfg Config, tables []*Table,
) ([]*split, map[string]string, int64, error) {
	var states map[SplitID]SplitState
	if cfg.SnapshotProgress != nil {
		var err error
		if states, err = cfg.SnapshotProgress.Load(ctx); err != nil {
			return nil, nil, 0, err
		}
	}
	saved := map[string]string{}
	if cfg.Mode == ModeQuery && cfg.Watermarks != nil {
		var err error
		if saved, err = cfg.Watermarks.Load(ctx); err != nil {
			return nil, nil, 0, err
		}
	}
	var (
		splits    []*split
		estimated int64
		resumed   int
		marks     = make(map[string]string)
		taken     = make(map[string]string)
	)
	for _, t := range tables {
		if rows, err := query(ctx, conn, "SELECT GREATEST(reltuples, 0)::bigint FROM pg_class WHERE oid = $1::oid",
			strconv.FormatUint(uint64(t.OID), 10)); err == nil && len(rows) == 1 {
			n, _ := strconv.ParseInt(rows[0][0], 10, 64)
			estimated += n
		}
		if cfg.Mode == ModeQuery && t.PollColumn != "" {
			mark, ok := saved[t.Source]
			if !ok {
				rows, err := query(ctx, conn, "SELECT max("+quoteIdent(t.PollColumn)+")::text FROM "+t.quoted())
				if err != nil {
					return nil, nil, 0, err
				}
				mark = rows[0][0]
				taken[t.Source] = mark
			}
			marks[t.Source] = mark
		}
		var order []string
		if !t.View {
			var err error
			if order, err = chunkKey(ctx, conn, t); err != nil {
				return nil, nil, 0, err
			}
		}
		var parts []*split
		if cfg.SnapshotFromSegments && !t.View && !t.Replicated {
			for _, s := range cfg.Segments {
				parts = append(parts, &split{table: t, segment: s.Content, conn: cfg.SegmentConns[s.Content], order: order})
			}
		} else {
			parts = []*split{{table: t, segment: -1, conn: cfg.Conn, order: order}}
		}
		for _, s := range parts {
			state, ok := states[s.id()]
			switch {
			case !ok:
			case state.Done:
				resumed++
				continue
			case order != nil && slices.Equal(state.Columns, order) && len(state.After) == len(order):
				s.after = state.After
				resumed++
			}
			splits = append(splits, s)
		}
	}
	if len(taken) > 0 && cfg.Watermarks != nil {
		// before any row is read: a restarted snapshot polls from them
		if err := cfg.Watermarks.Save(ctx, taken, false); err != nil {
			return nil, nil, 0, err
		}
	}
	if resumed > 0 {
		log.Info("greenplum snapshot resumes", zap.Int("splitsResumed", resumed), zap.Int("splitsLeft", len(splits)))
	}
	return splits, marks, estimated, nil
}

// chunkKey returns the key columns of a table in the order of a valid
// btree index that starts with them, the primary key first, or nil when
// there is none or a key column may be NULL.
func chunkKey(ctx context.Context, conn *pgconn.PgConn, t *Table) ([]string, error) {
	for _, c := range t.Columns {
		if t.isKey(c.Name) && c.Nullable {
			return nil, nil
		}
	}
	rows, err := query(ctx, conn, `SELECT i.indexrelid::text, a.attname
  FROM pg_index i
  JOIN pg_class ic ON ic.oid = i.indexrelid
  JOIN pg_am am ON am.oid = ic.relam
  JOIN generate_series(0, 31) k(n) ON k.n < i.indnatts
  JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[k.n]
 WHERE i.indrelid = $1::oid AND am.amname = 'btree' AND i.indisvalid AND i.indpred IS NULL AND i.indexprs IS NULL
 ORDER BY i.indisprimary DESC, i.indexrelid, k.n`, strconv.FormatUint(uint64(t.OID), 10))
	if err != nil {
		return nil, err
	}
	for i := 0; i < len(rows); {
		j := i
		for j < len(rows) && rows[j][0] == rows[i][0] {
			j++
		}
		if j-i >= len(t.Key) {
			var order []string
			for _, r := range rows[i : i+len(t.Key)] {
				order = append(order, r[1])
			}
			if !slices.ContainsFunc(order, func(name string) bool { return !t.isKey(name) }) {
				return order, nil
			}
		}
		i = j
	}
	return nil, nil
}

// hasORCA tells whether the server of a session has GPORCA.
func hasORCA(ctx context.Context, conn *pgconn.PgConn) (bool, error) {
	rows, err := query(ctx, conn, "SELECT count(*) FROM pg_settings WHERE name = 'optimizer'")
	if err != nil {
		return false, err
	}
	return rows[0][0] == "1", nil
}

// saveProgress saves the progress of the splits that the durable
// checkpoint covers, and returns the rest.
func saveProgress(ctx context.Context, store SnapshotProgress, durable persisted, pending []pendingSplit,
) ([]pendingSplit, error) {
	covered := durable.Persisted().CommitSeq
	states := make(map[SplitID]SplitState)
	i := 0
	for ; i < len(pending) && pending[i].seq <= covered; i++ {
		states[pending[i].id] = pending[i].state
	}
	if len(states) == 0 {
		return pending, nil
	}
	if err := store.Save(ctx, states); err != nil {
		return pending, err
	}
	return pending[i:], nil
}

// drain stops the workers after the sink failed.
func drain(chunks <-chan snapshotChunk, g *errgroup.Group, cancelWorkers context.CancelFunc, err error) error {
	cancelWorkers()
	go func() {
		for range chunks {
		}
	}()
	if werr := g.Wait(); werr != nil && !errors.Is(werr, context.Canceled) {
		return werr
	}
	return err
}

// readSplit reads a split, in chunks by its chunk key or else whole. The
// chunks are read with GPORCA off, when the server has it (orca): the
// PostgreSQL planner reads a chunk as a range of the index of the chunk key.
func readSplit(ctx context.Context, conn *pgconn.PgConn, orca bool, cfg Config, s *split, baseTypes map[uint32]uint32,
	chunks chan<- snapshotChunk,
) (err error) {
	send := func(c snapshotChunk) error {
		select {
		case chunks <- c:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if s.order == nil {
		return readWhole(ctx, conn, cfg, s, baseTypes, send)
	}
	if orca {
		if err := conn.Exec(ctx, "SET optimizer = off").Close(); err != nil {
			return err
		}
		defer func() {
			if err == nil {
				err = conn.Exec(ctx, "RESET optimizer").Close()
			}
		}()
	}
	t := s.table
	first, next := chunkStatements(t, s.order, cfg.SnapshotBatchRows)
	at := make([]int, len(s.order))
	for i, name := range s.order {
		at[i] = slices.IndexFunc(t.Columns, func(c postgreslogical.Column) bool { return c.Name == name })
	}
	after := s.after
	for {
		stmt, params := first, [][]byte(nil)
		if after != nil {
			stmt = next
			for _, v := range after {
				params = append(params, []byte(v))
			}
		}
		rr := conn.ExecParams(ctx, stmt, params, nil, nil, []int16{0})
		fields := rr.FieldDescriptions()
		var rows []externalsource.RowChange
		for rr.NextRow() {
			values := rr.Values()
			cols, err := rowColumns(t, fields, values, baseTypes)
			if err != nil {
				_, _ = rr.Close()
				return err
			}
			rows = append(rows, externalsource.RowChange{SourceTable: t.Source, Op: externalsource.OpInsert, After: cols})
			last := make([]string, len(at))
			for i, j := range at {
				last[i] = string(values[j])
			}
			after = last
		}
		if _, err := rr.Close(); err != nil {
			return err
		}
		done := len(rows) < cfg.SnapshotBatchRows
		if err := send(snapshotChunk{split: s, rows: rows, last: after, done: done}); err != nil {
			return err
		}
		if done {
			return nil
		}
	}
}

// chunkStatements builds the statements that read the first chunk of a
// table by the chunk key order, and the next ones after the chunk key of
// the last row read, as the server printed it, in the session settings of
// ConnConfig.
func chunkStatements(t *Table, order []string, limit int) (string, string) {
	types := make(map[string]string, len(t.Columns))
	names := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		types[c.Name] = c.Type
		names[i] = quoteIdent(c.Name)
	}
	keys := make([]string, len(order))
	params := make([]string, len(order))
	for i, name := range order {
		keys[i] = quoteIdent(name)
		params[i] = "$" + strconv.Itoa(i+1) + "::" + types[name]
	}
	sel := "SELECT " + strings.Join(names, ", ") + " FROM " + t.quoted()
	tail := " ORDER BY " + strings.Join(keys, ", ") + " LIMIT " + strconv.Itoa(limit)
	return sel + tail, sel + " WHERE (" + strings.Join(keys, ", ") + ") > (" + strings.Join(params, ", ") + ")" + tail
}

// readWhole reads a split through a cursor in one REPEATABLE READ
// transaction.
func readWhole(ctx context.Context, conn *pgconn.PgConn, cfg Config, s *split, baseTypes map[uint32]uint32,
	send func(snapshotChunk) error,
) (err error) {
	t := s.table
	if _, err := conn.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").ReadAll(); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_, _ = conn.Exec(context.WithoutCancel(ctx), "ROLLBACK").ReadAll()
		}
	}()
	names := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		names[i] = quoteIdent(c.Name)
	}
	if _, err := conn.Exec(ctx, "DECLARE ticdc_gp_snapshot NO SCROLL CURSOR FOR SELECT "+
		strings.Join(names, ", ")+" FROM "+t.quoted()).ReadAll(); err != nil {
		return err
	}
	fetch := "FETCH FORWARD " + strconv.Itoa(cfg.SnapshotBatchRows) + " FROM ticdc_gp_snapshot"
	for {
		rr := conn.ExecParams(ctx, fetch, nil, nil, nil, []int16{0})
		fields := rr.FieldDescriptions()
		var rows []externalsource.RowChange
		for rr.NextRow() {
			cols, err := rowColumns(t, fields, rr.Values(), baseTypes)
			if err != nil {
				_, _ = rr.Close()
				return err
			}
			rows = append(rows, externalsource.RowChange{SourceTable: t.Source, Op: externalsource.OpInsert, After: cols})
		}
		if _, err := rr.Close(); err != nil {
			return err
		}
		done := len(rows) < cfg.SnapshotBatchRows
		if done {
			if _, err := conn.Exec(ctx, "CLOSE ticdc_gp_snapshot; COMMIT").ReadAll(); err != nil {
				return err
			}
		}
		if err := send(snapshotChunk{split: s, rows: rows, done: done}); err != nil {
			return err
		}
		if done {
			return nil
		}
	}
}

// rowColumns converts the text values of a row, as the server printed them
// in the session settings of ConnConfig.
func rowColumns(t *Table, fields []pgconn.FieldDescription, values [][]byte, baseTypes map[uint32]uint32,
) ([]externalsource.Column, error) {
	cols := make([]externalsource.Column, len(values))
	for i, v := range values {
		cols[i].Name = fields[i].Name
		cols[i].Key = t.isKey(fields[i].Name)
		if v == nil {
			cols[i].Null = true
			continue
		}
		oid := fields[i].DataTypeOID
		if base, ok := baseTypes[oid]; ok {
			oid = base
		}
		value, err := postgreslogical.Normalize(oid, string(v))
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceConvertValue, err, fmt.Sprintf("%s.%s", t.Source, fields[i].Name))
		}
		cols[i].Value = value
	}
	return cols, nil
}
