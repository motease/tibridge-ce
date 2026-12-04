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

// Modified by TenSafe for TiBridge Community Edition on 2026-11-22.
// Shares keyed snapshot scanning with the fixed-TSO TiDB reader.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// maxChunkBytes ends a snapshot chunk of wide rows before its row limit: a
// large transaction is slow to write, and could reach the limits of the
// target.
const maxChunkBytes = 4 << 20

// snapshot copies the captured tables, in name order, from the progress of
// pos: the table it names from after its key, then every later table. Tables
// are read in chunks by their chunk key, each chunk in its own query and
// applied as one transaction numbered after seq; nothing holds a long
// transaction or a lock.
//
// Rows are read later than the binlog position pos streams from: every
// transaction that committed before the copy read it is streamed again, and
// since the binlog holds full row images and every row is written in safe
// mode, the target converges to the source. The same makes a resumed
// snapshot, which reads rows later again, converge. It returns the last
// CommitSeq it used.
func snapshot(ctx context.Context, cfg *Config, pos position, seq uint64, f *flow) (uint64, error) {
	conn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return seq, errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	defer conn.Close()
	return snapshotOnConnection(ctx, cfg, conn, pos, seq, f)
}

func snapshotOnConnection(ctx context.Context, cfg *Config, conn *sql.Conn, pos position, seq uint64, f *flow) (uint64, error) {
	tables := append([]*Table(nil), cfg.snapshotTables()...)
	sort.Slice(tables, func(i, j int) bool { return tables[i].String() < tables[j].String() })
	var err error
	c := &copier{cfg: cfg, conn: conn, pos: pos, seq: seq, flow: f, start: time.Now()}
	c.lastLogged = c.start
	for _, t := range tables[pos.snapshot.table:] {
		c.total += t.Rows
	}
	for i := pos.snapshot.table; i < len(tables); i++ {
		t := tables[i]
		var from []string
		if i == pos.snapshot.table {
			if from, err = decodeKey(t, pos.snapshot.key); err != nil {
				return c.seq, err
			}
		}
		c.table, c.index, c.tableRead = t, i, 0
		if err := c.copy(ctx, from); err != nil {
			return c.seq, err
		}
		log.Info("mysql snapshot copied a table", zap.Stringer("table", t), zap.Int64("rows", c.tableRead),
			zap.Bool("resumed", from != nil), zap.Bool("chunked", len(t.Key) > 0))
		if i+1 < len(tables) {
			if err := cfg.SnapshotPacer.BetweenObjects(ctx); err != nil {
				return c.seq, err
			}
		}
	}
	log.Info("mysql snapshot finished", zap.Int("tables", len(tables)), zap.Int64("rows", c.read),
		zap.Duration("duration", time.Since(c.start).Round(time.Second)),
		zap.String("streamFrom", fmt.Sprintf("%s:%d", pos.file, pos.pos)))
	return c.seq, nil
}

type copier struct {
	cfg  *Config
	conn *sql.Conn
	pos  position
	seq  uint64
	flow *flow
	// publish serializes a parallel reader through the shared flow budget.
	publish   func(context.Context, *externalsource.Txn, int) error
	predicate string

	table     *Table
	index     int
	tableRead int64
	read      int64
	total     int64
	start     time.Time
	// lastLogged is when progress was logged last, after loggedRows.
	lastLogged time.Time
	loggedRows int64
}

// copy copies the table after the key values from, or from its beginning.
func (c *copier) copy(ctx context.Context, from []string) (err error) {
	if clock := c.cfg.snapshotClock; clock != nil {
		if err := clock.Verify(ctx, c.conn); err != nil {
			return err
		}
		// Inner row/statement cleanup finishes before this check. Never query
		// a connection while its streaming result is still open.
		defer func() {
			if err == nil {
				err = clock.Verify(ctx, c.conn)
			}
		}()
	}
	t := c.table
	names := make([]string, len(t.Columns))
	for i, col := range t.Columns {
		names[i] = quoteIdent(col.Name)
	}
	query := "SELECT " + strings.Join(names, ", ") + " FROM " + t.quoted()
	if definition, ok := c.cfg.Views[t.String()]; ok {
		if c.predicate != "" {
			query += " WHERE (" + c.predicate + ")"
		}
		return c.copyView(ctx, query, definition)
	}
	if c.cfg.RowKeyTables[t.source()] && !c.cfg.ConsistentSnapshot {
		return c.copyGated(ctx, query)
	}
	if len(t.Key) == 0 {
		return c.copyWhole(ctx, c.conn, query)
	}
	return c.copyKeyed(ctx, query, from, c.apply)
}

func (c *copier) copyKeyed(ctx context.Context, query string, from []string,
	apply func(context.Context, []externalsource.RowChange, int, string) error,
) error {
	t := c.table
	keys := make([]string, len(t.Key))
	params := make([]string, len(t.Key))
	for i, k := range t.Key {
		col := &t.Columns[k]
		keys[i] = quoteIdent(col.Name)
		params[i] = "?"
		if col.DataType == "decimal" {
			// compared as DECIMAL, not as a double
			params[i] = fmt.Sprintf("CAST(? AS DECIMAL(%d,%d))", col.Precision, col.Scale)
		}
	}
	order := strings.Join(keys, ", ")
	after, argOrder := keysetAfter(keys, params)
	if c.predicate != "" {
		query += " WHERE (" + c.predicate + ")"
		after = " AND (" + strings.TrimPrefix(after, " WHERE ") + ")"
	}
	limit := " ORDER BY " + order + " LIMIT " + strconv.Itoa(c.cfg.SnapshotChunkRows)
	// Prepared statements read with the binary protocol, which carries
	// FLOAT and DOUBLE exactly, unlike text.
	first, err := c.conn.PrepareContext(ctx, query+limit)
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer first.Close()
	next, err := c.conn.PrepareContext(ctx, query+after+limit)
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer next.Close()
	for {
		var rows *sql.Rows
		if from == nil {
			rows, err = first.QueryContext(ctx)
		} else {
			var vals []any
			if vals, err = keyArgs(t, from); err != nil {
				return err
			}
			args := make([]any, len(argOrder))
			for i, k := range argOrder {
				args[i] = vals[k]
			}
			rows, err = next.QueryContext(ctx, args...)
		}
		if err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		batch, last, size, more, err := c.readRows(rows, c.cfg.SnapshotChunkRows)
		rows.Close()
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		from = last
		if err := apply(ctx, batch, size, encodeKey(t, last)); err != nil {
			return err
		}
		if !more {
			return nil
		}
	}
}

// copyView copies a View in one query, in a transaction that first requires
// the View to have the definition its plan was compiled from: reading the
// View takes its metadata lock until the transaction ends, so the rows are
// those of that definition. Each proven final-output range streams in one
// query; unproven Views read whole. It never pages by a guessed View row key.
// An interrupted consistent snapshot reconciles from a new task boundary.
func (c *copier) copyView(ctx context.Context, query, definition string) error {
	if c.cfg.ConsistentSnapshot {
		// openConsistentRead already pins and verifies every View definition.
		// BeginTx here would implicitly commit and replace the task read view.
		return c.copyWhole(ctx, c.conn, query)
	}
	tx, err := c.conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.QueryContext(ctx, query+" LIMIT 0")
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if err := rows.Close(); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if err := CheckViewDefinition(ctx, tx, c.table.Schema, c.table.Name, definition); err != nil {
		return err
	}
	if err := c.copyWhole(ctx, tx, query); err != nil {
		return err
	}
	return errors.WrapError(errors.ErrMySQLQueryError, tx.Commit())
}

// preparer is a *sql.Conn or *sql.Tx.
type preparer interface {
	PrepareContext(ctx context.Context, query string) (*sql.Stmt, error)
}

// copyWhole copies a table without a chunk key in one query; a resumed
// snapshot copies it from its beginning again.
func (c *copier) copyWhole(ctx context.Context, conn preparer, query string) error {
	stmt, err := conn.PrepareContext(ctx, query)
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer stmt.Close()
	rows, err := stmt.QueryContext(ctx)
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	for {
		batch, _, size, more, err := c.readRows(rows, c.cfg.SnapshotChunkRows)
		if err != nil {
			return err
		}
		if len(batch) > 0 {
			if err := c.apply(ctx, batch, size, ""); err != nil {
				return err
			}
		}
		if !more {
			return nil
		}
	}
}

// readRows reads up to limit rows, and fewer when they hold more than
// maxChunkBytes. It returns them with the chunk key values of the last one
// and whether it stopped before the end of the rows: at limit rows a keyed
// query of limit rows may have more after them.
func (c *copier) readRows(rows *sql.Rows, limit int) (batch []externalsource.RowChange, last []string, size int, more bool, err error) {
	t := c.table
	vals := make([]any, len(t.Columns))
	ptrs := make([]any, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for len(batch) < limit && size < maxChunkBytes {
		if !rows.Next() {
			if err := rows.Err(); err != nil {
				return nil, nil, 0, false, errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			return batch, last, size, false, nil
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, nil, 0, false, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		cols := make([]externalsource.Column, len(vals))
		for i, v := range vals {
			col := &t.Columns[i]
			cols[i].Name, cols[i].Key = col.Name, col.PrimaryKey
			if v == nil {
				cols[i].Null = true
				continue
			}
			text, err := SnapshotValue(col, v, c.cfg.Location)
			if err != nil {
				return nil, nil, 0, false, errors.WrapError(errors.ErrExternalSourceConvertValue, err, fmt.Sprintf("%s.%s", t, col.Name))
			}
			cols[i].Value, cols[i].Bits = text, strings.EqualFold(col.DataType, "bit")
			size += len(text)
		}
		batch = append(batch, externalsource.RowChange{SourceTable: t.source(), Op: externalsource.OpInsert, After: cols})
		if len(t.Key) > 0 {
			last = make([]string, len(t.Key))
			for i, k := range t.Key {
				last[i] = rawText(vals[k])
			}
		}
	}
	return batch, last, size, true, nil
}

// apply applies one chunk as a transaction whose position resumes after the
// row with the encoded chunk key.
func (c *copier) apply(ctx context.Context, batch []externalsource.RowChange, size int, key string) error {
	c.seq++
	p := c.pos
	p.snapshot = &snapshotProgress{tables: c.pos.snapshot.tables, table: c.index, key: key}
	publish := c.publish
	if publish == nil {
		publish = c.flow.apply
	}
	if err := publish(ctx, &externalsource.Txn{CommitSeq: c.seq, Position: p.encode(), Rows: batch, Snapshot: true}, size); err != nil {
		return err
	}
	c.tableRead += int64(len(batch))
	c.read += int64(len(batch))
	if c.cfg.Progress > 0 && time.Since(c.lastLogged) >= c.cfg.Progress {
		window := time.Since(c.lastLogged)
		log.Info("mysql snapshot progress", zap.Stringer("table", c.table), zap.Int64("tableRowsRead", c.tableRead),
			zap.Int64("tableRowsEstimated", c.table.Rows), zap.Int64("rowsRead", c.read), zap.Int64("rowsEstimated", c.total),
			zap.Int64("rowsPerSecond", int64(float64(c.read)/time.Since(c.start).Seconds())),
			zap.Int64("windowRowsPerSecond", int64(float64(c.read-c.loggedRows)/window.Seconds())))
		c.lastLogged, c.loggedRows = time.Now(), c.read
	}
	return c.cfg.SnapshotPacer.AfterBatch(ctx)
}

// keysetAfter returns the condition that selects the rows after a key, of
// key columns keys whose bound values are params, and the index of the key
// value of each parameter. A row constructor, (a, b) > (?, ?), would make
// MySQL scan the index from its start for every chunk; the expanded form
// a >= ? AND (a > ? OR a = ? AND b > ?) is a range of it.
func keysetAfter(keys, params []string) (string, []int) {
	if len(keys) == 1 {
		return fmt.Sprintf(" WHERE %s > %s", keys[0], params[0]), []int{0}
	}
	order := []int{0}
	terms := make([]string, len(keys))
	for i := range keys {
		conds := make([]string, 0, i+1)
		for j := 0; j < i; j++ {
			conds = append(conds, keys[j]+" = "+params[j])
			order = append(order, j)
		}
		conds = append(conds, keys[i]+" > "+params[i])
		order = append(order, i)
		terms[i] = strings.Join(conds, " AND ")
		if i > 0 {
			terms[i] = "(" + terms[i] + ")"
		}
	}
	return fmt.Sprintf(" WHERE %s >= %s AND (%s)", keys[0], params[0], strings.Join(terms, " OR ")), order
}

// keyArgs binds chunk key values with the types of their columns, so that
// they compare exactly: integers as integers, decimals through CAST.
func keyArgs(t *Table, values []string) ([]any, error) {
	args := make([]any, len(values))
	for i, v := range values {
		col := &t.Columns[t.Key[i]]
		switch col.DataType {
		case "tinyint", "smallint", "mediumint", "int", "bigint", "year":
			var err error
			if col.unsigned() {
				args[i], err = strconv.ParseUint(v, 10, 64)
			} else {
				args[i], err = strconv.ParseInt(v, 10, 64)
			}
			if err != nil {
				return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
					fmt.Sprintf("invalid snapshot key value %q of %s.%s", v, t, col.Name))
			}
		case "binary", "varbinary":
			args[i] = []byte(v)
		default:
			args[i] = v
		}
	}
	return args, nil
}

// rawText is a key value as the server sent it.
func rawText(v any) string {
	switch v := v.(type) {
	case int64:
		return strconv.FormatInt(v, 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	case []byte:
		return string(v)
	default:
		return fmt.Sprint(v)
	}
}
