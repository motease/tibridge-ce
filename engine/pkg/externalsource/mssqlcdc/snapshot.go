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

package mssqlcdc

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	mssql "github.com/microsoft/go-mssqldb"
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
// Rows are read later than the LSN pos streams from: every transaction that
// committed before the copy read it is streamed again, and since every
// change carries a full row image and every row is written in safe mode, the
// target converges to the source. The same makes a resumed snapshot, which
// reads rows later again, converge. It returns the last CommitSeq it used.
func snapshot(ctx context.Context, cfg *Config, pos position, seq uint64, f *flow) (uint64, error) {
	tables := append([]*Table(nil), cfg.snapshotTables()...)
	sort.Slice(tables, func(i, j int) bool { return tables[i].String() < tables[j].String() })
	conn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return seq, err
	}
	defer conn.Close()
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
		log.Info("mssql snapshot copied a table", zap.Stringer("table", t), zap.Int64("rows", c.tableRead),
			zap.Bool("resumed", from != nil), zap.Bool("chunked", len(t.Key) > 0))
		if i+1 < len(tables) {
			if err := cfg.SnapshotPacer.BetweenObjects(ctx); err != nil {
				return c.seq, err
			}
		}
	}
	log.Info("mssql snapshot finished", zap.Int("tables", len(tables)), zap.Int64("rows", c.read),
		zap.Duration("duration", time.Since(c.start).Round(time.Second)),
		zap.String("streamFrom", pos.lsn.String()))
	return c.seq, nil
}

type copier struct {
	cfg  *Config
	conn *sql.Conn
	pos  position
	seq  uint64
	flow *flow
	// fixed, when set, positions every chunk instead of the snapshot
	// progress: rows read again at a capture instance switch.
	fixed *externalsource.Position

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
func (c *copier) copy(ctx context.Context, from []string) error {
	t := c.table
	repl := t.capturedIndexes()
	names := make([]string, len(repl))
	for i, r := range repl {
		names[i] = quoteIdent(t.Columns[r].Name)
	}
	columns := strings.Join(names, ", ")
	if definition, ok := c.cfg.Views[t.String()]; ok {
		return c.copyView(ctx, columns, definition)
	}
	if c.cfg.RowKeyTables[t.source()] {
		// one snapshot at its gate
		return c.copyWhole(ctx, "SELECT "+columns+" FROM "+t.quoted())
	}
	query := func(top bool, where string) string {
		q := "SELECT "
		if top {
			q += "TOP (" + strconv.Itoa(c.cfg.SnapshotChunkRows) + ") "
		}
		return q + columns + " FROM " + t.quoted() + where
	}
	if len(t.Key) == 0 {
		return c.copyWhole(ctx, query(false, ""))
	}
	keys := make([]string, len(t.Key))
	for i, k := range t.Key {
		keys[i] = quoteIdent(t.Columns[k].Name)
	}
	order := " ORDER BY " + strings.Join(keys, ", ")
	after, argOrder := keysetAfter(keys)
	first, err := c.conn.PrepareContext(ctx, query(true, "")+order)
	if err != nil {
		return err
	}
	defer first.Close()
	next, err := c.conn.PrepareContext(ctx, query(true, after)+order)
	if err != nil {
		return err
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
			return err
		}
		batch, last, size, more, err := c.readRows(rows, repl, c.cfg.SnapshotChunkRows)
		rows.Close()
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		from = last
		if err := c.apply(ctx, batch, size, encodeKey(t, last)); err != nil {
			return err
		}
		if !more {
			return nil
		}
	}
}

// copyView copies a View in one query, requiring it to keep the definition
// its plan was compiled from: the definition is read before and after the
// rows, and DDL that changes a View is fenced by streaming, which stops at
// it. A View has no chunk key; a resumed snapshot copies it from its
// beginning again.
func (c *copier) copyView(ctx context.Context, columns, definition string) error {
	if err := CheckViewDefinition(ctx, c.conn, c.table.Schema, c.table.Name, definition); err != nil {
		return err
	}
	if err := c.copyWhole(ctx, "SELECT "+columns+" FROM "+c.table.quoted()); err != nil {
		return err
	}
	return CheckViewDefinition(ctx, c.conn, c.table.Schema, c.table.Name, definition)
}

// copyWhole copies a table without a chunk key in one query; a resumed
// snapshot copies it from its beginning again.
func (c *copier) copyWhole(ctx context.Context, query string) error {
	repl := c.table.capturedIndexes()
	if c.cfg.RowKeyTables[c.table.source()] {
		end, err := beginGated(ctx, c.cfg, c.conn, c.table)
		defer end()
		if err != nil {
			return err
		}
	}
	rows, err := c.conn.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	for {
		batch, _, size, more, err := c.readRows(rows, repl, c.cfg.SnapshotChunkRows)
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
func (c *copier) readRows(rows *sql.Rows, repl []int, limit int) (batch []externalsource.RowChange, last []string, size int, more bool, err error) {
	t := c.table
	at := make(map[int]int, len(repl))
	for i, r := range repl {
		at[r] = i
	}
	vals := make([]any, len(repl))
	ptrs := make([]any, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for len(batch) < limit && size < maxChunkBytes {
		if !rows.Next() {
			if err := rows.Err(); err != nil {
				return nil, nil, 0, false, err
			}
			return batch, last, size, false, nil
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, nil, 0, false, err
		}
		cols := make([]externalsource.Column, len(vals))
		for i, v := range vals {
			col := &t.Columns[repl[i]]
			cols[i].Name, cols[i].Key = col.Name, col.PrimaryKey
			if v == nil {
				cols[i].Null = true
				continue
			}
			text, err := t.value(col, v, c.cfg.Location)
			if err != nil {
				return nil, nil, 0, false, errors.WrapError(errors.ErrExternalSourceConvertValue, err, fmt.Sprintf("%s.%s", t, col.Name))
			}
			cols[i].Value = text
			size += len(text)
		}
		batch = append(batch, externalsource.RowChange{SourceTable: t.source(), Op: externalsource.OpInsert, After: cols})
		if len(t.Key) > 0 {
			last = make([]string, len(t.Key))
			for i, k := range t.Key {
				col := &t.Columns[k]
				if last[i], err = rawText(col, vals[at[k]], c.cfg.Location); err != nil {
					return nil, nil, 0, false, errors.WrapError(errors.ErrExternalSourceConvertValue, err, fmt.Sprintf("%s.%s", t, col.Name))
				}
			}
		}
	}
	return batch, last, size, true, nil
}

// apply applies one chunk as a transaction whose position resumes after the
// row with the encoded chunk key, or at the fixed position.
func (c *copier) apply(ctx context.Context, batch []externalsource.RowChange, size int, key string) error {
	c.seq++
	var position externalsource.Position
	if c.fixed != nil {
		position = *c.fixed
	} else {
		p := c.pos
		p.snapshot = &snapshotProgress{tables: c.pos.snapshot.tables, table: c.index, key: key}
		position = p.encode()
	}
	if err := c.flow.apply(ctx, &externalsource.Txn{CommitSeq: c.seq, Position: position, Rows: batch, Snapshot: true}, size); err != nil {
		return err
	}
	c.tableRead += int64(len(batch))
	c.read += int64(len(batch))
	if c.fixed == nil && c.cfg.Progress > 0 && time.Since(c.lastLogged) >= c.cfg.Progress {
		window := time.Since(c.lastLogged)
		log.Info("mssql snapshot progress", zap.Stringer("table", c.table), zap.Int64("tableRowsRead", c.tableRead),
			zap.Int64("tableRowsEstimated", c.table.Rows), zap.Int64("rowsRead", c.read), zap.Int64("rowsEstimated", c.total),
			zap.Int64("rowsPerSecond", int64(float64(c.read)/time.Since(c.start).Seconds())),
			zap.Int64("windowRowsPerSecond", int64(float64(c.read-c.loggedRows)/window.Seconds())))
		c.lastLogged, c.loggedRows = time.Now(), c.read
	}
	return c.cfg.SnapshotPacer.AfterBatch(ctx)
}

// replicatedIndexes are the indexes in t.Columns of the replicated columns.
func replicatedIndexes(t *Table) []int {
	repl := make([]int, 0, len(t.Columns))
	for i := range t.Columns {
		if !t.Columns[i].Computed {
			repl = append(repl, i)
		}
	}
	return repl
}

// keysetAfter returns the condition that selects the rows after a key, of
// key columns keys, and the index of the key value of each @pN parameter.
// The expanded form k1 >= @p AND (k1 > @p OR k1 = @p AND k2 > @p) is a range
// of the index.
func keysetAfter(keys []string) (string, []int) {
	var order []int
	param := func(i int) string {
		order = append(order, i)
		return "@p" + strconv.Itoa(len(order))
	}
	if len(keys) == 1 {
		return fmt.Sprintf(" WHERE %s > %s", keys[0], param(0)), order
	}
	terms := make([]string, len(keys))
	lead := fmt.Sprintf(" WHERE %s >= %s AND (", keys[0], param(0))
	for i := range keys {
		conds := make([]string, 0, i+1)
		for j := 0; j < i; j++ {
			conds = append(conds, keys[j]+" = "+param(j))
		}
		conds = append(conds, keys[i]+" > "+param(i))
		terms[i] = strings.Join(conds, " AND ")
		if i > 0 {
			terms[i] = "(" + terms[i] + ")"
		}
	}
	return lead + strings.Join(terms, " OR ") + ")", order
}

// keyArgs binds chunk key values with the types of their columns, so that
// they compare exactly.
func keyArgs(t *Table, values []string) ([]any, error) {
	args := make([]any, len(values))
	for i, v := range values {
		col := &t.Columns[t.Key[i]]
		arg, err := keyArg(col, v)
		if err != nil {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("invalid snapshot key value %q of %s.%s", v, t, col.Name))
		}
		args[i] = arg
	}
	return args, nil
}

func keyArg(col *Column, v string) (any, error) {
	switch col.DataType {
	case "tinyint", "smallint", "int", "bigint":
		return strconv.ParseInt(v, 10, 64)
	case "bit":
		return v == "1", nil
	case "binary", "varbinary":
		return []byte(v), nil
	case "datetime", "datetime2", "smalldatetime":
		return time.Parse("2006-01-02 15:04:05.9999999", v)
	case "uniqueidentifier":
		return guidBytes(v)
	case "char", "varchar":
		return VarCharArg(v), nil
	default:
		// date, time, decimal, numeric, money and text values compare as
		// the column converts the text, which ISO date and time formats do
		// unambiguously.
		return v, nil
	}
}

// VarCharArg binds a value compared with a char or varchar column. ASCII
// binds as varchar, which compares on the column's index; an nvarchar one
// would convert a column of a SQL collation. Other text binds as nvarchar:
// the server reads the bytes of a varchar parameter in the code page of the
// database's default collation, so the UTF-8 bytes of "患者" match nothing
// in a Chinese_PRC (GBK) column, and a column whose collation differs from
// the database's could not take them in any code page. A Windows collation,
// as Chinese_PRC_CI_AS, orders varchar and nvarchar alike and seeks its
// index for nvarchar values too.
func VarCharArg(v string) any {
	for i := 0; i < len(v); i++ {
		if v[i] >= utf8.RuneSelf {
			return v
		}
	}
	return mssql.VarChar(v)
}

// guidBytes converts the text of a uniqueidentifier back to the bytes the
// driver binds, uuidText in reverse.
func guidBytes(s string) (any, error) {
	clean := strings.ReplaceAll(strings.ToLower(s), "-", "")
	if len(clean) != 32 {
		return nil, fmt.Errorf("invalid uniqueidentifier %q", s)
	}
	var u [16]byte
	for i := 0; i < 16; i++ {
		n, err := strconv.ParseUint(clean[2*i:2*i+2], 16, 8)
		if err != nil {
			return nil, fmt.Errorf("invalid uniqueidentifier %q", s)
		}
		u[i] = byte(n)
	}
	var b [16]byte
	b[0], b[1], b[2], b[3] = u[3], u[2], u[1], u[0]
	b[4], b[5] = u[5], u[4]
	b[6], b[7] = u[7], u[6]
	copy(b[8:], u[8:])
	return b[:], nil
}
