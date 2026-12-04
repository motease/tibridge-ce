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

// TiBridge CE contributions by TenSafe.

// Package mysqldiff compares the MySQL tables of a mysql-applier mapping
// with their TiDB target tables, with the comparison of tablediff.
package mysqldiff

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"strings"
	"time"

	dmysql "github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/types"
)

type source struct {
	db             *sql.DB
	baseTablesOnly bool
	// loc is the time zone the applier writes TIMESTAMP values in.
	loc *time.Location
}

func (s *source) Name() string { return "MySQL" }

// BinaryEncoding: the applier and the comparison read the bytes of binary
// values.
func (s *source) BinaryEncoding() externalsource.BinaryEncoding { return externalsource.BinaryRaw }

func (s *source) CheckKey(c tablediff.Column) error {
	switch c.Info.(*mysqlbinlog.Column).DataType {
	case "tinyint", "smallint", "mediumint", "int", "bigint", "decimal", "float", "double", "year",
		"char", "varchar", "binary", "varbinary", "date", "datetime", "timestamp", "time":
		return nil
	}
	return fmt.Errorf("MySQL does not sort %s as TiDB sorts its target column", c.Type)
}

func (s *source) Open(ctx context.Context) (tablediff.Session, error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	var version string
	if err := conn.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		_ = conn.Close()
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return &session{src: s, conn: conn, windows: !strings.HasPrefix(version, "5.")}, nil
}

// Permanent reports the errors of missing objects and privileges, invalid SQL
// and failed authentication.
func (s *source) Permanent(err error) bool {
	var me *dmysql.MySQLError
	if !errors.As(err, &me) {
		return false
	}
	switch me.Number {
	case 1044, 1045, 1049, 1054, 1064, 1142, 1143, 1146, 1227, 1370, 3118:
		return true
	}
	return false
}

type session struct {
	src  *source
	conn *sql.Conn
	// windows is set when the server has window functions: MySQL 5.7 has
	// none.
	windows bool
}

func (s *session) Close() { _ = s.conn.Close() }

func (s *session) Describe(ctx context.Context, source string) (*tablediff.Table, error) {
	db := s.src.db
	// a table of mysql-applier, or a View of mysql-view-applier
	t, _, err := mysqlbinlog.DescribeObject(ctx, db, source)
	if err != nil || t == nil {
		return nil, err
	}
	if s.src.baseTablesOnly && t.View {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("%s is a view; comparison requires a base table", source))
	}
	// The appliers write every column, generated and invisible ones too,
	// and stop on a number that TiDB would round.
	d := &tablediff.Table{Source: source, Info: t, ExactNumbers: true}
	for i := range t.Columns {
		c := &t.Columns[i]
		d.Columns = append(d.Columns, tablediff.Column{
			Name: c.Name, Type: c.ColumnType, Info: c,
			Bits: strings.EqualFold(c.DataType, "bit"),
		})
	}
	return d, nil
}

// sortsByBytes reports whether MySQL sorts a column as TiDB sorts the bytes
// of its utf8mb4 target: numbers and times, binary strings, and UTF-8 text of
// a binary collation.
func sortsByBytes(c *mysqlbinlog.Column) bool {
	if c.Charset == "" || c.Charset == "binary" {
		return true
	}
	switch c.Charset {
	case "utf8mb4", "utf8mb3", "utf8", "ascii":
		return strings.HasSuffix(c.Collation, "_bin")
	}
	return false
}

// orderExpr is the expression a key column sorts by: text that does not sort
// by its bytes sorts by the bytes of its UTF-8 form, which its index does not
// serve.
func orderExpr(c *mysqlbinlog.Column) string {
	if sortsByBytes(c) {
		return quoteIdent(c.Name)
	}
	return "CAST(CONVERT(" + quoteIdent(c.Name) + " USING utf8mb4) AS BINARY)"
}

// Split splits a table whose leading key column sorts by bytes, which its
// index then serves; a table whose leading key sorts otherwise is read in
// one piece, sorted by the bytes of the key.
func (s *session) Split(ctx context.Context, t *tablediff.Table, rows int) ([]sql.NullString, error) {
	lead := t.Columns[t.Key[0]].Info.(*mysqlbinlog.Column)
	// A range of a View key computes the View again: it is read in one
	// piece.
	if !sortsByBytes(lead) || t.Info.(*mysqlbinlog.Table).View {
		return nil, nil
	}
	if !s.windows {
		return s.splitByKeyset(ctx, t, lead, rows)
	}
	col := quoteIdent(lead.Name)
	stmt := fmt.Sprintf("SELECT %s FROM (SELECT %s, ROW_NUMBER() OVER (ORDER BY %s) AS rn FROM %s) s WHERE rn %% ? = 0 ORDER BY rn",
		col, col, col, quotedTable(t))
	var bounds []sql.NullString
	err := s.query(ctx, stmt, []any{rows}, []*mysqlbinlog.Column{lead}, func(vals []sql.NullString) error {
		bounds = append(bounds, vals[0])
		return nil
	})
	return bounds, err
}

// splitByKeyset finds every rows-th key on a server without window
// functions by skipping rows-1 keys after the last one it found, which the
// index of the key serves. A key is bound again as the binary protocol read
// it, in the same UTC session, and returned in the formats of the snapshot.
func (s *session) splitByKeyset(ctx context.Context, t *tablediff.Table, lead *mysqlbinlog.Column, rows int) ([]sql.NullString, error) {
	wrap := func(err error) error { return errors.WrapError(errors.ErrMySQLQueryError, err) }
	col, table := quoteIdent(lead.Name), quotedTable(t)
	first, err := s.conn.PrepareContext(ctx, fmt.Sprintf("SELECT %s FROM %s ORDER BY %s LIMIT 1 OFFSET ?", col, table, col))
	if err != nil {
		return nil, wrap(err)
	}
	defer first.Close()
	next, err := s.conn.PrepareContext(ctx, fmt.Sprintf("SELECT %s FROM %s WHERE %s > ? ORDER BY %s LIMIT 1 OFFSET ?",
		col, table, col, col))
	if err != nil {
		return nil, wrap(err)
	}
	defer next.Close()
	var (
		bounds []sql.NullString
		last   any
	)
	for {
		var row *sql.Row
		if last == nil {
			row = first.QueryRowContext(ctx, rows-1)
		} else {
			row = next.QueryRowContext(ctx, last, rows-1)
		}
		var v any
		if err := row.Scan(&v); err == sql.ErrNoRows {
			return bounds, nil
		} else if err != nil {
			return nil, wrap(err)
		}
		text, err := mysqlbinlog.SnapshotValue(lead, v, s.src.loc)
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceConvertValue, err, lead.Name)
		}
		bounds = append(bounds, sql.NullString{String: text, Valid: true})
		last = v
	}
}

func (s *session) Read(ctx context.Context, t *tablediff.Table, q tablediff.Query, fn func([]sql.NullString) error) error {
	stmt, args, err := s.selectSQL(t, q)
	if err != nil {
		return err
	}
	cols := make([]*mysqlbinlog.Column, len(t.Columns))
	for i, c := range t.Columns {
		cols[i] = c.Info.(*mysqlbinlog.Column)
	}
	return s.query(ctx, stmt, args, cols, fn)
}

// query runs a prepared statement, which reads with the binary protocol as
// the applier's snapshot does, and passes the text of every row to fn.
func (s *session) query(ctx context.Context, stmt string, args []any, cols []*mysqlbinlog.Column,
	fn func([]sql.NullString) error,
) error {
	wrap := func(err error) error { return errors.WrapError(errors.ErrMySQLQueryError, err) }
	ps, err := s.conn.PrepareContext(ctx, stmt)
	if err != nil {
		return wrap(err)
	}
	defer ps.Close()
	rows, err := ps.QueryContext(ctx, args...)
	if err != nil {
		return wrap(err)
	}
	defer rows.Close()
	raw := make([]any, len(cols))
	ptrs := make([]any, len(raw))
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	vals := make([]sql.NullString, len(cols))
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return wrap(err)
		}
		for i, v := range raw {
			vals[i] = sql.NullString{}
			if v == nil {
				continue
			}
			text, err := mysqlbinlog.SnapshotValue(cols[i], v, s.src.loc)
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceConvertValue, err, cols[i].Name)
			}
			vals[i] = sql.NullString{String: text, Valid: true}
		}
		if err := fn(vals); err != nil {
			return err
		}
	}
	return wrap(rows.Err())
}

// selectSQL returns the statement that reads the rows of q in key order.
func (s *session) selectSQL(t *tablediff.Table, q tablediff.Query) (string, []any, error) {
	var (
		conds []string
		args  []any
	)
	add := func(c *mysqlbinlog.Column, d types.Datum) (string, error) {
		v, err := s.bind(c, d)
		if err != nil {
			return "", err
		}
		args = append(args, v)
		return operand(c), nil
	}
	if q.Keys != nil {
		cols := make([]string, len(t.Key))
		for i, k := range t.Key {
			cols[i] = quoteIdent(t.Columns[k].Name)
		}
		tuples := make([]string, len(q.Keys))
		for i, key := range q.Keys {
			parts := make([]string, len(t.Key))
			for j, k := range t.Key {
				op, err := add(t.Columns[k].Info.(*mysqlbinlog.Column), key[j])
				if err != nil {
					return "", nil, err
				}
				parts[j] = op
			}
			tuples[i] = tuple(parts)
		}
		conds = append(conds, tuple(cols)+" IN ("+strings.Join(tuples, ", ")+")")
	} else if len(t.Key) > 0 {
		// a table without a key of its rows is read whole
		lead := t.Columns[t.Key[0]].Info.(*mysqlbinlog.Column)
		for _, b := range []struct {
			op string
			d  *types.Datum
		}{{" >= ", q.Lo}, {" < ", q.Hi}} {
			if b.d == nil {
				continue
			}
			op, err := add(lead, *b.d)
			if err != nil {
				return "", nil, err
			}
			conds = append(conds, quoteIdent(lead.Name)+b.op+op)
		}
		if q.Range != nil {
			c := q.Range.Col.Info.(*mysqlbinlog.Column)
			for _, b := range q.Range.Bounds() {
				if b.D == nil {
					continue
				}
				op, err := add(c, *b.D)
				if err != nil {
					return "", nil, err
				}
				conds = append(conds, quoteIdent(c.Name)+b.Op+op)
			}
		}
	}
	for _, f := range q.Filters {
		cond, err := f.SQL(quoteIdent(f.Col.Name), func(d types.Datum) (string, error) { return add(f.Col.Info.(*mysqlbinlog.Column), d) })
		if err != nil {
			return "", nil, err
		}
		conds = append(conds, cond)
	}
	names := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		names[i] = quoteIdent(c.Name)
	}
	keys := make([]string, len(t.Key))
	for i, k := range t.Key {
		keys[i] = orderExpr(t.Columns[k].Info.(*mysqlbinlog.Column))
	}
	stmt := "SELECT " + strings.Join(names, ", ") + " FROM " + quotedTable(t)
	if len(conds) > 0 {
		stmt += " WHERE " + strings.Join(conds, " AND ")
	}
	if len(keys) == 0 {
		// a table without a key of its rows is read whole
		return stmt, args, nil
	}
	return stmt + " ORDER BY " + strings.Join(keys, ", "), args, nil
}

// operand is the expression of a bound key value: a decimal compares as a
// DECIMAL, not as a double.
func operand(c *mysqlbinlog.Column) string {
	if c.DataType == "decimal" {
		return fmt.Sprintf("CAST(? AS DECIMAL(%d,%d))", c.Precision, c.Scale)
	}
	return "?"
}

// bind returns a key value of a target column as an argument that the
// session, in time zone UTC, compares with the source column exactly.
func (s *session) bind(c *mysqlbinlog.Column, d types.Datum) (any, error) {
	switch d.Kind() {
	case types.KindInt64:
		return d.GetInt64(), nil
	case types.KindUint64:
		return d.GetUint64(), nil
	case types.KindFloat32:
		return float64(d.GetFloat32()), nil
	case types.KindFloat64:
		return d.GetFloat64(), nil
	case types.KindString, types.KindBytes:
		if c.Charset == "" || c.Charset == "binary" {
			return d.GetBytes(), nil
		}
		return d.GetString(), nil
	case types.KindMysqlTime:
		if c.DataType == "timestamp" && s.src.loc != time.UTC && !d.GetMysqlTime().IsZero() {
			t, err := d.GetMysqlTime().GoTime(s.src.loc)
			if err != nil {
				return nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "format a key value of "+c.Name)
			}
			return t.UTC().Format("2006-01-02 15:04:05.999999"), nil
		}
	}
	text, err := d.ToString()
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "format a key value of "+c.Name)
	}
	return text, nil
}

// SummableKey reports whether the key of t is one integer or decimal
// column, which MySQL sums exactly.
func (s *session) SummableKey(t *tablediff.Table) bool {
	if len(t.Key) == 0 || t.Info.(*mysqlbinlog.Table).View {
		return false
	}
	switch t.Columns[t.Key[0]].Info.(*mysqlbinlog.Column).DataType {
	case "tinyint", "smallint", "mediumint", "int", "bigint", "decimal":
		return true
	}
	return false
}

// KeyBounds returns the smallest and the largest key, from the key index.
func (s *session) KeyBounds(ctx context.Context, t *tablediff.Table) (string, string, error) {
	col := quoteIdent(t.Columns[t.Key[0]].Name)
	var lo, hi sql.NullString
	err := s.conn.QueryRowContext(ctx, "SELECT CAST(MIN("+col+") AS CHAR), CAST(MAX("+col+") AS CHAR) FROM "+quotedTable(t)).
		Scan(&lo, &hi)
	return lo.String, hi.String, errors.WrapError(errors.ErrMySQLQueryError, err)
}

// KeySums sums the keys by range in one scan of the key index.
func (s *session) KeySums(ctx context.Context, t *tablediff.Table, base, width string, lo, hi *big.Int) ([]tablediff.KeySum, error) {
	col := quoteIdent(t.Columns[t.Key[0]].Name)
	rows, err := s.conn.QueryContext(ctx, tablediff.TiDBKeySumsSQL(col, quotedTable(t), base, width, tablediff.KeyRangeWhere(col, lo, hi)))
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	sums, err := tablediff.ScanKeySums(rows)
	return sums, errors.WrapError(errors.ErrMySQLQueryError, err)
}

// BeginGated reads t in a consistent snapshot as of a binlog position
// (mysqlbinlog.SnapshotGate).
func (s *session) BeginGated(ctx context.Context, t *tablediff.Table) (tablediff.Gate, func(), error) {
	gate, end, err := mysqlbinlog.SnapshotGate(ctx, s.src.db, s.conn, quotedTable(t), gateLockWait)
	return tablediff.Gate{Table: t.Info.(*mysqlbinlog.Table).String(), Value: gate}, end, err
}

// gateLockWait bounds the wait for the read lock of a gate.
const gateLockWait = 10 * time.Second

func quotedTable(t *tablediff.Table) string {
	tbl := t.Info.(*mysqlbinlog.Table)
	return quoteIdent(tbl.Schema) + "." + quoteIdent(tbl.Name)
}

func quoteIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func tuple(parts []string) string {
	if len(parts) == 1 {
		return parts[0]
	}
	return "(" + strings.Join(parts, ", ") + ")"
}
