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

// Package mssqldiff compares the SQL Server tables of an mssql-applier
// mapping with their TiDB target tables, with the comparison of tablediff.
package mssqldiff

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mssqlcdc"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/types"
)

type source struct {
	db             *sql.DB
	baseTablesOnly bool
	// loc is the time zone the applier writes datetimeoffset values in.
	loc *time.Location
}

func (s *source) Name() string { return "SQL Server" }

// BinaryEncoding: the applier and the comparison read the bytes of binary
// values.
func (s *source) BinaryEncoding() externalsource.BinaryEncoding { return externalsource.BinaryRaw }

// CheckKey rejects key columns whose SQL Server order cannot be made the
// binary order of the target key. Text columns are ordered by a binary
// collation, and their values are checked while they are read: characters at
// or above U+E000 in Unicode columns, and above ASCII in char and varchar
// columns, order differently in UTF-8.
func (s *source) CheckKey(c tablediff.Column) error {
	switch c.Info.(*mssqlcdc.Column).DataType {
	case "tinyint", "smallint", "int", "bigint", "bit", "decimal", "numeric", "money", "smallmoney",
		"float", "real", "date", "datetime", "datetime2", "smalldatetime", "time", "datetimeoffset",
		"char", "varchar", "nchar", "nvarchar", "binary", "varbinary", "uniqueidentifier":
		if c.Info.(*mssqlcdc.Column).MaxLength < 0 {
			return fmt.Errorf("SQL Server does not sort %s as TiDB sorts its target column", c.Type)
		}
		return nil
	}
	return fmt.Errorf("SQL Server does not sort %s as TiDB sorts its target column", c.Type)
}

func (s *source) Open(ctx context.Context) (tablediff.Session, error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	return &session{src: s, conn: conn}, nil
}

// Permanent reports the errors of missing objects and privileges, invalid
// SQL, failed conversions and failed authentication.
func (s *source) Permanent(err error) bool {
	var se mssql.Error
	if !errors.As(err, &se) {
		return false
	}
	switch se.Number {
	case 102, 105, 156, 207, 208, 229, 230, 241, 245, 257, 262, 297, 4060, 4064, 8114, 18456, 18461:
		return true
	}
	return false
}

type session struct {
	src  *source
	conn *sql.Conn
}

func (s *session) Close() { _ = s.conn.Close() }

func (s *session) Describe(ctx context.Context, source string) (*tablediff.Table, error) {
	var t *mssqlcdc.Table
	var err error
	if s.src.baseTablesOnly {
		t, err = mssqlcdc.DescribeBaseTable(ctx, s.src.db, source)
	} else {
		// The View comparator uses the same adapter.
		t, _, err = mssqlcdc.DescribeObject(ctx, s.src.db, source)
	}
	if err != nil || t == nil {
		return nil, err
	}
	// The applier replicates every column that is not computed, stops on a
	// number that TiDB would round, and cuts the 100ns digit of times, which
	// query passes whole to be counted.
	d := &tablediff.Table{Source: source, Info: t, ExactNumbers: true}
	if !t.View {
		uniques, err := mssqlcdc.UniqueIndexes(ctx, s.src.db, t)
		if err != nil {
			return nil, err
		}
		d.Structure = func(targetColumn func(string) (string, bool), targetUniques [][]string) []string {
			return t.StructureNotes(uniques, targetColumn, targetUniques)
		}
	}
	for i := range t.Columns {
		c := &t.Columns[i]
		if c.Computed {
			continue
		}
		d.Columns = append(d.Columns, tablediff.Column{
			Name: c.Name, Type: displayType(c), Info: c, CutsTime: c.CutsTime(),
			Offset: c.DataType == "datetimeoffset",
		})
	}
	return d, nil
}

// displayType renders the type of a column for messages.
func displayType(c *mssqlcdc.Column) string { return mssqlcdc.TypeText(*c) }

// orderExpr is the expression a key column sorts by: text sorts by a binary
// collation and uniqueidentifier by its text, the order of the target.
// char and varchar convert to nvarchar first: Latin1_General_BIN2 would
// convert the GBK text of a Chinese_PRC column to its own code page, "?".
func orderExpr(c *mssqlcdc.Column) string {
	switch c.DataType {
	case "char", "varchar":
		size := "max"
		if c.MaxLength > 0 && c.MaxLength <= 4000 {
			size = strconv.FormatInt(c.MaxLength, 10)
		}
		return "CAST(" + quoteIdent(c.Name) + " AS nvarchar(" + size + ")) COLLATE Latin1_General_BIN2"
	case "nchar", "nvarchar":
		return quoteIdent(c.Name) + " COLLATE Latin1_General_BIN2"
	case "uniqueidentifier":
		return "CONVERT(char(36), " + quoteIdent(c.Name) + ")"
	}
	return quoteIdent(c.Name)
}

// Split splits a table by its leading key column; a View is read in one
// piece, since a range of its key computes the View again.
func (s *session) Split(ctx context.Context, t *tablediff.Table, rows int) ([]sql.NullString, error) {
	if t.Info.(*mssqlcdc.Table).View {
		return nil, nil
	}
	lead := t.Columns[t.Key[0]].Info.(*mssqlcdc.Column)
	expr := orderExpr(lead)
	stmt := fmt.Sprintf("SELECT %s FROM (SELECT %s AS v, ROW_NUMBER() OVER (ORDER BY %s) AS rn FROM %s) s WHERE rn %% %s = 0 ORDER BY rn",
		"v", quoteIdent(lead.Name), expr, quotedTable(t), "@p1")
	var bounds []sql.NullString
	err := s.query(ctx, stmt, []any{rows}, []*mssqlcdc.Column{lead}, []bool{true}, func(vals []sql.NullString) error {
		bounds = append(bounds, vals[0])
		return nil
	})
	return bounds, err
}

func (s *session) Read(ctx context.Context, t *tablediff.Table, q tablediff.Query, fn func([]sql.NullString) error) error {
	stmt, args, err := s.selectSQL(t, q)
	if err != nil {
		return err
	}
	cols := make([]*mssqlcdc.Column, len(t.Columns))
	keys := make([]bool, len(t.Columns))
	for i, c := range t.Columns {
		cols[i] = c.Info.(*mssqlcdc.Column)
	}
	for _, k := range t.Key {
		keys[k] = true
	}
	return s.query(ctx, stmt, args, cols, keys, fn)
}

// query runs a statement and passes the text of every row to fn, in the
// formats of the applier's snapshot, but times keep their 100ns digit
// (tablediff.Column.CutsTime), and datetimeoffset values their offset
// (tablediff.Column.Offset). Key values whose UTF-8 order differs from
// their SQL Server order fail the comparison.
func (s *session) query(ctx context.Context, stmt string, args []any, cols []*mssqlcdc.Column, keys []bool,
	fn func([]sql.NullString) error,
) error {
	rows, err := s.conn.QueryContext(ctx, stmt, args...)
	if err != nil {
		return err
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
			return err
		}
		for i, v := range raw {
			vals[i] = sql.NullString{}
			if v == nil {
				continue
			}
			text, err := mssqlcdc.Value(cols[i], v, s.src.loc)
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceConvertValue, err, cols[i].Name)
			}
			if at, ok := v.(time.Time); ok {
				switch {
				case cols[i].DataType == "datetimeoffset":
					text = mssqlcdc.OffsetTime(cols[i], at)
				case cols[i].CutsTime():
					text = mssqlcdc.ExactTime(cols[i], at, s.src.loc)
				}
			}
			if keys[i] {
				if err := checkKeyText(cols[i], text); err != nil {
					return err
				}
			}
			vals[i] = sql.NullString{String: text, Valid: true}
		}
		if err := fn(vals); err != nil {
			return err
		}
	}
	return rows.Err()
}

// checkKeyText fails for key text whose SQL Server order differs from the
// binary order of the target: characters at or above U+E000, which UTF-16
// orders below the supplementary planes (orderExpr sorts char and varchar
// keys as nvarchar too).
func checkKeyText(c *mssqlcdc.Column, text string) error {
	limit := rune(0xE000)
	switch c.DataType {
	case "char", "varchar", "nchar", "nvarchar":
	default:
		return nil
	}
	for _, r := range text {
		if r >= limit {
			return errors.ErrExternalSourceDiff.GenWithStackByArgs(fmt.Sprintf(
				"key column %s holds %q with character %q, which SQL Server orders differently than TiDB; "+
					"such keys cannot be compared", c.Name, text, r))
		}
	}
	return nil
}

// selectSQL returns the statement that reads the rows of q in key order.
// T-SQL has no row constructors: keys select by OR of equalities.
func (s *session) selectSQL(t *tablediff.Table, q tablediff.Query) (string, []any, error) {
	var (
		conds []string
		args  []any
	)
	add := func(c *mssqlcdc.Column, d types.Datum) (string, error) {
		v, err := s.bind(c, d)
		if err != nil {
			return "", err
		}
		args = append(args, v)
		return "@p" + strconv.Itoa(len(args)), nil
	}
	if q.Keys != nil {
		rows := make([]string, len(q.Keys))
		for i, key := range q.Keys {
			parts := make([]string, len(t.Key))
			for j, k := range t.Key {
				c := t.Columns[k].Info.(*mssqlcdc.Column)
				p, err := add(c, key[j])
				if err != nil {
					return "", nil, err
				}
				parts[j] = quoteIdent(c.Name) + " = " + p
			}
			rows[i] = "(" + strings.Join(parts, " AND ") + ")"
		}
		conds = append(conds, "("+strings.Join(rows, " OR ")+")")
	} else if len(t.Key) > 0 {
		// a table without a key of its rows is read whole
		lead := t.Columns[t.Key[0]].Info.(*mssqlcdc.Column)
		for _, b := range []struct {
			op string
			d  *types.Datum
		}{{" >= ", q.Lo}, {" < ", q.Hi}} {
			if b.d == nil {
				continue
			}
			p, err := add(lead, *b.d)
			if err != nil {
				return "", nil, err
			}
			conds = append(conds, boundExpr(lead)+b.op+p)
		}
		if q.Range != nil {
			c := q.Range.Col.Info.(*mssqlcdc.Column)
			for _, b := range q.Range.Bounds() {
				if b.D == nil {
					continue
				}
				p, err := add(c, *b.D)
				if err != nil {
					return "", nil, err
				}
				conds = append(conds, quoteIdent(c.Name)+b.Op+p)
			}
		}
	}
	for _, f := range q.Filters {
		cond, err := f.SQL(quoteIdent(f.Col.Name), func(d types.Datum) (string, error) { return add(f.Col.Info.(*mssqlcdc.Column), d) })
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
		keys[i] = orderExpr(t.Columns[k].Info.(*mssqlcdc.Column))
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

// boundExpr is the column expression range bounds compare with: it must
// order as orderExpr.
func boundExpr(c *mssqlcdc.Column) string {
	return orderExpr(c)
}

// bind returns a key value of a target column as an argument that the source
// column compares with exactly. Date and time values bind as ISO 8601 text
// with a T, which converts the argument, not the column, in any session
// language.
func (s *session) bind(c *mssqlcdc.Column, d types.Datum) (any, error) {
	fail := func(err error) (any, error) {
		return nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "format a key value of "+c.Name)
	}
	switch d.Kind() {
	case types.KindInt64:
		return d.GetInt64(), nil
	case types.KindUint64:
		return int64(d.GetUint64()), nil
	case types.KindFloat32:
		return float64(d.GetFloat32()), nil
	case types.KindFloat64:
		return d.GetFloat64(), nil
	case types.KindString, types.KindBytes:
		if c.Binary() {
			return d.GetBytes(), nil
		}
	}
	text, err := d.ToString()
	if err != nil {
		return fail(err)
	}
	switch c.DataType {
	case "char", "varchar":
		return mssqlcdc.VarCharArg(text), nil
	case "datetime", "datetime2", "smalldatetime":
		return strings.Replace(text, " ", "T", 1), nil
	case "datetimeoffset":
		// The target holds the value in the applier's sink time zone; the
		// column compares instants.
		at, err := time.ParseInLocation("2006-01-02 15:04:05.999999", text, s.src.loc)
		if err != nil {
			return fail(err)
		}
		return at.UTC().Format("2006-01-02T15:04:05.9999999") + "+00:00", nil
	}
	return text, nil
}

// SummableKey reports whether the key of t is one integer column, or a
// decimal one without fraction digits, which SQL Server sums exactly.
func (s *session) SummableKey(t *tablediff.Table) bool {
	if len(t.Key) == 0 || t.Info.(*mssqlcdc.Table).View {
		return false
	}
	c := t.Columns[t.Key[0]].Info.(*mssqlcdc.Column)
	switch c.DataType {
	case "tinyint", "smallint", "int", "bigint":
		return true
	case "decimal", "numeric":
		return c.Scale == 0
	}
	return false
}

// KeyBounds returns the smallest and the largest key, from the key index.
func (s *session) KeyBounds(ctx context.Context, t *tablediff.Table) (string, string, error) {
	col := quoteIdent(t.Columns[t.Key[0]].Name)
	var lo, hi sql.NullString
	// apart, each is a seek to an end of the key index
	from := " FROM " + quotedTable(t) + ")"
	err := s.conn.QueryRowContext(ctx, "SELECT CAST((SELECT MIN("+col+")"+from+" AS VARCHAR(60)), "+
		"CAST((SELECT MAX("+col+")"+from+" AS VARCHAR(60))").Scan(&lo, &hi)
	return lo.String, hi.String, errors.WrapError(errors.ErrExternalSourceFeed, err, "SQL Server: key bounds of "+t.Source)
}

// KeySums sums the keys by range in one scan of the key index, in
// DECIMAL(38,0), which no sum of bigint overflows.
func (s *session) KeySums(ctx context.Context, t *tablediff.Table, base, width string, lo, hi *big.Int) ([]tablediff.KeySum, error) {
	col := quoteIdent(t.Columns[t.Key[0]].Name)
	k := "CAST(" + col + " AS DECIMAL(38,0))"
	bucket := "CAST(FLOOR((" + k + " - " + base + ") / " + width + ") AS BIGINT)"
	rows, err := s.conn.QueryContext(ctx, fmt.Sprintf("SELECT %s, COUNT_BIG(*), CAST(SUM(%s) AS VARCHAR(60)), "+
		"CAST(SUM((%s %% %d) * (%s %% %d)) AS VARCHAR(60)) FROM %s%s GROUP BY %s",
		bucket, k, k, tablediff.KeyMixPrime1, k, tablediff.KeyMixPrime2, quotedTable(t), tablediff.KeyRangeWhere(col, lo, hi), bucket))
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "SQL Server: key sums of "+t.Source)
	}
	sums, err := tablediff.ScanKeySums(rows)
	return sums, errors.WrapError(errors.ErrExternalSourceFeed, err, "SQL Server: key sums of "+t.Source)
}

// BeginGated reads t in a SNAPSHOT transaction as of a server time
// (mssqlcdc.SnapshotGate). A database that does not allow snapshot
// isolation cannot read so.
func (s *session) BeginGated(ctx context.Context, t *tablediff.Table) (tablediff.Gate, func(), error) {
	gate, end, err := mssqlcdc.SnapshotGate(ctx, s.src.db, s.conn, quotedTable(t))
	if err == nil && gate == "" {
		err = errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the database does not allow snapshot isolation, which a read of " + t.Source +
				", keyed by row hash, as of a point of its change tables needs: ALTER DATABASE ... SET ALLOW_SNAPSHOT_ISOLATION ON")
	}
	return tablediff.Gate{Table: t.Info.(*mssqlcdc.Table).String(), Value: gate}, end, err
}

func quotedTable(t *tablediff.Table) string {
	tbl := t.Info.(*mssqlcdc.Table)
	return quoteIdent(tbl.Schema) + "." + quoteIdent(tbl.Name)
}

func quoteIdent(name string) string {
	return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
}
