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

package watermark

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
)

// MySQL reads MySQL tables as the binlog source copies them: through the
// sessions of mysqlbinlog.Open, in UTC, with TIMESTAMP values written in
// Location.
type MySQL struct {
	DB       *sql.DB
	Location *time.Location
}

var _ Dialect = (*MySQL)(nil)

func (m *MySQL) Describe(ctx context.Context, source string, key []string) (*Table, error) {
	mt, _, err := mysqlbinlog.DescribeObject(ctx, m.DB, source)
	if err != nil {
		return nil, err
	}
	if mt == nil {
		return nil, errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(
			fmt.Sprintf("%s does not exist or the capture user cannot see it", source))
	}
	t := &Table{Source: mt.Schema + "." + mt.Name, impl: mt, View: mt.View}
	for _, c := range mt.Columns {
		mark := MarkOther
		switch c.DataType {
		case "date", "datetime", "timestamp":
			mark = MarkTime
		case "tinyint", "smallint", "mediumint", "int", "bigint", "decimal":
			mark = MarkNumber
		}
		t.Columns = append(t.Columns, Column{Name: c.Name, Type: c.ColumnType, Mark: mark})
	}
	t.Key = key
	if len(t.Key) == 0 {
		for _, i := range mt.Key {
			t.Key = append(t.Key, mt.Columns[i].Name)
		}
	}
	return t, nil
}

func (m *MySQL) table(t *Table) *mysqlbinlog.Table { return t.impl.(*mysqlbinlog.Table) }

func (m *MySQL) from(t *Table) string {
	mt := m.table(t)
	return m.Quote(mt.Schema) + "." + m.Quote(mt.Name)
}

func (m *MySQL) Quote(name string) string { return "`" + strings.ReplaceAll(name, "`", "``") + "`" }

func (m *MySQL) Count(ctx context.Context, t *Table, limit int64) (int64, error) {
	var n int64
	err := m.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM (SELECT 1 FROM "+m.from(t)+" LIMIT "+
		strconv.FormatInt(limit+1, 10)+") x").Scan(&n)
	return n, err
}

// markExpr is the watermark text of inner, the watermark column or its MAX.
func (m *MySQL) markExpr(s Strategy, inner string) string {
	if s.Type == MarkTime {
		return "DATE_FORMAT(" + inner + ", '%Y-%m-%d %H:%i:%s.%f')"
	}
	return "CAST(" + inner + " AS CHAR)"
}

func (m *MySQL) Max(ctx context.Context, t *Table, s Strategy) (string, error) {
	var v sql.NullString
	err := m.DB.QueryRowContext(ctx, "SELECT "+m.markExpr(s, "MAX("+m.Quote(s.Column)+")")+" FROM "+m.from(t)).Scan(&v)
	return v.String, err
}

func (m *MySQL) MarkParam(_ *Table, s Strategy, _ int) string {
	if s.Type == MarkTime {
		return "CAST(? AS DATETIME(6))"
	}
	return "CAST(? AS DECIMAL(65,30))"
}

func (m *MySQL) MarkDigits(*Table, Strategy) int { return 6 }

func (m *MySQL) MaxAll(ctx context.Context, tables []*Table, strategies []Strategy) ([]string, error) {
	return unionMax(len(tables), func(i int) string {
		return "SELECT " + strconv.Itoa(i) + ", " + m.markExpr(strategies[i], "MAX("+m.Quote(strategies[i].Column)+")") +
			" FROM " + m.from(tables[i])
	}, func(query string) (map[int]string, error) { return queryIndexed(ctx, m.DB, query) })
}

// OpenClock: the sessions keep the time zone the watermarks compare in.
func (m *MySQL) OpenClock(*Table, Strategy) string { return "session" }

// KeyParam takes a binary key value in hex; MySQL compares text with any
// other type as a value of the column.
func (m *MySQL) KeyParam(t *Table, column string, _ int) string {
	for i := range m.table(t).Columns {
		if c := &m.table(t).Columns[i]; c.Name == column {
			switch c.DataType {
			case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
				return "UNHEX(?)"
			}
		}
	}
	return "?"
}

func (m *MySQL) CountWhere(ctx context.Context, t *Table, where string, args []string) (int64, error) {
	params := make([]any, len(args))
	for i, a := range args {
		params[i] = a
	}
	var n int64
	err := m.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+m.from(t)+" WHERE "+where, params...).Scan(&n)
	return n, err
}

// OpenSince reads the oldest InnoDB transaction of another session, which
// INFORMATION_SCHEMA shows in the system time zone, in the time zone of the
// session, which the watermarks are compared in. It needs PROCESS.
func (m *MySQL) OpenSince(ctx context.Context, _ *Table, _ Strategy) (string, error) {
	var v sql.NullString
	err := m.DB.QueryRowContext(ctx, `SELECT DATE_FORMAT(CONVERT_TZ(MIN(trx_started), 'SYSTEM', @@session.time_zone),
 '%Y-%m-%d %H:%i:%s') FROM information_schema.INNODB_TRX WHERE trx_mysql_thread_id <> CONNECTION_ID()`).Scan(&v)
	return v.String, err
}

// Index finds an index of the watermark column; MySQL plans every window by
// its values, and takes no hint.
func (m *MySQL) Index(ctx context.Context, t *Table, column string) (string, error) {
	mt := m.table(t)
	var name sql.NullString
	if t.View {
		// VIEW_TABLE_USAGE is of MySQL 8.0.13 and later.
		err := m.DB.QueryRowContext(ctx, `SELECT MIN(CONCAT(s.TABLE_SCHEMA, '.', s.TABLE_NAME, '.', s.INDEX_NAME))
  FROM information_schema.VIEW_TABLE_USAGE u JOIN information_schema.STATISTICS s
    ON s.TABLE_SCHEMA = u.TABLE_SCHEMA AND s.TABLE_NAME = u.TABLE_NAME
 WHERE u.VIEW_SCHEMA = ? AND u.VIEW_NAME = ? AND s.COLUMN_NAME = ? AND s.SEQ_IN_INDEX = 1`, mt.Schema, mt.Name, column).Scan(&name)
		return name.String, err
	}
	err := m.DB.QueryRowContext(ctx, `SELECT MIN(INDEX_NAME) FROM information_schema.STATISTICS
 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ? AND SEQ_IN_INDEX = 1`, mt.Schema, mt.Name, column).Scan(&name)
	return name.String, err
}

func (m *MySQL) Read(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args []string,
	fn func([]externalsource.Column, string) error,
) error {
	return m.read(ctx, t, columns, mark, where, args, nil, fn)
}

func (m *MySQL) ReadOrdered(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args, order []string,
	fn func([]externalsource.Column, string) error,
) error {
	return m.read(ctx, t, columns, mark, where, args, order, fn)
}

func (m *MySQL) read(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args, order []string,
	fn func([]externalsource.Column, string) error,
) error {
	mt := m.table(t)
	var (
		cols  []*mysqlbinlog.Column
		names []string
	)
	for i := range mt.Columns {
		if c := &mt.Columns[i]; wanted(columns, c.Name) {
			cols = append(cols, c)
			names = append(names, m.Quote(c.Name))
		}
	}
	if mark != nil {
		names = append(names, m.markExpr(*mark, m.Quote(mark.Column)))
	}
	query := "SELECT " + strings.Join(names, ", ") + " FROM " + m.from(t)
	if where != "" {
		query += " WHERE " + where
	}
	if len(order) > 0 {
		quoted := make([]string, len(order))
		for i, column := range order {
			quoted[i] = m.Quote(column)
		}
		query += " ORDER BY " + strings.Join(quoted, ", ")
	}
	params := make([]any, len(args))
	for i, a := range args {
		params[i] = a
	}
	rows, err := m.DB.QueryContext(ctx, query, params...)
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	vals := make([]any, len(names))
	ptrs := make([]any, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		out := make([]externalsource.Column, len(cols))
		for i, v := range vals[:len(cols)] {
			c := cols[i]
			out[i].Name = c.Name
			if v == nil {
				out[i].Null = true
				continue
			}
			text, err := mysqlbinlog.SnapshotValue(c, v, m.Location)
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceConvertValue, err, fmt.Sprintf("%s.%s", t.Source, c.Name))
			}
			out[i].Value, out[i].Bits = text, strings.EqualFold(c.DataType, "bit")
		}
		if err := fn(out, markText(vals[len(cols):])); err != nil {
			return err
		}
	}
	return errors.WrapError(errors.ErrMySQLQueryError, rows.Err())
}

func (m *MySQL) Classify(err error) error { return mysqlbinlog.ClassifyError(err) }

func (m *MySQL) Close() error { return m.DB.Close() }

// KeyBounds returns the smallest and the largest key, each from an end of
// the key index.
func (m *MySQL) KeyBounds(ctx context.Context, t *Table) (string, string, error) {
	col := m.Quote(t.Key[0])
	from := " FROM " + m.from(t) + ")"
	var lo, hi sql.NullString
	err := m.DB.QueryRowContext(ctx, "SELECT CAST((SELECT MIN("+col+")"+from+" AS CHAR), CAST((SELECT MAX("+col+")"+from+
		" AS CHAR)").Scan(&lo, &hi)
	return lo.String, hi.String, err
}

// KeySums sums the keys by range in one scan of the key index; an integer
// key, not below the base, is divided as an integer, others as decimals. A
// SUM of integers is a DECIMAL, which does not overflow.
func (m *MySQL) KeySums(ctx context.Context, t *Table, base, width string, lo, hi *big.Int) ([]tablediff.KeySum, error) {
	col := m.Quote(t.Key[0])
	bucket := "FLOOR((" + col + " - " + base + ") / " + width + ")"
	if b, err := strconv.ParseInt(base, 10, 64); err == nil && b >= 0 {
		for _, c := range m.table(t).Columns {
			switch c.DataType {
			case "tinyint", "smallint", "mediumint", "int", "bigint":
				if c.Name == t.Key[0] {
					bucket = "(" + col + " - " + base + ") DIV " + width
				}
			}
		}
	}
	rows, err := m.DB.QueryContext(ctx, fmt.Sprintf("SELECT %s, COUNT(*), CAST(SUM(%s) AS CHAR), "+
		"CAST(SUM(MOD(%s, %d) * MOD(%s, %d)) AS CHAR) FROM %s%s GROUP BY 1",
		bucket, col, col, tablediff.KeyMixPrime1, col, tablediff.KeyMixPrime2, m.from(t), tablediff.KeyRangeWhere(col, lo, hi)))
	if err != nil {
		return nil, err
	}
	return tablediff.ScanKeySums(rows)
}

// DuplicateKeys counts the key values more than one row holds.
func (m *MySQL) DuplicateKeys(ctx context.Context, t *Table) (int64, error) {
	keys := make([]string, len(t.Key))
	for i, k := range t.Key {
		keys[i] = m.Quote(k)
	}
	q := "SELECT COUNT(*) FROM (SELECT 1 FROM " + m.from(t) + " GROUP BY " + strings.Join(keys, ", ") + " HAVING COUNT(*) > 1) d"
	var n int64
	err := m.DB.QueryRowContext(ctx, q).Scan(&n)
	return n, err
}
