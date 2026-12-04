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
	"github.com/pingcap/ticdc/pkg/externalsource/mssqlcdc"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
)

// MSSQL reads SQL Server tables as the Change Data Capture snapshot copies
// them, through the sessions of mssqlcdc.Open, without Change Data Capture.
// A rowversion column is the best watermark: the server increases it on
// every insert and update, and a window reads no further than
// MIN_ACTIVE_ROWVERSION, below which no transaction is still open.
type MSSQL struct {
	DB *sql.DB
	// Location is the time zone datetimeoffset values are written in.
	Location *time.Location
}

var _ Dialect = (*MSSQL)(nil)

func (m *MSSQL) Describe(ctx context.Context, source string, key []string) (*Table, error) {
	mt, _, err := mssqlcdc.DescribeObject(ctx, m.DB, source)
	if err != nil {
		return nil, err
	}
	if mt == nil {
		return nil, errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(
			fmt.Sprintf("%s does not exist or the capture user cannot see it", source))
	}
	t := &Table{Source: mt.Schema + "." + mt.Name, impl: mt, View: mt.View}
	for _, c := range mt.Columns {
		if c.Computed {
			continue
		}
		mark := MarkOther
		switch c.DataType {
		case "date", "datetime", "datetime2", "smalldatetime", "datetimeoffset":
			mark = MarkTime
		case "tinyint", "smallint", "int", "bigint", "decimal", "numeric":
			mark = MarkNumber
		case "timestamp", "rowversion":
			mark = MarkRowVersion
		}
		t.Columns = append(t.Columns, Column{Name: c.Name, Type: mssqlcdc.TypeText(c), Mark: mark})
	}
	t.Key = key
	if len(t.Key) == 0 {
		for _, i := range mt.Key {
			t.Key = append(t.Key, mt.Columns[i].Name)
		}
	}
	return t, nil
}

func (m *MSSQL) table(t *Table) *mssqlcdc.Table { return t.impl.(*mssqlcdc.Table) }

func (m *MSSQL) from(t *Table) string {
	mt := m.table(t)
	return m.Quote(mt.Schema) + "." + m.Quote(mt.Name)
}

func (m *MSSQL) Quote(name string) string { return "[" + strings.ReplaceAll(name, "]", "]]") + "]" }

func (m *MSSQL) Count(ctx context.Context, t *Table, limit int64) (int64, error) {
	var n int64
	err := m.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM (SELECT TOP ("+strconv.FormatInt(limit+1, 10)+
		") 1 AS x FROM "+m.from(t)+") q").Scan(&n)
	return n, err
}

func (m *MSSQL) dataType(t *Table, s Strategy) string {
	for _, c := range m.table(t).Columns {
		if strings.EqualFold(c.Name, s.Column) {
			return c.DataType
		}
	}
	return ""
}

// markExpr is the watermark text of inner, the watermark column or its MAX.
func (m *MSSQL) markExpr(t *Table, s Strategy, inner string) string {
	switch s.Type {
	case MarkTime:
		if m.dataType(t, s) == "datetimeoffset" {
			inner = "SWITCHOFFSET(" + inner + ", '+00:00')"
		}
		return "CONVERT(varchar(27), CAST(" + inner + " AS datetime2(7)), 121)"
	case MarkRowVersion:
		return "CAST(CAST(" + inner + " AS bigint) AS varchar(20))"
	}
	return "CAST(" + inner + " AS varchar(64))"
}

func (m *MSSQL) Max(ctx context.Context, t *Table, s Strategy) (string, error) {
	col := m.Quote(s.Column)
	var v sql.NullString
	switch s.Type {
	case MarkTime:
		err := m.DB.QueryRowContext(ctx, "SELECT "+m.markExpr(t, s, "MAX("+col+")")+" FROM "+m.from(t)).Scan(&v)
		return v.String, err
	case MarkRowVersion:
		// Rows of transactions still open are below MIN_ACTIVE_ROWVERSION.
		var active int64
		if err := m.DB.QueryRowContext(ctx, "SELECT CAST(MAX("+col+") AS bigint), CAST(MIN_ACTIVE_ROWVERSION() AS bigint) FROM "+
			m.from(t)).Scan(&v, &active); err != nil || !v.Valid {
			return "", err
		}
		high, err := strconv.ParseInt(v.String, 10, 64)
		if err != nil {
			return "", err
		}
		return strconv.FormatInt(min(high, active-1), 10), nil
	}
	err := m.DB.QueryRowContext(ctx, "SELECT "+m.markExpr(t, s, "MAX("+col+")")+" FROM "+m.from(t)).Scan(&v)
	return v.String, err
}

func (m *MSSQL) MarkParam(t *Table, s Strategy, n int) string {
	p := "@p" + strconv.Itoa(n)
	switch s.Type {
	case MarkTime:
		if m.dataType(t, s) == "datetimeoffset" {
			return "TODATETIMEOFFSET(CAST(" + p + " AS datetime2(7)), '+00:00')"
		}
		return "CAST(" + p + " AS datetime2(7))"
	case MarkRowVersion:
		return "CAST(CAST(" + p + " AS bigint) AS binary(8))"
	}
	return "CAST(" + p + " AS decimal(38,10))"
}

func (m *MSSQL) MarkDigits(*Table, Strategy) int { return 7 }

// MaxAll asks for every MAX in one statement; a rowversion is bounded below
// MIN_ACTIVE_ROWVERSION, asked as the branch -1.
func (m *MSSQL) MaxAll(ctx context.Context, tables []*Table, strategies []Strategy) ([]string, error) {
	rowversion := false
	for _, s := range strategies {
		rowversion = rowversion || s.Type == MarkRowVersion
	}
	n := len(tables)
	var active string
	out, err := unionMax(n, func(i int) string {
		return "SELECT " + strconv.Itoa(i) + ", " + m.markExpr(tables[i], strategies[i], "MAX("+m.Quote(strategies[i].Column)+")") +
			" FROM " + m.from(tables[i])
	}, func(query string) (map[int]string, error) {
		if rowversion {
			query += " UNION ALL SELECT -1, CAST(CAST(MIN_ACTIVE_ROWVERSION() AS bigint) AS varchar(20))"
		}
		rows, err := queryIndexed(ctx, m.DB, query)
		if v, ok := rows[-1]; ok {
			active = v
		}
		return rows, err
	})
	if err != nil || !rowversion {
		return out, err
	}
	limit, err := strconv.ParseInt(active, 10, 64)
	if err != nil {
		return nil, err
	}
	for i, s := range strategies {
		if s.Type != MarkRowVersion || out[i] == "" {
			continue
		}
		high, err := strconv.ParseInt(out[i], 10, 64)
		if err != nil {
			return nil, err
		}
		out[i] = strconv.FormatInt(min(high, limit-1), 10)
	}
	return out, nil
}

// OpenClock: the local time of the server, as SYSDATETIME gives it; a
// datetimeoffset column is left to the safety lag.
func (m *MSSQL) OpenClock(t *Table, s Strategy) string {
	if m.dataType(t, s) == "datetimeoffset" {
		return ""
	}
	return "local"
}

var _ ChangeGate = (*MSSQL)(nil)

// Changes tells the changed tables from memory, without reading them: the
// rowversion of the database (@@DBTS), which every write of a rowversion
// column moves, and the last write of each table in the index usage
// statistics; both move when a statement writes, before its commit, so a
// token settles only while no transaction of another session is open in
// the database and its last write is a second old. It needs VIEW SERVER
// STATE. Views are not gated: their own index usage statistics do not
// track writes to their base tables, so an unchanged token would hide
// changes in the View. They must still be asked for their MAX watermark.
func (m *MSSQL) Changes(ctx context.Context, tables []*Table, strategies []Strategy) ([]GateToken, error) {
	ids := make([]string, len(tables))
	for i, t := range tables {
		ids[i] = strconv.FormatInt(m.table(t).ObjectID, 10)
	}
	values := make([]string, len(ids))
	for i, id := range ids {
		values[i] = "(" + id + ")"
	}
	// one statement a round: the scalars repeat on every row
	rows, err := m.DB.QueryContext(ctx, `SELECT o.id,
 CONVERT(varchar(27), (SELECT MAX(u.last_user_update) FROM sys.dm_db_index_usage_stats u
   WHERE u.database_id = DB_ID() AND u.object_id = o.id), 121),
 CAST(CAST(@@DBTS AS bigint) AS varchar(20)),
 CONVERT(varchar(27), (SELECT sqlserver_start_time FROM sys.dm_os_sys_info), 121),
 CONVERT(varchar(27), SYSDATETIME(), 121),
 (SELECT COUNT(*) FROM sys.dm_tran_database_transactions dt
   JOIN sys.dm_tran_session_transactions st ON st.transaction_id = dt.transaction_id
  WHERE dt.database_id = DB_ID() AND dt.database_transaction_begin_time IS NOT NULL AND st.session_id <> @@SPID)
 FROM (VALUES `+strings.Join(values, ", ")+`) o(id)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var (
		dbts, start, now string
		open             int
	)
	last := make(map[int64]string)
	for rows.Next() {
		var (
			id int64
			at sql.NullString
		)
		if err := rows.Scan(&id, &at, &dbts, &start, &now, &open); err != nil {
			return nil, err
		}
		last[id] = at.String
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	serverNow, err := time.Parse("2006-01-02 15:04:05.9999999", now)
	if err != nil {
		return nil, err
	}
	tokens := make([]GateToken, len(tables))
	for i, t := range tables {
		if m.table(t).View {
			continue
		}
		if strategies[i].Type == MarkRowVersion {
			tokens[i] = GateToken{Value: "dbts:" + dbts, Settled: open == 0}
			continue
		}
		at := last[m.table(t).ObjectID]
		old := true
		if at != "" {
			written, err := time.Parse("2006-01-02 15:04:05.999", at)
			old = err == nil && serverNow.Sub(written) > time.Second
		}
		// a restart of the server clears the statistics
		tokens[i] = GateToken{Value: "write:" + start + "/" + at, Settled: open == 0 && old}
	}
	return tokens, nil
}

// KeyParam takes a binary key value in hex; SQL Server converts text to the
// type of the column it is compared with.
func (m *MSSQL) KeyParam(t *Table, column string, n int) string {
	p := "@p" + strconv.Itoa(n)
	for _, c := range m.table(t).Columns {
		if c.Name == column {
			switch c.DataType {
			case "binary", "varbinary", "image", "timestamp", "rowversion":
				return "CONVERT(varbinary(max), " + p + ", 2)"
			case "uniqueidentifier":
				return "CAST(" + p + " AS uniqueidentifier)"
			}
		}
	}
	return p
}

func (m *MSSQL) CountWhere(ctx context.Context, t *Table, where string, args []string) (int64, error) {
	params := make([]any, len(args))
	for i, a := range args {
		params[i] = a
	}
	var n int64
	err := m.DB.QueryRowContext(ctx, "SELECT COUNT_BIG(*) FROM "+m.from(t)+" WHERE "+where, params...).Scan(&n)
	return n, err
}

// OpenSince reads the oldest transaction of another session, in the local
// time of the server, as SYSDATETIME gives it; a datetimeoffset column is
// left to the safety lag. It needs VIEW SERVER STATE.
func (m *MSSQL) OpenSince(ctx context.Context, t *Table, s Strategy) (string, error) {
	if m.dataType(t, s) == "datetimeoffset" {
		return "", nil
	}
	var v sql.NullString
	err := m.DB.QueryRowContext(ctx, `SELECT CONVERT(varchar(27), MIN(at.transaction_begin_time), 121)
 FROM sys.dm_tran_active_transactions at JOIN sys.dm_tran_session_transactions st ON st.transaction_id = at.transaction_id
 WHERE st.session_id <> @@SPID`).Scan(&v)
	return v.String, err
}

func (m *MSSQL) Index(ctx context.Context, t *Table, column string) (string, error) {
	var name sql.NullString
	if t.View {
		err := m.DB.QueryRowContext(ctx, `SELECT MIN(OBJECT_SCHEMA_NAME(i.object_id) + '.' + OBJECT_NAME(i.object_id) + '.' + i.name)
  FROM sys.sql_expression_dependencies d
  JOIN sys.indexes i ON i.object_id = d.referenced_id
  JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
  JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
 WHERE d.referencing_id = @p1 AND ic.key_ordinal = 1 AND c.name = @p2 AND i.is_disabled = 0 AND i.has_filter = 0`,
			m.table(t).ObjectID, column).Scan(&name)
		return name.String, err
	}
	err := m.DB.QueryRowContext(ctx, `SELECT MIN(i.name) FROM sys.indexes i
 JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
 WHERE i.object_id = @p1 AND ic.key_ordinal = 1 AND c.name = @p2 AND i.is_disabled = 0 AND i.has_filter = 0`,
		m.table(t).ObjectID, column).Scan(&name)
	return name.String, err
}

func (m *MSSQL) Read(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args []string,
	fn func([]externalsource.Column, string) error,
) error {
	return m.read(ctx, t, columns, mark, where, args, nil, fn)
}

func (m *MSSQL) ReadOrdered(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args, order []string,
	fn func([]externalsource.Column, string) error,
) error {
	return m.read(ctx, t, columns, mark, where, args, order, fn)
}

func (m *MSSQL) read(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args, order []string,
	fn func([]externalsource.Column, string) error,
) error {
	mt := m.table(t)
	var (
		cols  []*mssqlcdc.Column
		names []string
	)
	for i := range mt.Columns {
		if c := &mt.Columns[i]; !c.Computed && wanted(columns, c.Name) {
			cols = append(cols, c)
			names = append(names, m.Quote(c.Name))
		}
	}
	if mark != nil {
		names = append(names, m.markExpr(t, *mark, m.Quote(mark.Column)))
	}
	query := "SELECT " + strings.Join(names, ", ") + " FROM " + m.from(t)
	if where != "" {
		if t.MarkIndex != "" {
			// a plan cached for a large window must not read the small ones
			query += " WITH (INDEX(" + m.Quote(t.MarkIndex) + "))"
		}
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
		return err
	}
	defer rows.Close()
	vals := make([]any, len(names))
	ptrs := make([]any, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		out := make([]externalsource.Column, len(cols))
		for i, v := range vals[:len(cols)] {
			out[i].Name = cols[i].Name
			if v == nil {
				out[i].Null = true
				continue
			}
			text, err := mssqlcdc.Value(cols[i], v, m.Location)
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceConvertValue, err, fmt.Sprintf("%s.%s", t.Source, cols[i].Name))
			}
			out[i].Value = text
		}
		if err := fn(out, markText(vals[len(cols):])); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (m *MSSQL) Classify(err error) error { return mssqlcdc.ClassifyError(err) }

func (m *MSSQL) Close() error { return m.DB.Close() }

// KeyBounds returns the smallest and the largest key, each a seek to an end
// of the key index.
func (m *MSSQL) KeyBounds(ctx context.Context, t *Table) (string, string, error) {
	col := m.Quote(t.Key[0])
	from := " FROM " + m.from(t) + ")"
	var lo, hi sql.NullString
	err := m.DB.QueryRowContext(ctx, "SELECT CAST((SELECT MIN("+col+")"+from+" AS VARCHAR(60)), "+
		"CAST((SELECT MAX("+col+")"+from+" AS VARCHAR(60))").Scan(&lo, &hi)
	return lo.String, hi.String, err
}

// KeySums sums the keys by range in one scan of the key index, in
// DECIMAL(38,0), which no sum of bigint overflows. The ranges and the
// products of an integer key are taken in bigint, a third of the CPU, when
// no difference from the base leaves it (the keys are not below the base).
func (m *MSSQL) KeySums(ctx context.Context, t *Table, base, width string, lo, hi *big.Int) ([]tablediff.KeySum, error) {
	col := m.Quote(t.Key[0])
	k := "CAST(" + col + " AS DECIMAL(38,0))"
	bucket := "CAST(FLOOR((" + k + " - " + base + ") / " + width + ") AS BIGINT)"
	mix := fmt.Sprintf("(%s %% %d) * (%s %% %d)", k, tablediff.KeyMixPrime1, k, tablediff.KeyMixPrime2)
	b, err := strconv.ParseInt(base, 10, 64)
	if _, werr := strconv.ParseInt(width, 10, 64); err == nil && werr == nil {
		if c := t.Column(t.Key[0]); c != nil && (c.Type == "tinyint" || c.Type == "smallint" || c.Type == "int" ||
			c.Type == "bigint" && b >= 0) {
			i := "CAST(" + col + " AS BIGINT)"
			bucket = "(" + i + " - " + base + ") / " + width
			mix = fmt.Sprintf("CAST((%s %% %d) * (%s %% %d) AS DECIMAL(38,0))", i, tablediff.KeyMixPrime1, i, tablediff.KeyMixPrime2)
		}
	}
	rows, err := m.DB.QueryContext(ctx, fmt.Sprintf("SELECT %s, COUNT_BIG(*), CAST(SUM(%s) AS VARCHAR(60)), "+
		"CAST(SUM(%s) AS VARCHAR(60)) FROM %s%s GROUP BY %s",
		bucket, k, mix, m.from(t), tablediff.KeyRangeWhere(col, lo, hi), bucket))
	if err != nil {
		return nil, err
	}
	return tablediff.ScanKeySums(rows)
}

// DuplicateKeys counts the key values more than one row holds.
func (m *MSSQL) DuplicateKeys(ctx context.Context, t *Table) (int64, error) {
	keys := make([]string, len(t.Key))
	for i, k := range t.Key {
		keys[i] = m.Quote(k)
	}
	q := "SELECT COUNT_BIG(*) FROM (SELECT 1 AS one FROM " + m.from(t) + " GROUP BY " + strings.Join(keys, ", ") + " HAVING COUNT_BIG(*) > 1) d"
	var n int64
	err := m.DB.QueryRowContext(ctx, q).Scan(&n)
	return n, err
}
