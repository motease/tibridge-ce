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
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/puddle/v2"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
)

// PostgreSQL type OIDs of watermark columns.
const (
	oidInt8        = 20
	oidInt2        = 21
	oidInt4        = 23
	oidDate        = 1082
	oidTimestamp   = 1114
	oidTimestamptz = 1184
	oidNumeric     = 1700
	oidBytea       = 17
)

// Postgres reads PostgreSQL tables as the logical replication snapshot
// copies them: in text, in the session settings of
// postgreslogical.ConnConfig, whose time zone is the one the target writes
// in.
type Postgres struct {
	Config   *pgconn.Config
	Database string
	Workers  int

	initPool sync.Once
	poolErr  error
	pool     *puddle.Pool[*pgconn.PgConn]
}

var _ Dialect = (*Postgres)(nil)

type pgTable struct {
	table postgreslogical.Table
	cols  []postgreslogical.Column
}

// A streaming result owns its session until all rows have been consumed.
func (p *Postgres) session(ctx context.Context) (*puddle.Resource[*pgconn.PgConn], error) {
	p.initPool.Do(func() {
		p.pool, p.poolErr = puddle.NewPool(&puddle.Config[*pgconn.PgConn]{
			MaxSize: int32(min(max(1, p.Workers), math.MaxInt32)),
			Constructor: func(ctx context.Context) (*pgconn.PgConn, error) {
				return pgconn.ConnectConfig(ctx, p.Config.Copy())
			},
			Destructor: func(conn *pgconn.PgConn) { _ = conn.Close(context.Background()) },
		})
	})
	if p.poolErr != nil {
		return nil, p.poolErr
	}
	return p.pool.Acquire(ctx)
}

func releasePostgresSession(session *puddle.Resource[*pgconn.PgConn]) {
	if session.Value().IsClosed() {
		session.Destroy()
	} else {
		session.Release()
	}
}

func (p *Postgres) query(ctx context.Context, sql string, args ...string) ([][]string, error) {
	session, err := p.session(ctx)
	if err != nil {
		return nil, err
	}
	defer releasePostgresSession(session)
	conn := session.Value()
	params := make([][]byte, len(args))
	for i, a := range args {
		params[i] = []byte(a)
	}
	result := conn.ExecParams(ctx, sql, params, nil, nil, nil).Read()
	if result.Err != nil {
		return nil, result.Err
	}
	rows := make([][]string, len(result.Rows))
	for i, r := range result.Rows {
		rows[i] = make([]string, len(r))
		for j, v := range r {
			if v == nil {
				rows[i][j] = "\x00"
				continue
			}
			rows[i][j] = string(v)
		}
	}
	return rows, nil
}

func (p *Postgres) Describe(ctx context.Context, source string, key []string) (*Table, error) {
	session, err := p.session(ctx)
	if err != nil {
		return nil, err
	}
	defer releasePostgresSession(session)
	conn := session.Value()
	rel, kind, err := postgreslogical.ResolveRelation(ctx, conn, p.Database, source)
	if err != nil {
		return nil, err
	}
	cols, pk, err := postgreslogical.Describe(ctx, conn, rel)
	if err != nil {
		return nil, err
	}
	t := &Table{Source: postgreslogical.SourceName(p.Database, rel), impl: &pgTable{table: rel, cols: cols}, View: kind == "v"}
	if kind == "r" || kind == "p" || kind == "m" {
		// a table, partitioned or not, or a materialized View
		t.Version = pgVersion
	}
	for _, c := range cols {
		mark := MarkOther
		switch c.OID {
		case oidDate, oidTimestamp, oidTimestamptz:
			mark = MarkTime
		case oidInt2, oidInt4, oidInt8, oidNumeric:
			mark = MarkNumber
		}
		t.Columns = append(t.Columns, Column{Name: c.Name, Type: c.Type, Mark: mark})
	}
	t.Key = key
	if len(t.Key) == 0 {
		t.Key = pk
	}
	return t, nil
}

func (p *Postgres) table(t *Table) *pgTable { return t.impl.(*pgTable) }

// pgVersion is the hidden version of the rows of a PostgreSQL table: the
// transaction that wrote the row, which a freeze keeps.
const pgVersion = "xmin"

// pgVersionHigh is the largest hidden version no transaction can still
// commit at or below: every transaction below the xmin of a snapshot has
// ended, while the transaction ids above it end in no order.
const pgVersionHigh = "(txid_snapshot_xmin(txid_current_snapshot()) - 1)::text"

// CommittedVersion is the largest transaction id assigned before the call,
// above every transaction that committed before it.
func (p *Postgres) CommittedVersion(ctx context.Context) (string, error) {
	rows, err := p.query(ctx, "SELECT (txid_snapshot_xmax(txid_current_snapshot()) - 1)::text")
	if err != nil {
		return "", err
	}
	return rows[0][0], nil
}

// VersionExpr is xmin as a 64-bit transaction id, as txid_current_snapshot
// counts them: in the epoch of the newest transaction, below it by less than
// 2^32. A row frozen more than 2^32 transactions ago moves up by 2^32 once,
// and is read again.
func (p *Postgres) VersionExpr(*Table) string {
	const top = "txid_snapshot_xmax(txid_current_snapshot())"
	return "(" + top + " - ((" + top + " - xmin::text::bigint) % 4294967296))"
}

func (p *Postgres) from(t *Table) string {
	pt := p.table(t)
	return p.Quote(pt.table.Schema) + "." + p.Quote(pt.table.Name)
}

func (p *Postgres) Quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

func (p *Postgres) Count(ctx context.Context, t *Table, limit int64) (int64, error) {
	rows, err := p.query(ctx, "SELECT count(*) FROM (SELECT 1 FROM "+p.from(t)+" LIMIT "+strconv.FormatInt(limit+1, 10)+") x")
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(rows[0][0], 10, 64)
}

// markExpr is the watermark text of inner, the watermark column or its MAX:
// a timestamptz in the session time zone, as the rows are read.
func (p *Postgres) markExpr(s Strategy, inner string) string {
	if s.Type == MarkTime {
		return "to_char(" + inner + ", 'YYYY-MM-DD HH24:MI:SS.US')"
	}
	return "(" + inner + ")::text"
}

func (p *Postgres) Max(ctx context.Context, t *Table, s Strategy) (string, error) {
	query := "SELECT " + p.markExpr(s, "max("+p.Quote(s.Column)+")") + " FROM " + p.from(t)
	if s.Type == MarkVersion {
		query = "SELECT " + pgVersionHigh
	}
	rows, err := p.query(ctx, query)
	if err != nil || rows[0][0] == "\x00" {
		return "", err
	}
	return rows[0][0], nil
}

func (p *Postgres) MarkParam(t *Table, s Strategy, n int) string {
	if s.Type == MarkVersion {
		return "$" + strconv.Itoa(n) + "::bigint"
	}
	// The type of the column, so that its index compares the parameter.
	for _, c := range p.table(t).cols {
		if c.Name == s.Column {
			return "$" + strconv.Itoa(n) + "::" + c.Type
		}
	}
	return "$" + strconv.Itoa(n)
}

func (p *Postgres) MarkDigits(*Table, Strategy) int { return 6 }

func (p *Postgres) MaxAll(ctx context.Context, tables []*Table, strategies []Strategy) ([]string, error) {
	return unionMax(len(tables), func(i int) string {
		if strategies[i].Type == MarkVersion {
			return "SELECT " + strconv.Itoa(i) + ", " + pgVersionHigh
		}
		return "SELECT " + strconv.Itoa(i) + ", " + p.markExpr(strategies[i], "max("+p.Quote(strategies[i].Column)+")") +
			" FROM " + p.from(tables[i])
	}, func(query string) (map[int]string, error) {
		rows, err := p.query(ctx, query)
		if err != nil {
			return nil, err
		}
		out := make(map[int]string, len(rows))
		for _, row := range rows {
			i, err := strconv.Atoi(row[0])
			if err != nil {
				return nil, err
			}
			if row[1] != "\x00" {
				out[i] = row[1]
			}
		}
		return out, nil
	})
}

// OpenClock: the session time zone, which the watermarks compare in.
func (p *Postgres) OpenClock(*Table, Strategy) string { return "session" }

// KeyParam casts a key value to the type of its column; bytea is in hex.
func (p *Postgres) KeyParam(t *Table, column string, n int) string {
	param := "$" + strconv.Itoa(n)
	for _, c := range p.table(t).cols {
		if c.Name == column {
			if c.OID == oidBytea {
				return "decode(" + param + ", 'hex')"
			}
			return param + "::" + c.Type
		}
	}
	return param
}

func (p *Postgres) CountWhere(ctx context.Context, t *Table, where string, args []string) (int64, error) {
	rows, err := p.query(ctx, "SELECT count(*) FROM "+p.from(t)+" WHERE "+where, args...)
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(rows[0][0], 10, 64)
}

// OpenSince reads the oldest transaction of another client backend, in the
// time zone of the session; now() is the start of a transaction, so its
// rows carry no earlier time. It needs to see the other sessions, as a
// superuser or a member of pg_read_all_stats does.
func (p *Postgres) OpenSince(ctx context.Context, _ *Table, _ Strategy) (string, error) {
	rows, err := p.query(ctx, `SELECT to_char(min(xact_start), 'YYYY-MM-DD HH24:MI:SS.US') FROM pg_stat_activity
 WHERE pid <> pg_backend_pid() AND backend_type = 'client backend' AND xact_start IS NOT NULL`)
	if err != nil || rows[0][0] == "\x00" {
		return "", err
	}
	return rows[0][0], nil
}

// Index finds an index of the watermark column; an unnamed statement is
// planned by its values, and PostgreSQL takes no hint.
func (p *Postgres) Index(ctx context.Context, t *Table, column string) (string, error) {
	query := `SELECT min(i.indexrelid::regclass::text) FROM pg_index i
 JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
 WHERE i.indrelid = $1::oid AND a.attname = $2`
	if t.View {
		// the base columns the rule of the View reads
		query = `SELECT min(i.indexrelid::regclass::text) FROM pg_rewrite r
 JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid AND d.refclassid = 'pg_class'::regclass
 JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
 JOIN pg_index i ON i.indrelid = d.refobjid AND i.indkey[0] = a.attnum
 WHERE r.ev_class = $1::oid AND a.attname = $2`
	}
	rows, err := p.query(ctx, query, strconv.FormatUint(uint64(p.table(t).table.OID), 10), column)
	if err != nil || rows[0][0] == "\x00" {
		return "", err
	}
	return rows[0][0], nil
}

func (p *Postgres) Read(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args []string,
	fn func([]externalsource.Column, string) error,
) error {
	return p.read(ctx, t, columns, mark, where, args, nil, fn)
}

func (p *Postgres) ReadOrdered(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args, order []string,
	fn func([]externalsource.Column, string) error,
) error {
	return p.read(ctx, t, columns, mark, where, args, order, fn)
}

func (p *Postgres) read(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args, order []string,
	fn func([]externalsource.Column, string) error,
) error {
	pt := p.table(t)
	var (
		cols  []postgreslogical.Column
		names []string
	)
	for _, c := range pt.cols {
		if wanted(columns, c.Name) {
			cols, names = append(cols, c), append(names, p.Quote(c.Name))
		}
	}
	if mark != nil {
		names = append(names, p.markExpr(*mark, markColumn(p, t, *mark)))
	}
	query := "SELECT " + strings.Join(names, ", ") + " FROM " + p.from(t)
	if where != "" {
		query += " WHERE " + where
	}
	if len(order) > 0 {
		quoted := make([]string, len(order))
		for i, column := range order {
			quoted[i] = p.Quote(column)
		}
		query += " ORDER BY " + strings.Join(quoted, ", ")
	}
	session, err := p.session(ctx)
	if err != nil {
		return err
	}
	defer releasePostgresSession(session)
	conn := session.Value()
	params := make([][]byte, len(args))
	for i, a := range args {
		params[i] = []byte(a)
	}
	rr := conn.ExecParams(ctx, query, params, nil, nil, nil)
	for rr.NextRow() {
		values := rr.Values()
		out := make([]externalsource.Column, len(cols))
		for i, v := range values[:len(cols)] {
			c := cols[i]
			out[i].Name = c.Name
			if v == nil {
				out[i].Null = true
				continue
			}
			value, err := postgreslogical.Normalize(c.OID, string(v))
			if err != nil {
				_, _ = rr.Close()
				return errors.WrapError(errors.ErrExternalSourceConvertValue, err, fmt.Sprintf("%s.%s", t.Source, c.Name))
			}
			out[i].Value = value
		}
		markValue := ""
		if mark != nil {
			markValue = string(values[len(cols)])
		}
		if err := fn(out, markValue); err != nil {
			_, _ = rr.Close()
			return err
		}
	}
	_, err = rr.Close()
	return err
}

func (p *Postgres) Classify(err error) error { return postgreslogical.ClassifyError(err) }

func (p *Postgres) Close() error {
	if p.pool != nil {
		p.pool.Close()
	}
	return nil
}

// KeyBounds returns the smallest and the largest key, each from an end of
// the key index.
func (p *Postgres) KeyBounds(ctx context.Context, t *Table) (string, string, error) {
	col := p.Quote(t.Key[0])
	rows, err := p.query(ctx, "SELECT min("+col+")::text, max("+col+")::text FROM "+p.from(t))
	if err != nil {
		return "", "", err
	}
	// NULL, of a table without rows, reads as empty
	lo, hi := strings.TrimPrefix(rows[0][0], "\x00"), strings.TrimPrefix(rows[0][1], "\x00")
	return lo, hi, nil
}

// KeySums sums the keys by range in one scan of the key index: in bigint,
// twice as fast, when no difference from the base leaves it (the keys are
// not below the base), in numeric otherwise. sum of bigint is numeric.
func (p *Postgres) KeySums(ctx context.Context, t *Table, base, width string, lo, hi *big.Int) ([]tablediff.KeySum, error) {
	col := p.Quote(t.Key[0])
	k, bucket := col+"::numeric", ""
	b, err := strconv.ParseInt(base, 10, 64)
	if _, werr := strconv.ParseInt(width, 10, 64); err == nil && werr == nil {
		for _, c := range p.table(t).cols {
			if c.Name == t.Key[0] && (c.OID == oidInt2 || c.OID == oidInt4 || c.OID == oidInt8 && b >= 0) {
				k = col + "::int8"
				bucket = fmt.Sprintf("((%s - %s) / %s)::text", k, base, width)
			}
		}
	}
	if bucket == "" {
		bucket = fmt.Sprintf("floor((%s - %s) / %s)::bigint::text", k, base, width)
	}
	rows, err := p.query(ctx, fmt.Sprintf("SELECT %s, count(*)::text, sum(%s)::text, "+
		"sum((%s %% %d) * (%s %% %d))::text FROM %s%s GROUP BY 1",
		bucket, k, k, tablediff.KeyMixPrime1, k, tablediff.KeyMixPrime2, p.from(t), tablediff.KeyRangeWhere(col, lo, hi)))
	if err != nil {
		return nil, err
	}
	out := make([]tablediff.KeySum, 0, len(rows))
	for _, r := range rows {
		b, err1 := strconv.ParseInt(r[0], 10, 64)
		n, err2 := strconv.ParseInt(r[1], 10, 64)
		if err1 != nil || err2 != nil {
			return nil, errors.ErrExternalSourceFeed.GenWithStackByArgs(fmt.Sprintf("key sums of %s: row %v", t.Source, r))
		}
		out = append(out, tablediff.KeySum{Bucket: b, Rows: n, Sum: r[2], Mix: r[3]})
	}
	return out, nil
}

// DuplicateKeys counts the key values more than one row holds.
func (p *Postgres) DuplicateKeys(ctx context.Context, t *Table) (int64, error) {
	keys := make([]string, len(t.Key))
	for i, k := range t.Key {
		keys[i] = p.Quote(k)
	}
	rows, err := p.query(ctx, "SELECT count(*) FROM (SELECT 1 FROM "+p.from(t)+" GROUP BY "+strings.Join(keys, ", ")+
		" HAVING count(*) > 1) d")
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(rows[0][0], 10, 64)
}
