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

// Package postgresdiff compares the PostgreSQL tables of a postgres-applier
// mapping with their TiDB target tables, with the comparison of tablediff.
package postgresdiff

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/types"
)

// PostgreSQL type OIDs of the key types.
const (
	oidBool        = 16
	oidBytea       = 17
	oidName        = 19
	oidInt8        = 20
	oidInt2        = 21
	oidInt4        = 23
	oidText        = 25
	oidOID         = 26
	oidFloat4      = 700
	oidFloat8      = 701
	oidBpchar      = 1042
	oidVarchar     = 1043
	oidDate        = 1082
	oidTime        = 1083
	oidTimestamp   = 1114
	oidTimestamptz = 1184
	oidNumeric     = 1700
	oidUUID        = 2950
)

// keyTypes are the types that key columns can have: PostgreSQL sorts them
// as TiDB sorts their target columns, strings by the bytes of their "C"
// collation. The name casts a bound key value.
var keyTypes = map[uint32]string{
	oidBool: "boolean", oidBytea: "bytea", oidName: "name", oidInt8: "int8", oidInt2: "int2", oidInt4: "int4",
	oidText: "text", oidOID: "oid", oidFloat4: "float4", oidFloat8: "float8", oidBpchar: "bpchar", oidVarchar: "varchar",
	oidDate: "date", oidTime: "time", oidTimestamp: "timestamp", oidTimestamptz: "timestamptz", oidNumeric: "numeric",
	oidUUID: "uuid",
}

// column is what the source keeps about a column.
type column struct {
	// oid is the type of the column, or the base type of its domain.
	oid uint32
	// collation is the quoted collation of a string column, which bound key
	// values take so that its indexes serve; binary is set when it sorts by
	// bytes, as every column that is not a string does.
	collation string
	binary    bool
	// utf8 sorts a string key by its UTF-8 bytes, the order of TiDB, in a
	// database whose encoding is not UTF8: "C" sorts an EUC_CN "患" before
	// "卡" by its own bytes, TiDB after.
	utf8 bool
}

// relation is what the source keeps about a table.
type relation struct {
	quoted string
	// gate names the relation as the log-based capture does
	// (postgreslogical.SourceName).
	gate string
}

type source struct {
	cfg            *pgconn.Config
	database       string
	baseTablesOnly bool
}

func (s *source) selectRelation(name string, rows [][]string) ([]string, error) {
	switch {
	case len(rows) == 0:
		return nil, nil
	case len(rows) > 1 && rows[0][2] != "t":
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("%s names several tables that differ in case; name one exactly", name))
	}
	row := rows[0]
	if s.baseTablesOnly && row[3] != "r" && row[3] != "p" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("%s is not an ordinary or partitioned table", name))
	}
	return row, nil
}

func (s *source) Name() string { return "PostgreSQL" }

func (s *source) BinaryEncoding() externalsource.BinaryEncoding { return externalsource.BinaryHex }

func (s *source) CheckKey(c tablediff.Column) error {
	if _, ok := keyTypes[c.Info.(*column).oid]; !ok {
		return fmt.Errorf("PostgreSQL does not sort %s as TiDB sorts its target column", c.Type)
	}
	return nil
}

func (s *source) Open(ctx context.Context) (tablediff.Session, error) {
	conn, err := pgconn.ConnectConfig(ctx, s.cfg)
	if err != nil {
		return nil, feedError(err, "connect")
	}
	return &session{src: s, conn: conn}, nil
}

// Permanent reports the errors of missing objects and privileges, invalid
// SQL and values, and failed authentication.
func (s *source) Permanent(err error) bool {
	var pe *pgconn.PgError
	if !errors.As(err, &pe) || len(pe.Code) < 2 {
		return false
	}
	switch pe.Code[:2] {
	case "0A", "22", "28", "3D", "3F", "42":
		return true
	}
	return false
}

func feedError(err error, what string) error {
	return errors.WrapError(errors.ErrExternalSourceFeed, err, "PostgreSQL: "+what)
}

type session struct {
	src  *source
	conn *pgconn.PgConn
	// baseTypes maps domains to their base types; loaded by Describe.
	baseTypes map[uint32]uint32
}

func (s *session) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.conn.Close(ctx)
}

// query runs a statement with text parameters and returns the rows as text.
func (s *session) query(ctx context.Context, stmt string, args ...string) ([][]string, error) {
	params := make([][]byte, len(args))
	for i, a := range args {
		params[i] = []byte(a)
	}
	result := s.conn.ExecParams(ctx, stmt, params, nil, nil, nil).Read()
	if result.Err != nil {
		return nil, result.Err
	}
	rows := make([][]string, len(result.Rows))
	for i, r := range result.Rows {
		rows[i] = make([]string, len(r))
		for j, v := range r {
			rows[i][j] = string(v)
		}
	}
	return rows, nil
}

func (s *session) Describe(ctx context.Context, source string) (*tablediff.Table, error) {
	if parts := strings.Split(strings.TrimSpace(source), "."); len(parts) == 3 && !strings.EqualFold(parts[0], s.src.database) {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("table %s is not in database %s, which the comparison reads", source, s.src.database))
	}
	schema, name, err := postgreslogical.SplitTable(source)
	if err != nil {
		return nil, err
	}
	if s.baseTypes == nil {
		if s.baseTypes, err = postgreslogical.DomainBaseTypes(ctx, s.conn); err != nil {
			return nil, feedError(err, "read the domains")
		}
	}
	// Unquoted names are lower case in PostgreSQL; a mapping may name a
	// table in any case, as long as that finds a single table.
	kinds := " AND c.relkind IN ('r', 'p', 'v', 'm', 'f')"
	if s.src.baseTablesOnly {
		kinds = ""
	}
	rels, err := s.query(ctx, `SELECT c.oid, quote_ident(n.nspname) || '.' || quote_ident(c.relname), n.nspname = $1 AND c.relname = $2,
       c.relkind
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE lower(n.nspname) = lower($1) AND lower(c.relname) = lower($2)`+kinds+`
 ORDER BY 3 DESC`, schema, name)
	if err != nil {
		return nil, feedError(err, "describe "+source)
	}
	rel, err := s.src.selectRelation(source, rels)
	if err != nil || rel == nil {
		return nil, err
	}
	// The database's default collation sorts by bytes when it is C or
	// POSIX from the C library, or the built-in provider's (PostgreSQL 17).
	defaults, err := s.query(ctx, `SELECT COALESCE(to_jsonb(d) ->> 'datlocprovider', 'c'), datcollate
  FROM pg_database d WHERE datname = current_database()`)
	if err != nil {
		return nil, feedError(err, "describe "+source)
	}
	defaultBinary := len(defaults) == 1 && (defaults[0][0] == "b" ||
		defaults[0][0] == "c" && (defaults[0][1] == "C" || defaults[0][1] == "POSIX"))
	// pgoutput and the snapshot leave generated columns out.
	cols, err := s.query(ctx, `SELECT a.attname, a.atttypid, format_type(a.atttypid, a.atttypmod), COALESCE(co.collname, ''),
       EXISTS (SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
                WHERE d.classid = 'pg_type'::regclass AND d.objid = a.atttypid AND d.deptype = 'e' AND e.extname = 'lo')
  FROM pg_attribute a LEFT JOIN pg_collation co ON co.oid = a.attcollation
 WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped AND `+postgreslogical.NotGenerated(s.conn)+` ORDER BY a.attnum`, rel[0])
	if err != nil {
		return nil, feedError(err, "describe "+source)
	}
	// The applier of tables stops on a number that TiDB would round; the
	// View applier rounds the decimals that Views compute.
	t := &tablediff.Table{Source: source, ExactNumbers: rel[3] != "v", Info: &relation{
		quoted: rel[1], gate: postgreslogical.SourceName(s.src.database, postgreslogical.Table{Schema: schema, Name: name}),
	}}
	enc, err := s.query(ctx, "SHOW server_encoding")
	if err != nil {
		return nil, feedError(err, "read the encoding")
	}
	for _, c := range cols {
		oid, err := strconv.ParseUint(c[1], 10, 32)
		if err != nil {
			return nil, errors.ErrExternalSourceDiff.GenWithStackByArgs(fmt.Sprintf("describe %s: column %v", source, c))
		}
		info := &column{oid: uint32(oid)}
		if base, ok := s.baseTypes[info.oid]; ok {
			info.oid = base
		}
		switch coll := c[3]; coll {
		case "":
			info.binary = true
		case "default":
			info.collation, info.binary = `"default"`, defaultBinary
		default:
			info.collation = `"` + strings.ReplaceAll(coll, `"`, `""`) + `"`
			info.binary = coll == "C" || coll == "POSIX" || coll == "ucs_basic" || coll == "pg_c_utf8"
		}
		if c[3] != "" && enc[0][0] != "UTF8" {
			// read in one piece, sorted by convert_to (orderBy)
			info.binary, info.utf8 = false, true
		}
		t.Columns = append(t.Columns, tablediff.Column{Name: c[0], Type: c[2], Info: info, LargeObject: c[4] == "t"})
	}
	return t, nil
}

// SummableKey reports whether the key of t is one integer or numeric
// column, which PostgreSQL sums exactly.
func (s *session) SummableKey(t *tablediff.Table) bool {
	if len(t.Key) == 0 {
		return false
	}
	switch t.Columns[t.Key[0]].Info.(*column).oid {
	case oidInt2, oidInt4, oidInt8, oidNumeric:
		return true
	}
	return false
}

// KeyBounds returns the smallest and the largest key, from the key index.
func (s *session) KeyBounds(ctx context.Context, t *tablediff.Table) (string, string, error) {
	col := quoteIdent(t.Columns[t.Key[0]].Name)
	rows, err := s.query(ctx, "SELECT min("+col+")::text, max("+col+")::text FROM "+t.Info.(*relation).quoted)
	if err != nil {
		return "", "", feedError(err, "key bounds of "+t.Source)
	}
	// NULL, of a table without rows, reads as empty
	return rows[0][0], rows[0][1], nil
}

// KeySums sums the keys by range in one scan of the key index, in numeric.
func (s *session) KeySums(ctx context.Context, t *tablediff.Table, base, width string, lo, hi *big.Int) ([]tablediff.KeySum, error) {
	col := quoteIdent(t.Columns[t.Key[0]].Name)
	k := col + "::numeric"
	rows, err := s.query(ctx, fmt.Sprintf("SELECT floor((%s - %s) / %s)::bigint::text, count(*)::text, sum(%s)::text, "+
		"sum((%s %% %d) * (%s %% %d))::text FROM %s%s GROUP BY 1",
		k, base, width, k, k, tablediff.KeyMixPrime1, k, tablediff.KeyMixPrime2, t.Info.(*relation).quoted,
		tablediff.KeyRangeWhere(col, lo, hi)))
	if err != nil {
		return nil, feedError(err, "key sums of "+t.Source)
	}
	out := make([]tablediff.KeySum, 0, len(rows))
	for _, r := range rows {
		b, err1 := strconv.ParseInt(r[0], 10, 64)
		n, err2 := strconv.ParseInt(r[1], 10, 64)
		if err1 != nil || err2 != nil {
			return nil, feedError(fmt.Errorf("key sums row %v", r), "key sums of "+t.Source)
		}
		out = append(out, tablediff.KeySum{Bucket: b, Rows: n, Sum: r[2], Mix: r[3]})
	}
	return out, nil
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// orderBy sorts by the key: strings by their bytes, of UTF-8 (column.utf8).
func orderBy(t *tablediff.Table) string {
	keys := make([]string, len(t.Key))
	for i, k := range t.Key {
		c := t.Columns[k]
		keys[i] = quoteIdent(c.Name)
		switch info := c.Info.(*column); {
		case info.utf8:
			keys[i] = "convert_to(" + keys[i] + ", 'UTF8')"
		case !info.binary:
			keys[i] += ` COLLATE "C"`
		}
	}
	if len(keys) == 0 {
		// a table without a key of its rows is read whole
		return ""
	}
	return " ORDER BY " + strings.Join(keys, ", ")
}

// Split splits a table whose leading key column sorts by bytes, which its
// index then serves; a table whose leading key sorts otherwise is read in
// one piece, sorted by the bytes of the key.
func (s *session) Split(ctx context.Context, t *tablediff.Table, rows int) ([]sql.NullString, error) {
	lead := t.Columns[t.Key[0]]
	if !lead.Info.(*column).binary {
		return nil, nil
	}
	col := quoteIdent(lead.Name)
	rr := s.conn.ExecParams(ctx, fmt.Sprintf(
		"SELECT %s FROM (SELECT %s, row_number() OVER (ORDER BY %s) AS rn FROM %s) s WHERE rn %% $1 = 0 ORDER BY rn",
		col, col, col, t.Info.(*relation).quoted), [][]byte{[]byte(strconv.Itoa(rows))}, nil, nil, nil)
	var bounds []sql.NullString
	for rr.NextRow() {
		v, err := value(t, t.Key[0], rr.Values()[0])
		if err != nil {
			rr.Close()
			return nil, err
		}
		bounds = append(bounds, v)
	}
	if _, err := rr.Close(); err != nil {
		return nil, feedError(err, "split "+t.Source)
	}
	return bounds, nil
}

// value normalizes a value read as text to the text of the applier's
// snapshot.
func value(t *tablediff.Table, i int, v []byte) (sql.NullString, error) {
	if v == nil {
		return sql.NullString{}, nil
	}
	c := t.Columns[i]
	oid := c.Info.(*column).oid
	if c.LargeObject {
		// the content of the object, read as bytea
		oid = oidBytea
	}
	text, err := postgreslogical.Normalize(oid, string(v))
	if err != nil {
		return sql.NullString{}, errors.WrapError(errors.ErrExternalSourceConvertValue, err, t.Source+"."+c.Name)
	}
	return sql.NullString{String: text, Valid: true}, nil
}

// bind formats a key value of a target column as the text of a PostgreSQL
// value of the column's type.
func bind(c tablediff.Column, d types.Datum) (string, error) {
	info := c.Info.(*column)
	switch d.Kind() {
	case types.KindMysqlTime:
		t := d.GetMysqlTime().CoreTime()
		s := fmt.Sprintf("%04d-%02d-%02d", t.Year(), t.Month(), t.Day())
		if info.oid != oidDate {
			s += fmt.Sprintf(" %02d:%02d:%02d.%06d", t.Hour(), t.Minute(), t.Second(), t.Microsecond())
		}
		return s, nil
	case types.KindString, types.KindBytes:
		if info.oid == oidBytea {
			return `\x` + hex.EncodeToString(d.GetBytes()), nil
		}
	}
	s, err := d.ToString()
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceDiff, err, "format a key value of "+c.Name)
	}
	return s, nil
}

// operand is the expression of the parameter $n holding a key value of c.
func operand(c tablediff.Column, n int) string {
	info := c.Info.(*column)
	s := "$" + strconv.Itoa(n) + "::" + keyTypes[info.oid]
	if info.collation != "" {
		s += " COLLATE " + info.collation
	}
	return s
}

// selectSQL returns the statement that reads the rows of q in key order.
func selectSQL(t *tablediff.Table, q tablediff.Query) (string, [][]byte, error) {
	var (
		conds []string
		args  [][]byte
	)
	add := func(c tablediff.Column, d types.Datum) (string, error) {
		v, err := bind(c, d)
		if err != nil {
			return "", err
		}
		args = append(args, []byte(v))
		return operand(c, len(args)), nil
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
				op, err := add(t.Columns[k], key[j])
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
		lead := t.Columns[t.Key[0]]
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
			c := q.Range.Col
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
		cond, err := f.SQL(quoteIdent(f.Col.Name), func(d types.Datum) (string, error) { return add(f.Col, d) })
		if err != nil {
			return "", nil, err
		}
		conds = append(conds, cond)
	}
	names := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		names[i] = quoteIdent(c.Name)
		if c.LargeObject {
			names[i] = postgreslogical.LargeObjectExpr(c.Name, math.MaxInt32-1) + " AS " + quoteIdent(c.Name)
		}
	}
	stmt := "SELECT " + strings.Join(names, ", ") + " FROM " + t.Info.(*relation).quoted
	if len(conds) > 0 {
		stmt += " WHERE " + strings.Join(conds, " AND ")
	}
	return stmt + orderBy(t), args, nil
}

func tuple(parts []string) string {
	if len(parts) == 1 {
		return parts[0]
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// BeginGated reads t in a snapshot that a temporary slot exports, as of its
// consistent point (postgreslogical.ExportSnapshot).
func (s *session) BeginGated(ctx context.Context, t *tablediff.Table) (tablediff.Gate, func(), error) {
	end := func() {}
	snapshot, gate, done, err := postgreslogical.ExportSnapshot(ctx, s.src.cfg)
	if err != nil {
		return tablediff.Gate{}, end, feedError(err, "export a snapshot of "+t.Source)
	}
	defer done()
	if _, err := s.conn.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '"+snapshot+"'").ReadAll(); err != nil {
		return tablediff.Gate{}, end, feedError(err, "read "+t.Source+" in an exported snapshot")
	}
	end = func() { _, _ = s.conn.Exec(context.WithoutCancel(ctx), "ROLLBACK").ReadAll() }
	return tablediff.Gate{Table: t.Info.(*relation).gate, Value: gate}, end, nil
}

func (s *session) Read(ctx context.Context, t *tablediff.Table, q tablediff.Query, fn func([]sql.NullString) error) error {
	stmt, args, err := selectSQL(t, q)
	if err != nil {
		return err
	}
	rr := s.conn.ExecParams(ctx, stmt, args, nil, nil, nil)
	vals := make([]sql.NullString, len(t.Columns))
	for rr.NextRow() {
		for i, v := range rr.Values() {
			if vals[i], err = value(t, i, v); err != nil {
				rr.Close()
				return err
			}
		}
		if err := fn(vals); err != nil {
			rr.Close()
			return err
		}
	}
	if _, err := rr.Close(); err != nil {
		return feedError(err, "read "+t.Source)
	}
	return nil
}
