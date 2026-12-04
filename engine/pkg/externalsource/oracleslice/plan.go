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

// Package oracleslice reads an Oracle table or View for an initial snapshot
// in slices of the values of one of its columns, which sessions read in
// parallel. A slice is a range of the column, which the database reads by
// an index of a base table only when the predicate on the column reaches
// one: the plan of the sliced query proves it (Plan), or the object is read
// whole.
package oracleslice

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

// Column is a column of the object as the dictionary describes it.
type Column struct {
	// Name is spelled as the dictionary spells it.
	Name     string
	DataType string
	Nullable bool
}

// Request asks for the slices of one table or View.
type Request struct {
	Owner, Name string
	// Query is the exact inline relation to be read, if different from the
	// named object (for example a snapshot with a frozen SQL clock).
	Query                                     string
	BoundColumn, BoundExpression, BoundMarker string
	Columns                                   []Column
	// Candidates are the columns tried first, in order, as the key of the
	// object or the columns its mapping slices it by; the other columns of
	// a type a range can bound follow, those that cannot be NULL first.
	Candidates []string
	// Slices is how many ranges of values to read the object in.
	Slices int
	// MinRows is the fewest rows the table that bounds the slices has for
	// the object to be sliced at all.
	MinRows int64
	// SCN reads the bounds as of this SCN, so that they are the same each
	// time, 0 as they are now.
	SCN uint64
}

func (r Request) relation() string {
	if r.Query != "" {
		query := r.Query
		if r.BoundMarker != "" {
			query = strings.ReplaceAll(query, r.BoundMarker, "1 = 1")
		}
		return "(" + query + "\n) VCDC_SLICE"
	}
	return QualifiedName(r.Owner, r.Name)
}

func (r Request) rangeRelation(column, predicate string) (string, string) {
	if r.Query != "" && r.BoundMarker != "" && strings.EqualFold(column, r.BoundColumn) {
		predicate = strings.ReplaceAll(predicate, quote(column), r.BoundExpression)
		return "(" + strings.Replace(r.Query, r.BoundMarker, "("+predicate+")", 1) + "\n) VCDC_SLICE", ""
	}
	return r.relation(), " WHERE " + predicate
}

// maxExplains bounds the candidate columns whose sliced plans are explained.
const maxExplains = 16

// Plan slices an object by the values of Column: slice i of the
// len(Bounds)+1 ranges holds the values from Bounds[i-1] up to Bounds[i],
// the first those below Bounds[0], the last those from the last bound on;
// a nullable column adds a slice of its NULLs.
type Plan struct {
	Column string `json:"column"`
	Type   string `json:"type"`
	// Bounds are the values, as text (boundExpr), ascending and distinct.
	Bounds []string `json:"bounds"`
	Null   bool     `json:"null,omitempty"`
	// Driver is the base table whose values bound the slices, DriverRows
	// its rows as its statistics count them.
	Driver     string `json:"driver"`
	DriverRows int64  `json:"driver_rows"`
	// DriverColumn is the column of Driver the slices bound, whose index
	// pages a slice (PageEnd).
	DriverColumn string `json:"driver_column,omitempty"`
}

// Slices is the number of slices the plan reads the object in.
func (p *Plan) Slices() int {
	n := len(p.Bounds) + 1
	if p.Null {
		n++
	}
	return n
}

// Where is the predicate of slice i with its arguments, which it binds as
// :1 and :2 from first.
func (p *Plan) Where(i, first int) (string, []string) {
	col := quote(p.Column)
	lo := col + " >= " + param(p.Type, first)
	hi := func(n int) string { return col + " < " + param(p.Type, n) }
	switch {
	case p.Null && i == len(p.Bounds)+1:
		return col + " IS NULL", nil
	case len(p.Bounds) == 0:
		return col + " IS NOT NULL", nil
	case i == 0:
		return hi(first), []string{p.Bounds[0]}
	case i == len(p.Bounds):
		return lo, []string{p.Bounds[i-1]}
	}
	return lo + " AND " + hi(first+1), []string{p.Bounds[i-1], p.Bounds[i]}
}

// Range returns the bounds of slice i: from lo, when hasLo, up to below hi,
// when hasHi; null tells the slice of the rows whose column is NULL.
func (p *Plan) Range(i int) (lo string, hasLo bool, hi string, hasHi bool, null bool) {
	if p.Null && i == len(p.Bounds)+1 {
		return "", false, "", false, true
	}
	if i > 0 {
		lo, hasLo = p.Bounds[i-1], true
	}
	if i < len(p.Bounds) {
		hi, hasHi = p.Bounds[i], true
	}
	return lo, hasLo, hi, hasHi, false
}

// PageWhere is the predicate of the rows of a page: the values of the
// column from lo, after it when after, through end, with its arguments,
// bound as :first and the next.
func (p *Plan) PageWhere(lo string, hasLo, after bool, end string, first int) (string, []string) {
	col := quote(p.Column)
	upper := col + " <= " + param(p.Type, first)
	if !hasLo {
		return upper, []string{end}
	}
	op := " >= "
	if after {
		op = " > "
	}
	return col + op + param(p.Type, first) + " AND " + col + " <= " + param(p.Type, first+1), []string{lo, end}
}

// PageEnd returns the last of the next rows values of the driver column of
// the plan from lo (after it when after; from the first without lo) and
// below hi (when hasHi), read in the order of its index: the end of the
// page of a slice. ok is false when no value is left.
func PageEnd(ctx context.Context, q interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}, p *Plan, lo string, hasLo, after bool, hi string, hasHi bool, rows int64,
) (end string, ok bool, err error) {
	col := quote(p.DriverColumn)
	var (
		conds []string
		args  []any
	)
	if hasLo {
		op := " >= "
		if after {
			op = " > "
		}
		args = append(args, lo)
		conds = append(conds, col+op+param(p.Type, len(args)))
	} else {
		conds = append(conds, col+" IS NOT NULL")
	}
	if hasHi {
		args = append(args, hi)
		conds = append(conds, col+" < "+param(p.Type, len(args)))
	}
	args = append(args, rows)
	query := fmt.Sprintf("SELECT %s FROM (SELECT MAX(c) c FROM (SELECT %s c FROM %s WHERE %s ORDER BY %s) WHERE ROWNUM <= :%d)",
		boundExpr(p.Type, "c"), col, p.Driver, strings.Join(conds, " AND "), col, len(args))
	var v sql.NullString
	if err := q.QueryRowContext(ctx, query, args...).Scan(&v); err != nil {
		return "", false, err
	}
	return v.String, v.Valid, nil
}

// Key is the text of the plan that parallelsnapshot.Digest covers.
func (p *Plan) Key() string {
	if p == nil {
		return "whole"
	}
	return p.Column + "\x00" + p.Type + "\x00" + strconv.FormatBool(p.Null) + "\x00" + strings.Join(p.Bounds, "\x00")
}

// kind is the family of a column type a range can bound: number, text or
// time, or "" for any other type.
func kind(dataType string) string {
	t := strings.ToUpper(dataType)
	switch {
	case t == "NUMBER" || t == "FLOAT" || t == "INTEGER" || t == "BINARY_DOUBLE" || t == "BINARY_FLOAT":
		return "NUMBER"
	case t == "VARCHAR2" || t == "NVARCHAR2" || t == "CHAR" || t == "NCHAR":
		return "TEXT"
	case t == "DATE":
		return "DATE"
	case strings.HasPrefix(t, "TIMESTAMP") && !strings.Contains(t, "TIME ZONE"):
		return "TIMESTAMP"
	}
	return ""
}

const (
	dateFormat      = "YYYY-MM-DD HH24:MI:SS"
	timestampFormat = "YYYY-MM-DD HH24:MI:SS.FF9"
)

// param converts bind n to the type of the column, so that the predicate
// compares it with the column as it is and an index of it can be used.
func param(typ string, n int) string {
	p := ":" + strconv.Itoa(n)
	switch typ {
	case "NUMBER":
		return "TO_NUMBER(" + p + ")"
	case "DATE":
		return "TO_DATE(" + p + ", '" + dateFormat + "')"
	case "TIMESTAMP":
		return "TO_TIMESTAMP(" + p + ", '" + timestampFormat + "')"
	}
	return p
}

// boundExpr is the text of a value of col, which param converts back.
func boundExpr(typ, col string) string {
	switch typ {
	case "NUMBER":
		return "TO_CHAR(" + col + ", 'TM9', 'NLS_NUMERIC_CHARACTERS=''.,''')"
	case "DATE":
		return "TO_CHAR(" + col + ", '" + dateFormat + "')"
	case "TIMESTAMP":
		return "TO_CHAR(" + col + ", '" + timestampFormat + "')"
	}
	return col
}

func quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// QualifiedName is "OWNER"."NAME".
func QualifiedName(owner, name string) string { return quote(owner) + "." + quote(name) }

// candidates returns the columns to try, in order: the requested ones, then
// those that cannot be NULL, then the others, each of a type a range bounds.
func (r Request) candidates() []Column {
	var out []Column
	seen := map[string]bool{}
	add := func(c Column) {
		if seen[c.Name] || kind(c.DataType) == "" {
			return
		}
		seen[c.Name] = true
		out = append(out, c)
	}
	for _, name := range r.Candidates {
		for _, c := range r.Columns {
			if c.Name == name || strings.EqualFold(c.Name, name) && !seen[c.Name] {
				add(c)
				break
			}
		}
	}
	for _, nullable := range []bool{false, true} {
		for _, c := range r.Columns {
			if c.Nullable == nullable {
				add(c)
			}
		}
	}
	if len(out) > maxExplains {
		out = out[:maxExplains]
	}
	return out
}

// Session prepares a planning or reading session: text compares as its
// bytes, as an index orders it, so that the ranges of the bounds, which the
// session orders, are those the predicates read.
func Session(ctx context.Context, conn *sql.Conn) error {
	for _, stmt := range []string{
		"ALTER SESSION SET NLS_SORT = BINARY",
		"ALTER SESSION SET NLS_COMP = BINARY",
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// Slice returns the plan that slices the object of r, or nil and why the
// object is read whole: no candidate column reaches an index of a base
// table of at least r.MinRows rows without scanning a large table for each
// slice. An error is one of the session; a failed EXPLAIN is a reason.
func Slice(ctx context.Context, conn *sql.Conn, r Request) (*Plan, string, error) {
	if r.Slices < 2 {
		return nil, "one slice", nil
	}
	cols := r.candidates()
	if len(cols) == 0 {
		return nil, "no column of a type a range bounds", nil
	}
	var reasons []string
	started := time.Now()
	var mode string
	// A missing V$DATABASE grant must not break an otherwise usable primary.
	// ORA-16000 below also switches to the read only path if mode is unknown.
	modeErr := conn.QueryRowContext(ctx, "SELECT OPEN_MODE FROM V$DATABASE").Scan(&mode)
	if ctx.Err() != nil {
		return nil, "", ctx.Err()
	}
	p := slicePlanner{readOnly: strings.HasPrefix(mode, "READ ONLY"), modeTime: time.Since(started)}
	defer func() {
		method := "explain plan"
		if p.readOnly {
			method = "read only cursor plan"
		}
		log.Info("oracle snapshot slice planning completed", zap.String("view", QualifiedName(r.Owner, r.Name)),
			zap.String("method", method), zap.Int("candidates", p.candidates), zap.Duration("duration", time.Since(started)),
			zap.Duration("modeTime", p.modeTime), zap.Duration("cursorOpenTime", p.cursorTime),
			zap.Duration("planTime", p.planTime), zap.Duration("boundsTime", p.boundsTime), zap.Bool("modeKnown", modeErr == nil))
	}()
	for _, c := range cols {
		typ := kind(c.DataType)
		steps, err := p.explain(ctx, conn, r, c, typ)
		if err != nil {
			if ctx.Err() != nil {
				return nil, "", ctx.Err()
			}
			return nil, "slice plan unavailable: " + err.Error(), nil
		}
		driver, reason := judge(steps, r.Slices)
		if driver == nil {
			reasons = append(reasons, c.Name+": "+reason)
			continue
		}
		if driver.rows < r.MinRows {
			return nil, fmt.Sprintf("%s reads %s by %s, which holds %d rows, fewer than %d",
				c.Name, driver.table, driver.column, driver.rows, r.MinRows), nil
		}
		boundsStart := time.Now()
		bounds, err := bounds(ctx, conn, driver, typ, r.Slices, r.SCN)
		if err != nil && r.SCN != 0 {
			// The capture user may read the View as of the SCN, not its
			// base table: bounds of now slice it all the same, only a
			// restart cannot tell them again (Digest).
			bounds, err = boundsNow(ctx, conn, driver, typ, r.Slices, err)
		}
		p.boundsTime += time.Since(boundsStart)
		if err != nil {
			return nil, "", errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle slice bounds")
		}
		return &Plan{
			Column: c.Name, Type: typ, Bounds: bounds, Null: c.Nullable,
			Driver: driver.table, DriverRows: driver.rows, DriverColumn: driver.column,
		}, "", nil
	}
	return nil, strings.Join(reasons, "; "), nil
}

// step is one operation of an explained plan, with the rows of the table it
// reads, -1 when its statistics do not count them.
type step struct {
	operation, options string
	owner, object      string
	access             string
	table              string
	rows               int64
}

type driver struct {
	table  string // "OWNER"."TABLE"
	column string // its column the slices bound
	rows   int64
}

const explainID = "VCDC_SLICE"

// explain explains the sliced query of r by c and returns its steps.
func explain(ctx context.Context, conn *sql.Conn, r Request, c Column, typ string) (_ []step, err error) {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	// The plan rows go to the session's PLAN_TABLE, and away with it.
	defer func() { _ = tx.Rollback() }()
	col := quote(c.Name)
	from, where := r.rangeRelation(c.Name, fmt.Sprintf("%s >= %s AND %s < %s", col, lowParam(typ), col, highParam(typ)))
	q := fmt.Sprintf("EXPLAIN PLAN SET STATEMENT_ID = '%s' FOR SELECT * FROM %s%s", explainID, from, where)
	if _, err := tx.ExecContext(ctx, q); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT p.OPERATION, NVL(p.OPTIONS, ' '), NVL(p.OBJECT_OWNER, ' '), NVL(p.OBJECT_NAME, ' '),
  NVL(p.ACCESS_PREDICATES, ' '), NVL(t.OWNER, NVL(i.TABLE_OWNER, ' ')), NVL(t.TABLE_NAME, NVL(i.TABLE_NAME, ' ')),
  NVL(NVL(t.NUM_ROWS, it.NUM_ROWS), -1)
 FROM PLAN_TABLE p
 LEFT JOIN ALL_TABLES t ON t.OWNER = p.OBJECT_OWNER AND t.TABLE_NAME = p.OBJECT_NAME AND p.OPERATION <> 'INDEX'
 LEFT JOIN ALL_INDEXES i ON i.OWNER = p.OBJECT_OWNER AND i.INDEX_NAME = p.OBJECT_NAME AND p.OPERATION = 'INDEX'
 LEFT JOIN ALL_TABLES it ON it.OWNER = i.TABLE_OWNER AND it.TABLE_NAME = i.TABLE_NAME
 WHERE p.STATEMENT_ID = :1 ORDER BY p.ID`, explainID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var steps []step
	for rows.Next() {
		var s step
		var tableOwner, tableName string
		if err := rows.Scan(&s.operation, &s.options, &s.owner, &s.object, &s.access, &tableOwner, &tableName, &s.rows); err != nil {
			return nil, err
		}
		s.options, s.access = strings.TrimSpace(s.options), strings.TrimSpace(s.access)
		if t := strings.TrimSpace(tableName); t != "" {
			s.table = QualifiedName(strings.TrimSpace(tableOwner), t)
		}
		steps = append(steps, s)
	}
	return steps, rows.Err()
}

const (
	lowBind  = ":VCDC_LO"
	highBind = ":VCDC_HI"
)

func lowParam(typ string) string  { return strings.Replace(param(typ, 0), ":0", lowBind, 1) }
func highParam(typ string) string { return strings.Replace(param(typ, 0), ":0", highBind, 1) }

// lowAccess finds the column an access predicate bounds from below by the
// low bind: `"A"."COL">=:VCDC_LO`, without the alias in a query of one
// table, maybe through a conversion of the bind, and `(+)` on the column of
// a table outer joined.
var lowAccess = regexp.MustCompile(`(?:"(?:[^"]|"")+"\.)?"((?:[^"]|"")+)"(\(\+\))?>=[A-Z_]*\(?` + lowBind + `\b`)

// judge returns the base table whose index range the low bind starts, the
// largest of them, or nil and why: no index access by the bind, or a table
// read in full whose rows, once for each slice, outnumber the driver's.
func judge(steps []step, slices int) (*driver, string) {
	var best *driver
	for _, s := range steps {
		if s.operation != "INDEX" || s.table == "" {
			continue
		}
		m := lowAccess.FindStringSubmatch(s.access)
		if m == nil || m[2] != "" {
			continue
		}
		if s.rows < 0 {
			return nil, "no statistics of " + s.table
		}
		if best == nil || s.rows > best.rows {
			best = &driver{table: s.table, column: strings.ReplaceAll(m[1], `""`, `"`), rows: s.rows}
		}
	}
	if best == nil {
		return nil, "no index range of a base table starts at the bound"
	}
	for _, s := range steps {
		if !fullScan(s) {
			continue
		}
		if s.rows < 0 {
			return nil, "no statistics of " + s.table + ", which the plan reads in full"
		}
		if s.rows*int64(slices) > best.rows {
			return nil, fmt.Sprintf("the plan reads %s (%d rows) in full for each slice", s.table, s.rows)
		}
	}
	return best, ""
}

func fullScan(s step) bool {
	switch s.operation {
	case "TABLE ACCESS", "MAT_VIEW ACCESS":
		return strings.HasPrefix(s.options, "FULL") || strings.HasPrefix(s.options, "STORAGE FULL")
	case "INDEX":
		return s.options == "FULL SCAN" || s.options == "FAST FULL SCAN" || s.options == "SKIP SCAN" ||
			s.options == "FULL SCAN (MIN/MAX)"
	}
	return false
}

func boundsNow(ctx context.Context, conn *sql.Conn, d *driver, typ string, n int, asOf error) ([]string, error) {
	b, err := bounds(ctx, conn, d, typ, n, 0)
	if err != nil {
		return nil, asOf
	}
	return b, nil
}

// bounds reads the values of the driver's column that start each of n
// equal shares of its rows, after the first, distinct and ascending.
func bounds(ctx context.Context, conn *sql.Conn, d *driver, typ string, n int, scn uint64) ([]string, error) {
	col := quote(d.column)
	from := d.table
	var args []any
	if scn != 0 {
		from += " AS OF SCN :2"
		args = append(args, scn)
	}
	q := fmt.Sprintf(`SELECT %s FROM (SELECT MIN(c) c, g FROM (SELECT %s c, NTILE(:1) OVER (ORDER BY %s) g FROM %s WHERE %s IS NOT NULL) GROUP BY g) ORDER BY g`,
		boundExpr(typ, "c"), col, col, from, col)
	rows, err := conn.QueryContext(ctx, q, append([]any{n}, args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	first := true
	for rows.Next() {
		var v sql.NullString
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		if first {
			first = false
			continue
		}
		if v.Valid && (len(out) == 0 || out[len(out)-1] != v.String) {
			out = append(out, v.String)
		}
	}
	return out, rows.Err()
}
