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

package oraclediff

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"go.uber.org/zap"
)

// A table keyed by row hash of rowRangeMinRows target rows or more is
// compared by ranges of its slice column, bounded by values of the target
// every rowRangeRows rows, in about rowRangeTarget ranges: each range of a
// View starts its plan anew.
const (
	rowRangeRows    = 20000
	rowRangeMinRows = 100000
	rowRangeTarget  = 200
)

// plainBound is a text bound whose order is alike in Oracle and TiDB: Oracle
// compares character values byte by byte.
var plainBound = regexp.MustCompile(`^[0-9A-Za-z]+$`)

// keyRange is a range of the values of the col-th column of a table keyed by
// row hash: from lo up to hi, nil being open, or NULL. Rows alike share their
// values, so each hash has all its rows in one range, which numbers them as
// the whole table does.
type keyRange struct {
	col int
	chunk
	null bool
	// targetOnly is a range of NULL of a column Oracle holds no NULL in.
	targetOnly bool
	// outside is set when a row read is not in the range by the order of
	// the comparison, which Oracle or TiDB ordered otherwise.
	outside bool
}

// check fails a value of the column outside the range.
func (rg *keyRange) check(d *types.Datum) error {
	inside := d.IsNull() == rg.null
	if inside && rg.lo != nil {
		c, err := compareDatums(d, rg.lo)
		if err != nil {
			return err
		}
		inside = c >= 0
	}
	if inside && rg.hi != nil {
		c, err := compareDatums(d, rg.hi)
		if err != nil {
			return err
		}
		inside = c < 0
	}
	if !inside {
		rg.outside = true
		return errors.ErrExternalSourceDiff.GenWithStackByArgs("a row read is outside its range of the slice column")
	}
	return nil
}

// tidbWhere selects the target rows of the range; all of them for nil.
func (rg *keyRange) tidbWhere(t *table) (string, []any, error) {
	if rg == nil {
		return "", nil, nil
	}
	col := t.cols[rg.col].target
	name := common.QuoteName(col.Name.O)
	if rg.null {
		return " WHERE " + name + " IS NULL", nil, nil
	}
	if rg.lo == nil && rg.hi == nil {
		return " WHERE " + name + " IS NOT NULL", nil, nil
	}
	var (
		conds []string
		args  []any
	)
	for _, b := range rg.bounds() {
		if b.d == nil {
			continue
		}
		v, err := tidbValue(col, *b.d)
		if err != nil {
			return "", nil, err
		}
		args = append(args, v)
		conds = append(conds, name+b.op+tidbOperand(col))
	}
	return where(conds), args, nil
}

// oracleWhere selects the Oracle rows of the range by the column itself,
// which the View reads through the index of its base column.
func (rg *keyRange) oracleWhere(t *table) (string, []any, error) {
	c := t.cols[rg.col]
	name := quoteOracle(c.source)
	if rg.null {
		return " WHERE " + name + " IS NULL", nil, nil
	}
	if rg.lo == nil && rg.hi == nil {
		return " WHERE " + name + " IS NOT NULL", nil, nil
	}
	var (
		conds []string
		args  []any
	)
	for _, b := range rg.bounds() {
		if b.d == nil {
			continue
		}
		v, err := oracleBind(c.oracleType, *b.d)
		if err != nil {
			return "", nil, err
		}
		args = append(args, v)
		operand, _ := oracleOperand(c.oracleType, len(args))
		conds = append(conds, name+b.op+operand)
	}
	return where(conds), args, nil
}

// compareRowKeyRanges compares a table keyed by row hash range by range of
// its slice column, and repairs each range with Fix, so that it holds the
// rows of one range at a time: it reports false where the table is to be
// compared whole instead. All ranges read the source as of one point: the
// SCN of asOf, or else the start of one read-only transaction, which a
// failed read starts again from the first range.
func (r *runner) compareRowKeyRanges(ctx context.Context, s *session, j *job) bool {
	t, res := j.table, j.result
	rule := r.rule(j.result.Source)
	if (t.rng != nil || len(t.filters) > 0) || len(r.o.ViewSlices) == 0 && !(t.view && r.o.ViewSlice != nil) && len(rule.SliceColumns) != 1 {
		return false
	}
	var rows int
	if err := r.o.TiDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+t.targetName()).Scan(&rows); err != nil {
		j.fail(errors.WrapError(errors.ErrMySQLQueryError, err))
		return true
	}
	if rows < rowRangeMinRows {
		return false
	}
	col, from := r.rangeColumn(ctx, j, rule)
	if col < 0 {
		return false
	}
	c := t.cols[col]
	bounds, err := r.rangeBounds(ctx, t, c, rows)
	if err != nil {
		j.fail(err)
		return true
	}
	if len(bounds) == 0 {
		return false
	}
	nullable := true
	err = r.withOracle(ctx, s, "describe "+t.source, func(conn *sql.Conn) error {
		var err error
		nullable, err = oracleNullable(ctx, conn, t.owner, t.name, c.source)
		return err
	})
	if err != nil {
		j.fail(err)
		return true
	}
	var ranges []*keyRange
	for _, ch := range chunks(bounds) {
		ranges = append(ranges, &keyRange{col: col, chunk: ch})
	}
	ranges = append(ranges, &keyRange{col: col, null: true, targetOnly: !nullable})
	start := time.Now()
	if t.asOf != "" {
		for _, rg := range ranges {
			err = r.withOracle(ctx, s.forTable(t), "compare "+t.source, func(conn *sql.Conn) error {
				return r.rowKeyRange(ctx, conn, j, rg)
			})
			if err != nil {
				break
			}
		}
	} else {
		err = r.withOracle(ctx, s.forTable(t), "compare "+t.source, func(conn *sql.Conn) error {
			// the ranges repaired keep their writes; the counts are those
			// of the last read
			res.OracleRows, res.TiDBRows, res.Missing, res.Extra, res.Changed = 0, 0, 0, 0, 0
			res.Remaining = 0
			return readOnly(ctx, conn, func() error {
				for _, rg := range ranges {
					if err := r.rowKeyRange(ctx, conn, j, rg); err != nil {
						return err
					}
				}
				return nil
			})
		})
	}
	if slices.ContainsFunc(ranges, func(rg *keyRange) bool { return rg.outside }) {
		// a row is repaired after the rows of its range were all read, so
		// no range repaired holds it
		log.Warn("oracle diff compares a table keyed by row hash whole: Oracle or TiDB ordered a row of its slice column otherwise",
			zap.String("source", t.source), zap.String("column", c.source), zap.Error(err))
		res.OracleRows, res.TiDBRows, res.Missing, res.Extra, res.Changed = 0, 0, 0, 0, 0
		res.Remaining = 0
		return false
	}
	if err != nil {
		j.fail(err)
		return true
	}
	log.Info("oracle diff compared a table keyed by row hash by ranges of its slice column",
		zap.String("source", t.source), zap.String("column", c.source), zap.String("columnFrom", from),
		zap.Int("ranges", len(ranges)), zap.Int64("oracleRows", res.OracleRows), zap.Duration("elapsed", time.Since(start)))
	return true
}

// rowKeyRange compares the rows of one range, and repairs them with Fix.
func (r *runner) rowKeyRange(ctx context.Context, conn *sql.Conn, j *job, rg *keyRange) error {
	t := j.table
	rk, err := r.rowKeyTarget(ctx, j, rg)
	if err != nil {
		return err
	}
	defer rk.closeMissing()
	if !rg.targetOnly {
		where, args, err := rg.oracleWhere(t)
		if err != nil {
			return err
		}
		err = t.readOracle(ctx, conn, where, args, func(row []types.Datum) error {
			r.oracleRows.Add(1)
			return rk.source(row)
		})
		if err != nil {
			return err
		}
	}
	return r.rowKeyRepair(ctx, j, rk)
}

// rangeColumn returns the offset in table.cols of the column a table keyed
// by row hash is compared by ranges of, and where it was named, or -1. The
// column is that of --view-slice-column, else the one the plan of a View
// slices it by (Options.ViewSlice), else the only slice column of the
// mapping. Its order must be alike in Oracle and TiDB: a number, or text,
// whose bounds are plain.
func (r *runner) rangeColumn(ctx context.Context, j *job, rule externalsource.TableRule) (int, string) {
	t, source := j.table, j.result.Source
	name, from := r.o.ViewSlices[source], "--view-slice-column"
	if name == "" {
		name = r.o.ViewSlices[""]
	}
	if name == "" && t.view && r.o.ViewSlice != nil {
		var err error
		if name, err = r.o.ViewSlice(ctx, rule); err != nil {
			log.Warn("oracle diff cannot tell the slice column of a View from its plan, it compares the View whole",
				zap.String("source", source), zap.Error(externalsource.RedactError(err)))
			return -1, ""
		}
		from = "plan"
	}
	if name == "" && len(rule.SliceColumns) == 1 {
		name, from = rule.SliceColumns[0], "mapping"
	}
	if name == "" {
		return -1, ""
	}
	for i, c := range t.cols {
		if strings.EqualFold(c.source, name) && (rangeOrdered(c) || r.o.Shards != nil && shardDateColumn(c)) {
			return i, from
		}
	}
	log.Info("oracle diff compares a table keyed by row hash whole: its slice column is no compared number or text",
		zap.String("source", source), zap.String("column", name), zap.String("columnFrom", from))
	return -1, ""
}

// Oracle DATE and a second-precision DATETIME preserve the same wall-clock
// boundaries. Keep this extension scoped to durable shards; timezone-bearing
// timestamps and fractional conversions need separate ordering guarantees.
func shardDateColumn(c *column) bool {
	return c.oracleType == "DATE" && c.target.GetType() == mysql.TypeDatetime && c.target.GetDecimal() == 0
}

// rule returns the mapping rule of a source.
func (r *runner) rule(source string) externalsource.TableRule {
	for _, rule := range r.o.Mapping.Tables {
		if rule.Source == source {
			return rule
		}
	}
	return externalsource.TableRule{}
}

// rangeOrdered reports whether Oracle and TiDB order the values of c alike,
// by the bounds of plainBound for text.
func rangeOrdered(c *column) bool {
	switch c.target.GetType() {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong, mysql.TypeNewDecimal:
		return decimalNumber(c.oracleType)
	case mysql.TypeVarchar, mysql.TypeVarString, mysql.TypeString:
		// A collation that folds case or pads spaces orders plain bounds
		// alike or not at all (rangeBounds takes them strictly ascending by
		// bytes), and a row the target places otherwise than Oracle stops
		// the ranges (keyRange): any collation does.
		switch strings.ToUpper(c.oracleType) {
		case "VARCHAR2", "NVARCHAR2":
			return true
		}
	}
	return false
}

// rangeBounds returns values of column c of the target of rows rows, about
// every rowRangeTarget-th of them in their order, strictly ascending: none
// when the target has no index that starts with c, or holds a text bound
// that is not plain.
func (r *runner) rangeBounds(ctx context.Context, t *table, c *column, rows int) ([]types.Datum, error) {
	wrap := func(err error) error { return errors.WrapError(errors.ErrMySQLQueryError, err) }
	col := c.target
	var indexes int
	if err := r.o.TiDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.STATISTICS "+
		"WHERE LOWER(TABLE_SCHEMA) = LOWER(?) AND LOWER(TABLE_NAME) = LOWER(?) AND LOWER(COLUMN_NAME) = LOWER(?) AND SEQ_IN_INDEX = 1",
		t.schema, t.targetTable, col.Name.O).Scan(&indexes); err != nil {
		return nil, wrap(err)
	}
	name := common.QuoteName(col.Name.O)
	if indexes == 0 {
		log.Warn("oracle diff compares a table keyed by row hash whole: index the slice column of its target to compare it by ranges",
			zap.String("source", t.source), zap.Int("rows", rows),
			zap.String("index", fmt.Sprintf("ALTER TABLE %s ADD INDEX idx_vcdc_slice (%s)", t.targetName(), name)))
		return nil, nil
	}
	step := max(rowRangeRows, rows/rowRangeTarget)
	if r.o.Shards != nil {
		// Durable SCN shards use the requested recovery granularity. Ordinary
		// comparisons retain their existing range sizing.
		step = r.o.ChunkRows
		if step <= 0 {
			return nil, nil
		}
	}
	first := fmt.Sprintf("SELECT %s FROM %s WHERE %s IS NOT NULL ORDER BY %s LIMIT 1 OFFSET %d",
		name, t.targetName(), name, name, step-1)
	next := fmt.Sprintf("SELECT %s FROM %s WHERE %s > %s ORDER BY %s LIMIT 1 OFFSET %d",
		name, t.targetName(), name, tidbOperand(col), name, step-1)
	text := !decimalNumber(c.oracleType) && !shardDateColumn(c)
	var bounds []types.Datum
	for {
		var (
			value sql.NullString
			err   error
		)
		if len(bounds) == 0 {
			err = r.o.TiDB.QueryRowContext(ctx, first).Scan(&value)
		} else {
			var last any
			if last, err = tidbValue(col, bounds[len(bounds)-1]); err != nil {
				return nil, err
			}
			err = r.o.TiDB.QueryRowContext(ctx, next, last).Scan(&value)
		}
		if errors.Is(err, sql.ErrNoRows) {
			return bounds, nil
		}
		if err != nil {
			return nil, wrap(err)
		}
		if !value.Valid || text && !plainBound.MatchString(value.String) {
			log.Info("oracle diff compares a table keyed by row hash whole: Oracle may order the values of its slice column otherwise",
				zap.String("source", t.source), zap.String("column", c.source))
			return nil, nil
		}
		d, err := c.datum(t.tidbConv, externalsource.Column{Name: c.source, Value: value.String})
		if err != nil {
			return nil, err
		}
		if len(bounds) > 0 {
			if cmp, err := compareDatums(&d, &bounds[len(bounds)-1]); err != nil || cmp <= 0 {
				return nil, err
			}
		}
		bounds = append(bounds, d)
	}
}

// oracleNullable reports whether a column of an Oracle table or View may
// hold NULL.
func oracleNullable(ctx context.Context, conn *sql.Conn, owner, name, column string) (bool, error) {
	var nullable string
	err := conn.QueryRowContext(ctx, `SELECT NULLABLE FROM ALL_TAB_COLS WHERE OWNER = :1 AND TABLE_NAME = :2 AND COLUMN_NAME = :3`,
		owner, name, column).Scan(&nullable)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	return nullable != "N", oracleError(err, "describe "+owner+"."+name)
}

// readOnly runs fn in a read-only transaction of conn: every query of it
// reads the database as of the start of the transaction.
func readOnly(ctx context.Context, conn *sql.Conn, fn func() error) error {
	if _, err := conn.ExecContext(ctx, "SET TRANSACTION READ ONLY"); err != nil {
		return oracleError(err, "start a read-only transaction")
	}
	err := fn()
	if _, endErr := conn.ExecContext(context.WithoutCancel(ctx), "COMMIT"); endErr != nil && err == nil {
		err = oracleError(endErr, "end a read-only transaction")
	}
	return err
}
