// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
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

package tablediff

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/oracle"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	"go.uber.org/zap"
)

// column is a compared target column and the source column that feeds it.
type column struct {
	source Column
	target *model.ColumnInfo
	// pg is the target column in the catalog of a target that is not
	// MySQL compatible.
	pg *sqltarget.TargetColumn
	// numberBits marks a BIT column whose target values are read as their
	// number (YashanDB).
	numberBits bool
	// exact marks a time column (Column.CutsTime or Column.Offset) whose
	// target column holds text: the applier writes the source text whole,
	// which compares as it is and loses nothing.
	exact bool
}

// table compares one mapped source table with its target table.
type table struct {
	filters     []columnFilter
	keyedWrites bool
	exchange    *externalsource.ExchangeType
	managed     bool
	// targetManaged reports the platform-managed target columns, which a
	// row hash leaves out; nil when the rule has none.
	targetManaged func(name string) bool
	// targetCols are the columns of a target table keyed by
	// externalsource.RowKeyColumn, the rowKey-th, which no source column
	// feeds; nil for a table with a key of its rows (rowkey.go).
	targetCols  []*model.ColumnInfo
	rowKey      int
	source      string
	schema      string
	targetTable string
	// sourceName names the source database in messages.
	sourceName string
	cols       []*column
	// lobValues writes the contents of large objects into fix files and
	// repair logs (Options.LOBValues).
	lobValues bool
	// keys are the offsets in cols of the target handle key columns, in
	// key order.
	keys []int
	// unordered compares the one whole-table chunk as a set. It is reserved
	// for source objects that cannot be split by key ranges.
	unordered bool
	// src is the table as the source reads it: the columns of cols.
	src *Table
	// uncompared are the source columns, not ignored by the rule, that the
	// target table lacks, as after a column was added in the source.
	uncompared []string
	// cuts is set when a column cuts its values (Column.CutsTime) or drops
	// their offsets (Column.Offset).
	cuts bool
	// structure lists how the target differs from the source structure.
	structure []string
	// Source values are text in the formats of the applier's snapshot; TiDB
	// values are the column bytes.
	sourceConv, tidbConv *externalsource.Converter
	// sql is set for a target that is not MySQL compatible.
	sql *sqlTarget
	// rng bounds the compared rows by rngCol (Options.Ranges), on both
	// sides; a scan of the keys keeps them.
	rng    *Bound
	rngCol *column
}

// bound turns a Range into a Bound of the source column it names, and
// returns the column.
func (t *table) bound(rg Range) (*Bound, *column, error) {
	for _, c := range t.cols {
		if !strings.EqualFold(c.source.Name, rg.Column) {
			continue
		}
		b := &Bound{Col: c.source}
		for _, side := range []struct {
			text string
			d    **types.Datum
		}{{rg.From, &b.Lo}, {rg.To, &b.Hi}} {
			if side.text == "" {
				continue
			}
			d, err := c.datum(t.sourceConv, sql.NullString{String: side.text, Valid: true}, true)
			if err != nil {
				return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
					fmt.Sprintf("bound %q of column %s of %s", side.text, rg.Column, t.source))
			}
			*side.d = &d
		}
		return b, c, nil
	}
	return nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
		"%s has no compared column %s to bound its rows by", t.source, rg.Column))
}

// newTable pairs the source columns with the target columns. Every column
// the applier writes is compared, and rows are matched by the handle key
// the applier writes them by.
func newTable(src Source, source string, rule *externalsource.ResolvedRule,
	target *externalsource.TargetTable, described *Table,
) (*table, error) {
	if described == nil || len(described.Columns) == 0 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("%s does not exist or is not visible to the %s user", source, src.Name()))
	}
	t := &table{
		source: source, schema: rule.TargetSchema, targetTable: rule.TargetTable, sourceName: src.Name(),
		sourceConv: externalsource.NewConverter(src.BinaryEncoding()),
		tidbConv:   externalsource.NewConverter(externalsource.BinaryRaw),
	}
	t.sourceConv.ExactNumbers = described.ExactNumbers
	if err := rule.ValidateTarget(target); err != nil {
		return nil, err
	}
	t.keyedWrites = externalsource.HasSecondaryUniqueKey(target)
	t.managed = rule.ExchangeType != nil || len(rule.IgnoreTargetColumns) > 0
	if t.managed {
		t.targetManaged = rule.TargetManaged
	}
	if rule.ExchangeType != nil {
		x := *rule.ExchangeType
		off, _ := target.ColumnOffset(strings.ToUpper(strings.TrimSpace(x.Column)))
		x.Column = target.Info.GetColumns()[off].Name.O
		t.exchange = &x
	}
	targetCols := target.Info.GetColumns()
	fed := make([]bool, len(targetCols))
	for _, sc := range described.Columns {
		dst, ignore := rule.TargetColumn(sc.Name)
		if ignore {
			continue
		}
		off, ok := target.ColumnOffset(dst)
		if !ok {
			// the target has no values of it (uncompared)
			t.uncompared = append(t.uncompared, sc.Name)
			continue
		}
		if rule.TargetManaged(targetCols[off].Name.O) {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("source column maps to platform-managed target column " + targetCols[off].Name.O)
		}
		if targetCols[off].IsGenerated() {
			continue
		}
		exact := (sc.CutsTime || sc.Offset) && target.StoresText(dst)
		t.cuts = t.cuts || (sc.CutsTime || sc.Offset) && !exact
		t.cols = append(t.cols, &column{source: sc, target: targetCols[off], exact: exact})
		fed[off] = true
	}
	rowKey, isRowKey := externalsource.RowKeyOffset(target)
	if isRowKey {
		if t.sql != nil {
			return nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(t.targetName(), fmt.Sprintf(
				"it is keyed by %s, which is compared on TiDB targets only", externalsource.RowKeyColumn))
		}
		t.targetCols, t.rowKey = targetCols, rowKey
	}
	for i, col := range targetCols {
		if !col.IsGenerated() && !fed[i] && !(isRowKey && i == rowKey) && !rule.TargetManaged(col.Name.O) {
			return nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(t.targetName(),
				fmt.Sprintf("column %s has no column in %s %s", col.Name.O, src.Name(), source))
		}
	}
	for _, id := range target.Info.GetOrderedHandleKeyColumnIDs() {
		if isRowKey {
			break
		}
		k := -1
		for i, c := range t.cols {
			if c.target.ID == id {
				k = i
			}
		}
		if k < 0 {
			return nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(t.targetName(),
				"a generated column is part of the key")
		}
		if t.cols[k].source.CutsTime {
			// Source rows whose keys differ in the cut digits would match one
			// target row, and a source row could not be read again by the key
			// the target holds.
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"%s: key column %s has type %s, whose values the applier writes cut to microseconds: rows cannot be "+
					"compared by key; key the target by other columns", source, t.cols[k].source.Name, t.cols[k].source.Type))
		}
		if !described.Unordered {
			if err := src.CheckKey(t.cols[k].source); err != nil {
				return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, fmt.Sprintf(
					"%s: key column %s has type %s, which cannot be compared by key", source, t.cols[k].source.Name, t.cols[k].source.Type))
			}
		}
		t.keys = append(t.keys, k)
	}
	t.unordered = described.Unordered
	t.src = &Table{Source: source, Key: t.keys, Info: described.Info}
	for _, c := range t.cols {
		t.src.Columns = append(t.src.Columns, c.source)
	}
	return t, nil
}

// keysOnly returns the table with its key columns alone, which the source
// and TiDB read from the key index.
func (t *table) keysOnly() *table {
	k := *t
	k.cols, k.keys, k.cuts = nil, nil, false
	k.src = &Table{Source: t.src.Source, Info: t.src.Info, Unordered: t.src.Unordered, ExactNumbers: t.src.ExactNumbers}
	for i, off := range t.keys {
		c := t.cols[off]
		k.cols = append(k.cols, c)
		k.keys = append(k.keys, i)
		k.cuts = k.cuts || (c.source.CutsTime || c.source.Offset) && !c.exact
		k.src.Columns = append(k.src.Columns, c.source)
	}
	k.src.Key = k.keys
	return &k
}

// keyDatums converts keys, given as the source columns and values of the
// key columns, to the target key datums of the rows.
func (t *table) keyDatums(keys [][]externalsource.Column) ([][]types.Datum, error) {
	out := make([][]types.Datum, 0, len(keys))
	for _, key := range keys {
		datums := make([]types.Datum, len(t.keys))
		for i, off := range t.keys {
			c := t.cols[off]
			found := false
			for _, v := range key {
				if strings.EqualFold(v.Name, c.source.Name) {
					d, err := c.datum(t.sourceConv, sql.NullString{String: v.Value, Valid: !v.Null}, true)
					if err != nil {
						return nil, err
					}
					datums[i], found = d, true
					break
				}
			}
			if !found {
				return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
					"%s: the keys to compare lack the key column %s of the target", t.source, c.source.Name))
			}
		}
		out = append(out, datums)
	}
	return out, nil
}

// tidbOperand returns the TiDB expression of a key bind variable. A decimal
// is cast: TiDB compares a DECIMAL column and a string as doubles.
func tidbOperand(col *model.ColumnInfo) string {
	if col.GetType() == mysql.TypeNewDecimal {
		return fmt.Sprintf("CAST(? AS DECIMAL(%d,%d))", col.GetFlen(), col.GetDecimal())
	}
	return "?"
}

// tidbValue returns a value of a target column as a driver argument. TiDB
// converts decimal and time text exactly.
func tidbValue(col *model.ColumnInfo, d types.Datum) (any, error) {
	switch d.Kind() {
	case types.KindNull:
		return nil, nil
	case types.KindInt64:
		return d.GetInt64(), nil
	case types.KindUint64:
		return d.GetUint64(), nil
	case types.KindFloat32:
		// TiDB compares a FLOAT as the double of its value.
		return float64(d.GetFloat32()), nil
	case types.KindFloat64:
		return d.GetFloat64(), nil
	case types.KindBinaryLiteral, types.KindMysqlBit:
		return []byte(d.GetBinaryLiteral()), nil
	case types.KindString, types.KindBytes:
		if col.GetCharset() == charset.CharsetBin {
			return d.GetBytes(), nil
		}
		return d.GetString(), nil
	}
	s, err := d.ToString()
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "format column "+col.Name.O)
	}
	return s, nil
}

func (t *table) targetName() string {
	if t.sql != nil {
		return t.quote(t.schema) + "." + t.quote(t.targetTable)
	}
	return common.QuoteSchema(t.schema, t.targetTable)
}

// tidbSelect reads the compared columns of the target rows matching where,
// in key order: strings by their bytes.
func (t *table) tidbSelect(where string) string {
	names := make([]string, len(t.cols))
	exprs := make([]string, len(t.cols))
	for i, c := range t.cols {
		names[i] = t.quote(c.target.Name.O)
		exprs[i] = t.selectExpr(c)
	}
	keys := make([]string, len(t.keys))
	for i, k := range t.keys {
		keys[i] = t.keyExpr(t.cols[k])
		if t.sql == nil && !sortsByBytes(t.cols[k].target) {
			keys[i] = "CAST(" + names[k] + " AS BINARY)"
		}
	}
	if t.exchange.DeletesSoftly() {
		exprs = append(exprs, t.quote(t.exchange.Column))
	}
	return "SELECT " + strings.Join(exprs, ", ") + " FROM " + t.targetName() + where +
		" ORDER BY " + strings.Join(keys, ", ")
}

// sortsByBytes reports whether TiDB sorts a column as the bytes of its
// values: every column but a string one of a collation such as
// utf8mb4_general_ci.
func sortsByBytes(col *model.ColumnInfo) bool {
	if !types.IsString(col.GetType()) {
		return true
	}
	coll := col.GetCollate()
	return coll == "" || coll == charset.CollationBin || strings.HasSuffix(coll, "_bin")
}

// chunk is a range of the leading key column; a nil bound is open.
type chunk struct {
	lo, hi *types.Datum
}

// chunks splits the leading key column at bounds.
func chunks(bounds []types.Datum) []chunk {
	cs := make([]chunk, 0, len(bounds)+1)
	var lo *types.Datum
	for i := range bounds {
		cs = append(cs, chunk{lo: lo, hi: &bounds[i]})
		lo = &bounds[i]
	}
	return append(cs, chunk{lo: lo})
}

func (t *table) tidbRange(c chunk) (string, []any, error) {
	leadCol := t.cols[t.keys[0]]
	var conds []string
	var args []any
	for _, b := range []struct {
		op string
		d  *types.Datum
	}{{" >= ", c.lo}, {" < ", c.hi}} {
		if b.d == nil {
			continue
		}
		v, err := t.arg(leadCol, *b.d)
		if err != nil {
			return "", nil, err
		}
		args = append(args, v)
		conds = append(conds, t.keyExpr(leadCol)+b.op+t.operand(leadCol))
	}
	if t.rng != nil {
		col := t.rngCol
		for _, b := range t.rng.Bounds() {
			if b.D == nil {
				continue
			}
			v, err := t.arg(col, *b.D)
			if err != nil {
				return "", nil, err
			}
			args = append(args, v)
			conds = append(conds, t.quote(col.target.Name.O)+b.Op+t.operand(col))
		}
	}
	filters, err := t.targetFilters(&args)
	if err != nil {
		return "", nil, err
	}
	conds = append(conds, filters...)
	return where(conds), args, nil
}

// tidbKeys selects the target rows of keys.
func (t *table) tidbKeys(keys [][]types.Datum) (string, []any, error) {
	cols := make([]string, len(t.keys))
	operands := make([]string, len(t.keys))
	for i, k := range t.keys {
		cols[i] = t.quote(t.cols[k].target.Name.O)
		operands[i] = t.operand(t.cols[k])
	}
	var args []any
	tuples := make([]string, len(keys))
	for i, key := range keys {
		for j := range t.keys {
			v, err := t.arg(t.cols[t.keys[j]], key[j])
			if err != nil {
				return "", nil, err
			}
			args = append(args, v)
		}
		tuples[i] = tuple(operands)
		if t.is(targetTSQL) && len(t.keys) > 1 {
			conds := make([]string, len(t.keys))
			for j := range t.keys {
				conds[j] = cols[j] + " = " + operands[j]
			}
			tuples[i] = "(" + strings.Join(conds, " AND ") + ")"
		}
	}
	if t.is(targetTSQL) && len(t.keys) > 1 {
		// T-SQL has no row value IN.
		return " WHERE " + strings.Join(tuples, " OR "), args, nil
	}
	return " WHERE " + tuple(cols) + " IN (" + strings.Join(tuples, ", ") + ")", args, nil
}

func tuple(parts []string) string {
	if len(parts) == 1 {
		return parts[0]
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

func where(conds []string) string {
	if len(conds) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(conds, " AND ")
}

// readSource reads the source rows that q selects, in key order. cut and
// offsets, when not nil, count by column the values that lost digits
// (Column.CutsTime) and their offsets (Column.Offset).
func (t *table) readSource(ctx context.Context, s Session, q Query, cut, offsets []int64,
	fn func([]types.Datum) error,
) error {
	return s.Read(ctx, t.src, q, func(vals []sql.NullString) error {
		if cut != nil {
			for i, c := range t.cols {
				if !vals[i].Valid || c.exact {
					continue
				}
				text := vals[i].String
				if c.source.Offset {
					var moved bool
					if text, moved = atZone(text, t.sourceConv.Location); moved {
						offsets[i]++
					}
				}
				if c.source.CutsTime {
					if _, lost := cutMicroseconds(text); lost {
						cut[i]++
					}
				}
			}
		}
		row, err := t.row(t.sourceConv, vals)
		if err != nil {
			return err
		}
		return fn(row)
	})
}

// The target rows of a chunk are read a page at a time, in key order. One
// query over a whole table of wide rows keeps more than the per-query memory
// quota of TiDB (error 8175) while the comparison waits for the source: TiDB
// holds the rows decoded, several times their text. A page is sized by the
// text of the rows read before it.
const (
	tidbPageBytes     = 4 << 20
	tidbFirstPageRows = 1024
	tidbMinPageRows   = 64
	tidbMaxPageRows   = 50000
)

// readTiDBChunk reads the target rows of a chunk in key order, a page at a
// time. A page that exceeds the memory quota of TiDB is read again with half
// the rows. A key that TiDB sorts by its bytes only after a cast would scan
// the table for every page: such a table is read in one query.
func (t *table) readTiDBChunk(ctx context.Context, db *sql.DB, c chunk, fn func([]types.Datum) error) error {
	where, args, err := t.tidbRange(c)
	if err != nil {
		return err
	}
	for _, k := range t.keys {
		if !t.sortsByBytes(t.cols[k].target) {
			return t.readTiDB(ctx, db, where, args, fn)
		}
	}
	pageRows := tidbFirstPageRows
	var after []types.Datum
	for {
		pageWhere, pageArgs := where, args
		if after != nil {
			cond, condArgs, err := t.tidbAfter(after)
			if err != nil {
				return err
			}
			if pageWhere == "" {
				pageWhere = " WHERE " + cond
			} else {
				pageWhere += " AND " + cond
			}
			pageArgs = append(append([]any(nil), args...), condArgs...)
		}
		var (
			page  [][]types.Datum
			bytes int
		)
		err := t.queryTiDB(ctx, db, t.limit(t.tidbSelect(pageWhere), pageRows), pageArgs,
			func(row []types.Datum, size int) error {
				page = append(page, row)
				bytes += size
				return nil
			})
		if err != nil {
			if memoryQuotaExceeded(err) && pageRows > tidbMinPageRows {
				pageRows = max(tidbMinPageRows, pageRows/2)
				log.Warn("table diff reads smaller pages of the target after TiDB exceeded the memory quota of a query",
					zap.String("table", t.targetName()), zap.Int("pageRows", pageRows))
				continue
			}
			return err
		}
		for _, row := range page {
			if err := fn(row); err != nil {
				return err
			}
		}
		if len(page) < pageRows {
			return nil
		}
		after = t.key(page[len(page)-1])
		for i, d := range after {
			if d.IsNull() {
				return errors.ErrExternalSourceDiff.GenWithStackByArgs(fmt.Sprintf(
					"read %s: key column %s holds NULL: rows cannot be matched by key", t.targetName(), t.cols[t.keys[i]].target.Name.O))
			}
		}
		pageRows = min(tidbMaxPageRows, max(tidbMinPageRows, tidbPageBytes*len(page)/max(bytes, 1)))
	}
}

// tidbAfter selects the target rows whose key follows key.
func (t *table) tidbAfter(key []types.Datum) (string, []any, error) {
	cols := make([]string, len(t.keys))
	operands := make([]string, len(t.keys))
	args := make([]any, len(t.keys))
	for i, k := range t.keys {
		cols[i], operands[i] = t.keyExpr(t.cols[k]), t.operand(t.cols[k])
		v, err := t.arg(t.cols[k], key[i])
		if err != nil {
			return "", nil, err
		}
		args[i] = v
	}
	if !t.rowValueOrder() && len(cols) > 1 {
		return expandAfter(cols, operands, args)
	}
	return tuple(cols) + " > " + tuple(operands), args, nil
}

// expandAfter spells (a, b) > (x, y) as a > x OR (a = x AND b > y), for a
// target without row value comparisons.
func expandAfter(cols, operands []string, args []any) (string, []any, error) {
	var (
		ors     []string
		outArgs []any
	)
	for i := range cols {
		conds := make([]string, 0, i+1)
		for j := 0; j < i; j++ {
			conds = append(conds, cols[j]+" = "+operands[j])
			outArgs = append(outArgs, args[j])
		}
		conds = append(conds, cols[i]+" > "+operands[i])
		outArgs = append(outArgs, args[i])
		ors = append(ors, "("+strings.Join(conds, " AND ")+")")
	}
	return "(" + strings.Join(ors, " OR ") + ")", outArgs, nil
}

// readTiDB reads the target rows matching where in key order.
func (t *table) readTiDB(ctx context.Context, db *sql.DB, where string, args []any,
	fn func([]types.Datum) error,
) error {
	return t.queryTiDB(ctx, db, t.tidbSelect(where), args, func(row []types.Datum, _ int) error { return fn(row) })
}

// queryTiDB runs a query of tidbSelect and hands over every row with the
// length of its text.
func (t *table) queryTiDB(ctx context.Context, db *sql.DB, query string, args []any,
	fn func(row []types.Datum, size int) error,
) error {
	wrap := func(err error) error { return errors.WrapError(errors.ErrMySQLQueryError, err) }
	rows, err := db.QueryContext(ctx, t.rebind(query), args...)
	if err != nil {
		return wrap(err)
	}
	defer rows.Close()
	width := len(t.cols)
	if t.exchange.DeletesSoftly() {
		width++
	}
	vals := make([]sql.NullString, width)
	ptrs := make([]any, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return wrap(err)
		}
		row, err := t.row(t.tidbConv, vals[:len(t.cols)])
		if err != nil {
			return err
		}
		size := 0
		for _, v := range vals {
			size += len(v.String)
		}
		if t.exchange.DeletesSoftly() {
			v := vals[len(t.cols)]
			flag := types.NewDatum(nil)
			if v.Valid {
				flag = types.NewStringDatum(v.String)
			}
			row = append(row, flag)
		}
		if err := fn(row, size); err != nil {
			return err
		}
	}
	return wrap(rows.Err())
}

// write applies a batch of differences to the target in one transaction:
// DELETE for the rows that only TiDB has, REPLACE with the source values for
// the others.
func (t *table) write(ctx context.Context, db *sql.DB, diffs []*difference) error {
	if t.managed {
		return t.writeManaged(ctx, db, diffs)
	}
	var gone, rows [][]types.Datum
	for _, d := range diffs {
		if d.kind == extra {
			gone = append(gone, d.key)
		} else {
			rows = append(rows, d.source)
		}
	}
	type statement struct {
		sql  string
		args []any
	}
	var stmts []statement
	if t.sql != nil {
		// No REPLACE: the rows written are deleted by key first.
		for _, row := range rows {
			gone = append(gone, t.key(row))
		}
	}
	if len(gone) > 0 {
		where, args, err := t.tidbKeys(gone)
		if err != nil {
			return err
		}
		stmts = append(stmts, statement{"DELETE FROM " + t.targetName() + where, args})
	}
	// A key batch can still contain wide rows. Split REPLACE statements by
	// both payload size and placeholder count while committing the batch as
	// one transaction.
	for start := 0; start < len(rows); {
		end, size := start, int64(0)
		for end < len(rows) && (end == start || size+rowBytes(rows[end]) <= replaceBytes) &&
			(end-start+1)*len(t.cols) <= t.maxParams() && end-start < t.maxRows() {
			size += rowBytes(rows[end])
			end++
		}
		stmt, args, err := t.replaceRows(rows[start:end])
		if err != nil {
			return err
		}
		stmts = append(stmts, statement{stmt, args})
		start = end
	}
	wrap := func(err error) error { return errors.WrapError(errors.ErrMySQLTxnError, err) }
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return wrap(err)
	}
	for _, s := range stmts {
		if _, err := tx.ExecContext(ctx, t.rebind(s.sql), s.args...); err != nil {
			_ = tx.Rollback()
			return wrap(err)
		}
	}
	return wrap(tx.Commit())
}

// replaceRows writes source rows into the target with one statement.
func (t *table) replaceRows(rows [][]types.Datum) (string, []any, error) {
	names := make([]string, len(t.cols))
	marks := make([]string, len(t.cols))
	for i, c := range t.cols {
		names[i] = t.quote(c.target.Name.O)
		marks[i] = t.valueOperand(c)
	}
	tuples := make([]string, len(rows))
	args := make([]any, 0, len(rows)*len(t.cols))
	for i, row := range rows {
		tuples[i] = "(" + strings.Join(marks, ", ") + ")"
		for j, c := range t.cols {
			v, err := t.arg(c, row[j])
			if err != nil {
				return "", nil, err
			}
			args = append(args, v)
		}
	}
	if t.is(targetOracle) {
		// Oracle has no multi-row VALUES.
		var b strings.Builder
		b.WriteString("INSERT ALL")
		for _, tuple := range tuples {
			b.WriteString(" INTO " + t.targetName() + " (" + strings.Join(names, ", ") + ") VALUES " + tuple)
		}
		b.WriteString(" SELECT 1 FROM DUAL")
		return b.String(), args, nil
	}
	verb := "REPLACE INTO "
	if t.sql != nil {
		verb = "INSERT INTO "
	}
	return verb + t.targetName() + " (" + strings.Join(names, ", ") + ") VALUES " +
		strings.Join(tuples, ", "), args, nil
}

const (
	replaceBytes      = 16 << 20
	replaceParameters = 60000
)

func rowBytes(row []types.Datum) int64 {
	var n int64
	for i := range row {
		switch row[i].Kind() {
		case types.KindNull:
		case types.KindString, types.KindBytes:
			n += int64(len(row[i].GetBytes()))
		default:
			n += 8
		}
	}
	return n
}

// row converts the values of one row read from either side.
func (t *table) row(conv *externalsource.Converter, vals []sql.NullString) ([]types.Datum, error) {
	if len(vals) != len(t.cols) {
		return nil, errors.ErrExternalSourceDiff.GenWithStackByArgs(
			fmt.Sprintf("read %d values of %s, which has %d compared columns", len(vals), t.source, len(t.cols)))
	}
	row := make([]types.Datum, len(t.cols))
	for i, c := range t.cols {
		d, err := c.datum(conv, vals[i], conv == t.sourceConv)
		if err != nil {
			return nil, err
		}
		if c.pg != nil && c.pg.Type.Kind == ir.KindUUID && d.Kind() == types.KindString {
			// A UUID has no case: SQL Server writes it in upper case,
			// PostgreSQL in lower case.
			d.SetString(strings.ToLower(d.GetString()), c.target.GetCollate())
		}
		if t.is(targetOracle) && c.pg != nil &&
			(c.pg.Type.Kind == ir.KindString || c.pg.Type.Kind == ir.KindBytes && (!t.yashan() || c.pg.HexBytes)) &&
			!d.IsNull() && len(d.GetBytes()) == 0 {
			if dialect, ok := t.sql.dialect.(*oracle.Dialect); ok {
				if err := dialect.ValidateNonNullEmpty(c.pg); err != nil {
					return nil, err
				}
			}
			// Oracle stores an empty string as NULL; YashanDB keeps empty
			// bytes, but not as hex text.
			d.SetNull()
		}
		if c.pg != nil && (c.pg.Type.Kind == ir.KindTime || c.pg.Type.Kind == ir.KindInterval) && d.Kind() == types.KindString {
			// A time compares without the zeros that end its fraction: a
			// PostgreSQL interval prints none, a source TIME(3) three.
			d.SetString(trimFraction(d.GetString()), c.target.GetCollate())
		}
		if c.pg != nil && c.pg.Type.Kind == ir.KindJSON && !d.IsNull() {
			// A JSON document compares by its value: jsonb and YashanDB
			// spell the same one differently.
			if j, err := types.ParseBinaryJSONFromString(string(d.GetBytes())); err == nil {
				d.SetString(j.String(), c.target.GetCollate())
			}
		}
		if c.pg != nil && d.Kind() == types.KindString && (c.pg.Type.Kind == ir.KindDecimal || decimalSource(c.source.Type)) {
			// A number the target holds as text, such as an unconstrained
			// numeric, compares by its value: 1.50 and 1.5 are equal.
			n := canonicalNumber(d.GetString())
			if t.is(targetOracle) && t.sql.dialect.Name() != "Oracle" &&
				c.pg.Type.Kind == ir.KindDecimal && c.pg.Type.Precision == 0 {
				// Keep legacy comparison semantics for other Oracle-compatible targets.
				n = roundSignificant(n, oracleNumberDigits)
			}
			d.SetString(n, c.target.GetCollate())
		}
		row[i] = d
	}
	return row, nil
}

// datum converts a value read from either side to a datum of the target
// column. TiDB drops the trailing spaces of CHAR values that sources pad, so
// they are dropped on both sides. A YEAR read as the number 0 is the year
// 0000, which the text "0" would convert to 2000. source marks a value read
// from the source.
func (c *column) datum(conv *externalsource.Converter, v sql.NullString, source bool) (types.Datum, error) {
	if c.target.GetType() == mysql.TypeYear && v.Valid && v.String == "0" {
		v.String = "0000"
	}
	if c.source.Offset && v.Valid && source && !c.exact {
		v.String, _ = atZone(v.String, conv.Location)
	}
	if c.source.CutsTime && v.Valid && !c.exact {
		text, cut := cutMicroseconds(v.String)
		if source && cut && c.source.RejectTimePrecisionLoss {
			return types.Datum{}, errors.ErrExternalSourcePrecisionLoss.GenWithStackByArgs(fmt.Sprintf(
				"column %s (%s): value %q has more than six fractional digits; manual confirmation required before changing the target mapping",
				c.source.Name, c.source.Type, v.String))
		}
		v.String = text
	}
	bits := source && c.source.Bits
	if !source && c.numberBits && v.Valid {
		n, err := strconv.ParseUint(v.String, 10, 64)
		if err != nil {
			return types.Datum{}, errors.WrapError(errors.ErrExternalSourceDiff, err, "BIT value "+v.String)
		}
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], n)
		v.String, bits = string(b[:]), true
	}
	d, err := conv.Datum(c.target, externalsource.Column{
		Name: c.source.Name, Value: v.String, Null: !v.Valid,
		Bits: bits,
	})
	if err != nil {
		return d, err
	}
	if c.target.GetType() == mysql.TypeString && c.target.GetCharset() != charset.CharsetBin && d.Kind() == types.KindString {
		d.SetString(strings.TrimRight(d.GetString(), " "), c.target.GetCollate())
	}
	return d, nil
}

// cutMicroseconds cuts the fraction of seconds of a time text to six
// digits, and reports whether a digit it cut was not zero.
func cutMicroseconds(text string) (string, bool) {
	dot := strings.LastIndexByte(text, '.')
	if dot < 0 || len(text)-dot-1 <= 6 {
		return text, false
	}
	rest := text[dot+1+6:]
	if strings.Trim(text[dot+1:], "0123456789") != "" {
		return text, false
	}
	return text[:dot+1+6], strings.Trim(rest, "0") != ""
}

// offsetLayout parses a time with its UTC offset (Column.Offset).
const offsetLayout = "2006-01-02 15:04:05.999999999 -07:00"

// atZone returns a time with its UTC offset (Column.Offset) as the time in
// loc, with the fraction digits it has, and reports whether its offset
// differs from that of loc at that time. Text that is not such a time is
// returned as it is.
func atZone(text string, loc *time.Location) (string, bool) {
	at, err := time.Parse(offsetLayout, text)
	if err != nil {
		return text, false
	}
	if loc == nil {
		loc = time.UTC
	}
	_, offset := at.Zone()
	local := at.In(loc)
	_, localOffset := local.Zone()
	out := local.Format("2006-01-02 15:04:05")
	// zones move times by whole minutes, so the fraction stays as it is
	if dot := strings.IndexByte(text, '.'); dot >= 0 {
		end := strings.IndexByte(text[dot:], ' ')
		if end < 0 {
			return text, false
		}
		out += text[dot : dot+end]
	}
	return out, offset != localOffset
}

// trimFraction drops the zeros that end the fraction of seconds of a time
// text, and its point when nothing is left of it.
func trimFraction(text string) string {
	dot := strings.LastIndexByte(text, '.')
	if dot < 0 || !strings.Contains(text[:dot], ":") || strings.Trim(text[dot+1:], "0123456789") != "" {
		return text
	}
	return strings.TrimSuffix(strings.TrimRight(text, "0"), ".")
}

// key returns the key values of a row.
func (t *table) key(row []types.Datum) []types.Datum {
	key := make([]types.Datum, len(t.keys))
	for i, k := range t.keys {
		key[i] = row[k]
	}
	return key
}

var binaryCollator = collate.GetBinaryCollator()

// compareDatums compares values of one target column. Strings compare by
// their bytes, the order of TiDB's binary collations.
func compareDatums(a, b *types.Datum) (int, error) {
	if (a.Kind() == types.KindFloat32 || a.Kind() == types.KindFloat64) &&
		(b.Kind() == types.KindFloat32 || b.Kind() == types.KindFloat64) {
		// PostgreSQL sorts NaN above every other float, including infinity.
		aNaN, bNaN := math.IsNaN(a.GetFloat64()), math.IsNaN(b.GetFloat64())
		if aNaN != bNaN {
			if aNaN {
				return 1, nil
			}
			return -1, nil
		}
	}
	c, err := a.Compare(types.StrictContext, b, binaryCollator)
	if err != nil {
		return 0, errors.WrapError(errors.ErrExternalSourceDiff, err, "compare values")
	}
	return c, nil
}

func compareKeys(a, b []types.Datum) (int, error) {
	for i := range a {
		if c, err := compareDatums(&a[i], &b[i]); err != nil || c != 0 {
			return c, err
		}
	}
	return 0, nil
}

func equalRows(a, b []types.Datum) (bool, error) {
	c, err := compareKeys(a, b)
	return c == 0, err
}

// keyString identifies a key; values of one column have one text form.
func keyString(key []types.Datum) string {
	var sb strings.Builder
	for _, d := range key {
		s, err := d.ToString()
		if err != nil {
			s = fmt.Sprint(d.GetValue())
		}
		fmt.Fprintf(&sb, "%d:%s|", len(s), s)
	}
	return sb.String()
}

// formatKey renders a key for messages.
func (t *table) formatKey(key []types.Datum) string {
	parts := make([]string, len(key))
	for i, k := range t.keys {
		lit, err := t.literal(t.cols[k], key[i])
		if err != nil {
			lit = fmt.Sprint(key[i].GetValue())
		}
		parts[i] = lit
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// oracleNumberDigits are the significant digits that an Oracle or Dameng
// NUMBER keeps of every value.
const oracleNumberDigits = 38

// roundSignificant rounds the canonical text of a decimal number half away
// from zero to digits significant digits, in canonical text again.
func roundSignificant(s string, digits int) string {
	neg := strings.HasPrefix(s, "-")
	whole, frac, _ := strings.Cut(strings.TrimPrefix(s, "-"), ".")
	all := whole + frac
	first := strings.IndexFunc(all, func(r rune) bool { return r != '0' })
	if first < 0 || len(all)-first <= digits {
		return s
	}
	cut := first + digits
	kept := []byte(all[:cut])
	if all[cut] >= '5' {
		i := len(kept) - 1
		for ; i >= 0 && kept[i] == '9'; i-- {
			kept[i] = '0'
		}
		if i >= 0 {
			kept[i]++
		} else {
			kept = append([]byte{'1'}, kept...)
			whole = "0" + whole
		}
	}
	digitsText := string(kept) + strings.Repeat("0", len(all)-cut)
	out := digitsText[:len(digitsText)-len(frac)]
	if len(frac) > 0 {
		out += "." + digitsText[len(digitsText)-len(frac):]
	}
	if neg {
		out = "-" + out
	}
	return canonicalNumber(out)
}

// canonicalNumber drops the trailing fractional zeros of a decimal text.
func canonicalNumber(s string) string {
	var d types.MyDecimal
	if err := d.FromString([]byte(strings.TrimSpace(s))); err != nil {
		return s
	}
	out := d.String()
	if strings.Contains(out, ".") {
		out = strings.TrimRight(strings.TrimRight(out, "0"), ".")
	}
	if out == "-0" {
		out = "0"
	}
	return out
}

// decimalSource reports a source column of an exact number type, whose
// values a target may hold as text.
func decimalSource(typ string) bool {
	t := strings.ToLower(typ)
	return strings.HasPrefix(t, "numeric") || strings.HasPrefix(t, "decimal") || strings.HasPrefix(t, "number")
}
