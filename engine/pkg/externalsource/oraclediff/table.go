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
	"encoding/hex"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"unsafe"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	"go.uber.org/zap"
)

// oracleColumn is a column of an Oracle table or View.
type oracleColumn struct {
	name     string
	dataType string
}

// column is a compared target column and the Oracle column that feeds it.
type column struct {
	source     string
	oracleType string
	// lob marks a CLOB, NCLOB or BLOB, whose value the fix files and repair
	// logs leave out unless asked to write it.
	lob    bool
	target *model.ColumnInfo
}

// table compares one mapped Oracle table or View with its target table.
type table struct {
	// unordered is only for complete disk-indexed reconciliation, which does
	// not merge ordered streams and must not sort a remote View unnecessarily.
	unordered bool
	// outerViewRange prevents a bounded shard stream's predicate from being
	// pushed into a View. Its sole key is the non-NULL slice column.
	outerViewRange bool
	filters        []columnFilter
	keyedWrites    bool
	exchange       *externalsource.ExchangeType
	managed        bool
	// targetManaged reports the platform-managed target columns, which a
	// row hash leaves out; nil when the rule has none.
	targetManaged func(name string) bool
	// rng bounds the compared rows by a column (Options.Ranges).
	rng *rangeBound
	// structure lists how the target differs from the Oracle structure.
	structure []string
	// Uncompared are the Oracle columns, not ignored by the rule, that the
	// target table lacks, as after a column was added in Oracle.
	Uncompared  []string
	source      string
	definition  string // fixed SCN receipts bind the complete View definition
	owner, name string
	// asOf reads the object as of an SCN (Options.AsOfSCN, or RowKeySCN for
	// a table keyed by row hash): " AS OF SCN n".
	asOf        string
	schema      string
	targetTable string
	cols        []*column
	// keys are the offsets in cols of the target handle key columns, in
	// key order.
	keys []int
	// maxLOB bounds a LOB value read from Oracle; lobValues writes LOB values
	// into fix files and repair logs.
	maxLOB    int64
	lobValues bool
	hasLOB    bool
	// view is set for an Oracle View.
	view bool
	// utf8Order sorts and ranges text keys by their UTF-8 bytes, the order
	// of TiDB, in a database whose character set is not UTF-8: NLS_SORT
	// BINARY sorts a ZHS16GBK "患" before "卡" by its GBK bytes, TiDB after.
	utf8Order bool
	// Oracle values are text in the snapshot formats, binary values in hex;
	// TiDB values are the column bytes.
	oracleConv, tidbConv *externalsource.Converter
	// targetCols are the columns of a target table keyed by
	// externalsource.RowKeyColumn, the rowKey-th, which no Oracle column
	// feeds; nil for a table with a key of its rows (rowkey.go).
	targetCols []*model.ColumnInfo
	rowKey     int
	// copies is the export directory whose datafile copies give the rows
	// instead of Oracle (Options.Datafile).
	copies string
}

// newTable pairs the Oracle columns with the target columns. Every column
// the applier writes is compared, and rows are matched by the handle key
// the applier writes them by.
func newTable(source, owner, name string, rule *externalsource.ResolvedRule,
	target *externalsource.TargetTable, described []oracleColumn, maxLOB int64, lobValues bool,
) (*table, error) {
	if len(described) == 0 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("%s does not exist or is not visible to the Oracle user", source))
	}
	t := &table{
		source: source, owner: owner, name: name,
		schema: rule.TargetSchema, targetTable: rule.TargetTable,
		oracleConv: externalsource.NewConverter(externalsource.BinaryHex),
		tidbConv:   externalsource.NewConverter(externalsource.BinaryRaw),
		maxLOB:     maxLOB, lobValues: lobValues,
	}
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
	for _, oc := range described {
		dst, ignore := rule.TargetColumn(oc.name)
		if ignore {
			continue
		}
		off, ok := target.ColumnOffset(dst)
		if !ok {
			// the target has no values of it (Uncompared)
			t.Uncompared = append(t.Uncompared, oc.name)
			continue
		}
		if rule.TargetManaged(targetCols[off].Name.O) {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("source column maps to platform-managed target column " + targetCols[off].Name.O)
		}
		if targetCols[off].IsGenerated() {
			continue
		}
		lob := oraclelogminer.IsLOB(oc.dataType)
		if !lob {
			if _, err := oraclelogminer.SelectExpr(oc.name, oc.dataType); err != nil {
				return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, source)
			}
		}
		t.cols = append(t.cols, &column{source: oc.name, oracleType: oc.dataType, lob: lob, target: targetCols[off]})
		t.hasLOB = t.hasLOB || lob
		fed[off] = true
	}
	rowKey, isRowKey := externalsource.RowKeyOffset(target)
	if isRowKey {
		t.targetCols, t.rowKey = targetCols, rowKey
	}
	for i, col := range targetCols {
		if !col.IsGenerated() && !fed[i] && !(isRowKey && i == rowKey) && !rule.TargetManaged(col.Name.O) {
			return nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(t.targetName(),
				fmt.Sprintf("column %s has no column in Oracle %s", col.Name.O, source))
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
		if _, ok := oracleOperand(t.cols[k].oracleType, 1); !ok {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"%s: key column %s has type %s, which cannot be compared by key", source, t.cols[k].source, t.cols[k].oracleType))
		}
		t.keys = append(t.keys, k)
	}
	return t, nil
}

// keysOnly returns the table with its key columns alone, which Oracle and
// TiDB read from the key index.
func (t *table) keysOnly() *table {
	k := *t
	k.cols, k.keys, k.hasLOB = nil, nil, false
	for i, off := range t.keys {
		k.cols = append(k.cols, t.cols[off])
		k.keys = append(k.keys, i)
	}
	return &k
}

// keyDatums converts keys, given as the Oracle columns and values of the
// key columns, to the target key datums of the rows.
func (t *table) keyDatums(keys [][]externalsource.Column) ([][]types.Datum, error) {
	out := make([][]types.Datum, 0, len(keys))
	for _, key := range keys {
		datums := make([]types.Datum, len(t.keys))
		for i, off := range t.keys {
			c := t.cols[off]
			found := false
			for _, v := range key {
				if strings.EqualFold(v.Name, c.source) {
					d, _, err := c.oracleDatum(t.oracleConv, externalsource.Column{Name: c.source, Value: v.Value, Null: v.Null})
					if err != nil {
						return nil, err
					}
					datums[i], found = d, true
					break
				}
			}
			if !found {
				return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
					"%s: the keys to compare lack the key column %s of the target", t.source, c.source))
			}
		}
		out = append(out, datums)
	}
	return out, nil
}

// describeOracle lists the same columns that the Oracle snapshot copies.
func describeOracle(ctx context.Context, conn *sql.Conn, owner, name string) ([]oracleColumn, error) {
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLS
 WHERE OWNER = :1 AND TABLE_NAME = :2 AND `+oracleschema.ReplicatedColumnsSQL+` ORDER BY COLUMN_ID`, owner, name)
	if err != nil {
		return nil, oracleError(err, "describe "+owner+"."+name)
	}
	defer rows.Close()
	var cols []oracleColumn
	for rows.Next() {
		var c oracleColumn
		if err := rows.Scan(&c.name, &c.dataType); err != nil {
			return nil, oracleError(err, "describe "+owner+"."+name)
		}
		cols = append(cols, c)
	}
	return cols, oracleError(rows.Err(), "describe "+owner+"."+name)
}

// oracleView reports whether an Oracle object is a View.
func oracleView(ctx context.Context, conn *sql.Conn, owner, name string) (bool, error) {
	var n int
	err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_VIEWS WHERE OWNER = :1 AND VIEW_NAME = :2`,
		owner, name).Scan(&n)
	return n != 0, oracleError(err, "describe "+owner+"."+name)
}

// convertsText reports whether c sorts by its UTF-8 bytes (utf8Order).
func (t *table) convertsText(c *column) bool {
	switch strings.ToUpper(c.oracleType) {
	case "VARCHAR2", "CHAR":
		return t.utf8Order
	}
	return false
}

// orderExpr is the Oracle expression a key or range column sorts and is
// ranged by: the column, or its UTF-8 bytes in a database of another
// character set (utf8Order), with CHAR blanks trimmed as TiDB reads them.
// Rows are still found by their keys with the column itself.
func (t *table) orderExpr(c *column) string {
	col := quoteOracle(c.source)
	if !t.convertsText(c) {
		return col
	}
	if strings.EqualFold(c.oracleType, "CHAR") {
		col = "RTRIM(" + col + ")"
	}
	return "CONVERT(" + col + ", 'AL32UTF8')"
}

// oracleOperand returns the Oracle expression of the bind variable :n that
// holds a key value of the Oracle type, formatted by oracleBind. CHAR values
// are compared blank padded, as Oracle compares CHAR columns.
func oracleOperand(oracleType string, n int) (string, bool) {
	p := ":" + strconv.Itoa(n)
	switch t := strings.ToUpper(oracleType); {
	case t == "NUMBER" || t == "FLOAT" || t == "INTEGER":
		return "TO_NUMBER(" + p + ")", true
	case t == "VARCHAR2" || t == "NVARCHAR2":
		return p, true
	case t == "CHAR":
		return "CAST(" + p + " AS CHAR(2000))", true
	case t == "NCHAR":
		return "CAST(" + p + " AS NCHAR(1000))", true
	case t == "DATE":
		return "TO_DATE(" + p + ", 'YYYY-MM-DD HH24:MI:SS')", true
	case strings.HasPrefix(t, "TIMESTAMP") && !strings.HasSuffix(t, "TIME ZONE"):
		return "TO_TIMESTAMP(" + p + ", 'YYYY-MM-DD HH24:MI:SS.FF')", true
	case t == "RAW":
		return "HEXTORAW(" + p + ")", true
	default:
		return "", false
	}
}

// oracleBind formats a key value for oracleOperand.
func oracleBind(oracleType string, d types.Datum) (string, error) {
	t := strings.ToUpper(oracleType)
	if d.Kind() == types.KindMysqlTime && (t == "DATE" || strings.HasPrefix(t, "TIMESTAMP")) {
		c := d.GetMysqlTime().CoreTime()
		s := fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", c.Year(), c.Month(), c.Day(), c.Hour(), c.Minute(), c.Second())
		if t != "DATE" {
			s += fmt.Sprintf(".%06d", c.Microsecond())
		}
		return s, nil
	}
	if t == "RAW" {
		return hex.EncodeToString(d.GetBytes()), nil
	}
	s, err := d.ToString()
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceDiff, err, "format an Oracle key value")
	}
	return s, nil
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

func quoteOracle(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

// oracleObject is the object in a FROM clause, as of the SCN of asOf.
func (t *table) oracleObject() string {
	return quoteOracle(t.owner) + "." + quoteOracle(t.name) + t.asOf
}

func (t *table) targetName() string {
	return common.QuoteSchema(t.schema, t.targetTable)
}

// oracleReader reads the compared columns as the applier's snapshot does: a
// value as the text it copies, a LOB whole, with its length.
func (t *table) oracleReader() (*oraclelogminer.RowReader, error) {
	names := make([]string, len(t.cols))
	types := make([]string, len(t.cols))
	for i, c := range t.cols {
		names[i], types[i] = c.source, c.oracleType
	}
	return oraclelogminer.NewRowReader(names, types, t.maxLOB)
}

// oracleSelect reads the compared columns of the Oracle rows matching where,
// in key order.
func (t *table) oracleSelect(reader *oraclelogminer.RowReader, where string) string {
	keys := make([]string, len(t.keys))
	for i, k := range t.keys {
		keys[i] = t.orderExpr(t.cols[k])
	}
	object := t.oracleObject()
	if t.outerViewRange {
		columns := make([]string, len(t.cols))
		for i, c := range t.cols {
			columns[i] = quoteOracle(c.source)
		}
		// ROWNUM is a query transformation barrier, not a saved row position.
		// Keep native values inside it; conversion and ordering stay outside.
		object = "(SELECT " + strings.Join(columns, ", ") + " FROM " + object +
			" WHERE ROWNUM > 0 AND " + quoteOracle(t.cols[t.keys[0]].source) + " IS NOT NULL)"
	}
	query := "SELECT " + reader.SelectList() + " FROM " + object + where
	if len(keys) > 0 && !t.unordered {
		query += " ORDER BY " + strings.Join(keys, ", ")
	}
	return query
}

// tidbSelect reads the compared columns of the target rows matching where,
// in key order.
func (t *table) tidbSelect(where string) string {
	names := make([]string, len(t.cols))
	exprs := make([]string, len(t.cols))
	for i, c := range t.cols {
		names[i] = common.QuoteName(c.target.Name.O)
		exprs[i] = names[i]
		// TiDB prints a FLOAT with six digits, and its double exactly.
		if c.target.GetType() == mysql.TypeFloat {
			exprs[i] = "CAST(" + names[i] + " AS DOUBLE)"
		}
	}
	keys := make([]string, len(t.keys))
	for i, k := range t.keys {
		keys[i] = names[k]
	}
	if t.exchange.DeletesSoftly() {
		exprs = append(exprs, common.QuoteName(t.exchange.Column))
	}
	query := "SELECT " + strings.Join(exprs, ", ") + " FROM " + t.targetName() + where
	if !t.unordered {
		query += " ORDER BY " + strings.Join(keys, ", ")
	}
	return query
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

type bound struct {
	op string
	d  *types.Datum
}

func (c chunk) bounds() []bound {
	return []bound{{" >= ", c.lo}, {" < ", c.hi}}
}

// rangeBound selects the rows whose column col is from lo up to hi, both
// included; nil is open. A scan of the keys keeps it.
type rangeBound struct {
	col    *column
	lo, hi *types.Datum
}

// bound turns a tablediff.Range into the rangeBound of the column it names.
func (t *table) bound(rg tablediff.Range) (*rangeBound, error) {
	for _, c := range t.cols {
		if !strings.EqualFold(c.source, rg.Column) {
			continue
		}
		b := &rangeBound{col: c}
		for _, side := range []struct {
			text string
			d    **types.Datum
		}{{rg.From, &b.lo}, {rg.To, &b.hi}} {
			if side.text == "" {
				continue
			}
			d, _, err := c.oracleDatum(t.oracleConv, externalsource.Column{Name: c.source, Value: side.text})
			if err != nil {
				return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
					fmt.Sprintf("bound %q of column %s of %s", side.text, rg.Column, t.source))
			}
			*side.d = &d
		}
		return b, nil
	}
	return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
		"%s has no compared column %s to bound its rows by", t.source, rg.Column))
}

// rangeBounds returns the bounds of the chunk on the lead key, and those of
// the range of the table, with the columns they bound.
func (t *table) rangeBounds(c chunk) []struct {
	col *column
	b   bound
} {
	var out []struct {
		col *column
		b   bound
	}
	for _, b := range c.bounds() {
		out = append(out, struct {
			col *column
			b   bound
		}{t.cols[t.keys[0]], b})
	}
	if t.rng != nil {
		for _, b := range []bound{{" >= ", t.rng.lo}, {" <= ", t.rng.hi}} {
			out = append(out, struct {
				col *column
				b   bound
			}{t.rng.col, b})
		}
	}
	return out
}

func (t *table) oracleRange(c chunk) (string, []any, error) {
	var conds []string
	var args []any
	for _, cb := range t.rangeBounds(c) {
		if cb.b.d == nil {
			continue
		}
		v, err := oracleBind(cb.col.oracleType, *cb.b.d)
		if err != nil {
			return "", nil, err
		}
		args = append(args, v)
		operand, _ := oracleOperand(cb.col.oracleType, len(args))
		if t.convertsText(cb.col) {
			operand = "CONVERT(:" + strconv.Itoa(len(args)) + ", 'AL32UTF8')"
		}
		conds = append(conds, t.orderExpr(cb.col)+cb.b.op+operand)
	}
	filters, err := t.filterSQL(&args, true)
	if err != nil {
		return "", nil, err
	}
	conds = append(conds, filters...)
	return where(conds), args, nil
}

func (t *table) tidbRange(c chunk) (string, []any, error) {
	var conds []string
	var args []any
	for _, cb := range t.rangeBounds(c) {
		if cb.b.d == nil {
			continue
		}
		col := cb.col.target
		v, err := tidbValue(col, *cb.b.d)
		if err != nil {
			return "", nil, err
		}
		args = append(args, v)
		conds = append(conds, common.QuoteName(col.Name.O)+cb.b.op+tidbOperand(col))
	}
	filters, err := t.filterSQL(&args, false)
	if err != nil {
		return "", nil, err
	}
	conds = append(conds, filters...)
	return where(conds), args, nil
}

// oracleKeys selects the Oracle rows of keys.
func (t *table) oracleKeys(keys [][]types.Datum) (string, []any, error) {
	cols := make([]string, len(t.keys))
	for i, k := range t.keys {
		cols[i] = quoteOracle(t.cols[k].source)
	}
	var args []any
	tuples := make([]string, len(keys))
	for i, key := range keys {
		parts := make([]string, len(t.keys))
		for j, k := range t.keys {
			v, err := oracleBind(t.cols[k].oracleType, key[j])
			if err != nil {
				return "", nil, err
			}
			args = append(args, v)
			parts[j], _ = oracleOperand(t.cols[k].oracleType, len(args))
		}
		tuples[i] = tuple(parts)
	}
	return " WHERE " + tuple(cols) + " IN (" + strings.Join(tuples, ", ") + ")", args, nil
}

// tidbKeys selects the target rows of keys.
func (t *table) tidbKeys(keys [][]types.Datum) (string, []any, error) {
	cols := make([]string, len(t.keys))
	operands := make([]string, len(t.keys))
	for i, k := range t.keys {
		cols[i] = common.QuoteName(t.cols[k].target.Name.O)
		operands[i] = tidbOperand(t.cols[k].target)
	}
	var args []any
	tuples := make([]string, len(keys))
	for i, key := range keys {
		for j := range t.keys {
			v, err := tidbValue(t.cols[t.keys[j]].target, key[j])
			if err != nil {
				return "", nil, err
			}
			args = append(args, v)
		}
		tuples[i] = tuple(operands)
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

// readOracle reads the Oracle rows matching where in key order.
func (t *table) readOracle(ctx context.Context, conn *sql.Conn, where string, args []any,
	fn func([]types.Datum) error,
) error {
	wrap := func(err error) error { return oracleError(err, "read "+t.source) }
	reader, err := t.oracleReader()
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, t.source)
	}
	query := t.oracleSelect(reader, where)
	from := strings.TrimPrefix(query, "SELECT "+reader.SelectList()+" FROM ")
	rows, closeRows, err := reader.QueryRows(ctx, conn, query, from, t.asOf != "", args...)
	if err != nil {
		return wrap(err)
	}
	defer closeRows()
	for rows.Next() {
		cols, err := reader.Scan(rows)
		if err != nil {
			if errors.ErrExternalSourceConvertValue.Equal(err) {
				return errors.Annotatef(err, "read %s", t.source)
			}
			return wrap(err)
		}
		row, err := t.oracleRow(cols)
		if err != nil {
			return err
		}
		if err := fn(row); err != nil {
			return err
		}
	}
	return wrap(rows.Err())
}

// oracleRow converts the Oracle values of table.cols to a row of datums.
// The Oracle values the target cannot hold follow the row: it differs from
// every target row (lossy).
func (t *table) oracleRow(cols []externalsource.Column) ([]types.Datum, error) {
	row := make([]types.Datum, len(t.cols))
	var lossy []types.Datum
	for i, c := range t.cols {
		var (
			l   bool
			err error
		)
		if row[i], l, err = c.oracleDatum(t.oracleConv, cols[i]); err != nil {
			return nil, errors.Annotatef(err, "read %s", t.source)
		}
		if !l {
			continue
		}
		if t.isKey(i) {
			return nil, t.lossyKey(c, cols[i].Value)
		}
		if lossy == nil {
			lossy = make([]types.Datum, len(t.cols))
		}
		lossy[i] = types.NewStringDatum(cols[i].Value)
	}
	if lossy != nil {
		row = append(row, lossy...)
	}
	return row, nil
}

// lossyKey is the error of a key value its target column cannot hold.
func (t *table) lossyKey(c *column, value string) error {
	return errors.ErrExternalSourceDiff.GenWithStackByArgs(fmt.Sprintf(
		"read %s: key column %s holds %s, which has more digits than its target column %s keeps: "+
			"rows cannot be matched by key", t.source, c.source, shortText(value), c.target.FieldType.String()))
}

// The target rows of a chunk are read a page at a time, in key order. One
// query over a whole table of wide rows keeps more than the per-query memory
// quota of TiDB (error 8175) while the comparison waits for Oracle: TiDB
// holds the rows decoded, several times their text. The client also bounds
// the decoded page: NULLs still occupy Datums, and text alone is not a useful
// estimate for wide, sparse Views.
const (
	tidbPageBytes      = 4 << 20
	tidbFirstPageRows  = 1024
	tidbMaxPageRows    = 50000
	tidbRowHeaderBytes = int(unsafe.Sizeof([]types.Datum{}))
)

// compareRowMemory includes the backing array (including spare capacity), values
// such as strings and decimals, and headroom for allocator size classes. It
// does not bound the SQL driver's buffers or a single value while decoding it.
func compareRowMemory(row []types.Datum) int {
	size := int(types.EstimatedMemUsage(row, 1)) + (cap(row)-len(row))*int(types.EmptyDatumSize)
	return size + (size+3)/4
}

func tidbPageRows(rowBytes int) int {
	return min(tidbMaxPageRows, max(1, tidbPageBytes/(rowBytes+tidbRowHeaderBytes)))
}

func (t *table) tidbRowWidth() int {
	width := len(t.cols)
	if t.exchange.DeletesSoftly() {
		width++
	}
	return width
}

// readTiDBChunk reads the target rows of a chunk in key order, a page at a
// time. A page that exceeds the memory quota of TiDB is read again with half
// the rows, without handing over its partial results. A page that reaches the
// client byte budget resumes after its last retained key. At most one decoded
// lookahead row may exceed that budget; a single oversized row is kept whole.
func (t *table) readTiDBChunk(ctx context.Context, db *sql.DB, c chunk, fn func([]types.Datum) error) error {
	where, args, err := t.tidbRange(c)
	if err != nil {
		return err
	}
	floor := t.tidbRowWidth() * int(types.EmptyDatumSize)
	pageRows := min(tidbFirstPageRows, tidbPageRows(floor+(floor+3)/4))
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
		page := make([][]types.Datum, 0, pageRows)
		bytes, maxRowBytes := cap(page)*tidbRowHeaderBytes, 0
		complete, err := t.queryTiDB(ctx, db, t.tidbSelect(pageWhere)+" LIMIT "+strconv.Itoa(pageRows), pageArgs,
			func(row []types.Datum, size int) (bool, error) {
				maxRowBytes = max(maxRowBytes, size)
				if len(page) > 0 && bytes+size > tidbPageBytes {
					// This row is read again after the last retained key.
					return false, nil
				}
				page = append(page, row)
				bytes += size
				return bytes < tidbPageBytes, nil
			})
		if ctx.Err() != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, ctx.Err())
		}
		if err != nil {
			if memoryQuotaExceeded(err) && pageRows > 1 {
				pageRows = max(1, pageRows/2)
				log.Warn("oracle diff reads smaller pages of the target after TiDB exceeded the memory quota of a query",
					zap.String("table", t.targetName()), zap.Int("pageRows", pageRows))
				continue
			}
			return err
		}
		more := !complete || len(page) == pageRows
		if more {
			after = t.key(page[len(page)-1])
			for i, d := range after {
				if d.IsNull() {
					return errors.ErrExternalSourceDiff.GenWithStackByArgs(fmt.Sprintf(
						"read %s: key column %s holds NULL: rows cannot be matched by key", t.targetName(), t.cols[t.keys[i]].target.Name.O))
				}
			}
		}
		for i, row := range page {
			if ctx.Err() != nil {
				return errors.WrapError(errors.ErrMySQLQueryError, ctx.Err())
			}
			if err := fn(row); err != nil {
				return err
			}
			// Do not pin already handed over rows while the consumer blocks.
			page[i] = nil
		}
		if !more {
			return nil
		}
		pageRows = tidbPageRows(maxRowBytes)
	}
}

// tidbAfter selects the target rows whose key follows key.
func (t *table) tidbAfter(key []types.Datum) (string, []any, error) {
	cols := make([]string, len(t.keys))
	operands := make([]string, len(t.keys))
	args := make([]any, len(t.keys))
	for i, k := range t.keys {
		col := t.cols[k].target
		cols[i], operands[i] = common.QuoteName(col.Name.O), tidbOperand(col)
		v, err := tidbValue(col, key[i])
		if err != nil {
			return "", nil, err
		}
		args[i] = v
	}
	return tuple(cols) + " > " + tuple(operands), args, nil
}

// readTiDB reads the target rows matching where in key order.
func (t *table) readTiDB(ctx context.Context, db *sql.DB, where string, args []any,
	fn func([]types.Datum) error,
) error {
	_, err := t.queryTiDB(ctx, db, t.tidbSelect(where), args, func(row []types.Datum, _ int) (bool, error) { return true, fn(row) })
	return err
}

// queryTiDB hands over rows with their estimated resident bytes. Returning
// false from fn stops the query without draining its unread rows. complete
// distinguishes that byte-budget stop from EOF, even on a short SQL page.
func (t *table) queryTiDB(ctx context.Context, db *sql.DB, query string, args []any,
	fn func(row []types.Datum, size int) (bool, error),
) (complete bool, err error) {
	wrap := func(err error) error { return errors.WrapError(errors.ErrMySQLQueryError, err) }
	queryCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	rows, err := db.QueryContext(queryCtx, query, args...)
	if err != nil {
		return false, wrap(err)
	}
	defer rows.Close()
	width := t.tidbRowWidth()
	vals := make([]sql.NullString, width)
	ptrs := make([]any, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return false, wrap(err)
		}
		row := make([]types.Datum, width)
		for i, c := range t.cols {
			d, err := c.datum(t.tidbConv, externalsource.Column{Name: c.source, Value: vals[i].String, Null: !vals[i].Valid})
			if err != nil {
				return false, err
			}
			row[i] = d
		}
		if t.exchange.DeletesSoftly() {
			v := vals[len(t.cols)]
			flag := types.NewDatum(nil)
			if v.Valid {
				flag = types.NewStringDatum(v.String)
			}
			row[len(t.cols)] = flag
		}
		if more, err := fn(row, compareRowMemory(row)); err != nil || !more {
			cancel()
			return false, err
		}
	}
	return true, wrap(rows.Err())
}

// write applies a batch of differences to the target in one transaction:
// DELETE for the rows that only TiDB has, REPLACE with the Oracle values for
// the others, but those whose values the target cannot hold exactly.
func (t *table) write(ctx context.Context, db *sql.DB, diffs []*difference) error {
	if t.managed {
		return t.writeManaged(ctx, db, diffs)
	}
	var gone, rows [][]types.Datum
	for _, d := range diffs {
		switch {
		case d.kind == extra:
			gone = append(gone, d.key)
		case !t.lossyRow(d.oracle):
			rows = append(rows, d.oracle)
		}
	}
	type statement struct {
		sql  string
		args []any
	}
	var stmts []statement
	if len(gone) > 0 {
		where, args, err := t.tidbKeys(gone)
		if err != nil {
			return err
		}
		stmts = append(stmts, statement{"DELETE FROM " + t.targetName() + where, args})
	}
	// Rows of large LOBs are written by several statements, each below the
	// max_allowed_packet of TiDB.
	for start := 0; start < len(rows); {
		end, size := start, int64(0)
		for end < len(rows) && (end == start || size+rowBytes(rows[end]) <= replaceBytes) &&
			(end-start+1)*len(t.cols) <= replaceParameters {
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
		if _, err := tx.ExecContext(ctx, s.sql, s.args...); err != nil {
			_ = tx.Rollback()
			return wrap(err)
		}
	}
	return wrap(tx.Commit())
}

// replaceRows writes Oracle rows into the target with one statement.
func (t *table) replaceRows(rows [][]types.Datum) (string, []any, error) {
	names := make([]string, len(t.cols))
	marks := make([]string, len(t.cols))
	for i, c := range t.cols {
		names[i] = common.QuoteName(c.target.Name.O)
		marks[i] = "?"
	}
	tuples := make([]string, len(rows))
	args := make([]any, 0, len(rows)*len(t.cols))
	for i, row := range rows {
		tuples[i] = "(" + strings.Join(marks, ", ") + ")"
		for j, c := range t.cols {
			v, err := tidbValue(c.target, row[j])
			if err != nil {
				return "", nil, err
			}
			args = append(args, v)
		}
	}
	return "REPLACE INTO " + t.targetName() + " (" + strings.Join(names, ", ") + ") VALUES " +
		strings.Join(tuples, ", "), args, nil
}

// replaceBytes bounds the values of one REPLACE of a repair.
const (
	replaceBytes      = 16 << 20
	replaceParameters = 60000
)

// rowBytes is the size of the values of a row.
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

// datum converts a value read from either side to a datum of the target
// column. TiDB drops the trailing spaces of CHAR values that Oracle pads, so
// they are dropped on both sides.
func (c *column) datum(conv *externalsource.Converter, v externalsource.Column) (types.Datum, error) {
	d, err := conv.Datum(c.target, v)
	if err != nil {
		return d, err
	}
	if c.target.GetType() == mysql.TypeString && c.target.GetCharset() != charset.CharsetBin && d.Kind() == types.KindString {
		d.SetString(strings.TrimRight(d.GetString(), " "), c.target.GetCollate())
	}
	return d, nil
}

// oracleDatum converts an Oracle value to a datum of the target column, as
// datum does. With exact numbers, a decimal Oracle number that the target
// column cannot hold as it is, with more fractional digits than its DECIMAL
// keeps, or not shown as it is by a floating column, as FLOAT(126)
// 0.50000000000000001 in a DOUBLE, converts as TiDB rounds it, and lossy is
// set: the row of such a value differs from any target row. Where numbers
// round (Converter.Rounded), as the unbounded numbers of Views do, it is
// counted instead.
func (c *column) oracleDatum(conv *externalsource.Converter, v externalsource.Column) (d types.Datum, lossy bool, err error) {
	if v.Null || !conv.ExactNumbers || !decimalNumber(c.oracleType) {
		d, err = c.datum(conv, v)
		return d, false, err
	}
	rounds := conv.Rounded != nil && conv.AllowsRounding("", c.target.Name.O)
	switch c.target.GetType() {
	case mysql.TypeNewDecimal:
		if !rounds && externalsource.LosesDecimalDigits(v.Value, c.target.GetDecimal()) {
			round := *conv
			round.ExactNumbers = false
			d, err = c.datum(&round, v)
			return d, err == nil, err
		}
	case mysql.TypeDouble, mysql.TypeFloat:
		if d, err = c.datum(conv, v); err != nil || shownAsIs(v.Value, d) {
			return d, false, err
		}
		if rounds {
			conv.Rounded.Add(c.target.Name.O, v.Value, c.target.FieldType.String())
			return d, false, nil
		}
		return d, true, nil
	}
	d, err = c.datum(conv, v)
	return d, false, err
}

// decimalNumber reports whether an Oracle type holds decimal numbers, rather
// than binary floating ones.
func decimalNumber(oracleType string) bool {
	switch strings.ToUpper(strings.TrimSpace(oracleType)) {
	case "NUMBER", "FLOAT", "INTEGER", "DECIMAL", "NUMERIC":
		return true
	}
	return false
}

// shownAsIs reports whether a floating datum shows the decimal text it was
// converted from: the shortest text of its value is that number.
func shownAsIs(text string, d types.Datum) bool {
	want, ok := new(big.Rat).SetString(strings.TrimSpace(text))
	if !ok {
		return true
	}
	var shown string
	switch d.Kind() {
	case types.KindFloat32:
		shown = strconv.FormatFloat(float64(d.GetFloat32()), 'g', -1, 32)
	case types.KindFloat64:
		shown = strconv.FormatFloat(d.GetFloat64(), 'g', -1, 64)
	default:
		return true
	}
	got, ok := new(big.Rat).SetString(shown)
	return ok && got.Cmp(want) == 0
}

// shortText shortens a value for an error message.
func shortText(v string) string {
	if len(v) > 100 {
		return v[:100] + "..."
	}
	return v
}

// lossy returns the Oracle text of the value of column i of an Oracle row,
// when its target column cannot hold it exactly (readOracle).
func (t *table) lossy(row []types.Datum, i int) (string, bool) {
	if len(row) <= len(t.cols) || row[len(t.cols)+i].IsNull() {
		return "", false
	}
	return row[len(t.cols)+i].GetString(), true
}

// lossyRow reports whether an Oracle row holds values that its target
// columns cannot hold exactly: no repair makes the target equal to it.
func (t *table) lossyRow(row []types.Datum) bool {
	return len(row) > len(t.cols)
}

func (t *table) isKey(i int) bool {
	for _, k := range t.keys {
		if k == i {
			return true
		}
	}
	return false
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
// their bytes, the order of Oracle's BINARY sort and TiDB's binary
// collations.
func compareDatums(a, b *types.Datum) (int, error) {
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

// equalRows compares two rows; an Oracle row with values that the target
// cannot hold exactly is longer, and equals no target row.
func equalRows(a, b []types.Datum) (bool, error) {
	if len(a) != len(b) {
		return false, nil
	}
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
		lit, err := literal(t.cols[k].target, key[i])
		if err != nil {
			lit = fmt.Sprint(key[i].GetValue())
		}
		parts[i] = lit
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// oracleError wraps a failed Oracle call; retries treat it as transient.
func oracleError(err error, what string) error {
	return errors.WrapError(errors.ErrExternalSourceFeed, err, "Oracle: "+what)
}
