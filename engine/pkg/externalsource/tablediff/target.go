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

package tablediff

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/oracle"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/sqlserver"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
)

// sqlTarget is a target that is not MySQL compatible, such as PostgreSQL.
// Its rows are compared in the types that carry them in the applier
// (externalsource.CarrierTableInfo); it reads each column as text those
// types parse, and orders and pages text keys by their bytes.
type sqlTarget struct {
	dialect sqltarget.Dialect
	table   *sqltarget.TargetTable
	kind    targetKind
	// offset is the UTC offset of the applier's time zone, in which SQL
	// Server and Oracle targets read instants as wall clocks.
	offset string
	// offsetMinutes is offset in minutes.
	offsetMinutes int
}

// targetKind is the SQL family of a target that is not MySQL compatible.
type targetKind int

const (
	targetPostgres targetKind = iota
	// targetTSQL is SQL Server, which lacks row values, LIMIT and a
	// session time zone.
	targetTSQL
	// targetOracle lacks row value comparisons, LIMIT in Oracle 11g and
	// multi-row VALUES, and stores an empty string as NULL.
	targetOracle
)

func (t *table) is(k targetKind) bool {
	return t.sql != nil && t.sql.kind == k
}

// rowValueOrder reports whether the target compares row values with >.
func (t *table) rowValueOrder() bool {
	return !t.is(targetTSQL) && !t.is(targetOracle)
}

// targetLabel names the target database in messages.
func (t *table) targetLabel() string {
	if t.sql == nil {
		return "TiDB"
	}
	return t.sql.dialect.Name()
}

// The target spelling of the statements. With sqlTarget nil the target is
// TiDB, spelled as it always was.

func (t *table) quote(name string) string {
	if t.sql == nil {
		return common.QuoteName(name)
	}
	return t.sql.dialect.QuoteIdent(name)
}

// yashan reports a YashanDB target.
func (t *table) yashan() bool {
	if t.sql == nil {
		return false
	}
	d, ok := t.sql.dialect.(*oracle.Dialect)
	return ok && d.IsYashan()
}

// rebind turns the ? parameters of a query into the target's.
func (t *table) rebind(query string) string {
	if t.sql == nil {
		return query
	}
	var b strings.Builder
	n := 0
	for i := 0; i < len(query); i++ {
		if query[i] == '?' {
			n++
			b.WriteString(t.sql.dialect.Placeholder(n))
			continue
		}
		b.WriteByte(query[i])
	}
	return b.String()
}

// operand is the bind variable of a key value.
func (t *table) operand(c *column) string {
	if t.sql == nil {
		return tidbOperand(c.target)
	}
	if t.sql.kind == targetTSQL && c.pg != nil && c.pg.Type.Kind != ir.KindUUID {
		// in the type of the column, which its index serves
		return t.valueOperand(c)
	}
	return "?"
}

// valueOperand is the bind variable of a value written to a column.
func (t *table) valueOperand(c *column) string {
	if t.is(targetOracle) && c.pg != nil {
		return t.sql.dialect.(*oracle.Dialect).TypedBind(c.pg, "?")
	}
	if t.is(targetTSQL) && c.pg != nil && c.pg.TypeName != "" {
		// Text parameters convert explicitly; NULLs and rows of a table
		// value constructor need the type.
		return t.sql.dialect.(*sqlserver.Dialect).ValueExpr(c.pg, "?")
	}
	return "?"
}

// limit reads the first rows of a query.
func (t *table) limit(query string, rows int) string {
	switch {
	case t.is(targetTSQL):
		return "SELECT TOP (" + strconv.Itoa(rows) + ")" + strings.TrimPrefix(query, "SELECT")
	case t.is(targetOracle):
		return "SELECT * FROM (" + query + ") WHERE ROWNUM <= " + strconv.Itoa(rows)
	}
	return query + " LIMIT " + strconv.Itoa(rows)
}

func (t *table) maxParams() int {
	if t.sql != nil {
		return t.sql.dialect.MaxParams()
	}
	return replaceParameters
}

func (t *table) maxRows() int {
	if t.sql != nil {
		return t.sql.dialect.MaxRows()
	}
	return replaceParameters
}

// keyExpr is a key column as ranges and pages compare it: a string by its
// bytes, the order the merge compares keys in.
func (t *table) keyExpr(c *column) string {
	name := t.quote(c.target.Name.O)
	if t.sql == nil {
		return name
	}
	// Qualified: in PostgreSQL an ORDER BY name means the output column of
	// that name first, which is the text of the column (selectExpr).
	name = t.targetName() + "." + name
	switch {
	case c.pg == nil:
	case t.sql.kind == targetOracle:
		// Oracle sessions compare text by its bytes (NLS_SORT BINARY);
		// Dameng compares a table with a text key as a set.
	case t.sql.kind == targetTSQL && c.pg.Type.Kind == ir.KindString:
		return name + " COLLATE Latin1_General_BIN2"
	case t.sql.kind == targetTSQL && c.pg.Type.Kind == ir.KindUUID:
		// SQL Server orders uniqueidentifier by its last bytes first.
		return "LOWER(CONVERT(char(36), " + name + ")) COLLATE Latin1_General_BIN2"
	case c.pg.Type.Kind == ir.KindString:
		return name + ` COLLATE "C"`
	}
	return name
}

// sortsByBytes reports whether the target orders a key column by the
// bytes of its values without a cast that defeats its index.
func (t *table) sortsByBytes(col *model.ColumnInfo) bool {
	return t.sql != nil || sortsByBytes(col)
}

// arg returns a value of a column as a driver argument.
func (t *table) arg(c *column, d types.Datum) (any, error) {
	return t.bindArg(c, d, false)
}

// bindArg is arg; text asks for the text or bytes of a value that an
// Oracle or Dameng target binds as a LOB, for a literal.
func (t *table) bindArg(c *column, d types.Datum, text bool) (any, error) {
	if t.sql == nil {
		return tidbValue(c.target, d)
	}
	if d.IsNull() {
		return nil, nil
	}
	if c.pg == nil {
		return nil, errors.ErrExternalSourceDiff.GenWithStackByArgs("column " + c.target.Name.O + " is not in the target")
	}
	v, err := carrierValue(c.target, d)
	if err != nil {
		return nil, err
	}
	if c.source.UTC && c.pg.Type.Kind == ir.KindTimestampTZ {
		v.Text += " +00:00"
	}
	src := ir.Type{Kind: ir.KindString}
	if c.target.GetType() == mysql.TypeBit {
		src = ir.Type{Kind: ir.KindBit, Length: c.target.GetFlen()}
	}
	if text {
		switch d := t.sql.dialect.(type) {
		case *oracle.Dialect:
			return d.BindText(src, v, c.pg)
		case *sqlserver.Dialect:
			return d.BindText(src, v, c.pg)
		}
	}
	return t.sql.dialect.Bind(src, v, c.pg)
}

// carrierValue is the canonical value of a datum of a carrier column.
func carrierValue(col *model.ColumnInfo, d types.Datum) (ir.Value, error) {
	switch d.Kind() {
	case types.KindNull:
		return ir.NullValue, nil
	case types.KindString, types.KindBytes:
		if col.GetCharset() == charset.CharsetBin {
			return ir.BytesValue(d.GetBytes()), nil
		}
		return ir.TextValue(d.GetString()), nil
	case types.KindFloat32:
		return ir.TextValue(fmt.Sprint(d.GetFloat32())), nil
	case types.KindBinaryLiteral, types.KindMysqlBit:
		v, err := d.GetBinaryLiteral().ToInt(types.DefaultStmtNoWarningContext)
		if err != nil {
			return ir.Value{}, errors.WrapError(errors.ErrExternalSourceDiff, err, "format column "+col.Name.O)
		}
		return ir.TextValue(fmt.Sprint(v)), nil
	}
	s, err := d.ToString()
	if err != nil {
		return ir.Value{}, errors.WrapError(errors.ErrExternalSourceDiff, err, "format column "+col.Name.O)
	}
	return ir.TextValue(s), nil
}

// selectExpr reads a column as the text its carrier type parses.
func (t *table) selectExpr(c *column) string {
	name := t.quote(c.target.Name.O)
	if t.sql == nil {
		// TiDB prints a FLOAT with six digits, and its double exactly.
		if c.target.GetType() == mysql.TypeFloat {
			return "CAST(" + name + " AS DOUBLE)"
		}
		return name
	}
	if c.pg == nil {
		return name
	}
	switch t.sql.kind {
	case targetTSQL:
		return t.tsqlSelectExpr(c, name)
	case targetOracle:
		return t.oracleSelectExpr(c, name)
	}
	switch c.pg.Type.Kind {
	case ir.KindBytes:
		return name
	case ir.KindBool:
		return name + "::int"
	case ir.KindBit:
		// the bytes of the number, which a BIT carrier reads
		return "int8send(" + name + "::bigint)"
	case ir.KindDate:
		return "to_char(" + name + ", 'YYYY-MM-DD')"
	case ir.KindTimestamp, ir.KindTimestampTZ:
		if c.source.UTC && c.pg.Type.Kind == ir.KindTimestampTZ {
			name += " AT TIME ZONE 'UTC'"
		}
		// timestamptz in the session time zone, as the applier wrote it.
		return "to_char(" + name + ", 'YYYY-MM-DD HH24:MI:SS.US')"
	}
	return name + "::text"
}

func (t *table) tsqlSelectExpr(c *column, name string) string {
	switch c.pg.Type.Kind {
	case ir.KindBytes, ir.KindString:
		return name
	case ir.KindBool, ir.KindInt, ir.KindDecimal:
		return "CAST(" + name + " AS varchar(50))"
	case ir.KindFloat32, ir.KindFloat64:
		// The driver reads them exactly; style 3, all their digits, is
		// SQL Server 2016's.
		return name
	case ir.KindDate:
		return "CONVERT(varchar(10), " + name + ", 23)"
	case ir.KindTimestamp:
		return "CONVERT(varchar(27), " + name + ", 121)"
	case ir.KindTimestampTZ:
		// the wall clock of the applier's time zone
		offset := t.sql.offset
		if c.source.UTC {
			offset = "+00:00"
		}
		return "CONVERT(varchar(27), CONVERT(datetime2(7), SWITCHOFFSET(" + name + ", '" + offset + "')), 121)"
	case ir.KindUUID:
		return "LOWER(CONVERT(char(36), " + name + "))"
	}
	return "CAST(" + name + " AS nvarchar(max))"
}

func (t *table) oracleSelectExpr(c *column, name string) string {
	d, _ := t.sql.dialect.(*oracle.Dialect)
	dm := d != nil && d.IsDameng()
	yas := d != nil && d.IsYashan()
	if c.pg.HexBytes {
		// binary values kept as hex text
		return "HEXTORAW(" + name + ")"
	}
	switch c.pg.Type.Kind {
	case ir.KindBool, ir.KindInt, ir.KindDecimal:
		if dm && c.pg.Type.Kind == ir.KindBool {
			// Dameng has no TO_CHAR of a BIT.
			return name
		}
		if yas && c.pg.Type.Kind == ir.KindBool {
			// a YashanDB BOOLEAN is true or false
			return "CASE WHEN " + name + " THEN 1 WHEN NOT " + name + " THEN 0 END"
		}
		// TO_CHAR drops the zero before the point, which TiDB parses.
		return "TO_CHAR(" + name + ")"
	case ir.KindFloat32, ir.KindFloat64:
		if dm || yas {
			// Dameng's TO_CHAR overflows on large doubles, YashanDB's
			// has no TM9; the driver reads them exactly.
			return name
		}
		return "TO_CHAR(" + name + ", 'TM9')"
	case ir.KindBit:
		if yas {
			// the driver reads a BIT(1) as a boolean: its number
			return "TO_CHAR(" + name + ")"
		}
	case ir.KindDate:
		return "TO_CHAR(" + name + ", 'YYYY-MM-DD')"
	case ir.KindTimestamp:
		if c.pg.TypeName == "DATE" {
			return "TO_CHAR(" + name + ", 'YYYY-MM-DD HH24:MI:SS')"
		}
		return "TO_CHAR(" + name + ", 'YYYY-MM-DD HH24:MI:SS.FF6')"
	case ir.KindTimestampTZ:
		// the wall clock of the applier's time zone
		offset, minutes := t.sql.offset, t.sql.offsetMinutes
		if c.source.UTC {
			offset, minutes = "+00:00", 0
		}
		if yas {
			// YashanDB has no AT TIME ZONE.
			return "TO_CHAR(SYS_EXTRACT_UTC(" + name + ") + NUMTODSINTERVAL(" + strconv.Itoa(minutes) +
				", 'MINUTE'), 'YYYY-MM-DD HH24:MI:SS.FF6')"
		}
		return "TO_CHAR(" + name + " AT TIME ZONE '" + offset + "', 'YYYY-MM-DD HH24:MI:SS.FF6')"
	}
	return name
}

// literal renders a value of a column for a fix file, a repair log or a
// message.
func (t *table) literal(c *column, d types.Datum) (string, error) {
	if t.sql == nil {
		return literal(c.target, d)
	}
	if c.pg == nil {
		return literal(c.target, d)
	}
	// The literal of the argument the target takes.
	arg, err := t.bindArg(c, d, true)
	if err != nil {
		return "", err
	}
	if t.sql.kind == targetTSQL {
		switch v := arg.(type) {
		case nil:
			return "NULL", nil
		case []byte:
			return "0x" + hex.EncodeToString(v), nil
		case bool:
			if v {
				return "1", nil
			}
			return "0", nil
		case string:
			return "N'" + strings.ReplaceAll(v, "'", "''") + "'", nil
		default:
			return "N'" + fmt.Sprint(v) + "'", nil
		}
	}
	if t.is(targetOracle) {
		switch v := arg.(type) {
		case nil:
			return "NULL", nil
		case []byte:
			return "HEXTORAW('" + hex.EncodeToString(v) + "')", nil
		case string:
			if len(v) > oracleLiteralBytes {
				return t.clobLiteral(v), nil
			}
			return "'" + strings.ReplaceAll(v, "'", "''") + "'", nil
		default:
			return "'" + strings.ReplaceAll(fmt.Sprint(v), "'", "''") + "'", nil
		}
	}
	switch v := arg.(type) {
	case nil:
		return "NULL", nil
	case []byte:
		return `'\x` + hex.EncodeToString(v) + `'`, nil
	case string:
		return "'" + strings.ReplaceAll(v, "'", "''") + "'", nil
	default:
		return "'" + fmt.Sprint(v) + "'", nil
	}
}

// Oracle and Dameng take text literals of 4000 bytes and RAW literals of
// 2000 bytes.
const (
	oracleLiteralBytes = 4000
	oracleRawBytes     = 2000
)

// clobLiteral spells a text longer than a literal as a concatenation of
// CLOBs of 1000 characters, 4000 bytes at most.
func (t *table) clobLiteral(s string) string {
	conv := "TO_CLOB("
	if d, ok := t.sql.dialect.(*oracle.Dialect); ok && (d.IsDameng() || d.IsYashan()) {
		// Dameng's TO_CLOB returns a VARCHAR; YashanDB has none.
		conv = "CAST("
	}
	var parts []string
	r := []rune(s)
	for len(r) > 0 {
		n := min(len(r), 1000)
		part := conv + "'" + strings.ReplaceAll(string(r[:n]), "'", "''") + "'"
		if conv == "CAST(" {
			part += " AS CLOB"
		}
		parts = append(parts, part+")")
		r = r[n:]
	}
	return strings.Join(parts, " || ")
}

// writeSession starts a fix file or a repair log: the session the
// statements need.
func (t *table) writeSession(sb *strings.Builder, timeZone string) {
	if t.sql == nil {
		writeSession(sb, timeZone)
		return
	}
	switch t.sql.kind {
	case targetTSQL:
		sb.WriteString("SET NOCOUNT ON;\n")
		return
	case targetOracle:
		// Values are written in the text forms of the applier's session.
		for _, stmt := range t.sql.dialect.(*oracle.Dialect).SessionSQL() {
			sb.WriteString(stmt + ";\n")
		}
		return
	}
	fmt.Fprintf(sb, "SET TIME ZONE '%s';\n", strings.ReplaceAll(timeZone, "'", "''"))
}

// upsertSQL writes one row: REPLACE INTO for TiDB, INSERT ... ON CONFLICT for
// the others, whose conflict target is the key.
func (t *table) upsertSQL(names, values []string) string {
	if t.sql == nil && t.managed {
		return t.mysqlUpsert(names, values)
	}
	if t.sql == nil {
		return "REPLACE INTO " + t.targetName() + " (" + strings.Join(names, ", ") + ") VALUES (" +
			strings.Join(values, ", ") + ")"
	}
	keys := make([]string, len(t.keys))
	isKey := make(map[int]bool, len(t.keys))
	for i, k := range t.keys {
		keys[i] = names[k]
		isKey[k] = true
	}
	var sets []string
	for i, n := range names {
		if !isKey[i] {
			sets = append(sets, n+" = EXCLUDED."+n)
		}
	}
	if t.is(targetOracle) {
		src := make([]string, len(names))
		cond := make([]string, len(keys))
		ins := make([]string, len(names))
		for i, n := range names {
			src[i] = values[i] + " AS " + n
			ins[i] = "S." + n
		}
		for i, k := range keys {
			cond[i] = "T." + k + " = S." + k
		}
		stmt := "MERGE INTO " + t.targetName() + " T USING (SELECT " + strings.Join(src, ", ") +
			" FROM DUAL) S ON (" + strings.Join(cond, " AND ") + ")"
		if len(sets) > 0 {
			for i := range sets {
				sets[i] = "T." + strings.Replace(sets[i], "EXCLUDED.", "S.", 1)
			}
			stmt += " WHEN MATCHED THEN UPDATE SET " + strings.Join(sets, ", ")
		}
		return stmt + " WHEN NOT MATCHED THEN INSERT (" + strings.Join(names, ", ") + ") VALUES (" +
			strings.Join(ins, ", ") + ")"
	}
	if t.sql.kind == targetTSQL {
		src := make([]string, len(names))
		cond := make([]string, len(keys))
		for i, n := range names {
			src[i] = values[i] + " AS " + n
		}
		for i, k := range keys {
			cond[i] = "T." + k + " = S." + k
		}
		ins := make([]string, len(names))
		for i, n := range names {
			ins[i] = "S." + n
		}
		stmt := "MERGE INTO " + t.targetName() + " WITH (HOLDLOCK) AS T USING (SELECT " + strings.Join(src, ", ") +
			") AS S ON " + strings.Join(cond, " AND ")
		if len(sets) > 0 {
			for i := range sets {
				sets[i] = "T." + strings.Replace(sets[i], "EXCLUDED.", "S.", 1)
			}
			stmt += " WHEN MATCHED THEN UPDATE SET " + strings.Join(sets, ", ")
		}
		return stmt + " WHEN NOT MATCHED THEN INSERT (" + strings.Join(names, ", ") + ") VALUES (" +
			strings.Join(ins, ", ") + ")"
	}
	conflict := " DO NOTHING"
	if len(sets) > 0 {
		conflict = " DO UPDATE SET " + strings.Join(sets, ", ")
	}
	return "INSERT INTO " + t.targetName() + " (" + strings.Join(names, ", ") + ") VALUES (" +
		strings.Join(values, ", ") + ") ON CONFLICT (" + strings.Join(keys, ", ") + ")" + conflict
}

// bindTarget pairs the carrier columns with the target catalog columns.
func (t *table) bindTarget(d sqltarget.Dialect, tt *sqltarget.TargetTable, timeZone string) error {
	t.sql = &sqlTarget{dialect: d, table: tt}
	switch d.(type) {
	case *sqlserver.Dialect:
		t.sql.kind = targetTSQL
	case *oracle.Dialect:
		t.sql.kind = targetOracle
	}
	oracleTarget, isOracleDialect := d.(*oracle.Dialect)
	allowNonFiniteFloats := t.sql.kind == targetPostgres ||
		(isOracleDialect && !oracleTarget.IsDameng() && !oracleTarget.IsYashan())
	t.sourceConv.AllowNonFiniteFloats = allowNonFiniteFloats
	t.tidbConv.AllowNonFiniteFloats = allowNonFiniteFloats
	if t.sql.kind != targetPostgres {
		loc, err := time.LoadLocation(timeZone)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "--time-zone "+timeZone)
		}
		// The offset now: a time zone with daylight saving time compares
		// the instants of the other season an hour apart.
		now := time.Now().In(loc)
		t.sql.offset = now.Format("-07:00")
		_, seconds := now.Zone()
		t.sql.offsetMinutes = seconds / 60
	}
	t.schema, t.targetTable = tt.Schema, tt.Name
	for _, c := range t.cols {
		for i := range tt.Columns {
			if tt.Columns[i].Name == c.target.Name.O {
				c.pg = &tt.Columns[i]
			}
		}
		if c.pg == nil {
			return errors.ErrExternalSourceTargetTable.GenWithStackByArgs(t.targetName(),
				"column "+c.target.Name.O+" is not in the catalog")
		}
		c.numberBits = t.yashan() && c.pg.Type.Kind == ir.KindBit
	}
	if d, ok := d.(*oracle.Dialect); ok && d.IsDameng() {
		for _, k := range t.keys {
			if c := t.cols[k].pg; c.Type.Kind == ir.KindString {
				// Dameng orders text by the bytes of its character set,
				// such as GB18030, not of UTF-8: the table is compared as
				// a set.
				t.unordered = true
			}
		}
	}
	return nil
}
