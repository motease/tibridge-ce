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

// Package oracleschema reads the definition of an Oracle table or View from
// the data dictionary and renders a TiDB table that holds its rows.
// TenSafe modified this file for TiBridge Community Edition.

package oracleschema

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
)

// Column is one Oracle column as ALL_TAB_COLS describes it.
type Column struct {
	Name       string
	DataType   string
	DataLength int64
	// Precision and Scale are -1 when the dictionary leaves them empty.
	Precision  int64
	Scale      int64
	CharLength int64
	Nullable   bool
}

const xmlTypeColumns = "DATA_TYPE IN ('XMLTYPE', 'SYS.XMLTYPE')"

// ReplicatedColumnsSQL keeps the visible XMLTYPE column. Oracle can mark it
// virtual because it exposes the XML stored in a hidden backing column.
const ReplicatedColumnsSQL = "HIDDEN_COLUMN = 'NO' AND (VIRTUAL_COLUMN = 'NO' OR " + xmlTypeColumns + ")"

var timestampRE = regexp.MustCompile(`^TIMESTAMP(\((\d)\))?$`)

// zonedRE matches a time with a time zone: TIMESTAMP(n) WITH TIME ZONE, and
// the DATETIME WITH TIME ZONE that Dameng names it.
var zonedRE = regexp.MustCompile(`^(TIMESTAMP(\((\d)\))?|DATETIME) WITH TIME ZONE$`)

// PreserveZonedTimestamp identifies Oracle timestamps whose fractional
// precision exceeds the native timestamp precision of portable sinks.
func PreserveZonedTimestamp(dataType string) bool {
	m := zonedRE.FindStringSubmatch(strings.ToUpper(strings.TrimSpace(dataType)))
	return m != nil && (m[3] == "7" || m[3] == "8" || m[3] == "9")
}

// UTCZonedTimestamp identifies Oracle zoned timestamps whose instants fit in
// a microsecond timestamp after conversion to UTC.
func UTCZonedTimestamp(dataType string) bool {
	t := strings.ToUpper(strings.TrimSpace(dataType))
	return strings.HasPrefix(t, "TIMESTAMP") &&
		(zonedRE.MatchString(t) || strings.HasSuffix(t, " WITH LOCAL TIME ZONE")) &&
		timestampFsp(Column{Scale: -1}, t) <= 6
}

// zonedFsp is the fraction digits of a time with a time zone.
func zonedFsp(c Column, t string) int64 {
	fsp := c.Scale
	if m := zonedRE.FindStringSubmatch(t); m[3] != "" {
		fsp, _ = strconv.ParseInt(m[3], 10, 64)
	}
	if fsp < 0 {
		fsp = 6
	}
	return fsp
}

// timestampFsp returns the fraction digits of a TIMESTAMP column, from its
// scale or the (n) of its type text; 6 when neither names them.
func timestampFsp(c Column, t string) int64 {
	fsp := c.Scale
	if m := fspRE.FindStringSubmatch(t); m != nil {
		fsp, _ = strconv.ParseInt(m[1], 10, 64)
	}
	if fsp < 0 {
		fsp = 6
	}
	return fsp
}

// TiDBType returns a TiDB column type that holds every value of the column as
// the capture writes it. It follows the Oracle to TiDB mapping of
// tibridge_o2tidb, except that a DATE keeps its time of day and an integral
// NUMBER(p) uses the smallest integer type that holds p digits. ok is false
// for types that the capture cannot stream, such as BFILE and objects, and
// for numbers no TiDB DECIMAL holds: a scale above 30, or
// more than 65 integer digits. A NUMBER without precision and a FLOAT of
// more than 15 decimal digits map to DECIMAL(65,30), whose values beyond 35
// integer or 30 fractional digits stop the applier rather than lose digits.
func TiDBType(c Column) (string, bool) {
	t := strings.ToUpper(strings.TrimSpace(c.DataType))
	switch {
	case t == "NUMBER":
		return numberType(c.Precision, c.Scale)
	case t == "INT" || t == "INTEGER":
		return "INT", true
	case t == "BIGINT":
		return "BIGINT", true
	case t == "SMALLINT":
		return "SMALLINT", true
	case t == "TINYINT":
		return "TINYINT", true
	case t == "DECIMAL" || t == "NUMERIC":
		return numberType(c.Precision, c.Scale)
	case t == "DOUBLE":
		return "DOUBLE", true
	case t == "REAL":
		return "FLOAT", true
	case t == "BIT":
		// A Dameng BIT is a boolean, 0 or 1, written as its number. A
		// YashanDB BIT(n) is a bit string: see TiDBTypeYashan.
		return "TINYINT(1)", true
	case t == "FLOAT":
		// FLOAT(p) holds decimal numbers of ceil(p*log10(2)) digits: a
		// DOUBLE shows those of up to 15 digits as they are, FLOAT(49)
		if c.Precision >= 1 && c.Precision <= 49 {
			return "DOUBLE", true
		}
		return "DECIMAL(65,30)", true
	case t == "BINARY_DOUBLE":
		return "DOUBLE", true
	case t == "BINARY_FLOAT":
		return "FLOAT", true
	case t == "DATE":
		return "DATETIME", true
	case t == "DATETIME":
		// Dameng's TIMESTAMP, whose scale holds its fraction digits
		return fmt.Sprintf("DATETIME(%d)", min(max(c.Scale, 0), 6)), true
	case timestampRE.MatchString(t):
		fsp := c.Scale
		if m := timestampRE.FindStringSubmatch(t); m[2] != "" {
			fsp, _ = strconv.ParseInt(m[2], 10, 64)
		}
		if fsp < 0 {
			fsp = 6
		}
		return fmt.Sprintf("DATETIME(%d)", min(fsp, 6)), true
	case PreserveZonedTimestamp(t):
		return "LONGTEXT", true
	case zonedRE.MatchString(t):
		// the wall clock of the sink time zone, as the applier writes it
		return fmt.Sprintf("DATETIME(%d)", min(zonedFsp(c, t), 6)), true
	case strings.HasPrefix(t, "TIMESTAMP") && strings.Contains(t, "LOCAL TIME ZONE"):
		// TIMESTAMP WITH LOCAL TIME ZONE: the wall clock of the session time
		// zone, whose value has no offset to keep.
		return fmt.Sprintf("DATETIME(%d)", min(timestampFsp(c, t), 6)), true
	case t == "ROWID":
		return "VARCHAR(18)", true
	case t == "UROWID":
		return "VARCHAR(4000)", true
	case t == "XMLTYPE" || t == "SYS.XMLTYPE":
		return "LONGTEXT", true
	case t == "BFILE":
		// the locator, as its directory and file name; the file itself is
		// outside the database.
		return "VARCHAR(4000)", true
	case t == "LONG":
		return "LONGTEXT", true
	case t == "VARCHAR2", t == "NVARCHAR2", t == "VARCHAR", t == "NVARCHAR":
		return fmt.Sprintf("VARCHAR(%d)", charLength(c)), true
	case t == "CHAR", t == "NCHAR":
		if n := charLength(c); n <= 255 {
			return fmt.Sprintf("CHAR(%d)", n), true
		}
		return fmt.Sprintf("VARCHAR(%d)", charLength(c)), true
	case t == "RAW", t == "BINARY", t == "VARBINARY":
		return fmt.Sprintf("VARBINARY(%d)", max(c.DataLength, 1)), true
	case t == "TEXT":
		return "LONGTEXT", true
	case strings.HasPrefix(t, "INTERVAL"):
		return "VARCHAR(64)", true
	case t == "CLOB", t == "NCLOB":
		return "LONGTEXT", true
	case t == "BLOB":
		return "LONGBLOB", true
	default:
		return "", false
	}
}

// TiDBTypeYashan returns the TiDB type of a YashanDB column. YStream
// preserves the UTC offset of both timestamp-with-time-zone variants, while
// TiDB has no timestamp type that can retain it. Keep those values as text;
// all other compatible types use the Oracle-family mapping above.
func TiDBTypeYashan(c Column) (string, bool) {
	t := strings.ToUpper(strings.TrimSpace(c.DataType))
	switch {
	case t == "XMLTYPE" || t == "XML":
		// YashanDB exposes XMLTYPE as an XML value in the wire protocol, but
		// stores its serialized document in the built-in object's CLOB member.
		return "LONGTEXT", true
	case strings.HasPrefix(t, "TIMESTAMP") && strings.HasSuffix(t, "TIME ZONE"):
		return "VARCHAR(64)", true
	case t == "BIT":
		if c.DataLength < 0 || c.DataLength > 64 {
			return "", false
		}
		return fmt.Sprintf("BIT(%d)", max(c.DataLength, 1)), true
	case t == "BOOLEAN":
		return "BOOLEAN", true
	case t == "TIME":
		return "TIME(6)", true
	case t == "JSON":
		return "JSON", true
	}
	return TiDBType(c)
}

// The digits of a TiDB DECIMAL: 65 in all, 30 of them fractional.
const (
	decimalDigits = 65
	decimalScale  = 30
)

func numberType(precision, scale int64) (string, bool) {
	switch {
	case precision < 0 && scale < 0:
		// NUMBER without precision holds any value, like tibridge_o2tidb.
		return "DECIMAL(65,30)", true
	case scale > decimalScale:
		// no DECIMAL keeps its fractional digits
		return "", false
	case precision < 0:
		// NUMBER(*,s), and INTEGER, which is NUMBER(*,0)
		return fmt.Sprintf("DECIMAL(38,%d)", max(scale, 0)), true
	case scale <= 0 && precision-scale <= 9:
		return "INT", true
	case scale <= 0 && precision-scale <= 18:
		return "BIGINT", true
	case scale < 0:
		if precision-scale > decimalDigits {
			// NUMBER(38,-28) holds 66 digits
			return "", false
		}
		return fmt.Sprintf("DECIMAL(%d,0)", precision-scale), true
	default:
		// NUMBER(3,5) holds 0.00xyz: the precision must cover the scale.
		return fmt.Sprintf("DECIMAL(%d,%d)", max(precision, scale), scale), true
	}
}

// TypeText is the type of a column as Oracle declares it, with its precision
// and scale, for messages.
func TypeText(c Column) string {
	t := strings.ToUpper(strings.TrimSpace(c.DataType))
	switch {
	case (t == "NUMBER" || t == "DECIMAL" || t == "NUMERIC") && c.Precision >= 0:
		return fmt.Sprintf("%s(%d,%d)", t, c.Precision, c.Scale)
	case (t == "NUMBER" || t == "DECIMAL" || t == "NUMERIC") && c.Scale >= 0:
		return fmt.Sprintf("%s(*,%d)", t, c.Scale)
	case t == "FLOAT" && c.Precision >= 0:
		return fmt.Sprintf("FLOAT(%d)", c.Precision)
	}
	return t
}

func charLength(c Column) int64 {
	if c.CharLength > 0 {
		return c.CharLength
	}
	return max(c.DataLength, 1)
}

// DatabaseCharsets reads the database and national character sets of the
// Oracle container selected by the caller.
func DatabaseCharsets(ctx context.Context, conn *sql.Conn) (string, string, error) {
	var charset, national string
	err := conn.QueryRowContext(ctx, `SELECT
 MAX(CASE WHEN PARAMETER = 'NLS_CHARACTERSET' THEN VALUE END),
 MAX(CASE WHEN PARAMETER = 'NLS_NCHAR_CHARACTERSET' THEN VALUE END)
 FROM NLS_DATABASE_PARAMETERS`).Scan(&charset, &national)
	return charset, national, err
}

// Describe reads the columns of an Oracle table or View and, for a table, its
// primary key or else its first unique key whose columns are all NOT NULL.
// The session must be in the container of the object.
func Describe(ctx context.Context, conn *sql.Conn, owner, table string) ([]Column, []string, error) {
	return describe(ctx, conn, owner, table, false)
}

// RequireBaseTable admits an ordinary Oracle table in the session's container.
// Materialized views can also have rows in ALL_TABLES, so check both names.
func RequireBaseTable(ctx context.Context, conn *sql.Conn, owner, table string) error {
	var count int
	err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_TABLES t
 WHERE t.OWNER = :1 AND t.TABLE_NAME = :2
   AND t.TEMPORARY = 'N' AND t.NESTED = 'NO' AND t.SECONDARY = 'N'
   AND NOT EXISTS (SELECT 1 FROM ALL_MVIEWS m WHERE m.OWNER = t.OWNER
                  AND (m.MVIEW_NAME = t.TABLE_NAME OR m.CONTAINER_NAME = t.TABLE_NAME))
   AND NOT EXISTS (SELECT 1 FROM ALL_EXTERNAL_TABLES e
                   WHERE e.OWNER = t.OWNER AND e.TABLE_NAME = t.TABLE_NAME)`, owner, table).Scan(&count)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "check Oracle base table "+owner+"."+table)
	}
	if count != 1 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("Oracle source %s.%s must be an accessible ordinary base table in TiBridge CE", owner, table))
	}
	return nil
}

// yashanPrecision reads the precision of a YashanDB column, whose
// dictionary gives a NUMBER without precision the precision 38 and no
// scale: it is a NUMBER without precision, as Oracle's.
const yashanPrecision = "CASE WHEN DATA_TYPE = 'NUMBER' AND DATA_SCALE IS NULL THEN -1 ELSE NVL(DATA_PRECISION, -1) END"

// DescribeYashan reads the Oracle-compatible YashanDB dictionary using the
// positional markers accepted by the pure-Go YashanDB driver.
func DescribeYashan(ctx context.Context, conn *sql.Conn, owner, table string) ([]Column, []string, error) {
	return describe(ctx, conn, owner, table, true)
}

func describe(ctx context.Context, conn *sql.Conn, owner, table string, yashan bool) ([]Column, []string, error) {
	ownerBind, tableBind := ":1", ":2"
	columnView := "ALL_TAB_COLS"
	visibility := " AND " + ReplicatedColumnsSQL
	precision := "NVL(DATA_PRECISION, -1)"
	if yashan {
		ownerBind, tableBind = "?", "?"
		// YashanDB's ALL_TAB_COLS has no HIDDEN_COLUMN or VIRTUAL_COLUMN.
		// ALL_TAB_COLUMNS exposes user-visible columns without those filters.
		columnView, visibility = "ALL_TAB_COLUMNS", ""
		precision = yashanPrecision
	}
	rows, err := conn.QueryContext(ctx, fmt.Sprintf(`SELECT COLUMN_NAME, DATA_TYPE, DATA_LENGTH, `+precision+`,
       NVL(DATA_SCALE, -1), NVL(CHAR_LENGTH, 0), NULLABLE
  FROM %s
 WHERE OWNER = %s AND TABLE_NAME = %s%s
 ORDER BY COLUMN_ID`, columnView, ownerBind, tableBind, visibility), owner, table)
	if err != nil {
		return nil, nil, err
	}
	var cols []Column
	notNull := map[string]bool{}
	for rows.Next() {
		var (
			c        Column
			nullable string
		)
		if err := rows.Scan(&c.Name, &c.DataType, &c.DataLength, &c.Precision, &c.Scale, &c.CharLength, &nullable); err != nil {
			rows.Close()
			return nil, nil, err
		}
		c.Nullable = nullable != "N"
		notNull[c.Name] = !c.Nullable
		cols = append(cols, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if len(cols) == 0 {
		engine := "Oracle"
		if yashan {
			engine = "YashanDB"
		}
		return nil, nil, errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(
			fmt.Sprintf("%s object %s.%s is not visible to the capture user", engine, owner, table))
	}

	rows, err = conn.QueryContext(ctx, fmt.Sprintf(`SELECT c.CONSTRAINT_NAME, cc.COLUMN_NAME
  FROM ALL_CONSTRAINTS c JOIN ALL_CONS_COLUMNS cc
    ON cc.OWNER = c.OWNER AND cc.CONSTRAINT_NAME = c.CONSTRAINT_NAME
 WHERE c.OWNER = %s AND c.TABLE_NAME = %s AND c.CONSTRAINT_TYPE IN ('P', 'U') AND c.STATUS = 'ENABLED'
 ORDER BY DECODE(c.CONSTRAINT_TYPE, 'P', 0, 1), c.CONSTRAINT_NAME, cc.POSITION`, ownerBind, tableBind), owner, table)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var (
		keys  [][]string
		names []string
	)
	for rows.Next() {
		var name, col string
		if err := rows.Scan(&name, &col); err != nil {
			return nil, nil, err
		}
		if len(names) == 0 || names[len(names)-1] != name {
			names = append(names, name)
			keys = append(keys, nil)
		}
		keys[len(keys)-1] = append(keys[len(keys)-1], col)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	for _, key := range keys {
		usable := true
		for _, col := range key {
			usable = usable && notNull[col]
		}
		if usable {
			return cols, key, nil
		}
	}
	return cols, nil, nil
}

// TargetColumn is one column of a created TiDB table.
type TargetColumn struct {
	Attributes initialddl.ColumnAttributes
	Name       string
	Type       string
	NotNull    bool
}

// CreateTableSQL renders a TiDB table with key, a list of column names, as
// its primary key. Text compares as binary, like in Oracle.
func CreateTableSQL(schema, table string, cols []TargetColumn, key []string) string {
	return CreateTableSQLWithIndexes(schema, table, cols, key, nil)
}

// CreateTableSQLWithUniques is CreateTableSQL with unique keys, each named
// with its columns.
func CreateTableSQLWithUniques(schema, table string, cols []TargetColumn, key []string, uniques []UniqueKey) string {
	return CreateTableSQLWithIndexes(schema, table, cols, key, SecondaryUniqueIndexes(uniques))
}

func SecondaryUniqueIndexes(keys []UniqueKey) []initialddl.Index {
	var indexes []initialddl.Index
	for _, k := range keys {
		indexes = append(indexes, initialddl.Index{Name: k.Name, Columns: k.Columns})
	}
	return indexes
}

// CreateTableSQLWithIndexes emits all representable keys in the atomic CREATE.
func CreateTableSQLWithIndexes(schema, table string, cols []TargetColumn, key []string, indexes []initialddl.Index) string {
	return renderCreateTable(schema, table, cols, key, indexes, nil, initialddl.Attributes{})
}

var mysqlIdentityType = regexp.MustCompile(`(?i)^(tinyint|smallint|mediumint|int|integer|bigint)(\([0-9]+\))?( unsigned)?( zerofill)?$`)

// CreateTableWithAttributes renders defaults, comments and allocators only
// after column and index routing has selected the physical target names.
func CreateTableWithAttributes(schema, table string, cols []TargetColumn, key []string, indexes []initialddl.Index, attrs initialddl.Attributes) (string, error) {
	noBackslash := attrs.NoBackslashEscapes
	clauses := make([]string, len(cols))
	var missingDefaults []string
	var start uint64
	names := make(map[string]bool, len(cols))
	for i, c := range cols {
		name := strings.ToLower(c.Name)
		if names[name] {
			return "", fmt.Errorf("multiple columns map to target column %s", c.Name)
		}
		names[name] = true
		a := c.Attributes
		if a.DefaultOnNull {
			missingDefaults = append(missingDefaults, fmt.Sprintf("%s (%s) 源默认值 DEFAULT ON NULL %q（目标无法等价转换）", c.Name, c.Type, a.Default.Value))
			continue
		}
		if a.Default.Kind != initialddl.NoDefault {
			value, err := attrs.MySQLColumnDefault(c.Name, c.Type, a.Default)
			if err != nil {
				missingDefaults = append(missingDefaults, fmt.Sprintf("%s (%s) 源默认值 %q（%v）", c.Name, c.Type, a.Default.Value, err))
				continue
			}
			// MySQL requires matching fractional precision on temporal column defaults.
			if strings.HasPrefix(value, "CURRENT_TIMESTAMP") {
				typ := strings.ToUpper(c.Type)
				for _, prefix := range []string{"DATETIME(", "TIMESTAMP("} {
					if strings.HasPrefix(typ, prefix) {
						value = "CURRENT_TIMESTAMP" + typ[len(prefix)-1:]
					}
				}
			}
			if value != "" {
				clauses[i] += " DEFAULT " + value
			}
		}
		if a.OnUpdate.Kind != initialddl.NoDefault {
			value, err := a.OnUpdate.MySQLDefault(noBackslash)
			if err != nil || a.OnUpdate.Kind != initialddl.CurrentTimestamp {
				return "", fmt.Errorf("column %s: unsupported ON UPDATE %q", c.Name, a.OnUpdate.Value)
			}
			clauses[i] += " ON UPDATE " + value
		}
		if g := a.Generator; g != nil {
			indexed := len(key) > 0 && key[0] == c.Name
			for _, idx := range indexes {
				indexed = indexed || len(idx.Columns) > 0 && idx.Columns[0] == c.Name
			}
			if !c.NotNull || !mysqlIdentityType.MatchString(strings.TrimSpace(c.Type)) || g.Cycle || g.Min != "" || g.Max != "" || g.Increment != "1" || start != 0 || a.Default.Kind != initialddl.NoDefault {
				return "", fmt.Errorf("column %s: %s cannot map to AUTO_INCREMENT (requires one non-null integer generator with increment 1, no cycle, custom bounds or default)", c.Name, g.Source)
			}
			if !indexed {
				// InnoDB requires AUTO_INCREMENT first in an index. A secondary
				// non-unique key preserves the configured replication key.
				indexName := "tibridge_auto_increment"
				used := map[string]bool{}
				for _, idx := range indexes {
					used[strings.ToLower(idx.Name)] = true
				}
				for n := 2; used[indexName]; n++ {
					indexName = fmt.Sprintf("tibridge_auto_increment_%d", n)
				}
				indexes = append(indexes, initialddl.Index{Name: indexName, NonUnique: true, Columns: []string{c.Name}})
			}
			start = 1
			if g.Start != "" {
				n, err := strconv.ParseUint(g.Start, 10, 64)
				if err != nil || n == 0 {
					return "", fmt.Errorf("column %s: unsupported AUTO_INCREMENT start %q", c.Name, g.Start)
				}
				start = n
			}
			if g.Next != "" {
				next, err := strconv.ParseUint(g.Next, 10, 64)
				if err != nil || next == 0 {
					return "", fmt.Errorf("column %s: unsupported next AUTO_INCREMENT value %q", c.Name, g.Next)
				}
				start = max(start, next)
			}
			clauses[i] += " AUTO_INCREMENT"
		}
		if a.Comment != "" {
			clauses[i] += " COMMENT " + initialddl.MySQLLiteral(a.Comment, noBackslash)
		}
	}
	if len(missingDefaults) > 0 {
		return "", fmt.Errorf("目标表 %s.%s 无法等价保留默认值：%s。请调整列映射或使用预置建表 SQL",
			schema, table, strings.Join(missingDefaults, "、"))
	}
	ddl := renderCreateTable(schema, table, cols, key, indexes, clauses, attrs)
	if start > 1 {
		ddl += " AUTO_INCREMENT=" + strconv.FormatUint(start, 10)
	}
	return ddl, nil
}

func renderCreateTable(schema, table string, cols []TargetColumn, key []string, indexes []initialddl.Index, clauses []string, attrs initialddl.Attributes) string {
	comment, noBackslash := attrs.Comment, attrs.NoBackslashEscapes
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (\n", common.QuoteSchema(schema, table))
	for i, c := range cols {
		null := ""
		if c.NotNull {
			null = " NOT NULL"
		}
		if clauses != nil {
			null += clauses[i]
		}
		fmt.Fprintf(&b, "  %s %s%s,\n", common.QuoteName(c.Name), c.Type, null)
	}
	quoted := make([]string, len(key))
	for i, k := range key {
		quoted[i] = common.QuoteName(k)
	}
	fmt.Fprintf(&b, "  PRIMARY KEY (%s)", strings.Join(quoted, ", "))
	if attrs.PrimaryComment != "" {
		b.WriteString(" COMMENT " + initialddl.MySQLLiteral(attrs.PrimaryComment, noBackslash))
	}
	for _, u := range indexes {
		fmt.Fprintf(&b, ",\n  %s", u.Definition())
		if u.Comment != "" {
			b.WriteString(" COMMENT " + initialddl.MySQLLiteral(u.Comment, noBackslash))
		}
	}
	b.WriteString("\n) DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin")
	if comment != "" {
		b.WriteString(" COMMENT=" + initialddl.MySQLLiteral(comment, noBackslash))
	}
	return b.String()
}

// UniqueKey is a unique key of a target table.
type UniqueKey struct {
	Name    string
	Columns []string
}
