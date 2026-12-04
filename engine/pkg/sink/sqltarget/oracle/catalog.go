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

package oracle

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

// Version11gQuery returns a row only on servers predating PDBs and identity columns.
// Qualify the system view so the target account's own schema cannot shadow it.
const Version11gQuery = `SELECT 1 FROM SYS.V_$VERSION WHERE BANNER LIKE 'Oracle Database 11g %' AND ROWNUM = 1`

const (
	findSchemaQuery = `SELECT USERNAME FROM ALL_USERS WHERE UPPER(USERNAME) = UPPER(:1)`

	findDamengSchemaQuery = `SELECT NAME FROM SYSOBJECTS WHERE TYPE$ = 'SCH' AND UPPER(NAME) = UPPER(:1)`

	findTableQuery = `SELECT OWNER, TABLE_NAME FROM ALL_TABLES
WHERE UPPER(OWNER) = UPPER(:1) AND UPPER(TABLE_NAME) = UPPER(:2)`

	columnsQuery = `SELECT COLUMN_NAME, DATA_TYPE, NVL(DATA_LENGTH, 0), NVL(DATA_PRECISION, -1), NVL(DATA_SCALE, -1),
	NVL(CHAR_LENGTH, 0), NULLABLE, CASE WHEN DATA_DEFAULT IS NULL THEN 0 ELSE 1 END, VIRTUAL_COLUMN
FROM ALL_TAB_COLS WHERE OWNER = :1 AND TABLE_NAME = :2 AND HIDDEN_COLUMN = 'NO' ORDER BY COLUMN_ID`

	identityColumnQuery = `SELECT COLUMN_NAME FROM ALL_TAB_IDENTITY_COLS
WHERE OWNER = :1 AND TABLE_NAME = :2 AND ROWNUM = 1`

	indexesQuery = `SELECT i.INDEX_NAME, i.UNIQUENESS, NVL(c.CONSTRAINT_TYPE, ' '), NVL(c.CONSTRAINT_NAME, ' '),
	CASE WHEN i.INDEX_TYPE LIKE 'FUNCTION-BASED%' THEN 1 ELSE 0 END
FROM ALL_INDEXES i LEFT JOIN ALL_CONSTRAINTS c
	ON c.OWNER = i.TABLE_OWNER AND c.TABLE_NAME = i.TABLE_NAME AND c.INDEX_NAME = i.INDEX_NAME
	AND c.CONSTRAINT_TYPE IN ('P', 'U')
WHERE i.TABLE_OWNER = :1 AND i.TABLE_NAME = :2
ORDER BY CASE WHEN c.CONSTRAINT_TYPE = 'P' THEN 0 ELSE 1 END, i.INDEX_NAME`

	indexColumnsQuery = `SELECT INDEX_NAME, COLUMN_NAME FROM ALL_IND_COLUMNS
WHERE TABLE_OWNER = :1 AND TABLE_NAME = :2 ORDER BY INDEX_NAME, COLUMN_POSITION`

	indexExpressionsQuery = `SELECT c.INDEX_NAME,c.COLUMN_NAME,e.COLUMN_EXPRESSION
FROM ALL_IND_COLUMNS c JOIN ALL_IND_EXPRESSIONS e
ON e.INDEX_OWNER=c.INDEX_OWNER AND e.INDEX_NAME=c.INDEX_NAME AND e.COLUMN_POSITION=c.COLUMN_POSITION
WHERE c.TABLE_OWNER=:1 AND c.TABLE_NAME=:2`

	// YashanDB has no hidden or virtual columns in ALL_TAB_COLUMNS. Its
	// dictionary gives a NUMBER without precision the precision 38 and no
	// scale.
	yashanColumnsQuery = `SELECT COLUMN_NAME, DATA_TYPE, NVL(DATA_LENGTH, 0),
	CASE WHEN DATA_TYPE = 'NUMBER' AND DATA_SCALE IS NULL THEN -1 ELSE NVL(DATA_PRECISION, -1) END, NVL(DATA_SCALE, -1),
	NVL(CHAR_LENGTH, 0), NULLABLE, CASE WHEN DATA_DEFAULT IS NULL THEN 0 ELSE 1 END, 'NO'
FROM ALL_TAB_COLUMNS WHERE OWNER = :1 AND TABLE_NAME = :2 ORDER BY COLUMN_ID`

	yashanHexColumnsQuery = `SELECT COLUMN_NAME FROM ALL_COL_COMMENTS
WHERE OWNER = :1 AND TABLE_NAME = :2 AND COMMENTS = '` + HexComment + `'`
)

// bindMarkers spells the :n binds of a dictionary query in the markers of
// the dialect.
func (d *Dialect) bindMarkers(query string) string {
	if !d.yas {
		return query
	}
	return strings.NewReplacer(":1", "?", ":2", "?").Replace(query)
}

func queryErr(err error, what string) error {
	return errors.WrapError(errors.ErrSQLTargetQuery, err, what)
}

// pick prefers the exact name and accepts a single case-insensitive match.
func pick(found [][2]string, schema, table string) (*[2]string, error) {
	for i := range found {
		if found[i][0] == schema && found[i][1] == table {
			return &found[i], nil
		}
	}
	switch len(found) {
	case 0:
		return nil, nil
	case 1:
		return &found[0], nil
	}
	return nil, errors.ErrSQLTargetTable.GenWithStackByArgs(schema+"."+table,
		"names differing only in case match several tables")
}

// LoadSchema implements sqltarget.Dialect: an Oracle schema is a user.
func (d *Dialect) LoadSchema(ctx context.Context, q sqltarget.Querier, schema string) (string, error) {
	query := findSchemaQuery
	if d.dm {
		query = findDamengSchemaQuery
	}
	rows, err := q.QueryContext(ctx, d.bindMarkers(query), schema)
	if err != nil {
		return "", queryErr(err, "find user "+schema)
	}
	defer rows.Close()
	var found [][2]string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return "", queryErr(err, "find user "+schema)
		}
		found = append(found, [2]string{name, name})
	}
	if err := rows.Err(); err != nil {
		return "", queryErr(err, "find user "+schema)
	}
	p, err := pick(found, schema, schema)
	if err != nil || p == nil {
		return "", err
	}
	return p[0], nil
}

// IsEmpty implements sqltarget.Dialect.
func (d *Dialect) IsEmpty(ctx context.Context, q sqltarget.Querier, t *sqltarget.TargetTable) (bool, error) {
	var one int
	err := q.QueryRowContext(ctx, "SELECT 1 FROM "+d.qualified(t)+" WHERE ROWNUM = 1").Scan(&one)
	if err == nil {
		return false, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	return false, queryErr(err, "read "+t.Schema+"."+t.Name)
}

// LoadTable implements sqltarget.Dialect.
func (d *Dialect) LoadTable(ctx context.Context, q sqltarget.Querier, schema, table string) (*sqltarget.TargetTable, error) {
	what := schema + "." + table
	rows, err := q.QueryContext(ctx, d.bindMarkers(findTableQuery), schema, table)
	if err != nil {
		return nil, queryErr(err, "find table "+what)
	}
	var found [][2]string
	for rows.Next() {
		var owner, name string
		if err := rows.Scan(&owner, &name); err != nil {
			rows.Close()
			return nil, queryErr(err, "find table "+what)
		}
		found = append(found, [2]string{owner, name})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, queryErr(err, "find table "+what)
	}
	rel, err := pick(found, schema, table)
	if err != nil || rel == nil {
		return nil, err
	}
	t := &sqltarget.TargetTable{Schema: rel[0], Name: rel[1]}
	if d.strict {
		var column string
		err := q.QueryRowContext(ctx, identityColumnQuery, t.Schema, t.Name).Scan(&column)
		if err == nil {
			return nil, errors.ErrSQLTargetTable.GenWithStackByArgs(what, "Oracle identity column "+column+" is unsupported")
		}
		if !errors.Is(err, sql.ErrNoRows) {
			code, _ := errorCode(err)
			var legacy int
			if code != 942 || q.QueryRowContext(ctx, Version11gQuery).Scan(&legacy) != nil || legacy != 1 {
				return nil, queryErr(err, "read identity columns of "+what)
			}
		}
	}

	byName := make(map[string]int)
	query := columnsQuery
	if d.yas {
		query = yashanColumnsQuery
	}
	rows, err = q.QueryContext(ctx, d.bindMarkers(query), t.Schema, t.Name)
	if err != nil {
		return nil, queryErr(err, "read columns of "+what)
	}
	for rows.Next() {
		var (
			col                            sqltarget.TargetColumn
			typ, nullable, virtual         string
			length, precision, scale, char int64
			hasDefault                     int
		)
		if err := rows.Scan(&col.Name, &typ, &length, &precision, &scale, &char, &nullable, &hasDefault, &virtual); err != nil {
			rows.Close()
			return nil, queryErr(err, "read columns of "+what)
		}
		if d.dm {
			col.Type, col.TypeName = damengLogicalType(typ, length, precision, scale, char)
		} else if d.yas {
			col.Type, col.TypeName = yashanLogicalType(typ, length, precision, scale, char)
		} else {
			col.Type, col.TypeName = logicalType(typ, length, precision, scale, char)
		}
		col.Type.SourceName = col.TypeName
		col.Nullable = nullable == "Y"
		col.HasDefault = hasDefault == 1
		col.Generated = virtual == "YES"
		byName[col.Name] = len(t.Columns)
		t.Columns = append(t.Columns, col)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, queryErr(err, "read columns of "+what)
	}
	if d.yas {
		if err := d.loadHexColumns(ctx, q, t, byName, what); err != nil {
			return nil, err
		}
	}

	type index struct {
		sqltarget.TargetIndex
		function bool
	}
	indexes := make(map[string]*index)
	var order []string
	var hasExpressions bool
	rows, err = q.QueryContext(ctx, d.bindMarkers(indexesQuery), t.Schema, t.Name)
	if err != nil {
		return nil, queryErr(err, "read indexes of "+what)
	}
	for rows.Next() {
		var (
			idx                  index
			uniqueness, kind, cn string
			function             int
		)
		if err := rows.Scan(&idx.Name, &uniqueness, &kind, &cn, &function); err != nil {
			rows.Close()
			return nil, queryErr(err, "read indexes of "+what)
		}
		if _, seen := indexes[idx.Name]; seen {
			continue
		}
		// YashanDB says Y.
		idx.Unique = uniqueness == "UNIQUE" || uniqueness == "Y"
		idx.Primary = kind == "P"
		if kind == "P" || kind == "U" {
			idx.Constraint = cn
		}
		idx.function = function == 1
		hasExpressions = hasExpressions || idx.function
		indexes[idx.Name] = &idx
		order = append(order, idx.Name)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, queryErr(err, "read indexes of "+what)
	}
	var utcColumns map[string]map[string]int
	if hasExpressions && !d.dm && !d.yas {
		utcColumns, err = d.utcIndexColumns(ctx, q, t)
		if err != nil {
			return nil, queryErr(err, "read timestamp index columns of "+what)
		}
		for name := range utcColumns {
			if idx := indexes[name]; idx != nil {
				idx.function = false
			}
		}
	}
	rows, err = q.QueryContext(ctx, d.bindMarkers(indexColumnsQuery), t.Schema, t.Name)
	if err != nil {
		return nil, queryErr(err, "read index columns of "+what)
	}
	defer rows.Close()
	for rows.Next() {
		var name, column string
		if err := rows.Scan(&name, &column); err != nil {
			return nil, queryErr(err, "read index columns of "+what)
		}
		idx, ok := indexes[name]
		if !ok || idx.function {
			continue
		}
		c, known := utcColumns[name][column]
		if !known {
			c, known = byName[column]
		}
		if !known || len(utcColumns[name]) > 0 && t.Columns[c].Generated {
			idx.function = true
			continue
		}
		idx.Columns = append(idx.Columns, c)
	}
	if err := rows.Err(); err != nil {
		return nil, queryErr(err, "read index columns of "+what)
	}
	for _, name := range order {
		idx := indexes[name]
		if idx.function {
			idx.Columns = nil
		} else if len(idx.Columns) == 0 {
			// the clustered index of the row ids of a Dameng table
			continue
		}
		t.Indexes = append(t.Indexes, idx.TargetIndex)
		if idx.Unique && len(idx.Columns) > 0 {
			t.UniqueKeys = append(t.UniqueKeys, idx.Columns)
		}
	}
	return t, nil
}

// Oracle implements an index on TIMESTAMP WITH TIME ZONE with a hidden
// SYS_EXTRACT_UTC column. Only this exact expression represents the source
// timestamp key. Keep arbitrary functional indexes out of the row-key catalog.
func (d *Dialect) utcIndexColumns(ctx context.Context, q sqltarget.Querier, t *sqltarget.TargetTable) (map[string]map[string]int, error) {
	timestamps := make(map[string]int)
	for i, col := range t.Columns {
		if col.Type.Kind == ir.KindTimestampTZ && !col.Generated {
			timestamps["SYS_EXTRACT_UTC("+d.QuoteIdent(col.Name)+")"] = i
		}
	}
	if len(timestamps) == 0 {
		return nil, nil
	}
	rows, err := q.QueryContext(ctx, indexExpressionsQuery, t.Schema, t.Name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	offsets := make(map[string]map[string]int)
	for rows.Next() {
		var index, column, expr string
		if err := rows.Scan(&index, &column, &expr); err != nil {
			return nil, err
		}
		if i, ok := timestamps[strings.TrimSpace(expr)]; ok {
			if offsets[index] == nil {
				offsets[index] = make(map[string]int)
			}
			offsets[index][column] = i
		}
	}
	return offsets, rows.Err()
}

// loadHexColumns marks the text columns of a YashanDB table that hold
// binary values as hex (HexComment).
func (d *Dialect) loadHexColumns(ctx context.Context, q sqltarget.Querier, t *sqltarget.TargetTable,
	byName map[string]int, what string,
) error {
	rows, err := q.QueryContext(ctx, d.bindMarkers(yashanHexColumnsQuery), t.Schema, t.Name)
	if err != nil {
		return queryErr(err, "read column comments of "+what)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return queryErr(err, "read column comments of "+what)
		}
		i, ok := byName[name]
		if !ok || t.Columns[i].Type.Kind != ir.KindString {
			continue
		}
		col := &t.Columns[i]
		col.Type = ir.Type{Kind: ir.KindBytes, Length: col.Type.Length / 2, SourceName: col.TypeName}
		col.HexBytes = true
	}
	if err := rows.Err(); err != nil {
		return queryErr(err, "read column comments of "+what)
	}
	return nil
}

var timestampRE = regexp.MustCompile(`^TIMESTAMP\((\d)\)( WITH (LOCAL )?TIME ZONE)?$`)

// logicalType maps an Oracle column type to ir, and spells it.
func logicalType(name string, length, precision, scale, char int64) (ir.Type, string) {
	chars := char
	if chars <= 0 {
		chars = length
	}
	switch {
	case name == "NUMBER":
		switch {
		case precision < 0 && scale < 0:
			return ir.Type{Kind: ir.KindDecimal}, "NUMBER"
		case precision < 0:
			return ir.Type{Kind: ir.KindDecimal, Precision: 38, Scale: int(scale)}, fmt.Sprintf("NUMBER(*,%d)", scale)
		case scale < 0:
			return ir.Type{Kind: ir.KindDecimal, Precision: int(precision - scale)}, fmt.Sprintf("NUMBER(%d,%d)", precision, scale)
		}
		return ir.Type{Kind: ir.KindDecimal, Precision: int(precision), Scale: int(scale)},
			fmt.Sprintf("NUMBER(%d,%d)", precision, scale)
	case name == "FLOAT":
		return ir.Type{Kind: ir.KindDecimal}, fmt.Sprintf("FLOAT(%d)", precision)
	case name == "BINARY_FLOAT":
		return ir.Type{Kind: ir.KindFloat32}, name
	case name == "BINARY_DOUBLE":
		return ir.Type{Kind: ir.KindFloat64}, name
	case name == "VARCHAR2" || name == "NVARCHAR2":
		return ir.Type{Kind: ir.KindString, Length: int(chars)}, fmt.Sprintf("%s(%d CHAR)", name, chars)
	case name == "CHAR" || name == "NCHAR":
		return ir.Type{Kind: ir.KindString, Length: int(chars), Fixed: true}, fmt.Sprintf("%s(%d CHAR)", name, chars)
	case name == "CLOB" || name == "NCLOB" || name == "LONG":
		return ir.Type{Kind: ir.KindString}, name
	case name == "RAW":
		return ir.Type{Kind: ir.KindBytes, Length: int(length)}, fmt.Sprintf("RAW(%d)", length)
	case name == "BLOB" || name == "LONG RAW":
		return ir.Type{Kind: ir.KindBytes}, name
	case name == "DATE":
		// An Oracle DATE has a time of day.
		return ir.Type{Kind: ir.KindTimestamp}, name
	case timestampRE.MatchString(name):
		m := timestampRE.FindStringSubmatch(name)
		frac, _ := strconv.Atoi(m[1])
		if m[2] != "" {
			return ir.Type{Kind: ir.KindTimestampTZ, FracDigits: frac}, name
		}
		return ir.Type{Kind: ir.KindTimestamp, FracDigits: frac}, name
	case strings.HasPrefix(name, "INTERVAL"):
		return ir.Type{Kind: ir.KindString, Length: 64}, name
	}
	return ir.Type{Kind: ir.KindUnknown}, name
}

// damengLogicalType maps a Dameng column type to ir, and spells it. Its
// dictionary names the precision of times in DATA_SCALE; a DATE of the
// Oracle compatible mode is a TIMESTAMP(0) there.
func damengLogicalType(name string, length, precision, scale, char int64) (ir.Type, string) {
	chars := char
	if chars <= 0 {
		chars = length
	}
	frac := int(max(scale, 0))
	switch name {
	case "TINYINT", "BYTE":
		return ir.Type{Kind: ir.KindInt, Bits: 8}, "TINYINT"
	case "SMALLINT":
		return ir.Type{Kind: ir.KindInt, Bits: 16}, name
	case "INT", "INTEGER", "PLS_INTEGER":
		return ir.Type{Kind: ir.KindInt, Bits: 32}, "INT"
	case "BIGINT":
		return ir.Type{Kind: ir.KindInt, Bits: 64}, name
	case "NUMBER", "NUMERIC", "DECIMAL", "DEC":
		if precision <= 0 {
			return ir.Type{Kind: ir.KindDecimal}, "NUMBER"
		}
		return ir.Type{Kind: ir.KindDecimal, Precision: int(precision), Scale: int(max(scale, 0))},
			fmt.Sprintf("NUMBER(%d,%d)", precision, max(scale, 0))
	case "REAL":
		return ir.Type{Kind: ir.KindFloat32}, name
	case "FLOAT", "DOUBLE", "DOUBLE PRECISION":
		return ir.Type{Kind: ir.KindFloat64}, "DOUBLE"
	case "VARCHAR", "VARCHAR2", "NVARCHAR", "NVARCHAR2":
		return ir.Type{Kind: ir.KindString, Length: int(chars)}, fmt.Sprintf("VARCHAR(%d CHAR)", chars)
	case "CHAR", "CHARACTER", "NCHAR":
		return ir.Type{Kind: ir.KindString, Length: int(chars), Fixed: true}, fmt.Sprintf("CHAR(%d CHAR)", chars)
	case "CLOB", "TEXT", "LONGVARCHAR", "NCLOB":
		return ir.Type{Kind: ir.KindString}, "CLOB"
	case "VARBINARY", "RAW":
		return ir.Type{Kind: ir.KindBytes, Length: int(length)}, fmt.Sprintf("VARBINARY(%d)", length)
	case "BINARY":
		return ir.Type{Kind: ir.KindBytes, Length: int(length)}, fmt.Sprintf("BINARY(%d)", length)
	case "BLOB", "IMAGE", "LONGVARBINARY":
		return ir.Type{Kind: ir.KindBytes}, "BLOB"
	case "BIT", "BOOLEAN", "BOOL":
		return ir.Type{Kind: ir.KindBool}, "BIT"
	case "DATE":
		return ir.Type{Kind: ir.KindDate}, name
	case "TIME":
		return ir.Type{Kind: ir.KindTime, FracDigits: frac}, fmt.Sprintf("TIME(%d)", frac)
	case "TIMESTAMP", "DATETIME":
		return ir.Type{Kind: ir.KindTimestamp, FracDigits: frac}, fmt.Sprintf("TIMESTAMP(%d)", frac)
	case "DATETIME WITH TIME ZONE", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITH LOCAL TIME ZONE":
		return ir.Type{Kind: ir.KindTimestampTZ, FracDigits: frac}, fmt.Sprintf("TIMESTAMP(%d) WITH TIME ZONE", frac)
	}
	if strings.HasPrefix(name, "INTERVAL") {
		return ir.Type{Kind: ir.KindString, Length: 64}, name
	}
	return ir.Type{Kind: ir.KindUnknown}, name
}

// yashanLogicalType maps a YashanDB column type to ir, and spells it. Its
// dictionary names VARCHAR2 VARCHAR, BINARY_DOUBLE DOUBLE, and the
// precision of times in DATA_PRECISION; its FLOAT is a single precision
// number and its BIT(n) a bit string.
func yashanLogicalType(name string, length, precision, scale, char int64) (ir.Type, string) {
	chars := char
	if chars <= 0 {
		chars = length
	}
	frac := 6
	if precision >= 0 {
		frac = int(precision)
	}
	switch name {
	case "TINYINT":
		return ir.Type{Kind: ir.KindInt, Bits: 8}, name
	case "SMALLINT":
		return ir.Type{Kind: ir.KindInt, Bits: 16}, name
	case "INT", "INTEGER":
		return ir.Type{Kind: ir.KindInt, Bits: 32}, "INT"
	case "BIGINT":
		return ir.Type{Kind: ir.KindInt, Bits: 64}, name
	case "NUMBER", "NUMERIC", "DECIMAL":
		switch {
		case precision < 0 && scale < 0:
			return ir.Type{Kind: ir.KindDecimal}, "NUMBER"
		case precision < 0:
			return ir.Type{Kind: ir.KindDecimal, Precision: 38, Scale: int(scale)}, fmt.Sprintf("NUMBER(*,%d)", scale)
		case scale < 0:
			return ir.Type{Kind: ir.KindDecimal, Precision: int(precision - scale)}, fmt.Sprintf("NUMBER(%d,%d)", precision, scale)
		}
		return ir.Type{Kind: ir.KindDecimal, Precision: int(precision), Scale: int(scale)},
			fmt.Sprintf("NUMBER(%d,%d)", precision, scale)
	case "FLOAT", "REAL", "BINARY_FLOAT":
		return ir.Type{Kind: ir.KindFloat32}, "FLOAT"
	case "DOUBLE", "BINARY_DOUBLE":
		return ir.Type{Kind: ir.KindFloat64}, "DOUBLE"
	case "BOOLEAN":
		return ir.Type{Kind: ir.KindBool}, name
	case "BIT":
		return ir.Type{Kind: ir.KindBit, Length: int(max(length, 1))}, fmt.Sprintf("BIT(%d)", max(length, 1))
	case "VARCHAR", "VARCHAR2":
		return ir.Type{Kind: ir.KindString, Length: int(chars)}, fmt.Sprintf("VARCHAR(%d CHAR)", chars)
	case "NVARCHAR", "NVARCHAR2":
		return ir.Type{Kind: ir.KindString, Length: int(chars)}, fmt.Sprintf("NVARCHAR(%d)", chars)
	case "CHAR":
		return ir.Type{Kind: ir.KindString, Length: int(chars), Fixed: true}, fmt.Sprintf("CHAR(%d CHAR)", chars)
	case "NCHAR":
		return ir.Type{Kind: ir.KindString, Length: int(chars), Fixed: true}, fmt.Sprintf("NCHAR(%d)", chars)
	case "CLOB", "NCLOB":
		return ir.Type{Kind: ir.KindString}, name
	case "RAW":
		return ir.Type{Kind: ir.KindBytes, Length: int(length)}, fmt.Sprintf("RAW(%d)", length)
	case "BLOB":
		return ir.Type{Kind: ir.KindBytes}, name
	case "JSON":
		return ir.Type{Kind: ir.KindJSON}, name
	case "DATE":
		// A YashanDB DATE has a time of day.
		return ir.Type{Kind: ir.KindTimestamp}, name
	case "TIME":
		return ir.Type{Kind: ir.KindTime, FracDigits: frac}, name
	case "TIMESTAMP":
		return ir.Type{Kind: ir.KindTimestamp, FracDigits: frac}, fmt.Sprintf("TIMESTAMP(%d)", frac)
	case "TIMESTAMP WITH TIME ZONE":
		return ir.Type{Kind: ir.KindTimestampTZ, FracDigits: frac}, fmt.Sprintf("TIMESTAMP(%d) WITH TIME ZONE", frac)
	case "TIMESTAMP WITH LOCAL TIME ZONE":
		return ir.Type{Kind: ir.KindTimestampTZ, FracDigits: frac},
			fmt.Sprintf("TIMESTAMP(%d) WITH LOCAL TIME ZONE", frac)
	}
	if strings.HasPrefix(name, "INTERVAL") {
		return ir.Type{Kind: ir.KindString, Length: 64}, name
	}
	return ir.Type{Kind: ir.KindUnknown}, name
}
