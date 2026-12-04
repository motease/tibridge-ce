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

package sqlserver

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

// The catalog queries run on SQL Server 2008 and later.
const (
	findSchemaQuery = `SELECT name FROM sys.schemas WHERE LOWER(name) = LOWER(@p1)`

	findTableQuery = `SELECT t.object_id, s.name, t.name
FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE LOWER(s.name) = LOWER(@p1) AND LOWER(t.name) = LOWER(@p2)`

	// TYPE_NAME(system_type_id) resolves alias types to their base type.
	columnsQuery = `SELECT c.column_id, c.name, TYPE_NAME(c.system_type_id), c.max_length, c.precision, c.scale,
	c.is_nullable, CASE WHEN c.default_object_id <> 0 THEN 1 ELSE 0 END, c.is_computed, c.is_identity,
	COALESCE(c.collation_name, N''),
	COALESCE(CONVERT(int, COLLATIONPROPERTY(c.collation_name, 'CodePage')), 0),
	COALESCE(CONVERT(int, COLLATIONPROPERTY(c.collation_name, 'Version')), 0)
FROM sys.columns c WHERE c.object_id = @p1 ORDER BY c.column_id`

	indexesQuery = `SELECT i.index_id, i.name, i.is_unique, i.is_primary_key, i.has_filter, i.is_disabled,
	CASE WHEN i.is_primary_key = 1 OR i.is_unique_constraint = 1 THEN i.name ELSE '' END
FROM sys.indexes i WHERE i.object_id = @p1 AND i.type IN (1, 2) AND i.is_hypothetical = 0 ORDER BY i.is_primary_key DESC, i.index_id`

	indexColumnsQuery = `SELECT index_id, column_id FROM sys.index_columns
WHERE object_id = @p1 AND is_included_column = 0 AND key_ordinal > 0 ORDER BY index_id, key_ordinal`
)

func queryErr(err error, what string) error {
	return errors.WrapError(errors.ErrSQLTargetQuery, err, what)
}

type relation struct {
	id           int64
	schema, name string
}

// pickRelation prefers the exact name and accepts a single
// case-insensitive match.
func pickRelation(found []relation, schema, table string) (*relation, error) {
	for i := range found {
		if found[i].schema == schema && found[i].name == table {
			return &found[i], nil
		}
	}
	switch len(found) {
	case 0:
		return nil, nil
	case 1:
		return &found[0], nil
	}
	names := make([]string, 0, len(found))
	for _, r := range found {
		names = append(names, fmt.Sprintf("[%s].[%s]", r.schema, r.name))
	}
	return nil, errors.ErrSQLTargetTable.GenWithStackByArgs(schema+"."+table,
		"names differing only in case match several tables: "+strings.Join(names, ", "))
}

// LoadSchema implements sqltarget.Dialect.
func (*Dialect) LoadSchema(ctx context.Context, q sqltarget.Querier, schema string) (string, error) {
	rows, err := q.QueryContext(ctx, findSchemaQuery, schema)
	if err != nil {
		return "", queryErr(err, "find schema "+schema)
	}
	defer rows.Close()
	var found []relation
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return "", queryErr(err, "find schema "+schema)
		}
		found = append(found, relation{schema: name, name: name})
	}
	if err := rows.Err(); err != nil {
		return "", queryErr(err, "find schema "+schema)
	}
	rel, err := pickRelation(found, schema, schema)
	if err != nil || rel == nil {
		return "", err
	}
	return rel.schema, nil
}

// IsEmpty implements sqltarget.Dialect.
func (d *Dialect) IsEmpty(ctx context.Context, q sqltarget.Querier, t *sqltarget.TargetTable) (bool, error) {
	var one int
	err := q.QueryRowContext(ctx, "SELECT TOP 1 1 FROM "+d.qualified(t)).Scan(&one)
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
	rows, err := q.QueryContext(ctx, findTableQuery, schema, table)
	if err != nil {
		return nil, queryErr(err, "find table "+what)
	}
	var found []relation
	for rows.Next() {
		var r relation
		if err := rows.Scan(&r.id, &r.schema, &r.name); err != nil {
			rows.Close()
			return nil, queryErr(err, "find table "+what)
		}
		found = append(found, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, queryErr(err, "find table "+what)
	}
	rel, err := pickRelation(found, schema, table)
	if err != nil || rel == nil {
		return nil, err
	}

	t := &sqltarget.TargetTable{Schema: rel.schema, Name: rel.name}
	byID := make(map[int]int)
	rows, err = q.QueryContext(ctx, columnsQuery, rel.id)
	if err != nil {
		return nil, queryErr(err, "read columns of "+what)
	}
	for rows.Next() {
		var (
			id                          int
			col                         sqltarget.TargetColumn
			typ                         string
			maxLen, precision, scale    int
			hasDefault, computed, ident bool
		)
		if err := rows.Scan(&id, &col.Name, &typ, &maxLen, &precision, &scale, &col.Nullable,
			&hasDefault, &computed, &ident, &col.Collation, &col.CodePage, &col.CollationVersion); err != nil {
			rows.Close()
			return nil, queryErr(err, "read columns of "+what)
		}
		if col.Collation != "" && !collationIdentifier.MatchString(col.Collation) {
			rows.Close()
			return nil, errors.ErrSQLTargetTable.GenWithStackByArgs(what, "column collation is not a valid identifier")
		}
		col.Type, col.TypeName = logicalType(typ, maxLen, precision, scale)
		col.Type.SourceName = col.TypeName
		col.HasDefault = hasDefault
		// A rowversion column is written by the server only.
		col.Generated = computed || typ == "timestamp"
		col.Identity = ident
		byID[id] = len(t.Columns)
		t.Columns = append(t.Columns, col)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, queryErr(err, "read columns of "+what)
	}

	type index struct {
		sqltarget.TargetIndex
		filtered bool
	}
	indexes := make(map[int]*index)
	var order []int
	rows, err = q.QueryContext(ctx, indexesQuery, rel.id)
	if err != nil {
		return nil, queryErr(err, "read indexes of "+what)
	}
	for rows.Next() {
		var (
			id  int
			idx index
		)
		if err := rows.Scan(&id, &idx.Name, &idx.Unique, &idx.Primary, &idx.filtered, &idx.Disabled, &idx.Constraint); err != nil {
			rows.Close()
			return nil, queryErr(err, "read indexes of "+what)
		}
		indexes[id] = &idx
		order = append(order, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, queryErr(err, "read indexes of "+what)
	}
	rows, err = q.QueryContext(ctx, indexColumnsQuery, rel.id)
	if err != nil {
		return nil, queryErr(err, "read index columns of "+what)
	}
	defer rows.Close()
	for rows.Next() {
		var id, col int
		if err := rows.Scan(&id, &col); err != nil {
			return nil, queryErr(err, "read index columns of "+what)
		}
		if idx, ok := indexes[id]; ok {
			idx.Columns = append(idx.Columns, byID[col])
		}
	}
	if err := rows.Err(); err != nil {
		return nil, queryErr(err, "read index columns of "+what)
	}
	for _, id := range order {
		idx := indexes[id]
		t.Indexes = append(t.Indexes, idx.TargetIndex)
		if idx.Unique && !idx.filtered && !idx.Disabled && len(idx.Columns) > 0 {
			t.UniqueKeys = append(t.UniqueKeys, idx.Columns)
		}
	}
	return t, nil
}

// logicalType maps a SQL Server base type to ir, and spells the type.
func logicalType(name string, maxLen, precision, scale int) (ir.Type, string) {
	sized := func(n int) string {
		if n < 0 {
			return name + "(max)"
		}
		return fmt.Sprintf("%s(%d)", name, n)
	}
	switch name {
	case "tinyint":
		return ir.Type{Kind: ir.KindInt, Bits: 8, Unsigned: true}, name
	case "smallint":
		return ir.Type{Kind: ir.KindInt, Bits: 16}, name
	case "int":
		return ir.Type{Kind: ir.KindInt, Bits: 32}, name
	case "bigint":
		return ir.Type{Kind: ir.KindInt, Bits: 64}, name
	case "bit":
		return ir.Type{Kind: ir.KindBool}, name
	case "decimal", "numeric":
		return ir.Type{Kind: ir.KindDecimal, Precision: precision, Scale: scale},
			fmt.Sprintf("%s(%d,%d)", name, precision, scale)
	case "money":
		return ir.Type{Kind: ir.KindDecimal, Precision: 19, Scale: 4}, name
	case "smallmoney":
		return ir.Type{Kind: ir.KindDecimal, Precision: 10, Scale: 4}, name
	case "real":
		return ir.Type{Kind: ir.KindFloat32}, name
	case "float":
		if precision <= 24 {
			return ir.Type{Kind: ir.KindFloat32}, name
		}
		return ir.Type{Kind: ir.KindFloat64}, name
	case "nchar", "nvarchar":
		n := maxLen
		if n > 0 {
			n /= 2
		}
		t := ir.Type{Kind: ir.KindString, Fixed: name == "nchar"}
		if n > 0 {
			t.Length = n
		}
		return t, sized(n)
	case "char", "varchar":
		// Characters outside the code page of the collation are lost:
		// prefer nvarchar for text that is not ASCII.
		t := ir.Type{Kind: ir.KindString, Fixed: name == "char"}
		if maxLen > 0 {
			t.Length = maxLen
		}
		return t, sized(maxLen)
	case "text", "ntext", "xml":
		return ir.Type{Kind: ir.KindString}, name
	case "binary", "varbinary":
		t := ir.Type{Kind: ir.KindBytes, Fixed: name == "binary"}
		if maxLen > 0 {
			t.Length = maxLen
		}
		return t, sized(maxLen)
	case "image":
		return ir.Type{Kind: ir.KindBytes}, name
	case "date":
		return ir.Type{Kind: ir.KindDate}, name
	case "time":
		return ir.Type{Kind: ir.KindTime, FracDigits: scale}, fmt.Sprintf("time(%d)", scale)
	case "datetime2":
		return ir.Type{Kind: ir.KindTimestamp, FracDigits: scale}, fmt.Sprintf("datetime2(%d)", scale)
	case "datetimeoffset":
		return ir.Type{Kind: ir.KindTimestampTZ, FracDigits: scale}, fmt.Sprintf("datetimeoffset(%d)", scale)
	case "datetime":
		// 1/300 of a second: exact for whole hundredths at most.
		return ir.Type{Kind: ir.KindTimestamp, FracDigits: 2}, name
	case "uniqueidentifier":
		return ir.Type{Kind: ir.KindUUID}, name
	}
	// smalldatetime drops seconds; sql_variant, hierarchyid, spatial types
	return ir.Type{Kind: ir.KindUnknown}, name
}
