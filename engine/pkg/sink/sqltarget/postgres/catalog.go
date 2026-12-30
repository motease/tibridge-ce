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

package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

const (
	findSchemaQuery = `SELECT nspname FROM pg_namespace WHERE lower(nspname) = lower($1)`

	findTableQuery = `SELECT c.oid, n.nspname, c.relname
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p') AND lower(n.nspname) = lower($1) AND lower(c.relname) = lower($2)`

	// attgenerated (PostgreSQL 12) and attidentity (10) are read through
	// to_jsonb, so that older servers return NULL instead of failing.
	columnsQuery = `SELECT a.attnum, a.attname, format_type(a.atttypid, a.atttypmod),
	bt.typname, bt.typtype, bt.oid::bigint, bt.typlen,
	CASE WHEN t.typtype = 'd' THEN t.typtypmod ELSE a.atttypmod END,
	NOT a.attnotnull AND NOT t.typnotnull, a.atthasdef,
	COALESCE(to_jsonb(a) ->> 'attgenerated', ''), COALESCE(to_jsonb(a) ->> 'attidentity', '')
FROM pg_attribute a
JOIN pg_type t ON t.oid = a.atttypid
JOIN pg_type bt ON bt.oid = CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.oid END
WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum`

	// An upsert names its conflict target by columns, which only a valid,
	// immediate unique index on plain columns without a predicate infers.
	indexesQuery = `SELECT ic.relname, i.indisunique, i.indisprimary, array_to_string(ARRAY(SELECT k.attnum FROM unnest(i.indkey) WITH ORDINALITY k(attnum,ord)
 WHERE k.ord <= COALESCE((to_jsonb(i)->>'indnkeyatts')::int,i.indnatts) ORDER BY k.ord), ' '),
	i.indisvalid AND i.indisready AND i.indpred IS NULL AND i.indexprs IS NULL AND NOT COALESCE(con.condeferrable, false),
	COALESCE(con.conname, '')
FROM pg_index i
JOIN pg_class ic ON ic.oid = i.indexrelid
LEFT JOIN pg_constraint con ON con.conindid = i.indexrelid AND con.conrelid = i.indrelid
WHERE i.indrelid = $1
ORDER BY i.indisprimary DESC, i.indexrelid`

	enumLabelsQuery = `SELECT enumlabel FROM pg_enum WHERE enumtypid = $1 ORDER BY enumsortorder`
)

// LoadSchema implements sqltarget.Dialect.
func (Dialect) LoadSchema(ctx context.Context, q sqltarget.Querier, schema string) (string, error) {
	rows, err := q.QueryContext(ctx, findSchemaQuery, schema)
	if err != nil {
		return "", errors.WrapError(errors.ErrSQLTargetQuery, err, "find schema "+schema)
	}
	defer rows.Close()
	var found []relation
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return "", errors.WrapError(errors.ErrSQLTargetQuery, err, "find schema "+schema)
		}
		found = append(found, relation{schema: name, name: name})
	}
	if err := rows.Err(); err != nil {
		return "", errors.WrapError(errors.ErrSQLTargetQuery, err, "find schema "+schema)
	}
	rel, err := pickRelation(found, schema, schema)
	if err != nil || rel == nil {
		return "", err
	}
	return rel.schema, nil
}

// IsEmpty implements sqltarget.Dialect.
func (d Dialect) IsEmpty(ctx context.Context, q sqltarget.Querier, t *sqltarget.TargetTable) (bool, error) {
	var one int
	err := q.QueryRowContext(ctx, "SELECT 1 FROM "+d.qualified(t)+" LIMIT 1").Scan(&one)
	if err == nil {
		return false, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	return false, errors.WrapError(errors.ErrSQLTargetQuery, err, "read "+t.Schema+"."+t.Name)
}

type relation struct {
	oid          int64
	schema, name string
}

// LoadTable implements sqltarget.Dialect.
func (d Dialect) LoadTable(ctx context.Context, q sqltarget.Querier, schema, table string) (*sqltarget.TargetTable, error) {
	what := schema + "." + table
	rows, err := q.QueryContext(ctx, findTableQuery, schema, table)
	if err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "find table "+what)
	}
	var found []relation
	for rows.Next() {
		var r relation
		if err := rows.Scan(&r.oid, &r.schema, &r.name); err != nil {
			rows.Close()
			return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "find table "+what)
		}
		found = append(found, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "find table "+what)
	}
	rel, err := pickRelation(found, schema, table)
	if err != nil || rel == nil {
		return nil, err
	}

	t := &sqltarget.TargetTable{Schema: rel.schema, Name: rel.name}
	byAttnum := make(map[int]int)
	rows, err = q.QueryContext(ctx, columnsQuery, rel.oid)
	if err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read columns of "+what)
	}
	type enumCol struct {
		idx int
		oid int64
	}
	var enums []enumCol
	for rows.Next() {
		var (
			attnum              int
			col                 sqltarget.TargetColumn
			typName, typType    string
			typOID              int64
			typeLength          int
			typmod              int
			generated, identity string
		)
		if err := rows.Scan(&attnum, &col.Name, &col.TypeName, &typName, &typType, &typOID, &typeLength, &typmod,
			&col.Nullable, &col.HasDefault, &generated, &identity); err != nil {
			rows.Close()
			return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read columns of "+what)
		}
		col.Type = logicalType(typName, typType, typmod)
		if typName == "name" {
			// name is a fixed-size identifier, including its terminating NUL.
			col.Type.Length = typeLength - 1
		}
		col.Type.SourceName = col.TypeName
		col.Generated = generated != ""
		col.Identity = identity != ""
		col.IdentityByDefault = identity == "d"
		if typType == "e" {
			enums = append(enums, enumCol{idx: len(t.Columns), oid: typOID})
		}
		byAttnum[attnum] = len(t.Columns)
		t.Columns = append(t.Columns, col)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read columns of "+what)
	}
	for _, e := range enums {
		labels, err := enumLabels(ctx, q, e.oid)
		if err != nil {
			return nil, err
		}
		t.Columns[e.idx].Type.Values = labels
	}

	rows, err = q.QueryContext(ctx, indexesQuery, rel.oid)
	if err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read indexes of "+what)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			idx       sqltarget.TargetIndex
			keys      string
			inferable bool
		)
		if err := rows.Scan(&idx.Name, &idx.Unique, &idx.Primary, &keys, &inferable, &idx.Constraint); err != nil {
			return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read indexes of "+what)
		}
		for _, f := range strings.Fields(keys) {
			n, err := strconv.Atoi(f)
			if err != nil {
				return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read indexes of "+what)
			}
			col, ok := byAttnum[n]
			if !ok {
				idx.Columns = nil
				break
			}
			idx.Columns = append(idx.Columns, col)
		}
		t.Indexes = append(t.Indexes, idx)
		if idx.Unique && inferable && len(idx.Columns) > 0 {
			t.UniqueKeys = append(t.UniqueKeys, idx.Columns)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read unique keys of "+what)
	}
	t.VerifyWrite = d.writeGuard(t, rel.oid)
	return t, nil
}

// pickRelation prefers the exact name and accepts a single
// case-insensitive match, as an unquoted name folds to lower case.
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
		names = append(names, fmt.Sprintf("%q.%q", r.schema, r.name))
	}
	return nil, errors.ErrSQLTargetTable.GenWithStackByArgs(schema+"."+table,
		"names differing only in case match several tables: "+strings.Join(names, ", "))
}

func enumLabels(ctx context.Context, q sqltarget.Querier, oid int64) ([]string, error) {
	rows, err := q.QueryContext(ctx, enumLabelsQuery, oid)
	if err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read enum labels")
	}
	defer rows.Close()
	var labels []string
	for rows.Next() {
		var l string
		if err := rows.Scan(&l); err != nil {
			return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read enum labels")
		}
		labels = append(labels, l)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read enum labels")
	}
	return labels, nil
}

// logicalType maps a PostgreSQL base type and type modifier to ir.
func logicalType(name, typType string, typmod int) ir.Type {
	if typType == "e" {
		return ir.Type{Kind: ir.KindEnum}
	}
	frac := func() int {
		if typmod < 0 {
			return 6
		}
		return typmod
	}
	switch name {
	case "int2":
		return ir.Type{Kind: ir.KindInt, Bits: 16}
	case "int4":
		return ir.Type{Kind: ir.KindInt, Bits: 32}
	case "int8":
		return ir.Type{Kind: ir.KindInt, Bits: 64}
	case "numeric":
		if typmod < 4 {
			return ir.Type{Kind: ir.KindDecimal}
		}
		m := typmod - 4
		return ir.Type{Kind: ir.KindDecimal, Precision: (m >> 16) & 0xffff, Scale: ((m & 0x7ff) ^ 1024) - 1024}
	case "float4":
		return ir.Type{Kind: ir.KindFloat32}
	case "float8":
		return ir.Type{Kind: ir.KindFloat64}
	case "bool":
		return ir.Type{Kind: ir.KindBool}
	case "name":
		return ir.Type{Kind: ir.KindString, Length: 63}
	case "text", "citext":
		return ir.Type{Kind: ir.KindString}
	case "varchar":
		if typmod < 4 {
			return ir.Type{Kind: ir.KindString}
		}
		return ir.Type{Kind: ir.KindString, Length: typmod - 4}
	case "bpchar":
		if typmod < 4 {
			return ir.Type{Kind: ir.KindString, Length: 1, Fixed: true}
		}
		return ir.Type{Kind: ir.KindString, Length: typmod - 4, Fixed: true}
	case "bytea":
		return ir.Type{Kind: ir.KindBytes}
	case "date":
		return ir.Type{Kind: ir.KindDate}
	case "time", "timetz":
		return ir.Type{Kind: ir.KindTime, FracDigits: frac()}
	case "timestamp":
		return ir.Type{Kind: ir.KindTimestamp, FracDigits: frac()}
	case "timestamptz":
		return ir.Type{Kind: ir.KindTimestampTZ, FracDigits: frac()}
	case "interval":
		p := 6
		if typmod >= 0 && typmod&0xffff != 0xffff {
			p = typmod & 0xffff
		}
		return ir.Type{Kind: ir.KindInterval, FracDigits: p}
	case "json", "jsonb":
		return ir.Type{Kind: ir.KindJSON}
	case "bit":
		return ir.Type{Kind: ir.KindBit, Length: max(typmod, 1), Fixed: true}
	case "varbit":
		return ir.Type{Kind: ir.KindBit, Length: max(typmod, 0)}
	case "uuid":
		return ir.Type{Kind: ir.KindUUID}
	case "vector":
		// pgvector
		return ir.Type{Kind: ir.KindVector}
	}
	return ir.Type{Kind: ir.KindUnknown}
}

func utf8Valid(b []byte) bool {
	return utf8.Valid(b)
}
