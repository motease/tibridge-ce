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

package mssqlcdc

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Table is a captured table as the source describes it.
type Table struct {
	// Schema and Name are the names the server stores.
	Schema string
	Name   string
	// ObjectID identifies the table in the catalog; renames keep it.
	ObjectID int64
	// CaptureInstance is the CDC capture instance whose change table holds
	// the changes of the table; empty until EnsureCapture.
	CaptureInstance string
	// Columns are the columns in ordinal order, including computed ones,
	// which CDC does not capture and the snapshot does not copy.
	Columns []Column
	// Key lists the indexes in Columns of the chunk key: the primary key, or
	// else a unique index over NOT NULL columns, whose columns all compare
	// exactly. The snapshot reads a table without one in a single query.
	Key []int
	// Rows estimates the number of rows.
	Rows int64
	// View marks a View, which has no key.
	View bool
	// KeyNote tells why the primary key or a unique index is not Key, when
	// Key is empty although the table has one.
	KeyNote string

	// captured lists the indexes in Columns of the columns the capture
	// instance captures, when it captures fewer than the replicated ones:
	// an instance enabled before ALTER TABLE ... ADD lacks the added columns.
	captured []int
	// switching is set while the table moves to a capture instance that
	// captures the added columns; see followAdd.
	switching *captureSwitch
	// waiting names the capture instances that take both slots while the
	// added columns wait for one.
	waiting string
	// lacking marks a table read without columns ADD added, which moves to an
	// instance that captures them once another reader enabled one.
	lacking bool
	// ExactTimes names, in lower case, the time columns whose target columns
	// hold text: their values are written whole (ExactValue), with the 100ns
	// digit and the UTC offset that a TiDB time drops.
	ExactTimes map[string]bool
}

func (t *Table) String() string { return t.Schema + "." + t.Name }

// value is the text of a value of a column of t: Value, or ExactValue for
// the columns of ExactTimes.
func (t *Table) value(c *Column, v any, loc *time.Location) (string, error) {
	if t.ExactTimes[strings.ToLower(c.Name)] {
		return ExactValue(c, v, loc)
	}
	return Value(c, v, loc)
}

// capturedIndexes are the indexes in Columns of the columns that are read
// from the change table and copied: the replicated columns the capture
// instance captures.
func (t *Table) capturedIndexes() []int {
	if t.captured != nil {
		return t.captured
	}
	return replicatedIndexes(t)
}

// source is the source table name of the rows of t.
func (t *Table) source() string { return t.Schema + "." + t.Name }

// replicated are the columns CDC captures and the snapshot copies: every
// column that is not computed.
func (t *Table) replicated() []Column {
	cols := make([]Column, 0, len(t.Columns))
	for _, c := range t.Columns {
		if !c.Computed {
			cols = append(cols, c)
		}
	}
	return cols
}

// Column is a column of a captured table.
type Column struct {
	Name string
	// DataType is the underlying system type name, such as int or nvarchar.
	DataType string
	// MaxLength is the storage length in bytes; -1 for (max) types. An
	// nvarchar column of n characters stores 2n bytes.
	MaxLength int64
	// Precision and Scale of decimal and time types.
	Precision int64
	Scale     int64
	Nullable  bool
	// Computed columns are not captured by CDC and not replicated.
	Computed bool
	// Collation of a text column; empty for other types.
	Collation string
	// PrimaryKey marks a primary key column.
	PrimaryKey bool
}

// Binary reports whether the column holds binary strings.
func (c *Column) Binary() bool {
	switch c.DataType {
	case "binary", "varbinary", "image", "timestamp", "rowversion":
		return true
	}
	return false
}

// max reports a varchar(max), nvarchar(max) or varbinary(max) column.
func (c *Column) max() bool { return c.MaxLength < 0 }

// chunkable reports whether keyset reads can order and compare the column
// exactly on the server: not floating point numbers, not (max) types and not
// types without a total order.
func (c *Column) chunkable() bool {
	if c.max() {
		return false
	}
	switch c.DataType {
	case "tinyint", "smallint", "int", "bigint", "bit", "decimal", "numeric", "money", "smallmoney",
		"char", "varchar", "nchar", "nvarchar", "binary", "varbinary",
		"date", "datetime", "datetime2", "smalldatetime", "time", "uniqueidentifier":
		return true
	}
	return false
}

// SplitTable splits SCHEMA.TABLE into its parts.
func SplitTable(source string) (string, string, error) {
	parts := strings.Split(strings.TrimSpace(source), ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("SQL Server source table %q must be SCHEMA.TABLE, such as dbo.orders", source))
	}
	return parts[0], parts[1], nil
}

// DescribeTables resolves the source tables, SCHEMA.TABLE, to the tables of
// the database and describes them. A name matches its table
// case-insensitively when no table has exactly that name.
func DescribeTables(ctx context.Context, db *sql.DB, sources []string) ([]*Table, error) {
	return describeTables(ctx, db, sources, DescribeTable)
}

// DescribeBaseTables resolves all source names before requiring base tables.
func DescribeBaseTables(ctx context.Context, db *sql.DB, sources []string) ([]*Table, error) {
	return describeTables(ctx, db, sources, DescribeBaseTable)
}

func describeTables(ctx context.Context, db *sql.DB, sources []string, describe func(context.Context, *sql.DB, string) (*Table, error)) ([]*Table, error) {
	tables := make([]*Table, 0, len(sources))
	seen := make(map[string]string, len(sources))
	for _, source := range sources {
		t, err := describe(ctx, db, source)
		if err != nil {
			return nil, err
		}
		if t == nil {
			schema, name, _ := SplitTable(source)
			return nil, errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(
				fmt.Sprintf("table %s.%s does not exist or the capture user cannot see it", schema, name))
		}
		if other, ok := seen[t.String()]; ok {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("mapping sources %s and %s are the same table %s", other, source, t))
		}
		seen[t.String()] = source
		tables = append(tables, t)
	}
	return tables, nil
}

// DescribeTable resolves one source table, SCHEMA.TABLE, like DescribeTables,
// and describes it; nil when it does not exist.
func DescribeTable(ctx context.Context, db *sql.DB, source string) (_ *Table, err error) {
	t, typ, err := DescribeObject(ctx, db, source)
	if err != nil || t == nil {
		return nil, err
	}
	if typ != baseTable {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("%s is a %s; only base tables are captured", t, strings.ToLower(typ)))
	}
	return t, nil
}

// DescribeBaseTable resolves the exact object before checking its type.
func DescribeBaseTable(ctx context.Context, db *sql.DB, source string) (*Table, error) {
	t, _, err := describeObject(ctx, db, source, true)
	return t, err
}

// DescribeViews resolves the Views of a View applier, SCHEMA.VIEW, like
// DescribeTables resolves tables, and describes their columns. A View has no
// key: the snapshot reads it in one query.
func DescribeViews(ctx context.Context, db *sql.DB, sources []string) ([]*Table, error) {
	views := make([]*Table, 0, len(sources))
	for _, source := range sources {
		v, typ, err := DescribeObject(ctx, db, source)
		if err != nil {
			return nil, err
		}
		if v == nil {
			return nil, errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(
				fmt.Sprintf("View %s does not exist or the capture user cannot see it", source))
		}
		if typ != viewTable {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("%s is a %s, not a View", v, strings.ToLower(typ)))
		}
		views = append(views, v)
	}
	return views, nil
}

// Object types of sys.objects.
const (
	baseTable = "USER_TABLE"
	viewTable = "VIEW"
)

// DescribeObject resolves a base table or View, SCHEMA.NAME, like
// DescribeTables, and describes it; nil when it does not exist. It returns
// its type_desc, USER_TABLE or VIEW.
func DescribeObject(ctx context.Context, db *sql.DB, source string) (*Table, string, error) {
	return describeObject(ctx, db, source, false)
}

func describeObject(ctx context.Context, db *sql.DB, source string, baseTablesOnly bool) (_ *Table, _ string, err error) {
	defer func() { err = ClassifyError(err) }()
	schema, name, err := SplitTable(source)
	if err != nil {
		return nil, "", err
	}
	t, typ, err := resolveTable(ctx, db, schema, name, baseTablesOnly)
	if err != nil || t == nil {
		return nil, "", err
	}
	if baseTablesOnly && typ != baseTable {
		return nil, "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("%s is a %s; TiBridge CE requires a base table", t, strings.ToLower(typ)))
	}
	if typ != baseTable && typ != viewTable {
		return nil, "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("%s is a %s; only base tables and Views are read", t, strings.ToLower(typ)))
	}
	t.View = typ == viewTable
	if err := t.describe(ctx, db); err != nil {
		return nil, "", err
	}
	return t, typ, nil
}

func resolveTable(ctx context.Context, db *sql.DB, schema, name string, includeAllTypes bool) (*Table, string, error) {
	typeFilter := "o.type IN ('U', 'V') AND "
	if includeAllTypes {
		typeFilter = ""
	}
	rows, err := db.QueryContext(ctx, `SELECT s.name, o.name, o.object_id, o.type_desc, ISNULL(p.rows, 0)
 FROM sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id
 LEFT JOIN (SELECT object_id, SUM(rows) AS rows FROM sys.partitions WHERE index_id IN (0, 1) GROUP BY object_id) p
 ON p.object_id = o.object_id
 WHERE `+typeFilter+`LOWER(s.name) = LOWER(@p1) AND LOWER(o.name) = LOWER(@p2)`, schema, name)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var found []*Table
	var types []string
	for rows.Next() {
		t := &Table{}
		var typ string
		if err := rows.Scan(&t.Schema, &t.Name, &t.ObjectID, &typ, &t.Rows); err != nil {
			return nil, "", err
		}
		found = append(found, t)
		types = append(types, typ)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	pick := -1
	for i, t := range found {
		if t.Schema == schema && t.Name == name {
			pick = i
		}
	}
	switch {
	case pick < 0 && len(found) == 1:
		pick = 0
	case pick < 0 && len(found) == 0:
		return nil, "", nil
	case pick < 0:
		return nil, "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("%s.%s matches %d tables that differ only in letter case; name one exactly", schema, name, len(found)))
	}
	return found[pick], types[pick], nil
}

func (t *Table) describe(ctx context.Context, db *sql.DB) error {
	// bt resolves alias types to their underlying system type. CLR types,
	// such as hierarchyid and geometry, have none and keep their own name,
	// which has no TiDB type: they are described rather than left out.
	rows, err := db.QueryContext(ctx, `SELECT c.name, ISNULL(bt.name, ut.name), c.max_length, c.precision, c.scale,
 c.is_nullable, c.is_computed, ISNULL(c.collation_name, '')
 FROM sys.columns c JOIN sys.types ut ON ut.user_type_id = c.user_type_id
 LEFT JOIN sys.types bt ON bt.user_type_id = c.system_type_id
 WHERE c.object_id = @p1 ORDER BY c.column_id`, t.ObjectID)
	if err != nil {
		return err
	}
	defer rows.Close()
	index := make(map[string]int)
	for rows.Next() {
		var c Column
		if err := rows.Scan(&c.Name, &c.DataType, &c.MaxLength, &c.Precision, &c.Scale,
			&c.Nullable, &c.Computed, &c.Collation); err != nil {
			return err
		}
		c.DataType = strings.ToLower(c.DataType)
		index[strings.ToLower(c.Name)] = len(t.Columns)
		t.Columns = append(t.Columns, c)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(t.Columns) == 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("the capture user cannot see the columns of %s", t))
	}
	if t.View {
		return nil
	}
	keys, err := t.uniqueKeys(ctx, db, index)
	if err != nil {
		return err
	}
	for _, key := range keys {
		ok := len(key) > 0
		for _, i := range key {
			c := &t.Columns[i]
			if !c.chunkable() || c.Computed {
				ok = false
				if t.KeyNote == "" {
					t.KeyNote = fmt.Sprintf("its key column %s has type %s, by which the snapshot cannot order and compare rows exactly",
						c.Name, TypeText(*c))
					if c.Computed {
						t.KeyNote = fmt.Sprintf("its key column %s is computed, which the capture does not replicate", c.Name)
					}
				}
			}
		}
		if ok {
			t.Key, t.KeyNote = key, ""
			break
		}
	}
	return nil
}

// uniqueKeys returns the primary key and the unique indexes over whole NOT
// NULL columns, the primary key first, as indexes in Columns. Filtered and
// disabled indexes never order the whole table.
func (t *Table) uniqueKeys(ctx context.Context, db *sql.DB, index map[string]int) ([][]int, error) {
	rows, err := db.QueryContext(ctx, `SELECT i.index_id, i.is_primary_key, col.name
 FROM sys.indexes i
 JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_included_column = 0
 JOIN sys.columns col ON col.object_id = i.object_id AND col.column_id = ic.column_id
 WHERE i.object_id = @p1 AND ic.key_ordinal>0 AND i.is_unique = 1 AND i.has_filter = 0 AND i.is_disabled = 0 AND i.is_hypothetical = 0
 ORDER BY i.is_primary_key DESC, i.index_id, ic.key_ordinal`, t.ObjectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var (
		keys    [][]int
		ids     []int64
		invalid = make(map[int64]bool)
	)
	for rows.Next() {
		var id int64
		var isPrimary bool
		var column string
		if err := rows.Scan(&id, &isPrimary, &column); err != nil {
			return nil, err
		}
		if len(ids) == 0 || ids[len(ids)-1] != id {
			ids = append(ids, id)
			keys = append(keys, nil)
		}
		i, ok := index[strings.ToLower(column)]
		if !ok {
			invalid[id] = true
			continue
		}
		if isPrimary {
			t.Columns[i].PrimaryKey = true
		}
		if t.Columns[i].Nullable {
			invalid[id] = true
			continue
		}
		keys[len(keys)-1] = append(keys[len(keys)-1], i)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	valid := keys[:0]
	for i, key := range keys {
		if !invalid[ids[i]] {
			valid = append(valid, key)
		}
	}
	return valid, nil
}

// quoteIdent quotes a SQL Server identifier.
func quoteIdent(name string) string {
	return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
}

func (t *Table) quoted() string { return quoteIdent(t.Schema) + "." + quoteIdent(t.Name) }

// UniqueIndex is the primary key or a unique index, or unique constraint, of
// a table.
type UniqueIndex struct {
	Incomplete bool
	Desc       []bool
	Name       string
	Primary    bool
	// Filtered marks an index with a WHERE clause, which TiDB has not.
	Filtered bool
	// Columns are indexes in Table.Columns.
	Columns []int
}

// UniqueIndexes describes the primary key and the unique indexes of t, in
// index order; disabled and hypothetical indexes are left out.
func UniqueIndexes(ctx context.Context, db *sql.DB, t *Table) ([]UniqueIndex, error) {
	if t.View {
		return nil, nil
	}
	rows, err := db.QueryContext(ctx, `SELECT i.index_id, i.name, i.is_primary_key, i.has_filter, col.name, ic.is_descending_key
 FROM sys.indexes i
 JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_included_column = 0
 JOIN sys.columns col ON col.object_id = i.object_id AND col.column_id = ic.column_id
 WHERE i.object_id = @p1 AND i.type IN (1,2) AND ic.key_ordinal > 0 AND i.is_unique = 1 AND i.is_disabled = 0 AND i.is_hypothetical = 0
 ORDER BY i.index_id, ic.key_ordinal`, t.ObjectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var (
		out  []UniqueIndex
		last int64 = -1
	)
	for rows.Next() {
		var (
			id                            int64
			name, column                  string
			primary, filtered, descending bool
		)
		if err := rows.Scan(&id, &name, &primary, &filtered, &column, &descending); err != nil {
			return nil, err
		}
		if id != last {
			out = append(out, UniqueIndex{Name: name, Primary: primary, Filtered: filtered})
			last = id
		}
		matched := false
		for i, c := range t.Columns {
			if strings.EqualFold(c.Name, column) {
				matched = true
				out[len(out)-1].Desc = append(out[len(out)-1].Desc, descending)
				out[len(out)-1].Columns = append(out[len(out)-1].Columns, i)
				break
			}
		}
		if !matched {
			out[len(out)-1].Incomplete = true
		}
	}
	return out, rows.Err()
}

// UniqueKeyNote tells why a unique index cannot be a unique key of a TiDB
// target table, or "" when it can: TiDB would take values that differ in
// SQL Server for equal ones, and replace one row with the other.
func (t *Table) UniqueKeyNote(u UniqueIndex) string {
	if u.Incomplete {
		return "it contains a column missing from the catalog"
	}
	if u.Filtered {
		return "it is filtered, which TiDB is not"
	}
	for _, i := range u.Columns {
		c := t.Columns[i]
		switch _, unlimited := KeyType(c, 0); {
		case c.Computed:
			return fmt.Sprintf("its column %s is computed, which the capture does not replicate", c.Name)
		case c.CutsTime():
			return fmt.Sprintf("its column %s is %s, whose 100ns digit TiDB does not keep", c.Name, TypeText(c))
		case unlimited:
			return fmt.Sprintf("its column %s is %s, which a TiDB key holds only in part", c.Name, TypeText(c))
		}
	}
	return ""
}

// StructureNotes lists how a target table differs from the structure of t
// (externalsource.StructureNotes).
func (t *Table) StructureNotes(uniques []UniqueIndex, targetColumn func(string) (string, bool), targetUniques [][]string) []string {
	src := make([]externalsource.SourceUnique, len(uniques))
	for i, u := range uniques {
		src[i] = externalsource.SourceUnique{Name: u.Name, Primary: u.Primary, Partial: u.Filtered, Unsafe: t.UniqueKeyNote(u)}
		for _, c := range u.Columns {
			src[i].Columns = append(src[i].Columns, t.Columns[c].Name)
		}
	}
	var computed []string
	for _, c := range t.Columns {
		if c.Computed {
			computed = append(computed, c.Name)
		}
	}
	return externalsource.StructureNotes(src, computed, targetColumn, targetUniques)
}
