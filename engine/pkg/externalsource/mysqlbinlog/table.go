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

package mysqlbinlog

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

// Table is a captured table as the source describes it.
type Table struct {
	// Schema and Name are the names the server stores, which the binlog
	// carries.
	Schema     string
	Name       string
	SourceName string `json:"-"`
	// Columns are every column in ordinal order, including invisible and
	// generated ones: the binlog carries them all.
	Columns []Column
	// Key lists the indexes in Columns of the chunk key: the primary key, or
	// else a unique key over NOT NULL columns, whose columns all compare
	// exactly. The snapshot reads a table without one in a single query.
	Key []int
	// Rows estimates the number of rows.
	Rows int64
	// View marks a View, which has no key.
	View bool
	// Charset is the default character set of the text columns of a table,
	// which a column that DDL adds without one takes.
	Charset string `json:",omitempty"`
}

func (t *Table) String() string { return t.Schema + "." + t.Name }

// source is the source table name of the rows of t.
func (t *Table) source() string {
	if t.SourceName != "" {
		return t.SourceName
	}
	return t.String()
}

// Column is a column of a captured table.
type Column struct {
	Name string
	// DataType is the type name, such as int or varchar; ColumnType the
	// whole type, such as int unsigned or enum('a','b').
	DataType   string
	ColumnType string
	// Charset and Collation of a text column; empty for other types.
	Charset   string
	Collation string
	// Precision and Scale of a decimal column.
	Precision int64
	Scale     int64
	Nullable  bool
	// Generated is the expression of a generated column.
	Generated string
	// PrimaryKey marks a primary key column.
	PrimaryKey bool
}

var integerDisplayWidth = regexp.MustCompile(`^(tinyint|smallint|mediumint|int|bigint)\([0-9]+\)( unsigned)?$`)

// StorageType removes the optional display width of an ordinary integer.
// Width remains significant for ZEROFILL and other types keep all modifiers.
func (c Column) StorageType() string {
	return integerDisplayWidth.ReplaceAllString(c.ColumnType, "$1$2")
}

// binary reports whether the column holds binary strings.
func (c *Column) binary() bool {
	switch c.DataType {
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return true
	}
	return false
}

// chunkable reports whether keyset reads can order and compare the column
// exactly: not floating point numbers, ENUM and SET (ordered by member
// index, compared as text) or large objects (ordered by a prefix).
func (c *Column) chunkable() bool {
	switch c.DataType {
	case "tinyint", "smallint", "mediumint", "int", "bigint", "decimal", "year",
		"char", "varchar", "binary", "varbinary", "date", "datetime", "timestamp", "time":
		return true
	}
	return false
}

func (c *Column) unsigned() bool { return strings.Contains(c.ColumnType, "unsigned") }

// SplitTable splits DATABASE.TABLE into its parts.
func SplitTable(source string) (string, string, error) {
	parts := strings.Split(strings.TrimSpace(source), ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("MySQL source table %q must be DATABASE.TABLE", source))
	}
	return parts[0], parts[1], nil
}

// DescribeTables resolves the source tables, DATABASE.TABLE, to the tables of
// the server and describes them. A name matches its table case-insensitively
// when no table has exactly that name.
func DescribeTables(ctx context.Context, db *sql.DB, sources []string) ([]*Table, error) {
	tables := make([]*Table, 0, len(sources))
	seen := make(map[string]string, len(sources))
	for _, source := range sources {
		t, err := DescribeTable(ctx, db, source)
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

// DescribeTable resolves one source table, DATABASE.TABLE, like
// DescribeTables, and describes it; nil when it does not exist.
func DescribeTable(ctx context.Context, db Queryer, source string) (_ *Table, err error) {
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

// DescribeViews resolves the Views of a View applier, DATABASE.VIEW, like
// DescribeTables resolves tables, and describes their columns. A View has
// no key: the snapshot reads it in one query.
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

// TABLE_TYPE values of information_schema.TABLES.
const (
	baseTable = "BASE TABLE"
	viewTable = "VIEW"
)

// DescribeObject resolves a base table or View, DATABASE.NAME, like
// DescribeTables, and describes it; nil when it does not exist. It returns
// its TABLE_TYPE, BASE TABLE or VIEW.
func DescribeObject(ctx context.Context, db Queryer, source string) (_ *Table, _ string, err error) {
	defer func() { err = ClassifyError(err) }()
	schema, name, err := SplitTable(source)
	if err != nil {
		return nil, "", err
	}
	t, typ, err := resolveTable(ctx, db, schema, name)
	if err != nil || t == nil {
		return nil, "", err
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

func resolveTable(ctx context.Context, db Queryer, schema, name string) (*Table, string, error) {
	rows, err := db.QueryContext(ctx, `SELECT t.TABLE_SCHEMA, t.TABLE_NAME, t.TABLE_TYPE, COALESCE(t.TABLE_ROWS, 0),
 COALESCE(c.CHARACTER_SET_NAME, '')
 FROM information_schema.TABLES t LEFT JOIN information_schema.COLLATION_CHARACTER_SET_APPLICABILITY c
 ON c.COLLATION_NAME = t.TABLE_COLLATION
 WHERE LOWER(t.TABLE_SCHEMA) = LOWER(?) AND LOWER(t.TABLE_NAME) = LOWER(?)`, schema, name)
	if err != nil {
		return nil, "", errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	var found []*Table
	var types []string
	for rows.Next() {
		t := &Table{}
		var typ string
		if err := rows.Scan(&t.Schema, &t.Name, &typ, &t.Rows, &t.Charset); err != nil {
			return nil, "", errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		found = append(found, t)
		types = append(types, typ)
	}
	if err := rows.Err(); err != nil {
		return nil, "", errors.WrapError(errors.ErrMySQLQueryError, err)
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

func (t *Table) describe(ctx context.Context, db Queryer) error {
	rows, err := db.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE,
 COALESCE(CHARACTER_SET_NAME, ''), COALESCE(COLLATION_NAME, ''), COALESCE(NUMERIC_PRECISION, 0), COALESCE(NUMERIC_SCALE, 0),
 COLUMN_KEY, COALESCE(GENERATION_EXPRESSION, '')
 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION`, t.Schema, t.Name)
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	index := make(map[string]int)
	for rows.Next() {
		var c Column
		var nullable, key string
		if err := rows.Scan(&c.Name, &c.DataType, &c.ColumnType, &nullable, &c.Charset, &c.Collation,
			&c.Precision, &c.Scale, &key, &c.Generated); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		c.DataType = strings.ToLower(c.DataType)
		c.ColumnType = strings.ToLower(c.ColumnType)
		c.Nullable = nullable == "YES"
		c.PrimaryKey = key == "PRI"
		index[strings.ToLower(c.Name)] = len(t.Columns)
		t.Columns = append(t.Columns, c)
	}
	if err := rows.Err(); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if len(t.Columns) == 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("the capture user cannot see the columns of %s", t))
	}
	keys, err := t.uniqueKeys(ctx, db, index)
	if err != nil {
		return err
	}
	for _, key := range keys {
		ok := true
		for _, i := range key {
			ok = ok && t.Columns[i].chunkable()
		}
		if ok {
			t.Key = key
			break
		}
	}
	return nil
}

// uniqueKeys returns the primary key and the unique keys over whole NOT NULL
// columns, the primary key first, as indexes in Columns.
func (t *Table) uniqueKeys(ctx context.Context, db Queryer, index map[string]int) ([][]int, error) {
	// A functional key part has no column name, a prefix key part a
	// SUB_PART: neither orders the whole column.
	rows, err := db.QueryContext(ctx, `SELECT INDEX_NAME, COALESCE(COLUMN_NAME, ''), SUB_PART IS NOT NULL
 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND NON_UNIQUE = 0
 ORDER BY INDEX_NAME = 'PRIMARY' DESC, INDEX_NAME, SEQ_IN_INDEX`, t.Schema, t.Name)
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	var (
		keys    [][]int
		names   []string
		invalid = make(map[string]bool)
	)
	for rows.Next() {
		var name, column string
		var prefix bool
		if err := rows.Scan(&name, &column, &prefix); err != nil {
			return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		if len(names) == 0 || names[len(names)-1] != name {
			names = append(names, name)
			keys = append(keys, nil)
		}
		i, ok := index[strings.ToLower(column)]
		if !ok || prefix || t.Columns[i].Nullable {
			invalid[name] = true
			continue
		}
		keys[len(keys)-1] = append(keys[len(keys)-1], i)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	valid := keys[:0]
	for i, key := range keys {
		if !invalid[names[i]] {
			valid = append(valid, key)
		}
	}
	return valid, nil
}

// quoteIdent quotes a MySQL identifier.
func quoteIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func (t *Table) quoted() string { return quoteIdent(t.Schema) + "." + quoteIdent(t.Name) }
