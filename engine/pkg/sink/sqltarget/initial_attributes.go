// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqltarget

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/ir"
)

// Keep initial attributes specific to one table preparation; the same shared
// dialect can concurrently prepare a different table or process a runtime DDL.
type initialCreateRenderer interface {
	InitialCreateTableSQL(ir.SchemaChange, map[string]string) []string
}
type initialCreateDialect struct {
	Dialect
	renderer initialCreateRenderer
	clauses  map[string]string
}

func WithInitialColumnClauses(d Dialect, clauses map[string]string) (Dialect, error) {
	if len(clauses) == 0 {
		return d, nil
	}
	renderer, ok := d.(initialCreateRenderer)
	if !ok {
		return nil, fmt.Errorf("%s cannot create persistent column defaults or identity", d.Name())
	}
	return initialCreateDialect{d, renderer, clauses}, nil
}
func (d initialCreateDialect) SchemaChangeSQL(c ir.SchemaChange) []string {
	if c.Kind == ir.CreateTable {
		return d.renderer.InitialCreateTableSQL(c, d.clauses)
	}
	return d.Dialect.SchemaChangeSQL(c)
}

// PrepareInitialComments checks the physical object before applying a comment.
// A retry may encounter a table or an index created in a previous attempt.
func PrepareInitialComments(ctx context.Context, d Dialect, db *sql.DB, t *TargetTable, indexes []ir.Index, attrs initialddl.Attributes) error {
	apply := func(kind, name, comment string) error {
		if comment == "" {
			return nil
		}
		if kind == "INDEX" && d.Name() == "Oracle" {
			initialddl.Warn(attrs.Source, "跳过索引注释 "+name+"：Oracle 不支持普通索引注释")
			return nil
		}
		if err := PrepareObjectComment(ctx, d, db, t.Schema, t.Name, kind, name, comment); err != nil {
			return fmt.Errorf("%s %s.%s %s comment: %w", kind, t.Schema, t.Name, name, err)
		}
		return nil
	}
	if err := apply("TABLE", t.Name, attrs.Comment); err != nil {
		return err
	}
	for _, c := range t.Columns {
		if err := apply("COLUMN", c.Name, attrs.Columns[c.Name].Comment); err != nil {
			return err
		}
	}
	if attrs.PrimaryComment != "" {
		found := false
		for _, primary := range t.Indexes {
			if primary.Primary && !primary.Disabled {
				if err := apply("INDEX", primary.Name, attrs.PrimaryComment); err != nil {
					return err
				}
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("missing physical primary index for comment on %s.%s", t.Schema, t.Name)
		}
	}
	a := autoDDL{dialect: d}
	names := a.initialIndexNames(t, indexes)
	for i, idx := range indexes {
		if err := apply("INDEX", names[i], attrs.IndexComments[idx.Name]); err != nil {
			return err
		}
	}
	return nil
}

// PrepareObjectComment verifies or installs a comment on a physical object.
func PrepareObjectComment(ctx context.Context, d Dialect, db *sql.DB, schema, table, kind, name, want string) error {
	tbl := d.QuoteIdent(schema) + "." + d.QuoteIdent(table)
	object := tbl
	var query, statement string
	var args, writeArgs []any
	switch d.Name() {
	case "PostgreSQL":
		args = []any{schema, table}
		query = `SELECT obj_description(c.oid,'pg_class') FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2`
		if kind == "INDEX" {
			args[1] = name
			object = d.QuoteIdent(schema) + "." + d.QuoteIdent(name)
			query += " AND c.relkind IN ('i','I')"
		}
		if kind == "COLUMN" {
			query = `SELECT col_description(c.oid,a.attnum) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid WHERE n.nspname=$1 AND c.relname=$2 AND a.attname=$3 AND NOT a.attisdropped`
			args = append(args, name)
			object += "." + d.QuoteIdent(name)
		}
		statement = "COMMENT ON " + kind + " " + object + " IS E'" + strings.ReplaceAll(strings.ReplaceAll(want, `\`, `\\`), "'", "''") + "'"
	case "Oracle":
		args = []any{schema, table}
		query = "SELECT COMMENTS FROM ALL_TAB_COMMENTS WHERE OWNER=:1 AND TABLE_NAME=:2"
		if kind == "COLUMN" {
			args = append(args, name)
			query = "SELECT COMMENTS FROM ALL_COL_COMMENTS WHERE OWNER=:1 AND TABLE_NAME=:2 AND COLUMN_NAME=:3"
			object += "." + d.QuoteIdent(name)
		}
		statement = "COMMENT ON " + kind + " " + object + " IS '" + strings.ReplaceAll(want, "'", "''") + "'"
	case "SQL Server":
		args = []any{schema, table}
		query = `SELECT CONVERT(nvarchar(max),p.value) FROM sys.schemas s JOIN sys.tables t ON t.schema_id=s.schema_id `
		join := "1 AND p.minor_id=0"
		where := " WHERE s.name=@p1 AND t.name=@p2"
		writeArgs = []any{want, schema, table}
		statement = "EXEC sys.sp_addextendedproperty @name=N'MS_Description', @value=@p1,@level0type=N'SCHEMA',@level0name=@p2,@level1type=N'TABLE',@level1name=@p3"
		if kind != "TABLE" {
			if kind == "COLUMN" {
				query += "JOIN sys.columns m ON m.object_id=t.object_id "
				join = "1 AND p.minor_id=m.column_id"
			} else {
				query += "JOIN sys.indexes m ON m.object_id=t.object_id "
				join = "7 AND p.minor_id=m.index_id"
			}
			args = append(args, name)
			where += " AND m.name=@p3"
			statement += ",@level2type=N'" + kind + "',@level2name=@p4"
			writeArgs = append(writeArgs, name)
		}
		query += "LEFT JOIN sys.extended_properties p ON p.major_id=t.object_id AND p.class=" + join + " AND p.name=N'MS_Description'" + where
	default:
		return fmt.Errorf("%s cannot represent %s comments", d.Name(), kind)
	}
	read := func() (string, error) {
		var v sql.NullString
		err := db.QueryRowContext(ctx, query, args...).Scan(&v)
		return v.String, err
	}
	got, err := read()
	if err != nil {
		return err
	}
	if got == want {
		return nil
	}
	if got != "" {
		return fmt.Errorf("existing description differs from source")
	}
	_, writeErr := db.ExecContext(ctx, statement, writeArgs...)
	got, err = read()
	if err == nil && got == want {
		return nil
	}
	if writeErr != nil {
		return writeErr
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("description differs after applying it")
}
