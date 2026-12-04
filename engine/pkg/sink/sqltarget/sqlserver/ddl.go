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

package sqlserver

import (
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/ir"
)

// ColumnType implements sqltarget.Dialect. Every type holds all values of
// the logical type: unsigned integers get the next wider type, a MySQL TIME,
// which may be negative or exceed a day, keeps its text, and text is
// Unicode.
func (*Dialect) ColumnType(t ir.Type) string {
	switch t.Kind {
	case ir.KindInt:
		switch {
		case t.Unsigned && t.Bits <= 8:
			return "tinyint"
		case t.Bits <= 8 || !t.Unsigned && t.Bits <= 16:
			return "smallint"
		case t.Bits <= 32 && !(t.Unsigned && t.Bits == 32):
			return "int"
		case t.Bits <= 64 && !(t.Unsigned && t.Bits == 64):
			return "bigint"
		default:
			return "decimal(20,0)"
		}
	case ir.KindYear:
		return "smallint"
	case ir.KindBool:
		return "bit"
	case ir.KindDecimal:
		if t.Precision > 0 && t.Precision <= 38 {
			return fmt.Sprintf("decimal(%d,%d)", t.Precision, t.Scale)
		}
		return "varchar(100)"
	case ir.KindFloat32:
		return "real"
	case ir.KindFloat64:
		return "float"
	case ir.KindString:
		if t.Length > 0 && t.Length <= 4000 {
			return fmt.Sprintf("nvarchar(%d)", t.Length)
		}
		return "nvarchar(max)"
	case ir.KindBytes:
		if t.Length > 0 && t.Length <= 8000 {
			return fmt.Sprintf("varbinary(%d)", t.Length)
		}
		return "varbinary(max)"
	case ir.KindDate:
		return "date"
	case ir.KindTime:
		return "varchar(32)"
	case ir.KindInterval:
		return "nvarchar(100)"
	case ir.KindTimestamp:
		return fmt.Sprintf("datetime2(%d)", min(t.FracDigits, 7))
	case ir.KindTimestampTZ:
		return fmt.Sprintf("datetimeoffset(%d)", min(t.FracDigits, 7))
	case ir.KindBit:
		if t.Length > 0 && t.Length < 64 {
			return "bigint"
		}
		return "decimal(20,0)"
	case ir.KindEnum:
		n := 1
		for _, v := range t.Values {
			n = max(n, len([]rune(v)))
		}
		return fmt.Sprintf("nvarchar(%d)", n)
	case ir.KindUUID:
		return "uniqueidentifier"
	}
	// SET, JSON, vectors and types without a better match keep their text.
	return "nvarchar(max)"
}

func (d *Dialect) table(schema, table string) string {
	return d.QuoteIdent(schema) + "." + d.QuoteIdent(table)
}

func (d *Dialect) columnList(cols []string) string {
	quoted := make([]string, len(cols))
	for i, c := range cols {
		quoted[i] = d.QuoteIdent(c)
	}
	return strings.Join(quoted, ", ")
}

func (d *Dialect) createIndex(schema, table string, idx ir.Index) string {
	tbl := d.table(schema, table)
	if idx.Primary {
		// Constraint names are per schema: SQL Server names it, so that
		// an archived table keeps its key under its own name.
		return "ALTER TABLE " + tbl + " ADD PRIMARY KEY (" + d.columnList(idx.Columns) + ")"
	}
	stmt := "CREATE "
	if idx.Unique {
		stmt += "UNIQUE "
	}
	stmt += "INDEX " + d.QuoteIdent(idx.Name) + " ON " + tbl + " (" + d.columnList(idx.Columns) + ")"
	if idx.Unique && len(idx.NullableColumns) > 0 {
		// A unique index of SQL Server lets one NULL in; upstream lets many.
		conds := make([]string, len(idx.NullableColumns))
		for i, c := range idx.NullableColumns {
			conds[i] = d.QuoteIdent(c) + " IS NOT NULL"
		}
		stmt += " WHERE " + strings.Join(conds, " AND ")
	}
	return "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(" + nstring(tbl) +
		") AND name = " + nstring(idx.Name) + ") " + stmt
}

func (d *Dialect) limit(name string) string {
	if len(name) > d.MaxIdentLen() {
		return name[:d.MaxIdentLen()]
	}
	return name
}

// dropDependents drops the default constraint and the indexes and keys of
// a column, which SQL Server keeps a column from being dropped with.
func (d *Dialect) dropDependents(tbl, column string) string {
	obj := "OBJECT_ID(" + nstring(tbl) + ")"
	return "DECLARE @sql nvarchar(max) = N''; " +
		"SELECT @sql = @sql + N'ALTER TABLE " + strings.ReplaceAll(tbl, "'", "''") +
		" DROP CONSTRAINT ' + QUOTENAME(dc.name) + N';' FROM sys.default_constraints dc " +
		"JOIN sys.columns c ON c.object_id = dc.parent_object_id AND c.column_id = dc.parent_column_id " +
		"WHERE dc.parent_object_id = " + obj + " AND c.name = " + nstring(column) + "; " +
		"SELECT @sql = @sql + CASE WHEN i.is_primary_key = 1 OR i.is_unique_constraint = 1 " +
		"THEN N'ALTER TABLE " + strings.ReplaceAll(tbl, "'", "''") + " DROP CONSTRAINT ' + QUOTENAME(i.name) " +
		"ELSE N'DROP INDEX ' + QUOTENAME(i.name) + N' ON " + strings.ReplaceAll(tbl, "'", "''") + "' END + N';' " +
		"FROM sys.indexes i WHERE i.object_id = " + obj + " AND EXISTS (SELECT 1 FROM sys.index_columns ic " +
		"JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id " +
		"WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id AND c.name = " + nstring(column) + "); " +
		"EXEC(@sql)"
}

// AlterTypeKeepsIndexes implements sqltarget.Dialect: SQL Server refuses
// to change a column that an index or key uses.
func (*Dialect) AlterTypeKeepsIndexes() bool { return false }

// SchemaIsUser implements sqltarget.Dialect.
func (*Dialect) SchemaIsUser() bool { return false }

// FoldName implements sqltarget.Dialect: lower case.
func (*Dialect) FoldName(name string) string { return strings.ToLower(name) }

// SchemaChangeSQL implements sqltarget.Dialect.
func (d *Dialect) SchemaChangeSQL(c ir.SchemaChange) []string {
	return d.schemaChangeSQL(c, nil)
}

// InitialCreateTableSQL inserts validated persistent default and identity
// clauses between the mapped type and nullability.
func (d *Dialect) InitialCreateTableSQL(c ir.SchemaChange, clauses map[string]string) []string {
	return d.schemaChangeSQL(c, clauses)
}

func (d *Dialect) schemaChangeSQL(c ir.SchemaChange, clauses map[string]string) []string {
	tbl := d.table(c.Schema, c.Table)
	nullability := func(nullable bool) string {
		if nullable {
			return " NULL"
		}
		return " NOT NULL"
	}
	switch c.Kind {
	case ir.CreateSchema:
		return []string{"IF SCHEMA_ID(" + nstring(c.Schema) + ") IS NULL EXEC(" +
			nstring("CREATE SCHEMA "+d.QuoteIdent(c.Schema)) + ")"}
	case ir.DropSchema:
		return []string{"DECLARE @sql nvarchar(max) = N''; " +
			"SELECT @sql = @sql + N'DROP TABLE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(t.name) + N';' " +
			"FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = " + nstring(c.Schema) + "; " +
			"EXEC(@sql); IF SCHEMA_ID(" + nstring(c.Schema) + ") IS NOT NULL EXEC(" +
			nstring("DROP SCHEMA "+d.QuoteIdent(c.Schema)) + ")"}
	case ir.CreateTable:
		indexed := make(map[string]bool)
		for _, idx := range c.Indexes {
			for _, col := range idx.Columns {
				indexed[col] = true
			}
		}
		defs := make([]string, 0, len(c.Columns)+1)
		for _, col := range c.Columns {
			typ := d.ColumnType(col.Type)
			if indexed[col.Name] {
				// An index key holds at most 900 bytes.
				switch typ {
				case "nvarchar(max)":
					typ = "nvarchar(450)"
				case "varbinary(max)":
					typ = "varbinary(900)"
				}
			}
			defs = append(defs, d.QuoteIdent(col.Name)+" "+typ+clauses[col.Name]+nullability(col.Nullable))
		}
		var stmts []string
		for _, idx := range c.Indexes {
			if idx.Primary {
				defs = append(defs, "PRIMARY KEY ("+d.columnList(idx.Columns)+")")
				continue
			}
			stmts = append(stmts, d.createIndex(c.Schema, c.Table, idx))
		}
		create := "IF OBJECT_ID(" + nstring(tbl) + ", N'U') IS NULL CREATE TABLE " + tbl +
			" (\n  " + strings.Join(defs, ",\n  ") + "\n)"
		return append([]string{create}, stmts...)
	case ir.DropTable:
		return []string{"IF OBJECT_ID(" + nstring(tbl) + ", N'U') IS NOT NULL DROP TABLE " + tbl}
	case ir.TruncateTable:
		return []string{"TRUNCATE TABLE " + tbl}
	case ir.RenameTable:
		var stmts []string
		name := c.Table
		if c.NewTable != c.Table {
			stmts = append(stmts, "EXEC sp_rename "+nstring(tbl)+", "+nstring(c.NewTable))
			name = c.NewTable
		}
		if c.NewSchema != c.Schema {
			stmts = append(stmts, "ALTER SCHEMA "+d.QuoteIdent(c.NewSchema)+" TRANSFER "+d.table(c.Schema, name))
		}
		return stmts
	case ir.AddColumn:
		col := c.Columns[0]
		name := d.QuoteIdent(col.Name)
		guard := "IF COL_LENGTH(" + nstring(tbl) + ", " + nstring(col.Name) + ") IS NULL "
		stmt := guard + "ALTER TABLE " + tbl + " ADD " + name + " " + d.ColumnType(col.Type) + nullability(col.Nullable)
		if c.Default == nil {
			return []string{stmt}
		}
		constraint := d.QuoteIdent(d.limit("df_" + c.Table + "_" + col.Name))
		stmt += " CONSTRAINT " + constraint + " DEFAULT " + nstring(*c.Default) + " WITH VALUES"
		// The default was for the existing rows only.
		return []string{stmt, "IF OBJECT_ID(" + nstring(d.QuoteIdent(c.Schema)+"."+constraint) +
			") IS NOT NULL ALTER TABLE " + tbl + " DROP CONSTRAINT " + constraint}
	case ir.DropColumn:
		return []string{
			d.dropDependents(tbl, c.Column),
			"IF COL_LENGTH(" + nstring(tbl) + ", " + nstring(c.Column) + ") IS NOT NULL ALTER TABLE " + tbl +
				" DROP COLUMN " + d.QuoteIdent(c.Column),
		}
	case ir.AlterColumnType:
		col := c.Columns[0]
		return []string{"ALTER TABLE " + tbl + " ALTER COLUMN " + d.QuoteIdent(col.Name) + " " +
			d.ColumnType(col.Type) + nullability(col.Nullable)}
	case ir.SetNullable:
		return []string{"ALTER TABLE " + tbl + " ALTER COLUMN " + d.QuoteIdent(c.Column) + " " + c.TypeName + " NULL"}
	case ir.RenameColumn:
		return []string{"EXEC sp_rename " + nstring(tbl+"."+d.QuoteIdent(c.Column)) + ", " + nstring(c.NewColumn) + ", N'COLUMN'"}
	case ir.AddIndex:
		return []string{d.createIndex(c.Schema, c.Table, c.Indexes[0])}
	case ir.DropIndex:
		if c.Constraint {
			return []string{"ALTER TABLE " + tbl + " DROP CONSTRAINT " + d.QuoteIdent(c.Index)}
		}
		return []string{"IF EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(" + nstring(tbl) +
			") AND name = " + nstring(c.Index) + ") DROP INDEX " + d.QuoteIdent(c.Index) + " ON " + tbl}
	case ir.RenameIndex:
		return []string{"EXEC sp_rename " + nstring(tbl+"."+d.QuoteIdent(c.Index)) + ", " + nstring(c.NewIndex) + ", N'INDEX'"}
	}
	return nil
}
