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

package oracle

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/ir"
)

// ColumnType implements sqltarget.Dialect. Every type holds all values of
// the logical type; text that does not fit a VARCHAR2 of 4000 bytes, four
// bytes a character, is a CLOB.
func (d *Dialect) ColumnType(t ir.Type) string {
	if d.dm {
		return damengType(t)
	}
	if d.yas {
		return yashanType(t)
	}
	switch t.Kind {
	case ir.KindInt:
		bits := t.Bits
		if t.Unsigned {
			bits++
		}
		switch {
		case bits <= 8:
			return "NUMBER(3)"
		case bits <= 16:
			return "NUMBER(5)"
		case bits <= 24:
			return "NUMBER(8)"
		case bits <= 32:
			return "NUMBER(10)"
		case bits <= 64:
			return "NUMBER(19)"
		default:
			return "NUMBER(20)"
		}
	case ir.KindYear:
		return "NUMBER(5)"
	case ir.KindBool:
		return "NUMBER(1)"
	case ir.KindDecimal:
		switch {
		case t.Precision <= 0:
			return "NUMBER"
		case t.Precision <= 38:
			return fmt.Sprintf("NUMBER(%d,%d)", t.Precision, t.Scale)
		}
		return "VARCHAR2(100 CHAR)"
	case ir.KindFloat32:
		return "BINARY_FLOAT"
	case ir.KindFloat64:
		return "BINARY_DOUBLE"
	case ir.KindString:
		if t.Length > 0 && t.Length <= 1000 {
			return fmt.Sprintf("VARCHAR2(%d CHAR)", t.Length)
		}
		return "CLOB"
	case ir.KindBytes:
		if t.Length > 0 && t.Length <= 2000 {
			return fmt.Sprintf("RAW(%d)", t.Length)
		}
		return "BLOB"
	case ir.KindDate:
		return "DATE"
	case ir.KindTime, ir.KindInterval:
		return "VARCHAR2(100 CHAR)"
	case ir.KindTimestamp:
		return fmt.Sprintf("TIMESTAMP(%d)", min(t.FracDigits, 9))
	case ir.KindTimestampTZ:
		return fmt.Sprintf("TIMESTAMP(%d) WITH TIME ZONE", min(t.FracDigits, 9))
	case ir.KindBit:
		return "NUMBER(20)"
	case ir.KindEnum:
		n := 1
		for _, v := range t.Values {
			n = max(n, len([]rune(v)))
		}
		return fmt.Sprintf("VARCHAR2(%d CHAR)", n)
	case ir.KindUUID:
		return "CHAR(36)"
	}
	// SET, JSON, vectors and types without a better match keep their text.
	return "CLOB"
}

// damengType is ColumnType in the type names of Dameng, whose VARCHAR
// holds 8188 bytes on 8K pages.
func damengType(t ir.Type) string {
	switch t.Kind {
	case ir.KindInt:
		bits := t.Bits
		if t.Unsigned {
			bits++
		}
		switch {
		case bits <= 8:
			return "TINYINT"
		case bits <= 16:
			return "SMALLINT"
		case bits <= 32:
			return "INT"
		case bits <= 64:
			return "BIGINT"
		default:
			return "NUMBER(20)"
		}
	case ir.KindYear:
		return "SMALLINT"
	case ir.KindBool:
		return "BIT"
	case ir.KindDecimal:
		switch {
		case t.Precision <= 0:
			return "NUMBER"
		case t.Precision <= 38:
			return fmt.Sprintf("NUMBER(%d,%d)", t.Precision, t.Scale)
		}
		return "VARCHAR(100 CHAR)"
	case ir.KindFloat32:
		return "REAL"
	case ir.KindFloat64:
		return "DOUBLE"
	case ir.KindString:
		if t.Length > 0 && t.Length <= 1000 {
			return fmt.Sprintf("VARCHAR(%d CHAR)", t.Length)
		}
		return "CLOB"
	case ir.KindBytes:
		if t.Length > 0 && t.Length <= 2000 {
			return fmt.Sprintf("VARBINARY(%d)", t.Length)
		}
		return "BLOB"
	case ir.KindDate:
		return "DATE"
	case ir.KindTime, ir.KindInterval:
		return "VARCHAR(100 CHAR)"
	case ir.KindTimestamp:
		return fmt.Sprintf("TIMESTAMP(%d)", min(t.FracDigits, 9))
	case ir.KindTimestampTZ:
		return fmt.Sprintf("TIMESTAMP(%d) WITH TIME ZONE", min(t.FracDigits, 9))
	case ir.KindBit:
		return "NUMBER(20)"
	case ir.KindEnum:
		n := 1
		for _, v := range t.Values {
			n = max(n, len([]rune(v)))
		}
		return fmt.Sprintf("VARCHAR(%d CHAR)", n)
	case ir.KindUUID:
		return "CHAR(36)"
	}
	return "CLOB"
}

// yashanType is ColumnType in the type names of YashanDB, as its
// dictionary spells them. Its times have six fractional digits at most,
// and its TIME no hours beyond a day: MySQL times stay text.
func yashanType(t ir.Type) string {
	switch t.Kind {
	case ir.KindInt:
		bits := t.Bits
		if t.Unsigned {
			bits++
		}
		switch {
		case bits <= 8:
			return "TINYINT"
		case bits <= 16:
			return "SMALLINT"
		case bits <= 32:
			return "INT"
		case bits <= 64:
			return "BIGINT"
		default:
			return "NUMBER(20)"
		}
	case ir.KindYear:
		return "SMALLINT"
	case ir.KindBool:
		return "BOOLEAN"
	case ir.KindDecimal:
		switch {
		case t.Precision <= 0:
			return "NUMBER"
		case t.Precision <= 38:
			return fmt.Sprintf("NUMBER(%d,%d)", t.Precision, t.Scale)
		}
		return "VARCHAR(100 CHAR)"
	case ir.KindFloat32:
		return "FLOAT"
	case ir.KindFloat64:
		return "DOUBLE"
	case ir.KindString:
		if t.Length > 0 && t.Length <= 1000 {
			return fmt.Sprintf("VARCHAR(%d CHAR)", t.Length)
		}
		return "CLOB"
	case ir.KindBytes:
		if t.Length > 0 && t.Length <= 2000 {
			return fmt.Sprintf("RAW(%d)", t.Length)
		}
		return "BLOB"
	case ir.KindDate:
		return "DATE"
	case ir.KindTime, ir.KindInterval:
		return "VARCHAR(100 CHAR)"
	case ir.KindTimestamp:
		return fmt.Sprintf("TIMESTAMP(%d)", min(t.FracDigits, 6))
	case ir.KindTimestampTZ:
		return fmt.Sprintf("TIMESTAMP(%d) WITH TIME ZONE", min(t.FracDigits, 6))
	case ir.KindBit:
		if t.Length >= 1 && t.Length <= 64 {
			return fmt.Sprintf("BIT(%d)", t.Length)
		}
		return "NUMBER(20)"
	case ir.KindEnum:
		n := 1
		for _, v := range t.Values {
			n = max(n, len([]rune(v)))
		}
		return fmt.Sprintf("VARCHAR(%d CHAR)", n)
	case ir.KindUUID:
		return "CHAR(36 CHAR)"
	}
	return "CLOB"
}

// oracleKeyBytes keeps an index key below the 6398 bytes that Oracle takes
// in a block of 8K.
const oracleKeyBytes = 6000

// yashanKeyColumnBytes is what YashanDB counts more for a column of a key.
const yashanKeyColumnBytes = 24

// HexComment is the comment that marks a YashanDB column that holds binary
// values as hex text: YashanDB indexes no RAW or BLOB column (YAS-02097),
// so a binary key is text, which sorts as its bytes do.
const HexComment = "ticdc: binary as hex"

// lobKeyBytes gives the key columns that would be LOBs, which no key holds,
// the bytes of a VARCHAR2 or RAW that fits every index of the table: they
// share what the other columns of the index leave of oracleKeyBytes, four
// bytes a character. YashanDB has the same limit of 6000 bytes.
func (d *Dialect) lobKeyBytes(c ir.SchemaChange) map[string]int {
	types := make(map[string]ir.Type, len(c.Columns))
	for _, col := range c.Columns {
		types[col.Name] = col.Type
	}
	out := make(map[string]int)
	for _, idx := range c.Indexes {
		var lobs []string
		left := oracleKeyBytes
		if d.yas {
			// YashanDB counts some bytes more for each column of a key
			// against its limit of 6000: a VARCHAR(1495 CHAR) fits, one
			// of 1499 not.
			left -= yashanKeyColumnBytes * len(idx.Columns)
		}
		for _, name := range idx.Columns {
			switch typ := d.ColumnType(types[name]); {
			case typ == "CLOB" || typ == "BLOB":
				lobs = append(lobs, name)
			case strings.HasPrefix(typ, "VARCHAR2("), strings.HasPrefix(typ, "VARCHAR("):
				left -= 4 * types[name].Length
			case strings.HasPrefix(typ, "RAW(") && d.yas:
				// hex text
				left -= 2 * types[name].Length
			case strings.HasPrefix(typ, "RAW("):
				left -= types[name].Length
			default:
				left -= 22
			}
		}
		for _, name := range lobs {
			share := max(left/len(lobs), 4)
			if n, ok := out[name]; !ok || share < n {
				out[name] = share
			}
		}
	}
	return out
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
		return d.tolerate("ALTER TABLE "+tbl+" ADD PRIMARY KEY ("+d.columnList(idx.Columns)+")", d.codes.onePrimaryKey)
	}
	stmt := "CREATE "
	if idx.Unique {
		stmt += "UNIQUE "
	}
	// Index names are per schema.
	return d.tolerate(stmt+"INDEX "+d.table(schema, idx.Name)+" ON "+tbl+" ("+d.columnList(idx.Columns)+")",
		d.codes.indexExists, d.codes.columnsIndexed)
}

// SchemaChangeSQL implements sqltarget.Dialect. Oracle commits each DDL by
// itself; every statement tolerates the error that means it already ran.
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
			return ""
		}
		return " NOT NULL"
	}
	switch c.Kind {
	case ir.CreateSchema:
		if d.dm {
			// It does not fail on a schema that exists.
			return []string{"CREATE SCHEMA " + d.QuoteIdent(c.Schema)}
		}
		// A schema is a user, which the operator creates with its
		// privileges and quota.
		return []string{"DECLARE n NUMBER; BEGIN SELECT COUNT(*) INTO n FROM ALL_USERS WHERE USERNAME = '" +
			strings.ReplaceAll(c.Schema, "'", "''") + "'; IF n = 0 THEN RAISE_APPLICATION_ERROR(" + d.appError() + ", " +
			"'create the " + d.Name() + " user " + strings.ReplaceAll(c.Schema, "'", "''") + " for the schema'); END IF; END;"}
	case ir.DropSchema:
		if d.dm && c.Schema != d.user {
			return []string{d.tolerate("DROP SCHEMA "+d.QuoteIdent(c.Schema)+" CASCADE", d.codes.noSchema)}
		}
		// The user stays, and so do the sink's own tables in it.
		return []string{"BEGIN FOR t IN (SELECT TABLE_NAME FROM ALL_TABLES WHERE OWNER = '" +
			strings.ReplaceAll(c.Schema, "'", "''") + "' AND TABLE_NAME NOT IN ('" + ddlTsTable + "', '" + ackTable +
			"')) LOOP EXECUTE IMMEDIATE 'DROP TABLE " +
			strings.ReplaceAll(d.QuoteIdent(c.Schema), "'", "''") + ".\"' || t.TABLE_NAME || '\" CASCADE CONSTRAINTS'; END LOOP; END;"}
	case ir.CreateTable:
		indexed := make(map[string]bool)
		for _, idx := range c.Indexes {
			for _, col := range idx.Columns {
				indexed[col] = true
			}
		}
		keyBytes := d.lobKeyBytes(c)
		defs := make([]string, 0, len(c.Columns)+1)
		var hexColumns []string
		for _, col := range c.Columns {
			typ := d.ColumnType(col.Type)
			if indexed[col.Name] {
				// A LOB cannot be in a key.
				switch {
				case d.yas && col.Type.Kind == ir.KindBytes:
					n := col.Type.Length
					if typ == "BLOB" {
						n = min(2000, keyBytes[col.Name]/2)
					}
					typ = fmt.Sprintf("VARCHAR(%d)", 2*n)
					hexColumns = append(hexColumns, col.Name)
				case typ == "CLOB" && d.dm:
					typ = "VARCHAR(1000 CHAR)"
				case typ == "CLOB" && d.yas:
					typ = fmt.Sprintf("VARCHAR(%d CHAR)", min(1000, keyBytes[col.Name]/4))
				case typ == "CLOB":
					typ = fmt.Sprintf("VARCHAR2(%d CHAR)", min(1000, keyBytes[col.Name]/4))
				case typ == "BLOB" && d.dm:
					typ = "VARBINARY(2000)"
				case typ == "BLOB":
					typ = fmt.Sprintf("RAW(%d)", min(2000, keyBytes[col.Name]))
				}
			}
			nullable := col.Nullable
			if !indexed[col.Name] && d.emptyIsNull(col.Type) {
				// Oracle reads an empty string as NULL.
				nullable = true
			}
			defs = append(defs, d.QuoteIdent(col.Name)+" "+typ+clauses[col.Name]+nullability(nullable))
		}
		var stmts []string
		for _, idx := range c.Indexes {
			if idx.Primary {
				defs = append(defs, "PRIMARY KEY ("+d.columnList(idx.Columns)+")")
				continue
			}
			stmts = append(stmts, d.createIndex(c.Schema, c.Table, idx))
		}
		create := d.tolerate("CREATE TABLE "+tbl+" (\n  "+strings.Join(defs, ",\n  ")+"\n)", d.codes.tableExists)
		for _, name := range hexColumns {
			stmts = append(stmts, "COMMENT ON COLUMN "+tbl+"."+d.QuoteIdent(name)+" IS '"+HexComment+"'")
		}
		return append([]string{create}, stmts...)
	case ir.DropTable:
		return []string{d.tolerate("DROP TABLE "+tbl+" CASCADE CONSTRAINTS", d.codes.noTable, d.codes.noSchema)}
	case ir.TruncateTable:
		return []string{"TRUNCATE TABLE " + tbl}
	case ir.RenameTable:
		// Oracle renames within a schema only.
		return []string{d.tolerate("ALTER TABLE "+tbl+" RENAME TO "+d.QuoteIdent(c.NewTable), d.codes.noTable)}
	case ir.AddColumn:
		col := c.Columns[0]
		name := d.QuoteIdent(col.Name)
		nullable := col.Nullable || d.emptyIsNull(col.Type)
		def := name + " " + d.ColumnType(col.Type)
		if c.Default != nil {
			def += " DEFAULT '" + strings.ReplaceAll(*c.Default, "'", "''") + "'"
		}
		stmts := []string{d.tolerate("ALTER TABLE "+tbl+" ADD ("+def+nullability(nullable)+")", d.codes.columnExists)}
		if c.Default != nil {
			stmts = append(stmts, "ALTER TABLE "+tbl+" MODIFY ("+name+" DEFAULT NULL)")
		}
		return stmts
	case ir.DropColumn:
		return []string{d.tolerate("ALTER TABLE "+tbl+" DROP COLUMN "+d.QuoteIdent(c.Column), d.codes.noColumnToDrop)}
	case ir.AlterColumnType:
		col := c.Columns[0]
		return []string{"ALTER TABLE " + tbl + " MODIFY (" + d.QuoteIdent(col.Name) + " " + d.ColumnType(col.Type) + ")"}
	case ir.SetNullable:
		return []string{d.tolerate("ALTER TABLE "+tbl+" MODIFY ("+d.QuoteIdent(c.Column)+" NULL)", d.codes.alreadyNull)}
	case ir.RenameColumn:
		return []string{d.tolerate("ALTER TABLE "+tbl+" RENAME COLUMN "+d.QuoteIdent(c.Column)+" TO "+d.QuoteIdent(c.NewColumn),
			d.codes.noColumnToRename, d.codes.renamedColumnExists)}
	case ir.AddIndex:
		return []string{d.createIndex(c.Schema, c.Table, c.Indexes[0])}
	case ir.DropIndex:
		if c.Constraint {
			return []string{d.tolerate("ALTER TABLE "+tbl+" DROP CONSTRAINT "+d.QuoteIdent(c.Index), d.codes.noConstraint)}
		}
		return []string{d.tolerate("DROP INDEX "+d.table(c.Schema, c.Index), d.codes.noIndex)}
	case ir.RenameIndex:
		return []string{d.tolerate("ALTER INDEX "+d.table(c.Schema, c.Index)+" RENAME TO "+d.QuoteIdent(c.NewIndex), d.codes.noIndexToRename)}
	}
	return nil
}

// emptyIsNull reports whether an empty value of t is NULL in the target:
// empty text and bytes are on Oracle and Dameng, only empty text on
// YashanDB.
func (d *Dialect) emptyIsNull(t ir.Type) bool {
	return t.Kind == ir.KindString || t.Kind == ir.KindBytes && !d.yas
}

// appError is the number of the errors a block raises.
func (d *Dialect) appError() string {
	if d.yas {
		return strconv.Itoa(d.codes.appError)
	}
	return strconv.Itoa(-d.codes.appError)
}
