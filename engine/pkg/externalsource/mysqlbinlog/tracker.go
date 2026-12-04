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
	"fmt"
	"strings"
	"unicode/utf8"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	tmysql "github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
)

// A server without binlog_row_metadata, MySQL 5.7, writes table maps that
// carry the column types but not their names, signedness, character sets,
// ENUM and SET members or keys. Its captured tables are tracked instead:
// their definitions start from those the snapshot read while the tables were
// locked, and the DDL the binlog shows for them is applied to them, so that
// a row is read with the definition its table had when it was written. The
// definitions are recorded with the binlog position they hold from, which a
// restart from a checkpoint loads again.

// SchemaHistory records the tracked definitions of the captured tables.
type SchemaHistory interface {
	// Load returns the definition of every table recorded last at or before
	// the binlog position file:pos.
	Load(ctx context.Context, file string, pos uint32) ([]*Table, error)
	// Save records definitions that hold from the binlog position file:pos.
	Save(ctx context.Context, file string, pos uint32, tables []*Table) error
}

// untracked is the error of DDL that the definitions cannot follow.
func untracked(t *Table, query, why string) error {
	return errSchema(fmt.Sprintf("the definition of %s cannot be tracked through DDL that %s: %s; "+
		"delete the checkpoint and restart to take a new snapshot", t, why, abbreviate(query)))
}

// track applies the DDL of a statement to the definitions of the captured
// tables it alters, and returns the tables whose definitions changed.
// collations maps collation names to their character sets.
func (c *capturedTables) track(schema, query string, sqlMode tmysql.SQLMode, collations map[string]string) ([]*Table, error) {
	// The parser reads UTF-8: the text of a statement in another character
	// set, such as the members of an ENUM, would be read wrong.
	why := "is not in UTF-8"
	var stmts []ast.StmtNode
	if utf8.ValidString(query) {
		p := parser.New()
		p.SetSQLMode(sqlMode)
		var err error
		if stmts, _, err = p.ParseSQL(query); err == nil {
			why = ""
		} else {
			why = "the parser cannot read"
		}
	}
	if why != "" {
		for t := range c.unparsedTables(schema, query, sqlMode) {
			return nil, untracked(t, query, why)
		}
		return nil, nil
	}
	var changed []*Table
	for _, stmt := range stmts {
		alter, ok := stmt.(*ast.AlterTableStmt)
		if !ok {
			// CREATE INDEX and DROP INDEX change no column; TRUNCATE, DROP
			// and RENAME stop the capture (checkStatement).
			continue
		}
		s := alter.Table.Schema.O
		if s == "" {
			s = schema
		}
		old := c.get(s, alter.Table.Name.O)
		if old == nil {
			continue
		}
		t := old.clone()
		for _, spec := range alter.Specs {
			if err := t.alter(spec, collations); err != nil {
				return nil, untracked(old, query, err.Error())
			}
		}
		c.tables[c.key(old.Schema, old.Name)] = t
		changed = append(changed, t)
	}
	return changed, nil
}

func (t *Table) clone() *Table {
	c := *t
	c.Columns = append([]Column(nil), t.Columns...)
	c.Key = append([]int(nil), t.Key...)
	return &c
}

// column returns the index of a column, whose names MySQL compares without
// letter case, or -1.
func (t *Table) column(name string) int {
	for i := range t.Columns {
		if strings.EqualFold(t.Columns[i].Name, name) {
			return i
		}
	}
	return -1
}

// alter applies one specification of ALTER TABLE.
func (t *Table) alter(spec *ast.AlterTableSpec, collations map[string]string) error {
	switch spec.Tp {
	case ast.AlterTableAddColumns:
		for i, def := range spec.NewColumns {
			if t.column(def.Name.Name.O) >= 0 {
				return fmt.Errorf("adds the existing column %s", def.Name.Name.O)
			}
			c, err := t.columnOf(def, collations)
			if err != nil {
				return err
			}
			pos := spec.Position
			if i > 0 {
				pos = nil
			}
			if err := t.insert(c, pos); err != nil {
				return err
			}
		}
	case ast.AlterTableDropColumn:
		i := t.column(spec.OldColumnName.Name.O)
		if i < 0 {
			return fmt.Errorf("drops the unknown column %s", spec.OldColumnName.Name.O)
		}
		t.Columns = append(t.Columns[:i], t.Columns[i+1:]...)
	case ast.AlterTableModifyColumn, ast.AlterTableChangeColumn:
		def := spec.NewColumns[0]
		name := def.Name.Name.O
		if spec.Tp == ast.AlterTableChangeColumn {
			name = spec.OldColumnName.Name.O
		}
		i := t.column(name)
		if i < 0 {
			return fmt.Errorf("changes the unknown column %s", name)
		}
		c, err := t.columnOf(def, collations)
		if err != nil {
			return err
		}
		// MODIFY and CHANGE keep a primary key column in the key
		c.PrimaryKey = c.PrimaryKey || t.Columns[i].PrimaryKey
		if spec.Position == nil || spec.Position.Tp == ast.ColumnPositionNone {
			t.Columns[i] = c
			break
		}
		t.Columns = append(t.Columns[:i], t.Columns[i+1:]...)
		if err := t.insert(c, spec.Position); err != nil {
			return err
		}
	case ast.AlterTableRenameColumn:
		i := t.column(spec.OldColumnName.Name.O)
		if i < 0 {
			return fmt.Errorf("renames the unknown column %s", spec.OldColumnName.Name.O)
		}
		t.Columns[i].Name = spec.NewColumnName.Name.O
	case ast.AlterTableAddConstraint:
		if spec.Constraint.Tp != ast.ConstraintPrimaryKey {
			break
		}
		for _, key := range spec.Constraint.Keys {
			if key.Column == nil {
				return fmt.Errorf("adds a primary key on an expression")
			}
			i := t.column(key.Column.Name.O)
			if i < 0 {
				return fmt.Errorf("adds a primary key on the unknown column %s", key.Column.Name.O)
			}
			t.Columns[i].PrimaryKey = true
		}
	case ast.AlterTableDropPrimaryKey:
		for i := range t.Columns {
			t.Columns[i].PrimaryKey = false
		}
	case ast.AlterTableOption:
		for _, opt := range spec.Options {
			var charset string
			switch opt.Tp {
			case ast.TableOptionCharset:
				charset = strings.ToLower(opt.StrValue)
			case ast.TableOptionCollate:
				charset = collations[strings.ToLower(opt.StrValue)]
				if charset == "" {
					return fmt.Errorf("sets the unknown collation %s", opt.StrValue)
				}
			default:
				continue
			}
			// CHARACTER SET DEFAULT, the one of the database
			if opt.Default || charset == "" || charset == "default" {
				return fmt.Errorf("sets the default character set of the database")
			}
			if opt.UintValue == ast.TableOptionCharsetWithConvertTo {
				// CONVERT TO converts the text columns, not binary ones
				for i := range t.Columns {
					if c := &t.Columns[i]; c.Charset != "" && c.Charset != "binary" {
						c.Charset = charset
					}
				}
			}
			t.Charset = charset
		}
	case ast.AlterTableAlterColumn, ast.AlterTableDropIndex, ast.AlterTableRenameIndex, ast.AlterTableIndexInvisible,
		ast.AlterTableDropForeignKey, ast.AlterTableLock, ast.AlterTableAlgorithm, ast.AlterTableForce,
		ast.AlterTableOrderByColumns, ast.AlterTableEnableKeys, ast.AlterTableDisableKeys,
		ast.AlterTableAddPartitions, ast.AlterTableCoalescePartitions, ast.AlterTablePartition,
		ast.AlterTableRemovePartitioning, ast.AlterTableRebuildPartition, ast.AlterTableReorganizePartition,
		ast.AlterTableCheckPartitions, ast.AlterTableOptimizePartition, ast.AlterTableRepairPartition,
		ast.AlterTableAlterCheck, ast.AlterTableDropCheck, ast.AlterTableWithValidation, ast.AlterTableWithoutValidation:
		// no column changes
	default:
		return fmt.Errorf("is not supported (ALTER TABLE type %d)", spec.Tp)
	}
	return nil
}

// insert adds a column at a position of ALTER TABLE: last without one.
func (t *Table) insert(c Column, pos *ast.ColumnPosition) error {
	at := len(t.Columns)
	if pos != nil {
		switch pos.Tp {
		case ast.ColumnPositionFirst:
			at = 0
		case ast.ColumnPositionAfter:
			i := t.column(pos.RelativeColumn.Name.O)
			if i < 0 {
				return fmt.Errorf("places a column after the unknown column %s", pos.RelativeColumn.Name.O)
			}
			at = i + 1
		}
	}
	t.Columns = append(t.Columns, Column{})
	copy(t.Columns[at+1:], t.Columns[at:])
	t.Columns[at] = c
	return nil
}

// columnOf describes a column definition of DDL like information_schema
// describes the columns of the table.
func (t *Table) columnOf(def *ast.ColumnDef, collations map[string]string) (Column, error) {
	ft := def.Tp
	c := Column{Name: def.Name.Name.O, Nullable: true}
	collation := strings.ToLower(ft.GetCollate())
	for _, opt := range def.Options {
		switch opt.Tp {
		case ast.ColumnOptionPrimaryKey:
			c.PrimaryKey, c.Nullable = true, false
		case ast.ColumnOptionNotNull:
			c.Nullable = false
		case ast.ColumnOptionCollate:
			collation = strings.ToLower(opt.StrValue)
		case ast.ColumnOptionGenerated:
			c.Generated = "generated"
		}
	}
	tp := ft.GetType()
	charset := strings.ToLower(ft.GetCharset())
	if textType(tp) {
		if charset == "" && collation != "" {
			if charset = collations[collation]; charset == "" {
				return c, fmt.Errorf("gives column %s the unknown collation %s", c.Name, collation)
			}
		}
		if charset == "" {
			charset = t.Charset
		}
		if charset == "" {
			return c, fmt.Errorf("adds the text column %s to a table of unknown character set", c.Name)
		}
		c.Charset, c.Collation = charset, collation
	} else {
		charset = ""
	}
	c.DataType = strings.ToLower(types.TypeToStr(tp, charset))
	switch tp {
	case tmysql.TypeEnum, tmysql.TypeSet:
		quoted := make([]string, len(ft.GetElems()))
		for i, m := range ft.GetElems() {
			quoted[i] = "'" + strings.ReplaceAll(m, "'", "''") + "'"
		}
		c.ColumnType = c.DataType + "(" + strings.Join(quoted, ",") + ")"
	default:
		c.ColumnType = strings.ToLower(ft.InfoSchemaStr())
	}
	return c, nil
}

// textType reports whether columns of a type have a character set.
func textType(tp byte) bool {
	switch tp {
	case tmysql.TypeString, tmysql.TypeVarchar, tmysql.TypeVarString, tmysql.TypeTinyBlob, tmysql.TypeBlob,
		tmysql.TypeMediumBlob, tmysql.TypeLongBlob, tmysql.TypeEnum, tmysql.TypeSet:
		return true
	}
	return false
}

// members returns the members of an ENUM or SET column type, such as
// enum('a','b'), in which a quote of a member is doubled.
func members(columnType string) ([]string, error) {
	open := strings.IndexByte(columnType, '(')
	if open < 0 || !strings.HasSuffix(columnType, ")") {
		return nil, fmt.Errorf("no members in %q", columnType)
	}
	s := columnType[open+1 : len(columnType)-1]
	var (
		out []string
		cur strings.Builder
	)
	for i := 0; i < len(s); {
		if s[i] != '\'' {
			return nil, fmt.Errorf("invalid members in %q", columnType)
		}
		i++
		cur.Reset()
		for {
			if i >= len(s) {
				return nil, fmt.Errorf("unterminated member in %q", columnType)
			}
			if s[i] == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					cur.WriteByte('\'')
					i += 2
					continue
				}
				i++
				break
			}
			cur.WriteByte(s[i])
			i++
		}
		out = append(out, cur.String())
		if i < len(s) {
			if s[i] != ',' {
				return nil, fmt.Errorf("invalid members in %q", columnType)
			}
			i++
		}
	}
	return out, nil
}

// binlogTypes are the column types of a table map that a data type of
// information_schema writes.
var binlogTypes = map[string][]byte{
	"tinyint":            {gomysql.MYSQL_TYPE_TINY},
	"smallint":           {gomysql.MYSQL_TYPE_SHORT},
	"mediumint":          {gomysql.MYSQL_TYPE_INT24},
	"int":                {gomysql.MYSQL_TYPE_LONG},
	"bigint":             {gomysql.MYSQL_TYPE_LONGLONG},
	"decimal":            {gomysql.MYSQL_TYPE_NEWDECIMAL, gomysql.MYSQL_TYPE_DECIMAL},
	"float":              {gomysql.MYSQL_TYPE_FLOAT},
	"double":             {gomysql.MYSQL_TYPE_DOUBLE},
	"bit":                {gomysql.MYSQL_TYPE_BIT},
	"year":               {gomysql.MYSQL_TYPE_YEAR},
	"date":               {gomysql.MYSQL_TYPE_DATE, gomysql.MYSQL_TYPE_NEWDATE},
	"time":               {gomysql.MYSQL_TYPE_TIME2, gomysql.MYSQL_TYPE_TIME},
	"datetime":           {gomysql.MYSQL_TYPE_DATETIME2, gomysql.MYSQL_TYPE_DATETIME},
	"timestamp":          {gomysql.MYSQL_TYPE_TIMESTAMP2, gomysql.MYSQL_TYPE_TIMESTAMP},
	"char":               {gomysql.MYSQL_TYPE_STRING},
	"binary":             {gomysql.MYSQL_TYPE_STRING},
	"varchar":            {gomysql.MYSQL_TYPE_VARCHAR, gomysql.MYSQL_TYPE_VAR_STRING},
	"varbinary":          {gomysql.MYSQL_TYPE_VARCHAR, gomysql.MYSQL_TYPE_VAR_STRING},
	"tinytext":           {gomysql.MYSQL_TYPE_BLOB},
	"text":               {gomysql.MYSQL_TYPE_BLOB},
	"mediumtext":         {gomysql.MYSQL_TYPE_BLOB},
	"longtext":           {gomysql.MYSQL_TYPE_BLOB},
	"tinyblob":           {gomysql.MYSQL_TYPE_BLOB},
	"blob":               {gomysql.MYSQL_TYPE_BLOB},
	"mediumblob":         {gomysql.MYSQL_TYPE_BLOB},
	"longblob":           {gomysql.MYSQL_TYPE_BLOB},
	"enum":               {gomysql.MYSQL_TYPE_ENUM},
	"set":                {gomysql.MYSQL_TYPE_SET},
	"json":               {gomysql.MYSQL_TYPE_JSON},
	"geometry":           {gomysql.MYSQL_TYPE_GEOMETRY},
	"point":              {gomysql.MYSQL_TYPE_GEOMETRY},
	"linestring":         {gomysql.MYSQL_TYPE_GEOMETRY},
	"polygon":            {gomysql.MYSQL_TYPE_GEOMETRY},
	"multipoint":         {gomysql.MYSQL_TYPE_GEOMETRY},
	"multilinestring":    {gomysql.MYSQL_TYPE_GEOMETRY},
	"multipolygon":       {gomysql.MYSQL_TYPE_GEOMETRY},
	"geometrycollection": {gomysql.MYSQL_TYPE_GEOMETRY},
	"geomcollection":     {gomysql.MYSQL_TYPE_GEOMETRY},
}

// writesType reports whether the binlog writes a column of a data type as a
// table map column of type typ (realType).
func writesType(dataType string, typ byte) bool {
	for _, t := range binlogTypes[dataType] {
		if t == typ {
			return true
		}
	}
	return false
}
