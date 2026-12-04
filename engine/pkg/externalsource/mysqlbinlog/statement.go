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
	"encoding/binary"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	tmysql "github.com/pingcap/tidb/pkg/parser/mysql"
	_ "github.com/pingcap/tidb/pkg/types/parser_driver" // required to parse literals
)

// capturedTables finds captured tables by the names in binlog events and
// statements: exactly with lower_case_table_names=0, whose names are case
// sensitive, and case-insensitively otherwise.
type capturedTables struct {
	foldCase bool
	tables   map[string]*Table
	schemas  map[string]bool
}

func newCapturedTables(tables []*Table, foldCase bool) *capturedTables {
	c := &capturedTables{foldCase: foldCase, tables: make(map[string]*Table, len(tables)), schemas: make(map[string]bool)}
	for _, t := range tables {
		c.tables[c.key(t.Schema, t.Name)] = t
		c.schemas[c.fold(t.Schema)] = true
	}
	return c
}

func (c *capturedTables) fold(name string) string {
	if c.foldCase {
		return strings.ToLower(name)
	}
	return name
}

func (c *capturedTables) key(schema, table string) string {
	return c.fold(schema) + "\x00" + c.fold(table)
}

// get returns the captured table schema.table, or nil.
func (c *capturedTables) get(schema, table string) *Table {
	return c.tables[c.key(schema, table)]
}

// txnStatement is a statement that delimits a transaction in the binlog.
type txnStatement int

const (
	notTxnStatement txnStatement = iota
	txnBegin
	txnCommit
	txnRollback
	// txnInside does nothing to the transaction, such as SAVEPOINT.
	txnInside
	// xaCommitPrepared commits or rolls back a prepared XA transaction.
	xaCommitPrepared
)

// classifyTxnStatement tells the statements the server writes around
// transactions, in the canonical form it writes them in.
func classifyTxnStatement(query string) txnStatement {
	q := strings.ToUpper(strings.TrimSpace(query))
	switch {
	case q == "BEGIN" || strings.HasPrefix(q, "XA START"):
		return txnBegin
	case q == "COMMIT" || strings.HasPrefix(q, "XA COMMIT") && strings.HasSuffix(q, "ONE PHASE"):
		return txnCommit
	case q == "ROLLBACK":
		return txnRollback
	case strings.HasPrefix(q, "SAVEPOINT") || strings.HasPrefix(q, "ROLLBACK TO") || strings.HasPrefix(q, "XA END"):
		return txnInside
	case strings.HasPrefix(q, "XA COMMIT") || strings.HasPrefix(q, "XA ROLLBACK"):
		return xaCommitPrepared
	}
	return notTxnStatement
}

// checkStatement returns an error when a statement changes the rows of a
// captured table without row events, which leaves the target rows stale:
// TRUNCATE, DROP, RENAME, partition maintenance that drops or exchanges rows,
// and DML logged as a statement. It returns the captured tables other DDL
// altered, whose target tables the operator must change the same way.
func (c *capturedTables) checkStatement(schema, query string, sqlMode tmysql.SQLMode) ([]string, error) {
	p := parser.New()
	p.SetSQLMode(sqlMode)
	stmts, _, err := p.ParseSQL(query)
	if err != nil {
		return c.checkUnparsed(schema, query, sqlMode)
	}
	var altered []string
	stale := func(t *Table, what string) error {
		return errSchema(fmt.Sprintf("%s of %s changed its rows without binlog row events, and its target rows are stale: %s; "+
			"delete the checkpoint and restart to take a new snapshot", what, t, abbreviate(query)))
	}
	lookup := func(tn *ast.TableName) *Table {
		if tn == nil {
			return nil
		}
		s := tn.Schema.O
		if s == "" {
			s = schema
		}
		return c.get(s, tn.Name.O)
	}
	for _, stmt := range stmts {
		switch s := stmt.(type) {
		case *ast.TruncateTableStmt:
			if t := lookup(s.Table); t != nil {
				return nil, stale(t, "TRUNCATE")
			}
		case *ast.DropTableStmt:
			for _, tn := range s.Tables {
				if t := lookup(tn); t != nil && !s.IsView {
					return nil, stale(t, "DROP TABLE")
				}
			}
		case *ast.DropDatabaseStmt:
			if c.schemas[c.fold(s.Name.O)] {
				var dropped []string
				for _, t := range c.tables {
					if c.fold(t.Schema) == c.fold(s.Name.O) {
						dropped = append(dropped, t.String())
					}
				}
				sort.Strings(dropped)
				return nil, errSchema(fmt.Sprintf("DROP DATABASE dropped the captured tables %s, and their target rows are stale; "+
					"delete the checkpoint and restart to take a new snapshot", strings.Join(dropped, ", ")))
			}
		case *ast.RenameTableStmt:
			for _, tt := range s.TableToTables {
				if t := lookup(tt.OldTable); t != nil {
					return nil, stale(t, "RENAME TABLE")
				}
				if t := lookup(tt.NewTable); t != nil {
					return nil, stale(t, "RENAME TABLE onto the name")
				}
			}
		case *ast.AlterTableStmt:
			t := lookup(s.Table)
			for _, spec := range s.Specs {
				switch spec.Tp {
				case ast.AlterTableExchangePartition:
					if t == nil {
						t = lookup(spec.NewTable)
					}
					if t != nil {
						return nil, stale(t, "EXCHANGE PARTITION")
					}
				case ast.AlterTableRenameTable:
					if t != nil {
						return nil, stale(t, "RENAME")
					}
					if other := lookup(spec.NewTable); other != nil {
						return nil, stale(other, "RENAME onto the name")
					}
				case ast.AlterTableTruncatePartition, ast.AlterTableDropPartition,
					ast.AlterTableDiscardTablespace, ast.AlterTableImportTablespace,
					ast.AlterTableDiscardPartitionTablespace, ast.AlterTableImportPartitionTablespace:
					if t != nil {
						return nil, stale(t, "ALTER TABLE")
					}
				}
			}
			if t != nil {
				altered = append(altered, t.String())
			}
		case *ast.CreateIndexStmt:
			if t := lookup(s.Table); t != nil {
				altered = append(altered, t.String())
			}
		case *ast.DropIndexStmt:
			if t := lookup(s.Table); t != nil {
				altered = append(altered, t.String())
			}
		case *ast.InsertStmt, *ast.UpdateStmt, *ast.DeleteStmt, *ast.LoadDataStmt:
			for _, tn := range tableNames(stmt) {
				if t := lookup(tn); t != nil {
					return nil, errUnsupported(fmt.Sprintf("DML on %s was logged as a statement, not as rows: %s; "+
						"every session that writes the captured tables must use binlog_format=ROW", t, abbreviate(query)))
				}
			}
		}
	}
	return altered, nil
}

const identifierChars = "A-Za-z0-9_$\u0080-\uffff"

var identifierWord = regexp.MustCompile("`[" + identifierChars + "-]+`|\"[" + identifierChars + "-]+\"|[" + identifierChars + "]+")

// statementWords keeps hyphenated names whole when quoted, including in
// ANSI_QUOTES syntax. An unquoted minus still separates ordinary words.
func statementWords(query string) map[string]bool {
	words := make(map[string]bool)
	for _, word := range identifierWord.FindAllString(query, -1) {
		words[strings.ToLower(strings.Trim(word, "`\""))] = true
	}
	return words
}

// checkUnparsed stops capture before advancing past unknown changes to a
// mapped table. Statements on other databases must not interrupt the feed.
func (c *capturedTables) checkUnparsed(schema, query string, sqlMode tmysql.SQLMode) ([]string, error) {
	tables := c.unparsedTables(schema, query, sqlMode)
	if len(tables) == 0 {
		return nil, nil
	}
	named := make([]string, 0, len(tables))
	for t := range tables {
		named = append(named, t.String())
	}
	sort.Strings(named)
	return nil, errUnsupported(fmt.Sprintf("a statement that names the captured tables %s may change their rows without binlog "+
		"row events, and the parser cannot read it: %s; delete the checkpoint and restart to take a new snapshot",
		strings.Join(named, ", "), abbreviate(query)))
}

// capturedViews includes both copied Views and their recorded nested dependencies.
func capturedViews(cfg *Config) []*Table {
	var views []*Table
	for name := range cfg.Views {
		schema, table, err := SplitTable(name)
		if err == nil {
			views = append(views, &Table{Schema: schema, Name: table})
		}
	}
	sort.Slice(views, func(i, j int) bool { return views[i].String() < views[j].String() })
	return views
}

// namedViews returns the Views that a statement names as a word. DDL that
// replaces, alters, drops or renames a View names it; the few statements
// named otherwise only cost a check of its definition.
func namedViews(views []*Table, query string) []*Table {
	if len(views) == 0 {
		return nil
	}
	words := statementWords(query)
	var named []*Table
	for _, v := range views {
		if words[strings.ToLower(v.Name)] {
			named = append(named, v)
		}
	}
	return named
}

// tableNames returns every table a statement names.
func tableNames(node ast.Node) []*ast.TableName {
	v := &tableNameVisitor{}
	node.Accept(v)
	return v.names
}

type tableNameVisitor struct {
	names []*ast.TableName
}

func (v *tableNameVisitor) Enter(n ast.Node) (ast.Node, bool) {
	if tn, ok := n.(*ast.TableName); ok {
		v.names = append(v.names, tn)
	}
	return n, false
}

func (v *tableNameVisitor) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// statusSQLMode reads the sql_mode of a QUERY event from its status
// variables: the flags2 variable, when present, comes first, then sql_mode.
func statusSQLMode(status []byte) tmysql.SQLMode {
	const (
		flags2Code  = 0
		sqlModeCode = 1
	)
	for len(status) > 0 {
		switch status[0] {
		case flags2Code:
			if len(status) < 5 {
				return 0
			}
			status = status[5:]
		case sqlModeCode:
			if len(status) < 9 {
				return 0
			}
			return tmysql.SQLMode(binary.LittleEndian.Uint64(status[1:9]))
		default:
			return 0
		}
	}
	return 0
}

// statusCharset returns the character set of the client that wrote a
// statement (Q_CHARSET_CODE of the status variables of its query event), or
// nothing when the event does not tell.
func statusCharset(status []byte) string {
	// the lengths of the status variables that MySQL writes before it
	const charsetCode = 4
	for len(status) > 0 {
		var n int
		switch status[0] {
		case 0: // Q_FLAGS2_CODE
			n = 5
		case 1: // Q_SQL_MODE_CODE
			n = 9
		case 2: // Q_CATALOG_CODE: length, name and a NUL
			if len(status) < 2 {
				return ""
			}
			n = 3 + int(status[1])
		case 3: // Q_AUTO_INCREMENT
			n = 5
		case charsetCode:
			if len(status) < 7 {
				return ""
			}
			c, err := charset.GetCollationByID(int(binary.LittleEndian.Uint16(status[1:3])))
			if err != nil {
				return ""
			}
			return c.CharsetName
		case 6: // Q_CATALOG_NZ_CODE: length and name
			if len(status) < 2 {
				return ""
			}
			n = 2 + int(status[1])
		default:
			return ""
		}
		if len(status) < n {
			return ""
		}
		status = status[n:]
	}
	return ""
}

// clientText is the text of a statement in UTF-8: a client of another
// character set, as gbk, writes its bytes, so that "TRUNCATE 患者表" names
// the captured table only once decoded. Bytes that do not decode stay.
func clientText(query, status []byte) string {
	cs := statusCharset(status)
	if cs == "" || utf8.Valid(query) && !strings.HasPrefix(cs, "gb") && cs != "big5" {
		return string(query)
	}
	decode, err := textDecoder(cs)
	if err != nil || decode == nil {
		return string(query)
	}
	text, err := decode(string(query))
	if err != nil {
		return string(query)
	}
	return text
}

// abbreviate shortens a statement for an error message.
func abbreviate(query string) string {
	const limit = 200
	q := strings.Join(strings.Fields(query), " ")
	if len(q) <= limit {
		return q
	}
	end := limit
	for end > 0 && !utf8.RuneStart(q[end]) {
		end--
	}
	return q[:end] + "..."
}
