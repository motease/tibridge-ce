// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"strings"

	"github.com/pingcap/ticdc/pkg/sqlname"
	tmysql "github.com/pingcap/tidb/pkg/parser/mysql"
)

// The AST handles statements the parser understands. For newer server syntax
// read just the object references; never infer a column or replay a partial DDL.
func (c *capturedTables) unparsedTables(schema, query string, mode tmysql.SQLMode) map[*Table]bool {
	tokens := binlogTokens(query, mode)
	if len(tokens) == 0 {
		return nil
	}
	found := make(map[*Table]bool)
	readTable := func(i int) int {
		db, name := schema, tokens.identifier(i)
		i++
		if tokens.is(i, ".") {
			db, name = name, tokens.identifier(i+1)
			i += 2
		}
		if name != "" {
			if db != "" {
				if t := c.get(db, name); t != nil {
					found[t] = true
				}
			} else {
				// An unqualified reference with no event database is ambiguous.
				for _, t := range c.tables {
					if c.fold(t.Name) == c.fold(name) {
						found[t] = true
					}
				}
			}
		}
		return i
	}

	switch strings.ToUpper(tokens[0]) {
	case "ALTER":
		i := 1
		for tokens.is(i, "ONLINE") || tokens.is(i, "OFFLINE") || tokens.is(i, "IGNORE") {
			i++
		}
		if !tokens.is(i, "TABLE") {
			return nil
		}
		i = readTable(tokens.afterIfExists(i + 1))
		// An ALTER on an unselected table may rename onto a selected name,
		// or exchange rows with a selected table.
		for i < len(tokens) {
			switch {
			case tokens.is(i, "RENAME"):
				i++
				if tokens.is(i, "COLUMN") || tokens.is(i, "INDEX") || tokens.is(i, "KEY") || tokens.is(i, "PARTITION") {
					continue
				}
				if tokens.is(i, "TO") || tokens.is(i, "AS") {
					i++
				}
				i = readTable(i)
			case tokens.is(i, "WITH") && tokens.is(i+1, "TABLE"):
				i = readTable(i + 2)
			default:
				i++
			}
		}
	case "DROP":
		i := 1
		if tokens.is(i, "TEMPORARY") {
			i++
		}
		switch {
		case tokens.is(i, "DATABASE") || tokens.is(i, "SCHEMA"):
			db := tokens.identifier(tokens.afterIfExists(i + 1))
			for _, t := range c.tables {
				if c.fold(t.Schema) == c.fold(db) {
					found[t] = true
				}
			}
		case tokens.is(i, "TABLE"):
			i = readTable(tokens.afterIfExists(i + 1))
			for tokens.is(i, ",") {
				i = readTable(i + 1)
			}
		case tokens.is(i, "INDEX"):
			for i < len(tokens) && !tokens.is(i, "ON") {
				i++
			}
			readTable(i + 1)
		}
	case "TRUNCATE":
		i := 1
		if tokens.is(i, "TABLE") {
			i++
		}
		readTable(i)
	case "RENAME":
		if tokens.is(1, "TABLE") {
			i := readTable(2)
			for tokens.is(i, "TO") || tokens.is(i, ",") {
				i = readTable(i + 1)
			}
		}
	case "INSERT", "REPLACE", "UPDATE", "DELETE", "LOAD":
		// An unparsed multi-table DML may use aliases. Check every possible
		// object reference, retaining its qualifier or the event database.
		for i := 1; i < len(tokens); {
			i = readTable(i)
		}
	}
	return found
}

type binlogSQLTokens []string

func (t binlogSQLTokens) is(i int, word string) bool {
	return i < len(t) && strings.EqualFold(t[i], word)
}

func (t binlogSQLTokens) afterIfExists(i int) int {
	if t.is(i, "IF") && t.is(i+1, "EXISTS") {
		return i + 2
	}
	return i
}

func (t binlogSQLTokens) identifier(i int) string {
	if i >= len(t) {
		return ""
	}
	s := t[i]
	if s[0] == '`' || s[0] == '"' {
		quote := s[:1]
		return strings.ReplaceAll(s[1:len(s)-1], quote+quote, quote)
	}
	if sqlname.MySQLIdentifierByte(s[0]) {
		return s
	}
	return ""
}

func binlogTokens(sql string, mode tmysql.SQLMode) binlogSQLTokens {
	var tokens binlogSQLTokens
	sqlname.WalkMySQLTokens(sql, mode, func(_ int, token string) { tokens = append(tokens, token) })
	return tokens
}
