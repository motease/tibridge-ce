// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqlname

import (
	"strings"

	"github.com/pingcap/tidb/pkg/parser/mysql"
)

// MySQLIdentifierByte includes non-ASCII bytes and the MySQL identifier extensions.
func MySQLIdentifierByte(b byte) bool {
	return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' ||
		b == '_' || b == '$' || b >= 0x80
}

// WalkMySQLTokens visits keywords, identifiers and punctuation with byte offsets.
// Literals are masked and ordinary comments are omitted. Executable comments
// are scanned in place, with offsets in the original SQL.
func WalkMySQLTokens(sql string, mode mysql.SQLMode, visit func(int, string)) {
	mysqlTokens(sql, mode, 0, visit)
}

func mysqlTokens(sql string, mode mysql.SQLMode, base int, visit func(int, string)) {
	for i := 0; i < len(sql); {
		start := i
		b := sql[i]
		i++
		switch {
		case b <= ' ':
			continue
		case b == '#' || b == '-' && i+1 < len(sql) && sql[i] == '-' && sql[i+1] <= ' ':
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
		case b == '/' && i < len(sql) && sql[i] == '*':
			body, rest, closed := strings.Cut(sql[i+1:], "*/")
			if !closed {
				return
			}
			if strings.HasPrefix(body, "!") {
				content := strings.TrimLeft(body[1:], "0123456789")
				mysqlTokens(content, mode, base+i+1+len(body)-len(content), visit)
			}
			i = len(sql) - len(rest)
		case b == '`' || b == '"' || b == '\'':
			ident := b == '`' || b == '"' && mode.HasANSIQuotesMode()
			for i < len(sql) {
				ch := sql[i]
				i++
				if ch == '\\' && !ident && !mode.HasNoBackslashEscapesMode() && i < len(sql) {
					i++
					continue
				}
				if ch == b {
					if i < len(sql) && sql[i] == b {
						i++
						continue
					}
					break
				}
			}
			if ident && i-start >= 2 && sql[i-1] == b {
				visit(base+start, sql[start:i])
			} else {
				visit(base+start, "?")
			}
		default:
			if MySQLIdentifierByte(b) {
				for i < len(sql) && MySQLIdentifierByte(sql[i]) {
					i++
				}
			}
			visit(base+start, sql[start:i])
		}
	}
}
