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

package oraclelogminer

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// redoStatement is one parsed SQL_REDO statement.
type redoStatement struct {
	op    externalsource.OpType
	table string // OWNER.TABLE, as stored in the dictionary
	// values are the inserted values; set are the updated values; where
	// holds the before image of an update or delete.
	values []externalsource.Column
	set    []externalsource.Column
	where  []externalsource.Column
	// lobs are the inserted or updated LOB columns, whose values follow in
	// LOB operations instead of the statement.
	lobs []string
}

// errLOBValue marks EMPTY_CLOB() and EMPTY_BLOB(), which stand for the value
// of a LOB column.
var errLOBValue = errors.New("LOB value")

// errLOBCondition marks a condition on the value of a LOB column, which
// LogMiner writes for a LOB change that it decodes from a window that started
// inside the transaction.
var errLOBCondition = errors.New("LOB value in a condition")

// parseRedo parses the SQL_REDO that LogMiner generates for a row change with
// DICT_FROM_ONLINE_CATALOG and NO_ROWID_IN_STMT, for example
//
//	insert into "APP"."T"("ID","NAME") values ('1','a');
//	update "APP"."T" set "NAME" = 'b' where "ID" = '1' and "NAME" = 'a';
//	delete from "APP"."T" where "ID" = '1' and "NAME" IS NULL;
//
// Values are returned as text in the session NLS formats. Anything that is
// not understood is an error instead of a guess.
func parseRedo(sql string) (redoStatement, error) {
	p := &redoParser{s: sql}
	var st redoStatement
	var err error
	switch {
	case p.keywords("insert", "into"):
		st.op = externalsource.OpInsert
		if st.table, err = p.tableName(); err != nil {
			return st, err
		}
		st.values, st.lobs, err = p.insertColumns()
	case p.keywords("update"):
		st.op = externalsource.OpUpdate
		if st.table, err = p.tableName(); err != nil {
			return st, err
		}
		if !p.keywords("set") {
			if err := p.updateAlias(); err != nil {
				return st, err
			}
		}
		if st.set, st.lobs, err = p.assignments(); err != nil {
			return st, err
		}
		if !p.keywords("where") {
			return st, p.errorf("expected where")
		}
		st.where, err = p.conditions()
	case p.keywords("delete", "from"):
		st.op = externalsource.OpDelete
		if st.table, err = p.tableName(); err != nil {
			return st, err
		}
		if !p.keywords("where") {
			return st, p.errorf("expected where")
		}
		st.where, err = p.conditions()
	default:
		return st, p.errorf("unsupported statement")
	}
	if err != nil {
		return st, err
	}
	p.space()
	if p.peek() == ';' {
		p.pos++
	}
	p.space()
	if !p.eof() {
		return st, p.errorf("unexpected trailing text")
	}
	return st, nil
}

// parseLocator parses the SQL_REDO of a SEL_LOB_LOCATOR operation, the start
// of a PL/SQL block that selects the LOB of a row for update, which the LOB
// operations after it write, for example
//
//	DECLARE
//	 loc_c CLOB;
//	 buf_c VARCHAR2(6162);
//	BEGIN
//	 select "C" into loc_c from "APP"."T" where "ID" = '2' and "NAME" = 'a' for update;
//
// It returns the LOB column, and the row as the where clause of a statement.
func parseLocator(sql string) (string, redoStatement, error) {
	var st redoStatement
	begin := strings.Index(sql, "BEGIN")
	if begin < 0 {
		return "", st, fmt.Errorf("parse LOB locator: no BEGIN in %q", clip(sql))
	}
	p := &redoParser{s: sql, pos: begin + len("BEGIN")}
	if !p.keywords("select") {
		return "", st, p.errorf("expected select")
	}
	column, err := p.identifier()
	if err != nil {
		return "", st, err
	}
	if !p.keywords("into") {
		return "", st, p.errorf("expected into")
	}
	p.space()
	start := p.pos
	for !p.eof() && isWordByte(p.s[p.pos]) {
		p.pos++
	}
	if p.pos == start || !p.keywords("from") {
		return "", st, p.errorf("expected a locator variable and from")
	}
	if st.table, err = p.tableName(); err != nil {
		return "", st, err
	}
	if !p.keywords("where") {
		return "", st, p.errorf("expected where")
	}
	if st.where, err = p.conditions(); err != nil {
		return "", st, err
	}
	if !p.keywords("for", "update") {
		return "", st, p.errorf("expected for update")
	}
	if err := p.expect(';'); err != nil {
		return "", st, err
	}
	st.op = externalsource.OpUpdate
	return column, st, nil
}

type redoParser struct {
	s     string
	pos   int
	alias string
}

func (p *redoParser) errorf(format string, args ...any) error {
	return p.wrap(fmt.Errorf(format, args...))
}

// wrap returns err with the position of the parser.
func (p *redoParser) wrap(err error) error {
	near := p.s[p.pos:]
	if len(near) > 40 {
		near = near[:40]
	}
	return fmt.Errorf("parse SQL_REDO at %d near %q: %w", p.pos, near, err)
}

func (p *redoParser) eof() bool { return p.pos >= len(p.s) }

func (p *redoParser) peek() byte {
	if p.eof() {
		return 0
	}
	return p.s[p.pos]
}

func (p *redoParser) space() {
	for !p.eof() && (p.s[p.pos] == ' ' || p.s[p.pos] == '\t' || p.s[p.pos] == '\n' || p.s[p.pos] == '\r') {
		p.pos++
	}
}

// keywords consumes the case-insensitive words in order, or nothing.
func (p *redoParser) keywords(words ...string) bool {
	start := p.pos
	for _, w := range words {
		p.space()
		if len(p.s)-p.pos < len(w) || !strings.EqualFold(p.s[p.pos:p.pos+len(w)], w) {
			p.pos = start
			return false
		}
		end := p.pos + len(w)
		if end < len(p.s) && isWordByte(p.s[end]) {
			p.pos = start
			return false
		}
		p.pos = end
	}
	return true
}

func isWordByte(c byte) bool {
	return c == '_' || c == '$' || c == '#' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// identifier reads a double-quoted identifier.
func (p *redoParser) identifier() (string, error) {
	p.space()
	if p.peek() != '"' {
		return "", p.errorf("expected a quoted identifier")
	}
	end := strings.IndexByte(p.s[p.pos+1:], '"')
	if end < 0 {
		return "", p.errorf("unterminated identifier")
	}
	name := p.s[p.pos+1 : p.pos+1+end]
	p.pos += end + 2
	if name == "" {
		return "", p.errorf("empty identifier")
	}
	return name, nil
}

func (p *redoParser) tableName() (string, error) {
	owner, err := p.identifier()
	if err != nil {
		return "", err
	}
	if p.peek() != '.' {
		return "", p.errorf("expected OWNER.TABLE")
	}
	p.pos++
	table, err := p.identifier()
	if err != nil {
		return "", err
	}
	return owner + "." + table, nil
}

func (p *redoParser) expect(c byte) error {
	p.space()
	if p.peek() != c {
		return p.errorf("expected %q", c)
	}
	p.pos++
	return nil
}

// insertColumns parses ("C1","C2") values (v1,v2); LOB columns are returned
// apart.
func (p *redoParser) insertColumns() ([]externalsource.Column, []string, error) {
	if err := p.expect('('); err != nil {
		return nil, nil, err
	}
	var names []string
	for {
		name, err := p.identifier()
		if err != nil {
			return nil, nil, err
		}
		names = append(names, name)
		p.space()
		if p.peek() == ',' {
			p.pos++
			continue
		}
		if err := p.expect(')'); err != nil {
			return nil, nil, err
		}
		break
	}
	if !p.keywords("values") {
		return nil, nil, p.errorf("expected values")
	}
	if err := p.expect('('); err != nil {
		return nil, nil, err
	}
	cols := make([]externalsource.Column, 0, len(names))
	var lobs []string
	for i, name := range names {
		v, null, err := p.value()
		switch {
		case errors.Is(err, errLOBValue):
			lobs = append(lobs, name)
		case err != nil:
			return nil, nil, err
		default:
			cols = append(cols, externalsource.Column{Name: name, Value: v, Null: null})
		}
		sep := byte(',')
		if i == len(names)-1 {
			sep = ')'
		}
		if err := p.expect(sep); err != nil {
			return nil, nil, err
		}
	}
	return cols, lobs, nil
}

// assignments parses "C1" = v1, "C2" = v2; LOB columns are returned apart.
func (p *redoParser) assignments() ([]externalsource.Column, []string, error) {
	var cols []externalsource.Column
	var lobs []string
	for {
		name, err := p.columnIdentifier()
		if err != nil {
			return nil, nil, err
		}
		if err := p.expect('='); err != nil {
			return nil, nil, err
		}
		v, null, err := p.value()
		switch {
		case errors.Is(err, errLOBValue):
			lobs = append(lobs, name)
		case err != nil:
			return nil, nil, err
		default:
			cols = append(cols, externalsource.Column{Name: name, Value: v, Null: null})
		}
		p.space()
		if p.peek() != ',' {
			return cols, lobs, nil
		}
		p.pos++
	}
}

// conditions parses "C1" = v1 and "C2" IS NULL.
func (p *redoParser) conditions() ([]externalsource.Column, error) {
	var cols []externalsource.Column
	for {
		name, err := p.columnIdentifier()
		if err != nil {
			return nil, err
		}
		if p.keywords("IS", "NULL") {
			cols = append(cols, externalsource.Column{Name: name, Null: true})
		} else {
			if err := p.expect('='); err != nil {
				return nil, err
			}
			v, null, err := p.value()
			if errors.Is(err, errLOBValue) {
				return nil, p.wrap(errLOBCondition)
			}
			if err != nil {
				return nil, err
			}
			cols = append(cols, externalsource.Column{Name: name, Value: v, Null: null})
		}
		if !p.keywords("and") {
			return cols, nil
		}
	}
}

// value parses one value and returns its text, or null.
func (p *redoParser) value() (string, bool, error) {
	p.space()
	switch c := p.peek(); {
	case c == '\'':
		s, err := p.stringLiteral()
		return s, false, err
	case c == '-' || c == '+' || c == '.' || (c >= '0' && c <= '9'):
		if c == '0' && p.pos+1 < len(p.s) && (p.s[p.pos+1] == 'x' || p.s[p.pos+1] == 'X') {
			p.pos += 2
			start := p.pos
			for !p.eof() && strings.IndexByte("0123456789abcdefABCDEF", p.s[p.pos]) >= 0 {
				p.pos++
			}
			value := p.s[start:p.pos]
			if _, err := hex.DecodeString(value); err != nil {
				return "", false, p.errorf("invalid hexadecimal value")
			}
			return strings.ToUpper(value), false, nil
		}
		start := p.pos
		p.pos++
		for !p.eof() && strings.IndexByte("0123456789.eE+-", p.s[p.pos]) >= 0 {
			p.pos++
		}
		num := p.s[start:p.pos]
		if _, err := strconv.ParseFloat(num, 64); err != nil {
			return "", false, p.errorf("invalid number %q", num)
		}
		return num, false, nil
	case isWordByte(c):
		start := p.pos
		for !p.eof() && isWordByte(p.s[p.pos]) {
			p.pos++
		}
		word := strings.ToUpper(p.s[start:p.pos])
		if word == "SYS" && p.peek() == '.' {
			p.pos++
			if !p.keywords("XMLTYPE") {
				return "", false, p.errorf("unsupported qualified value function")
			}
			return p.xmlValue()
		}
		if word == "NULL" {
			return "", true, nil
		}
		if word == "OUT_CLOB" || word == "OUT_NCLOB" || word == "OUT_BLOB" {
			return "", false, errLOBValue
		}
		if word == "DATE" || word == "TIME" || word == "TIMESTAMP" {
			p.space()
			if p.peek() != '\'' {
				return "", false, p.errorf("%s: expected a string literal", word)
			}
			value, err := p.stringLiteral()
			return value, false, err
		}
		return p.function(word)
	default:
		return "", false, p.errorf("unexpected value")
	}
}

// function parses the value functions LogMiner emits. Their first argument
// is the value text in the session NLS format.
func (p *redoParser) function(name string) (string, bool, error) {
	if name == "XMLTYPE" {
		return p.xmlValue()
	}
	if err := p.expect('('); err != nil {
		return "", false, err
	}
	var args []string
	p.space()
	if p.peek() != ')' {
		for {
			p.space()
			if p.peek() != '\'' {
				return "", false, p.errorf("%s: expected a string argument", name)
			}
			s, err := p.stringLiteral()
			if err != nil {
				return "", false, err
			}
			args = append(args, s)
			p.space()
			if p.peek() != ',' {
				break
			}
			p.pos++
		}
	}
	if err := p.expect(')'); err != nil {
		return "", false, err
	}
	switch name {
	// Oracle 10g writes a TIMESTAMP WITH LOCAL TIME ZONE with TO_TIMESTAMP_ITZ,
	// later versions with TO_TIMESTAMP_TZ, in the session time zone.
	case "TO_DATE", "TO_TIMESTAMP", "TO_TIMESTAMP_TZ", "TO_TIMESTAMP_ITZ", "TO_DSINTERVAL", "TO_YMINTERVAL", "HEXTORAW":
		if len(args) == 0 || len(args) > 2 {
			return "", false, p.errorf("%s: unexpected arguments", name)
		}
		return args[0], false, nil
	case "EMPTY_CLOB", "EMPTY_BLOB":
		if len(args) != 0 {
			return "", false, p.errorf("%s: unexpected arguments", name)
		}
		return "", false, errLOBValue
	case "UNISTR":
		if len(args) != 1 {
			return "", false, p.errorf("UNISTR: unexpected arguments")
		}
		s, err := decodeUnistr(args[0])
		if err != nil {
			return "", false, p.errorf("%v", err)
		}
		return s, false, nil
	default:
		// Other functions mean an unsupported column type.
		return "", false, p.errorf("unsupported value function %s", name)
	}
}

func (p *redoParser) stringLiteral() (string, error) {
	var b strings.Builder
	p.pos++ // opening quote
	for {
		i := strings.IndexByte(p.s[p.pos:], '\'')
		if i < 0 {
			return "", p.errorf("unterminated string")
		}
		b.WriteString(p.s[p.pos : p.pos+i])
		p.pos += i + 1
		if p.peek() == '\'' { // doubled quote
			b.WriteByte('\'')
			p.pos++
			continue
		}
		return b.String(), nil
	}
}

// decodeUnistr decodes the \XXXX UTF-16 escapes of an UNISTR argument.
func decodeUnistr(s string) (string, error) {
	var units []uint16
	var b strings.Builder
	flush := func() {
		if len(units) > 0 {
			b.WriteString(string(utf16.Decode(units)))
			units = units[:0]
		}
	}
	for i := 0; i < len(s); {
		if s[i] != '\\' {
			flush()
			b.WriteByte(s[i])
			i++
			continue
		}
		if i+1 < len(s) && s[i+1] == '\\' {
			flush()
			b.WriteByte('\\')
			i += 2
			continue
		}
		if i+5 > len(s) {
			return "", fmt.Errorf("UNISTR: truncated escape in %q", s)
		}
		u, err := strconv.ParseUint(s[i+1:i+5], 16, 16)
		if err != nil {
			return "", fmt.Errorf("UNISTR: invalid escape in %q", s)
		}
		units = append(units, uint16(u))
		i += 5
	}
	flush()
	return b.String(), nil
}
