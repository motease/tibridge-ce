// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
)

type oracleDDLToken struct {
	text            string
	literal, quoted bool
}
type oracleDDLIntent struct {
	operation    txnfile.SchemaOperation
	indexOwner   string
	unique       bool
	indexColumns []string
}

func oracleDDLTokens(sql string) ([]oracleDDLToken, error) {
	var out []oracleDDLToken
	for i := 0; i < len(sql); {
		switch ch := sql[i]; {
		case ch == ' ' || ch == '\n' || ch == '\r' || ch == '\t':
			i++
		case ch == '\'' || ch == '"':
			quote := ch
			i++
			var value strings.Builder
			closed := false
			for i < len(sql) {
				if sql[i] == quote {
					if i+1 < len(sql) && sql[i+1] == quote {
						value.WriteByte(quote)
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				value.WriteByte(sql[i])
				i++
			}
			if !closed {
				return nil, errSchema("unterminated Oracle DDL literal or identifier")
			}
			out = append(out, oracleDDLToken{text: value.String(), literal: quote == '\'', quoted: quote == '"'})
		case ch == '(' || ch == ')' || ch == ',' || ch == '.' || ch == ';' || ch == '+' || ch == '-':
			out = append(out, oracleDDLToken{text: string(ch)})
			i++
		case isWordByte(ch):
			start := i
			for i < len(sql) && isWordByte(sql[i]) {
				i++
			}
			out = append(out, oracleDDLToken{text: strings.ToUpper(sql[start:i])})
		default:
			return nil, errSchema("unsupported token in Oracle ordered DDL")
		}
		if len(out) > 8192 {
			return nil, errSchema("Oracle DDL intent exceeds token budget")
		}
	}
	if len(out) > 0 && out[len(out)-1].text == ";" && !out[len(out)-1].literal && !out[len(out)-1].quoted {
		out = out[:len(out)-1]
	}
	return out, nil
}

func parseOracleDDLIntent(sql, owner string) (out oracleDDLIntent, err error) {
	tokens, err := oracleDDLTokens(sql)
	if err != nil {
		return out, err
	}
	pos := 0
	take := func(word string) bool {
		if pos < len(tokens) && !tokens[pos].literal && !tokens[pos].quoted && tokens[pos].text == word {
			pos++
			return true
		}
		return false
	}
	id := func() (string, error) {
		if pos >= len(tokens) || tokens[pos].literal || !oraclebidir.CommonIdentifier(tokens[pos].text) {
			return "", errSchema("Oracle DDL requires a common identifier")
		}
		value := tokens[pos].text
		pos++
		return value, nil
	}
	name := func() (string, error) {
		first, e := id()
		if e != nil {
			return "", e
		}
		if take(".") {
			second, e := id()
			if e != nil {
				return "", e
			}
			return first + "." + second, nil
		}
		return owner + "." + first, nil
	}
	// A definition may contain type/primary-key parentheses and quoted literals,
	// but multiple statements, CTAS, storage clauses and multi-action ALTER are
	// outside this public planner's supported intent grammar.
	definition := func(parenthesized, allowColumns bool) error {
		depth := 0
		if parenthesized {
			if !take("(") {
				return errSchema("Oracle CREATE requires an explicit parenthesized definition")
			}
			depth = 1
		}
		start := pos
		for pos < len(tokens) {
			token := tokens[pos]
			if !token.literal && !token.quoted {
				switch token.text {
				case "(":
					depth++
				case ")":
					depth--
					if depth < 0 {
						return errSchema("unbalanced Oracle DDL definition")
					}
				case ";":
					return errSchema("multiple Oracle DDL statements are unsupported")
				case ",":
					if !allowColumns && ((!parenthesized && depth == 0) || (parenthesized && depth == 1)) {
						return errSchema("multi-column Oracle ALTER requires explicit intermediate plans")
					}
				}
			}
			pos++
			if parenthesized && depth == 0 {
				if pos != len(tokens) || pos == start+1 {
					return errSchema("Oracle DDL has unsupported trailing clauses or empty definition")
				}
				return nil
			}
		}
		if depth != 0 || pos == start {
			return errSchema("incomplete Oracle DDL definition")
		}
		return nil
	}
	op := &out.operation
	switch {
	case take("CREATE"):
		out.unique = take("UNIQUE")
		switch {
		case take("TABLE"):
			if out.unique {
				return out, errSchema("invalid Oracle CREATE TABLE prefix")
			}
			op.Kind = "create-table"
			op.Table, err = name()
			if err != nil {
				return out, err
			}
			err = definition(true, true)
		case take("INDEX"):
			qualified, e := name()
			if e != nil {
				return out, e
			}
			parts := strings.Split(qualified, ".")
			out.indexOwner, op.Index = parts[0], parts[1]
			if !take("ON") {
				return out, errSchema("Oracle CREATE INDEX requires ON")
			}
			op.Kind = "add-index"
			op.Table, err = name()
			if err != nil {
				return out, err
			}
			if !take("(") {
				return out, errSchema("Oracle CREATE INDEX requires column names")
			}
			for {
				column, e := id()
				if e != nil {
					return out, e
				}
				out.indexColumns = append(out.indexColumns, column)
				if take(")") {
					break
				}
				if !take(",") {
					return out, errSchema("Oracle CREATE INDEX supports only ordinary ascending columns")
				}
			}
		default:
			return out, errSchema("unsupported Oracle CREATE intent")
		}
	case take("DROP"):
		switch {
		case take("TABLE"):
			op.Kind = "drop-table"
			op.Table, err = name()
			take("PURGE")
		case take("INDEX"):
			op.Kind = "drop-index"
			var qualified string
			qualified, err = name()
			if err == nil {
				parts := strings.Split(qualified, ".")
				out.indexOwner, op.Index = parts[0], parts[1]
			}
		default:
			return out, errSchema("unsupported Oracle DROP intent")
		}
	case take("ALTER"):
		switch {
		case take("TABLE"):
			op.Table, err = name()
			if err != nil {
				return out, err
			}
			switch {
			case take("RENAME"):
				if take("COLUMN") {
					op.Kind = "rename-column"
					op.Column, err = id()
					if err != nil {
						return out, err
					}
					if !take("TO") {
						return out, errSchema("Oracle column rename requires TO")
					}
					op.NewColumn, err = id()
				} else {
					op.Kind = "rename-table"
					if !take("TO") {
						return out, errSchema("Oracle table rename requires TO")
					}
					var target string
					target, err = id()
					op.NewTable = strings.Split(op.Table, ".")[0] + "." + target
				}
			case take("DROP"):
				if !take("COLUMN") {
					return out, errSchema("Oracle column drop requires COLUMN")
				}
				op.Kind = "drop-column"
				op.Column, err = id()
			case take("ADD"), take("MODIFY"):
				action := tokens[pos-1].text
				take("COLUMN")
				definitionStart := pos
				wrapped := take("(")
				op.Kind = "add-column"
				if action == "MODIFY" {
					op.Kind = "alter-column"
				}
				op.Column, err = id()
				if err != nil {
					return out, err
				}
				if wrapped {
					// Preserve the consumed outer delimiter for definition's balance check.
					pos = definitionStart
					// Restart at the saved opening parenthesis.
					err = definition(true, false)
				} else {
					err = definition(false, false)
				}
			default:
				return out, errSchema("unsupported Oracle ALTER TABLE action")
			}
		case take("INDEX"):
			op.Kind = "rename-index"
			qualified, e := name()
			if e != nil {
				return out, e
			}
			parts := strings.Split(qualified, ".")
			out.indexOwner, op.Index = parts[0], parts[1]
			if !take("RENAME") || !take("TO") {
				return out, errSchema("Oracle ALTER INDEX supports only RENAME TO")
			}
			op.NewIndex, err = id()
		default:
			return out, errSchema("unsupported Oracle ALTER intent")
		}
	default:
		return out, errSchema("unsupported Oracle ordered DDL intent")
	}
	if err != nil {
		return out, err
	}
	if pos != len(tokens) {
		return out, errSchema("Oracle DDL contains unsupported trailing clauses")
	}
	return out, nil
}
