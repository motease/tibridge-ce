// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/opcode"
)

// Tokenize the PostgreSQL deparser's output before handing the boolean
// expression to the existing parser. Never interpolate a source SQL fragment.
var pgPredicateToken = regexp.MustCompile(`^(?:[[:space:]]+|'(?:[^']|'')*'|"(?:[^"]|"")*"|::|<>|!=|<=|>=|[()=<>]|[0-9]+|[[:alpha:]_][[:alnum:]_$]*)`)

type pgPredicateColumn struct {
	name   string // quoted physical target name
	source postgreslogical.Column
}

func pgIndexPredicate(expr, target string, columns map[string]pgPredicateColumn) (string, error) {
	var tokens []string
	for len(expr) > 0 {
		t := pgPredicateToken.FindString(expr)
		if t == "" {
			return "", fmt.Errorf("unsupported predicate token near %.24q", expr)
		}
		expr = expr[len(t):]
		if strings.TrimSpace(t) != "" {
			tokens = append(tokens, t)
		}
	}
	var sql []string
	for i := 0; i < len(tokens); i++ {
		t := tokens[i]
		if t == "::" {
			if i+1 >= len(tokens) || !strings.EqualFold(tokens[i+1], "text") {
				return "", fmt.Errorf("unsupported predicate cast")
			}
			// Keep the cast as a node so only a text column or text literal may lose it.
			if len(sql) == 0 {
				return "", fmt.Errorf("missing cast operand")
			}
			start := len(sql) - 1
			if sql[start] == ")" {
				depth := 1
				for start--; start >= 0; start-- {
					if sql[start] == ")" {
						depth++
					}
					if sql[start] == "(" {
						depth--
					}
					if depth == 0 {
						break
					}
				}
				if start < 0 {
					return "", fmt.Errorf("unbalanced cast operand")
				}
			}
			sql = append(sql[:start], "pg_text("+strings.Join(sql[start:], " ")+")")
			i++
			continue
		}
		switch strings.ToUpper(t) {
		case "AND", "OR", "NOT", "IS", "NULL", "TRUE", "FALSE":
			sql = append(sql, t)
		default:
			ident := t[0] == '_' || t[0] >= 'a' && t[0] <= 'z' || t[0] >= 'A' && t[0] <= 'Z'
			if (ident || t[0] == '"') && i+1 < len(tokens) && tokens[i+1] == "(" {
				return "", fmt.Errorf("predicate function %s is not portable", t)
			}
			switch {
			case t[0] == '"':
				sql = append(sql, quotePartialIdent(strings.ReplaceAll(t[1:len(t)-1], `""`, `"`)))
			case ident:
				sql = append(sql, quotePartialIdent(strings.ToLower(t)))
			default:
				sql = append(sql, t)
			}
		}
	}
	p := parser.New()
	p.SetSQLMode(mysql.ModeNoBackslashEscapes)
	stmt, err := p.ParseOneStmt("SELECT "+strings.Join(sql, " "), "", "")
	if err != nil {
		return "", err
	}
	sel := stmt.(*ast.SelectStmt)
	if len(sel.Fields.Fields) != 1 || sel.Fields.Fields[0].AsName.O != "" {
		return "", fmt.Errorf("unsupported predicate")
	}
	return renderPGPredicate(sel.Fields.Fields[0].Expr, target, columns)
}

func quotePartialIdent(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }

func pgPredicateOperand(e ast.ExprNode, columns map[string]pgPredicateColumn) (pgPredicateColumn, any, error) {
	switch v := e.(type) {
	case *ast.ParenthesesExpr:
		return pgPredicateOperand(v.Expr, columns)
	case *ast.FuncCallExpr:
		if v.FnName.L == "pg_text" && len(v.Args) == 1 {
			c, l, err := pgPredicateOperand(v.Args[0], columns)
			_, isText := l.(string)
			if err == nil && (c.source.Category == 'S' || c.name == "" && isText) {
				return c, l, nil
			}
		}
	case *ast.ColumnNameExpr:
		c, ok := columns[v.Name.Name.O]
		if !ok {
			return c, nil, fmt.Errorf("unmapped predicate column %s", v.Name.Name.O)
		}
		return c, nil, nil
	case ast.ValueExpr:
		return pgPredicateColumn{}, v.GetValue(), nil
	}
	return pgPredicateColumn{}, nil, fmt.Errorf("unsupported predicate operand")
}

func renderPGPredicate(e ast.ExprNode, target string, columns map[string]pgPredicateColumn) (string, error) {
	switch v := e.(type) {
	case *ast.ParenthesesExpr:
		return renderPGPredicate(v.Expr, target, columns)
	case *ast.ColumnNameExpr:
		c, _, err := pgPredicateOperand(v, columns)
		if err != nil {
			return "", err
		}
		if c.source.Category == 'B' {
			return "(" + c.name + " = 1)", nil
		}
	case *ast.IsTruthExpr:
		c, _, err := pgPredicateOperand(v.Expr, columns)
		if err != nil {
			return "", err
		}
		if c.source.Category == 'B' {
			s := fmt.Sprintf("(%s IS NOT NULL AND %s = %d)", c.name, c.name, v.True)
			if v.Not {
				s = "(NOT " + s + ")"
			}
			return s, nil
		}
	case *ast.UnaryOperationExpr:
		if v.Op == opcode.Not {
			s, err := renderPGPredicate(v.V, target, columns)
			return "(NOT " + s + ")", err
		}
	case *ast.IsNullExpr:
		c, _, err := pgPredicateOperand(v.Expr, columns)
		if err != nil {
			return "", err
		}
		if c.name == "" {
			break
		}
		if target == "Oracle" && c.source.Category == 'S' {
			if c.source.Nullable {
				return "", fmt.Errorf("Oracle stores both empty text and NULL in %s as NULL", c.name)
			}
			if v.Not {
				return "(1 = 1)", nil
			}
			return "(1 = 0)", nil
		}
		if v.Not {
			return "(" + c.name + " IS NOT NULL)", nil
		}
		return "(" + c.name + " IS NULL)", nil
	case *ast.BinaryOperationExpr:
		if v.Op == opcode.LogicAnd || v.Op == opcode.LogicOr {
			a, err := renderPGPredicate(v.L, target, columns)
			if err != nil {
				return "", err
			}
			b, err := renderPGPredicate(v.R, target, columns)
			if err != nil {
				return "", err
			}
			op := " AND "
			if v.Op == opcode.LogicOr {
				op = " OR "
			}
			return "(" + a + op + b + ")", nil
		}
		op := map[opcode.Op]string{opcode.EQ: "=", opcode.NE: "<>", opcode.LT: "<", opcode.LE: "<=", opcode.GT: ">", opcode.GE: ">="}[v.Op]
		if op == "" {
			break
		}
		c, _, err := pgPredicateOperand(v.L, columns)
		if err != nil {
			return "", err
		}
		rc, val, err := pgPredicateOperand(v.R, columns)
		if err != nil {
			return "", err
		}
		if c.name == "" || rc.name != "" {
			break
		}
		switch value := val.(type) {
		case int64, uint64:
			if c.source.Category == 'N' || c.source.Category == 'B' {
				return fmt.Sprintf("(%s %s %v)", c.name, op, value), nil
			}
		case string:
			if !c.source.BytewiseTextEquality() || (op != "=" && op != "<>") {
				break
			}
			lit := "'" + strings.ReplaceAll(value, "'", "''") + "'"
			switch target {
			case "MySQL":
				return fmt.Sprintf("(HEX(%s) %s '%s')", c.name, op, strings.ToUpper(hex.EncodeToString([]byte(value)))), nil
			case "SQL Server":
				// Appending a non-space also makes trailing spaces significant.
				lit = "N'" + strings.ReplaceAll(value, "'", "''") + "#'"
				return fmt.Sprintf("((%s + N'#') COLLATE Latin1_General_100_BIN2 %s %s)", c.name, op, lit), nil
			case "Oracle":
				if c.source.Nullable {
					return "", fmt.Errorf("Oracle cannot distinguish empty text and NULL in %s", c.name)
				}
				if value == "" {
					if op == "=" {
						return "(" + c.name + " IS NULL)", nil
					}
					return "(" + c.name + " IS NOT NULL)", nil
				}
				if op == "<>" {
					return "(" + c.name + " IS NULL OR " + c.name + " <> " + lit + ")", nil
				}
				return "(" + c.name + " IS NOT NULL AND " + c.name + " = " + lit + ")", nil
			}
		}
	}
	return "", fmt.Errorf("unsupported PostgreSQL partial unique index predicate")
}

// Compare parsed expressions, retaining boolean grouping and literal values.
// The three catalogs use different quoting and add parentheses around terms.
var partialSQLToken = regexp.MustCompile("'(?:[^']|'')*'|\\[(?:[^\\]]|\\]\\])*\\]|\"(?:[^\"]|\"\")*\"|`(?:[^`]|``)*`|<>|<=|>=|!=|[[:alnum:]_$]+|[^[:space:]]")

type stripPartialParens struct{}

func (stripPartialParens) Enter(n ast.Node) (ast.Node, bool) { return n, false }
func (stripPartialParens) Leave(n ast.Node) (ast.Node, bool) {
	if x, ok := n.(*ast.ParenthesesExpr); ok {
		return x.Expr, true
	}
	// Oracle flattens consecutive ANDs or ORs when storing a virtual
	// column. Normalize association only within the same boolean operator.
	if x, ok := n.(*ast.BinaryOperationExpr); ok && (x.Op == opcode.LogicAnd || x.Op == opcode.LogicOr) {
		for {
			right, ok := x.R.(*ast.BinaryOperationExpr)
			if !ok || right.Op != x.Op {
				break
			}
			x.L = &ast.BinaryOperationExpr{Op: x.Op, L: x.L, R: right.L}
			x.R = right.R
		}
	}
	return n, true
}
func canonicalPartialExpression(s string) (string, error) {
	var tokens []string
	parts := partialSQLToken.FindAllString(s, -1)
	for i, t := range parts {
		if (strings.EqualFold(t, "N") || strings.EqualFold(t, "_utf8mb4") || strings.EqualFold(t, "_utf8")) && i+1 < len(parts) && strings.HasPrefix(parts[i+1], "'") {
			continue
		}
		if t[0] == '[' {
			t = quotePartialIdent(strings.ReplaceAll(t[1:len(t)-1], "]]", "]"))
		}
		if t[0] == '"' {
			t = quotePartialIdent(strings.ReplaceAll(t[1:len(t)-1], `""`, `"`))
		}
		// The comparison parser only recognizes MySQL collation names.
		if i > 0 && strings.EqualFold(parts[i-1], "COLLATE") {
			if !strings.EqualFold(t, "Latin1_General_100_BIN2") {
				return "", fmt.Errorf("unexpected generated-column collation %s", t)
			}
			t = "utf8mb4_bin"
		}
		tokens = append(tokens, t)
	}
	p := parser.New()
	p.SetSQLMode(mysql.ModeNoBackslashEscapes)
	stmt, err := p.ParseOneStmt("SELECT "+strings.Join(tokens, " "), "", "")
	if err != nil {
		return "", err
	}
	sel := stmt.(*ast.SelectStmt)
	if len(sel.Fields.Fields) != 1 || sel.Fields.Fields[0].Expr == nil {
		return "", fmt.Errorf("invalid generated expression")
	}
	node, _ := sel.Fields.Fields[0].Expr.Accept(stripPartialParens{})
	var b strings.Builder
	err = node.Restore(format.NewRestoreCtx(format.DefaultRestoreFlags|format.RestoreBracketAroundBinaryOperation, &b))
	return b.String(), err
}
func samePartialExpression(want, got string) bool {
	if want == got {
		return true
	}
	a, err := canonicalPartialExpression(want)
	if err != nil {
		return false
	}
	b, err := canonicalPartialExpression(got)
	return err == nil && a == b
}
