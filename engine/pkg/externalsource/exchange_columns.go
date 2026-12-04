// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package externalsource

import (
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
)

// ExchangeColumnCast gives bound candidate values the target column's SQL type
// and collation before the database evaluates a generated unique key.
func ExchangeColumnCast(col *model.ColumnInfo, value string) (string, error) {
	var typ string
	switch col.GetType() {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
		typ = "SIGNED"
		if mysql.HasUnsignedFlag(col.GetFlag()) {
			typ = "UNSIGNED"
		}
	case mysql.TypeNewDecimal:
		typ = fmt.Sprintf("DECIMAL(%d,%d)", col.GetFlen(), col.GetDecimal())
	case mysql.TypeDouble, mysql.TypeFloat:
		typ = "DOUBLE"
	case mysql.TypeDate:
		typ = "DATE"
	case mysql.TypeDatetime, mysql.TypeTimestamp:
		typ = fmt.Sprintf("DATETIME(%d)", max(0, col.GetDecimal()))
	case mysql.TypeDuration:
		typ = fmt.Sprintf("TIME(%d)", max(0, col.GetDecimal()))
	case mysql.TypeString, mysql.TypeVarString, mysql.TypeVarchar, mysql.TypeTinyBlob, mysql.TypeBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
		if col.GetCharset() == "binary" {
			typ = "BINARY"
		} else {
			return "CONVERT(" + value + " USING " + common.QuoteName(col.GetCharset()) + ") COLLATE " + common.QuoteName(col.GetCollate()), nil
		}
	default:
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("cannot evaluate exchange_type unique candidate column " + col.Name.O + " of type " + col.FieldType.String())
	}
	return "CAST(" + value + " AS " + typ + ")", nil
}

// ExchangeGeneratedDependencies accepts a deliberately bounded set of pure
// expressions. Evaluation stays in the target database, never in Go.
func ExchangeGeneratedDependencies(col *model.ColumnInfo) ([]string, error) {
	stmt, err := parser.New().ParseOneStmt("SELECT "+col.GeneratedExprString, "", "")
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "generated unique column "+col.Name.O)
	}
	selectStmt, ok := stmt.(*ast.SelectStmt)
	if !ok || len(selectStmt.Fields.Fields) != 1 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unsupported generated unique column " + col.Name.O)
	}
	v := &exchangeExpressionVisitor{}
	selectStmt.Fields.Fields[0].Expr.Accept(v)
	if v.reason != "" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("generated unique column " + col.Name.O + ": " + v.reason)
	}
	return v.columns, nil
}

type exchangeExpressionVisitor struct {
	columns []string
	reason  string
}

func (v *exchangeExpressionVisitor) Enter(n ast.Node) (ast.Node, bool) {
	switch x := n.(type) {
	case *ast.ColumnNameExpr:
		if x.Name.Schema.O != "" || x.Name.Table.O != "" {
			v.reason = "qualified dependency is unsupported"
		}
		v.columns = append(v.columns, x.Name.Name.L)
	case *ast.FuncCallExpr:
		switch x.FnName.L {
		case "lower", "upper", "concat", "concat_ws", "coalesce", "ifnull", "nullif", "if", "abs", "length", "char_length", "character_length", "left", "right", "substring", "substr", "trim", "ltrim", "rtrim", "replace", "round", "floor", "ceil", "ceiling":
		default:
			v.reason = "unsupported function " + x.FnName.O
		}
	case *ast.SubqueryExpr, *ast.VariableExpr, *ast.AggregateFuncExpr, *ast.WindowFuncExpr:
		v.reason = "non-scalar or session-dependent expression is unsupported"
	}
	return n, v.reason != ""
}
func (v *exchangeExpressionVisitor) Leave(n ast.Node) (ast.Node, bool) { return n, v.reason == "" }

// ExchangeDefaultValue excludes defaults that could differ between the conflict
// probe and the actual INSERT. A NULL default is a known value, not a missing one.
func ExchangeDefaultValue(col *model.ColumnInfo) (any, error) {
	value := col.GetDefaultValue()
	if col.DefaultIsExpr || mysql.HasAutoIncrementFlag(col.GetFlag()) || mysql.HasOnUpdateNowFlag(col.GetFlag()) ||
		((col.GetType() == mysql.TypeTimestamp || col.GetType() == mysql.TypeDatetime) && strings.HasPrefix(strings.ToUpper(fmt.Sprint(value)), "CURRENT_TIMESTAMP")) ||
		(value == nil && mysql.HasNotNullFlag(col.GetFlag())) {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unique candidate column " + col.Name.O + " requires a deterministic explicit default or a carried target value")
	}
	return value, nil
}

// ValidateExchangeUniqueColumns rejects unsupported dependencies before writes.
func ValidateExchangeUniqueColumns(ti *common.TableInfo, ignored map[string]bool, marker string) error {
	columns := map[string]*model.ColumnInfo{}
	for _, col := range ti.GetColumns() {
		columns[col.Name.L] = col
	}
	checked, visiting := map[string]bool{}, map[string]bool{}
	var check func(string) error
	check = func(name string) error {
		if name == marker {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("a unique index cannot depend on the operation marker " + name)
		}
		if checked[name] {
			return nil
		}
		col := columns[name]
		if col == nil || visiting[name] {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid generated unique dependency " + name)
		}
		visiting[name] = true
		defer delete(visiting, name)
		if col.IsGenerated() {
			if _, err := ExchangeColumnCast(col, "?"); err != nil {
				return err
			}
			deps, err := ExchangeGeneratedDependencies(col)
			if err != nil {
				return err
			}
			for _, dep := range deps {
				if err := check(dep); err != nil {
					return err
				}
				if _, err := ExchangeColumnCast(columns[dep], "?"); err != nil {
					return err
				}
			}
		} else if ignored[name] {
			if _, err := ExchangeDefaultValue(col); err != nil {
				return err
			}
		}
		checked[name] = true
		return nil
	}
	for _, index := range ti.GetIndices() {
		if !index.Unique {
			continue
		}
		for _, col := range index.Columns {
			if err := check(col.Name.L); err != nil {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(ti.TableName.QuoteTargetString() + " index " + index.Name.O + ": " + err.Error())
			}
		}
	}
	return nil
}
