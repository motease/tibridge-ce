// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclediff

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/types"
)

type columnFilter struct {
	col *column
	tablediff.Predicate
}

func (t *table) bindFilters(filters []tablediff.Filter) error {
	for _, f := range filters {
		if err := f.Validate(); err != nil {
			return err
		}
		var col *column
		for _, c := range t.cols {
			if strings.EqualFold(c.source, f.Column) {
				col = c
				break
			}
		}
		if col == nil {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("%s has no compared column %s for its filter", t.source, f.Column))
		}
		p := tablediff.Predicate{Op: f.Op}
		for _, value := range f.Values {
			d, lossy, err := col.oracleDatum(t.oracleConv, externalsource.Column{Name: col.source, Value: value})
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "comparison filter on "+f.Column)
			}
			if lossy {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("comparison filter value loses precision on " + f.Column)
			}
			p.Values = append(p.Values, d)
		}
		t.filters = append(t.filters, columnFilter{col: col, Predicate: p})
	}
	return nil
}

func (t *table) filterSQL(args *[]any, source bool) ([]string, error) {
	var out []string
	for _, f := range t.filters {
		expr := common.QuoteName(f.col.target.Name.O)
		if source {
			expr = t.orderExpr(f.col)
		}
		cond, err := f.SQL(expr, func(d types.Datum) (string, error) {
			if source {
				v, err := oracleBind(f.col.oracleType, d)
				if err != nil {
					return "", err
				}
				*args = append(*args, v)
				op, _ := oracleOperand(f.col.oracleType, len(*args))
				if t.convertsText(f.col) {
					op = "CONVERT(:" + strconv.Itoa(len(*args)) + ", 'AL32UTF8')"
				}
				return op, nil
			}
			v, err := tidbValue(f.col.target, d)
			if err != nil {
				return "", err
			}
			*args = append(*args, v)
			return tidbOperand(f.col.target), nil
		})
		if err != nil {
			return nil, err
		}
		out = append(out, cond)
	}
	return out, nil
}
