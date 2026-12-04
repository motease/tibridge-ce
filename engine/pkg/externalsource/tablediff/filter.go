// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package tablediff

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/tidb/pkg/types"
)

// Filter is one AND-connected predicate on a source column. Values are
// converted through the column mapping and bound as parameters on both sides.
type Filter struct {
	Column string   `json:"column"`
	Op     string   `json:"op"`
	Values []string `json:"values,omitempty"`
}

// Validate checks the operator and its arity, never accepting SQL fragments.
func (f Filter) Validate() error {
	n := len(f.Values)
	valid := false
	switch f.Op {
	case "eq", "ne", "gt", "ge", "lt", "le":
		valid = n == 1
	case "between":
		valid = n == 2
	case "in", "not_in":
		valid = n > 0
	case "is_null", "is_not_null":
		valid = n == 0
	}
	if strings.TrimSpace(f.Column) == "" || !valid {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("invalid comparison filter on %q: operator %q with %d values", f.Column, f.Op, n))
	}
	return nil
}

// LoadFilters reads per-mapping-source predicates. An absent file means none.
func LoadFilters(path string) (map[string][]Filter, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read --compare-filters")
	}
	var out map[string][]Filter
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "decode --compare-filters")
	}
	for source, filters := range out {
		if strings.TrimSpace(source) == "" {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("comparison filter needs a mapping source")
		}
		for _, f := range filters {
			if err := f.Validate(); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// Predicate holds typed values of a filter. SQL only uses fixed operators;
// expr is a catalog column quoted by the dialect and bind supplies operands.
type Predicate struct {
	Op     string
	Values []types.Datum
}

func (p Predicate) SQL(expr string, bind func(types.Datum) (string, error)) (string, error) {
	if err := (Filter{Column: expr, Op: p.Op, Values: make([]string, len(p.Values))}).Validate(); err != nil {
		return "", err
	}
	values := make([]string, len(p.Values))
	for i, d := range p.Values {
		var err error
		if values[i], err = bind(d); err != nil {
			return "", err
		}
	}
	switch p.Op {
	case "is_null":
		return expr + " IS NULL", nil
	case "is_not_null":
		return expr + " IS NOT NULL", nil
	case "between":
		return "(" + expr + " >= " + values[0] + " AND " + expr + " <= " + values[1] + ")", nil
	case "in", "not_in":
		op := " IN ("
		if p.Op == "not_in" {
			op = " NOT IN ("
		}
		return expr + op + strings.Join(values, ", ") + ")", nil
	}
	op := map[string]string{"eq": " = ", "ne": " <> ", "gt": " > ", "ge": " >= ", "lt": " < ", "le": " <= "}[p.Op]
	return expr + op + values[0], nil
}

// ColumnFilter lets a source render predicates even when it only reads keys.
type ColumnFilter struct {
	Col Column
	Predicate
}

type columnFilter struct {
	col *column
	Predicate
}

func (t *table) bindFilters(filters []Filter) error {
	for _, f := range filters {
		if err := f.Validate(); err != nil {
			return err
		}
		var col *column
		for _, c := range t.cols {
			if strings.EqualFold(c.source.Name, f.Column) {
				col = c
				break
			}
		}
		if col == nil {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("%s has no compared column %s for its filter", t.source, f.Column))
		}
		p := Predicate{Op: f.Op}
		for _, value := range f.Values {
			d, err := col.datum(t.sourceConv, sql.NullString{String: value, Valid: true}, true)
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "comparison filter on "+f.Column)
			}
			p.Values = append(p.Values, d)
		}
		t.filters = append(t.filters, columnFilter{col: col, Predicate: p})
	}
	return nil
}

func (t *table) sourceFilters() []ColumnFilter {
	var out []ColumnFilter
	for _, f := range t.filters {
		out = append(out, ColumnFilter{Col: f.col.source, Predicate: f.Predicate})
	}
	return out
}

func (t *table) targetFilters(args *[]any) ([]string, error) {
	var out []string
	for _, f := range t.filters {
		cond, err := f.SQL(t.quote(f.col.target.Name.O), func(d types.Datum) (string, error) {
			v, err := t.arg(f.col, d)
			if err != nil {
				return "", err
			}
			*args = append(*args, v)
			return t.operand(f.col), nil
		})
		if err != nil {
			return nil, err
		}
		out = append(out, cond)
	}
	return out, nil
}

// ValidateFilterSources prevents a misspelled source from silently selecting all rows.
func ValidateFilterSources(filters map[string][]Filter, mapping *externalsource.MappingConfig) error {
	for source := range filters {
		found := false
		for _, rule := range mapping.Tables {
			found = found || rule.Source == source
		}
		if !found {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("comparison filter source is absent from mapping: " + source)
		}
	}
	return nil
}
