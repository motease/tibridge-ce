// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package mysql

import (
	"context"
	"database/sql"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/tidb/pkg/meta/model"
)

// externalCandidateValues determines the unique values the write will actually
// produce. Existing target-owned columns take precedence over their defaults;
// first migrations supply the old live row's values instead. Generated values
// are evaluated by the target using typed and collated inputs.
func externalCandidateValues(ctx context.Context, tx *sql.Tx, ev *commonEvent.DMLEvent, row commonEvent.RowChange, preserved map[string]any) (map[string]any, map[string]any, error) {
	opts, ti := ev.ExternalWrite, ev.TableInfo
	values, columns := map[string]any{}, map[string]*model.ColumnInfo{}
	offsets := map[string]int{}
	for i, col := range ti.GetColumns() {
		columns[col.Name.L], offsets[col.Name.L] = col, i
	}
	needed := map[string]bool{}
	var collect func(string) error
	collect = func(name string) error {
		if needed[name] {
			return nil
		}
		needed[name] = true
		if col := columns[name]; col.IsGenerated() {
			deps, err := externalsource.ExchangeGeneratedDependencies(col)
			if err != nil {
				return err
			}
			for _, dep := range deps {
				if err := collect(dep); err != nil {
					return err
				}
			}
		}
		return nil
	}
	for _, idx := range ti.GetIndices() {
		if idx.Unique {
			for _, col := range idx.Columns {
				if err := collect(col.Name.L); err != nil {
					return nil, nil, err
				}
			}
		}
	}
	var owned []string
	for _, col := range ti.GetColumns() {
		if needed[col.Name.L] && opts.IgnoreColumns[col.Name.L] && !col.IsGenerated() {
			owned = append(owned, col.Name.O)
		}
	}
	if len(owned) != 0 && preserved == nil {
		quoted := make([]string, len(owned))
		for i, name := range owned {
			quoted[i] = common.QuoteName(name)
		}
		keys, args := whereSlice(&row.Row, ti)
		records, err := externalRecords(ctx, tx, "SELECT "+strings.Join(quoted, ",")+" FROM "+ti.TableName.QuoteTargetString()+" WHERE "+externalWhere(keys)+" FOR UPDATE", args)
		if err != nil {
			return nil, nil, err
		}
		if len(records) > 0 {
			preserved = records[0]
		}
	}
	if len(owned) != 0 && preserved == nil {
		preserved = map[string]any{}
	}
	for _, name := range owned {
		name = strings.ToLower(name)
		if _, ok := preserved[name]; !ok {
			value, err := externalsource.ExchangeDefaultValue(columns[name])
			if err != nil {
				return nil, nil, err
			}
			preserved[name] = value
		}
	}
	var resolve func(string) error
	resolve = func(name string) error {
		if _, ok := values[name]; ok {
			return nil
		}
		col := columns[name]
		if !col.IsGenerated() {
			if opts.IgnoreColumns[name] {
				values[name] = preserved[name]
			} else {
				values[name] = common.ExtractColVal(&row.Row, col, offsets[name])
			}
			return nil
		}
		deps, err := externalsource.ExchangeGeneratedDependencies(col)
		if err != nil {
			return err
		}
		var fields []string
		var args []any
		seen := map[string]bool{}
		for _, dep := range deps {
			if seen[dep] {
				continue
			}
			seen[dep] = true
			if err := resolve(dep); err != nil {
				return err
			}
			expr, err := externalsource.ExchangeColumnCast(columns[dep], "?")
			if err != nil {
				return err
			}
			fields, args = append(fields, expr+" AS "+common.QuoteName(columns[dep].Name.O)), append(args, values[dep])
		}
		expr, err := externalsource.ExchangeColumnCast(col, "("+col.GeneratedExprString+")")
		if err != nil {
			return err
		}
		query := "SELECT " + expr
		if len(fields) > 0 {
			query += " FROM (SELECT " + strings.Join(fields, ",") + ") AS candidate"
		}
		var value any
		if err := tx.QueryRowContext(ctx, query, args...).Scan(&value); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		values[name] = value
		return nil
	}
	// Metadata order makes evaluation and lock/query order deterministic.
	for _, col := range ti.GetColumns() {
		if needed[col.Name.L] {
			if err := resolve(col.Name.L); err != nil {
				return nil, nil, err
			}
		}
	}
	return values, preserved, nil
}
