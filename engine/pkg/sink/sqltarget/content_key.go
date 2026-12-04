// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package sqltarget

import (
	"context"
	"database/sql"
	"strings"

	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
)

// A key-changing UPDATE preserves target-owned columns in place. Only a replay
// whose old key is already absent falls back to upserting the fixed new key.
func (w *Writer) contentKeyMove(plan *tablePlan, columns []int, before, after []any, opts *commonEvent.ExternalWriteOptions) statement {
	d := w.dialect
	name := d.QuoteIdent(plan.target.Schema) + "." + d.QuoteIdent(plan.target.Name)
	var assignments, where []string
	args := append([]any(nil), after...)
	for i, col := range columns {
		assignments = append(assignments, d.QuoteIdent(plan.target.Columns[col].Name)+" = "+d.Placeholder(i+1))
	}
	for i, col := range plan.dstKey {
		where = append(where, d.QuoteIdent(plan.target.Columns[col].Name)+" = "+d.Placeholder(len(args)+i+1))
	}
	args = append(args, before...)
	if opts.SoftDeleteColumn != "" {
		col := d.QuoteIdent(opts.SoftDeleteColumn)
		where = append(where, "("+col+" IS NULL OR "+col+" <> "+d.Placeholder(len(args)+1)+")")
		args = append(args, opts.SoftDeleteValue)
	}
	query := "UPDATE " + name + " SET " + strings.Join(assignments, ", ") + " WHERE " + strings.Join(where, " AND ")
	upsert := d.UpsertSQL(plan.target, columns, plan.dstKey, 1)
	return statement{apply: func(ctx context.Context, tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, query, args...)
		if err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "move content key")
		}
		n, err := result.RowsAffected()
		if err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "count content key move")
		}
		if n != 0 {
			return nil
		}
		if _, err := tx.ExecContext(ctx, upsert, after...); err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "replay content key move")
		}
		return nil
	}}
}
