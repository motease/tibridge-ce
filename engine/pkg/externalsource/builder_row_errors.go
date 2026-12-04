// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package externalsource

import (
	"context"

	"github.com/pingcap/tidb/pkg/parser/mysql"
)

// SetRowErrors opts into durable isolation of explicit NULL keys and journaling
// of duplicate insert overwrites. Nullable payloads remain valid; other
// conversion, schema and database errors still fail.
func (b *Builder) SetRowErrors(journal *RowErrors) { b.rowErrors = journal }

func (b *Builder) filterNullRows(ctx context.Context, txn *Txn) (*Txn, error) {
	if b.rowErrors == nil {
		return txn, nil
	}
	var accepted []RowChange
	for i := range txn.Rows {
		row := &txn.Rows[i]
		hasNull := false
		for _, image := range [][]Column{row.Before, row.After} {
			for _, col := range image {
				hasNull = hasNull || col.Null
			}
		}
		if !hasNull {
			if accepted != nil {
				accepted = append(accepted, *row)
			}
			continue
		}
		rule, ok, err := b.router.Resolve(row.SourceTable)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		target, err := b.tables.Get(ctx, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return nil, err
		}
		var invalid []string
		for _, image := range [][]Column{row.Before, row.After} {
			for _, col := range image {
				if !col.Null {
					continue
				}
				name, ignored := rule.TargetColumn(col.Name)
				if ignored || rule.TargetManaged(name) {
					continue
				}
				off, exists := target.ColumnOffset(name)
				if exists && (col.Key || mysql.HasPriKeyFlag(target.Info.GetColumns()[off].GetFlag())) {
					invalid = append(invalid, col.Name)
				}
			}
		}
		if len(invalid) != 0 {
			if err := b.rowErrors.Record(ctx, txn, *row, invalid, "null_view_key"); err != nil {
				return nil, err
			}
			if accepted == nil {
				accepted = append(make([]RowChange, 0, len(txn.Rows)), txn.Rows[:i]...)
			}
			row.Quarantined = true
			continue
		}
		if accepted != nil {
			accepted = append(accepted, *row)
		}
	}
	if accepted == nil {
		return txn, nil
	}
	filtered := *txn
	filtered.Rows = accepted
	return &filtered, nil
}
