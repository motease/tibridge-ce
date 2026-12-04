// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package externalsource

import (
	"context"
	"unicode/utf8"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/types"
	"go.uber.org/zap"
)

func (b *Builder) recordInsertConflict(ctx context.Context, txn *Txn, row *RowChange, tc *tableChanges, previous, post *rowImage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	conflict := &InsertConflict{Action: "keep_last_insert", Phase: "materialized_upsert"}
	if txn.Snapshot {
		conflict.Phase = "snapshot"
	}
	var columns []string
	for _, id := range tc.target.Info.GetOrderedHandleKeyColumnIDs() {
		off := tc.target.idOffsets[id]
		col, err := conflictColumn(tc.target, post, off)
		if err != nil {
			return err
		}
		col.Key = true
		conflict.Key = append(conflict.Key, col)
		columns = append(columns, col.Name)
	}
	for off := range previous.datums {
		if !previous.present[off] {
			continue
		}
		col, err := conflictColumn(tc.target, previous, off)
		if err != nil {
			return err
		}
		conflict.PreviousTarget = append(conflict.PreviousTarget, col)
	}
	if b.rowErrors != nil {
		return b.rowErrors.record(ctx, txn, *row, columns, "duplicate_insert_overwrite", conflict, nil)
	}
	// CLI callers without a journal still get the conflicting values. Web tasks
	// use the durable journal, keeping payloads out of the normal application log.
	log.Warn("external source duplicate insert details without a row journal",
		zap.String("source", row.SourceTable), zap.String("target", targetName(tc.target)),
		zap.Any("position", txn.Position), zap.Uint64("commitSeq", txn.CommitSeq),
		zap.Any("conflict", conflict), zap.Any("incomingRow", row))
	return nil
}

func conflictColumn(target *TargetTable, image *rowImage, off int) (Column, error) {
	datum := image.datums[off]
	col := Column{Name: target.Info.GetColumns()[off].Name.O, Null: datum.IsNull()}
	if !col.Null {
		value, err := datum.ToString()
		if err != nil {
			return col, errors.WrapError(errors.ErrExternalSourceConvertValue, err, "record duplicate insert column "+col.Name)
		}
		col.Value = value
		col.Raw = datum.Kind() == types.KindBytes || datum.Kind() == types.KindBinaryLiteral || !utf8.ValidString(value)
	}
	return col, nil
}
