// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package watermark

import (
	"context"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

func (r *runner) quarantinableNull(t *Table, cols []externalsource.Column) bool {
	return t.View && !t.RowKey && r.cfg.RowErrors != nil && len(externalsource.NullKeyColumns(cols, t.Key)) != 0
}

// A key-only delete probe cannot log the failing payload. Restrict the follow-up
// read to NULL keys and retain every matching row, without re-reading good rows.
func (r *runner) recordNullKeys(ctx context.Context, t *Table) error {
	terms := make([]string, len(t.Key))
	for i, key := range t.Key {
		terms[i] = r.d.Quote(key) + " IS NULL"
	}
	return r.d.Read(ctx, t, nil, nil, strings.Join(terms, " OR "), nil, func(cols []externalsource.Column, _ string) error {
		_, err := r.rejectNullKey(ctx, t, cols, nil)
		return err
	})
}

// rejectNullKey runs before identity/fingerprint state can consume the row.
// The source position is the last admitted boundary, not a fictitious commit
// for a query row. The journal must be durable before capture can pass it.
func (r *runner) rejectNullKey(ctx context.Context, t *Table, cols []externalsource.Column, progress *snapshotProgress) (bool, error) {
	if !t.View || t.RowKey || r.cfg.RowErrors == nil {
		return false, nil
	}
	nulls := externalsource.NullKeyColumns(cols, t.Key)
	if len(nulls) == 0 {
		return false, nil
	}
	position := r.position()
	if progress != nil {
		position = encodeSnapshotPosition(*progress, r.cfg.Tables)
	}
	txn := &externalsource.Txn{Position: position, CommitSeq: r.seq}
	row := externalsource.RowChange{SourceTable: t.Source, Op: externalsource.OpInsert, After: cols}
	return true, r.cfg.RowErrors.Record(ctx, txn, row, nulls, "null_view_key")
}
