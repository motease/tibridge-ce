// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package watermark

import (
	"context"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Whole-read tables use the same indexed binding/fingerprint state. Keeping
// t.rows and t.keys as a second full map would undo the source-state budget.
func (r *runner) readDiskWhole(ctx context.Context, t *state) (int64, error) {
	cache := r.bindingDisk.tables[t.Table.Source]
	if cache == nil {
		return 0, nil
	}
	seen := r.bindingDisk.table("whole-seen", t.Table.Source)
	if err := seen.clear(); err != nil {
		return 0, err
	}
	defer seen.clear()
	var batch []externalsource.RowChange
	bytesUsed := 0
	var n int64
	valid := true
	flush := func() error { err := r.apply(ctx, batch, nil); batch = nil; bytesUsed = 0; return err }
	err := r.d.Read(ctx, t.Table, nil, nil, "", nil, func(cols []externalsource.Column, _ string) error {
		n++
		if rejected, err := r.rejectNullKey(ctx, t.Table, cols, nil); err != nil || rejected {
			valid = false
			return err
		}
		key, keyCols, err := keyOf(t.Table, cols)
		if err != nil {
			return err
		}
		if err := seen.set(key, keyCols); err != nil {
			return err
		}
		before, exists, err := cache.get(key)
		if err != nil {
			return err
		}
		now := withHash(pick(cols, r.bindingColumns(t.Table)), cols)
		if exists && hashed(before) && sameBindings(before, now) {
			return nil
		}
		batch = append(batch, externalsource.RowChange{SourceTable: t.Table.Source, Op: externalsource.OpInsert, After: cols})
		bytesUsed += bindingRowBytes(cols)
		if len(batch) >= r.cfg.BatchRows || bytesUsed >= bindingBatchBytes {
			return flush()
		}
		return nil
	})
	if err != nil {
		return n, err
	}
	if err := flush(); err != nil {
		return n, err
	}
	if !valid {
		return n, nil // old identities remain until a complete valid read
	}
	if err := seen.flush(); err != nil {
		return n, err
	}
	gone := map[string][]externalsource.Column{}
	flushGone := func() error {
		err := r.sendDeletes(ctx, t, gone)
		gone = map[string][]externalsource.Column{}
		bytesUsed = 0
		return err
	}
	err = cache.each(ctx, func(key string, cols []externalsource.Column) error {
		_, exists, err := seen.get(key)
		if err != nil || exists {
			return err
		}
		_, keyCols, err := keyOf(t.Table, cols)
		if err != nil {
			return err
		}
		gone[key] = keyCols
		bytesUsed += bindingRowBytes(keyCols) + len(key)
		if len(gone) >= min(r.cfg.BatchRows, 500) || bytesUsed >= bindingBatchBytes {
			return flushGone()
		}
		return nil
	})
	if err != nil {
		return n, err
	}
	return n, flushGone()
}
