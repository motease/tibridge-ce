// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclediff

import (
	"context"
	"slices"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
)

// Without exclusive ownership and a target free of write side effects, retain
// the complete target reread. A failed metadata query never grants admission.
func (r *runner) rowKeyCanVerifyWrites(ctx context.Context, t *table) bool {
	if !r.o.TargetWritersStopped || !r.o.Fix || r.o.SkipRepairVerification || t.exchange != nil || t.keyedWrites {
		return false
	}
	for _, q := range []string{
		"SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND NON_UNIQUE=0 AND INDEX_NAME<>'PRIMARY'",
		"SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?",
		"SELECT COUNT(*) FROM information_schema.KEY_COLUMN_USAGE WHERE REFERENCED_TABLE_SCHEMA=? AND REFERENCED_TABLE_NAME=?",
		"SELECT COUNT(*) FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND REFERENCED_TABLE_NAME IS NOT NULL",
	} {
		var n int
		if err := r.o.TiDB.QueryRowContext(ctx, q, t.schema, t.targetTable).Scan(&n); err != nil || n != 0 {
			return false
		}
	}
	return true
}

// The complete prewrite comparison proved every unchanged row. Verify all
// actual deletes and inserts by physical key, including a deleted key reused
// by an insertion. Read actual payloads, so a corrupt value under a correct
// content key or a successful write with no effect still fails verification.
func (r *runner) verifyRowKeyWrites(ctx context.Context, rk *rowKeyCompare, deleted []string) (int, error) {
	expected := make(map[string]string, len(rk.verify)+len(deleted))
	for _, key := range deleted {
		expected[key] = ""
	}
	for key, hash := range rk.verify {
		expected[key] = hash
	}
	keys := make([]string, 0, len(expected))
	for key := range expected {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	remaining := 0
	for start := 0; start < len(keys); start += rowKeyBatch {
		part := keys[start:min(start+rowKeyBatch, len(keys))]
		args := make([]any, len(part))
		for i, key := range part {
			args[i] = key
		}
		found := map[string]string{}
		where := " WHERE " + common.QuoteName(rk.t.targetCols[rk.t.rowKey].Name.O) + " IN (" + strings.TrimSuffix(strings.Repeat("?,", len(part)), ",") + ")"
		_, err := r.readRowKeyTarget(ctx, rk.t, nil, where, args, func(key, hash string, _ bool) { found[key] = hash })
		if err != nil {
			return remaining, err
		}
		for _, key := range part {
			if found[key] != expected[key] {
				remaining++
			}
		}
	}
	return remaining, ctx.Err()
}
