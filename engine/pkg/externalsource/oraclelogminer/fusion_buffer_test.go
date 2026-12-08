// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"bytes"
	"context"
	"encoding/gob"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func TestFusionDefersOrdinaryTableEmptyCommits(t *testing.T) {
	initial := externalsource.Checkpoint{CommitSeq: 10, Position: restartPosition(1)}
	empty := &externalsource.Txn{CommitSeq: 11, Position: restartPosition(2), SourceCommitID: "11"}
	for _, tc := range []struct {
		name       string
		cfg        Config
		deferEmpty bool
	}{
		{"direct tables", Config{BaseTablesOnly: true}, true},
		{"origin filtered", Config{OriginTable: "APP.LEDGER"}, true},
		{"other consumers", Config{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			q, err := tc.cfg.openFusionBuffer(dir, "task", initial, true)
			require.NoError(t, err)
			ok, err := q.Apply(t.Context(), empty)
			require.NoError(t, err)
			require.Equal(t, !tc.deferEmpty, ok)
			require.NoError(t, q.db.Close())
			q, err = tc.cfg.openFusionBuffer(dir, "task", initial, false)
			require.NoError(t, err)
			defer q.db.Close()
			next, err := q.next(initial.CommitSeq)
			require.NoError(t, err)
			if tc.deferEmpty {
				require.Nil(t, next)
				require.Equal(t, initial, q.Persisted())
			} else {
				require.Equal(t, empty, next)
			}
			// A business commit, undecoded work, an explicit checkpoint and the
			// end-of-window heartbeat must all survive in sequence.
			for _, txn := range []*externalsource.Txn{
				{CommitSeq: 12, SourceCommitID: "12", Rows: []externalsource.RowChange{{SourceTable: "ORDERS"}}},
				{CommitSeq: 13, SourceCommitID: "13", Undecoded: []string{"ORDERS"}},
				{CommitSeq: 14, SourceCommitID: "14", Checkpoint: &initial},
				{CommitSeq: 15, Position: restartPosition(3)},
			} {
				ok, err = q.Apply(t.Context(), txn)
				require.NoError(t, err)
				require.True(t, ok)
				got, err := q.next(txn.CommitSeq - 1)
				require.NoError(t, err)
				require.Equal(t, txn, got)
			}
			require.Equal(t, restartPosition(3), q.Persisted().Position)
		})
	}
}

func TestFusionOversizedCommit(t *testing.T) {
	testFusionOversizedCommit(t, 6, 8<<10)
}

func TestFusionOversizedCommitProductionLimit(t *testing.T) {
	if os.Getenv("TIBRIDGE_TEST_LARGE_TXN") == "" {
		t.Skip("set TIBRIDGE_TEST_LARGE_TXN=1 to exercise the 512 MiB buffer boundary")
	}
	testFusionOversizedCommit(t, 513, fusionBufferBytes)
}

func testFusionOversizedCommit(t *testing.T, rowCount int, limit uint64) {
	cfg := Config{BaseTablesOnly: true}
	initial := externalsource.Checkpoint{CommitSeq: 10, Position: restartPosition(10)}
	dir := t.TempDir()
	q, err := cfg.openFusionBuffer(dir, "task", initial, true)
	require.NoError(t, err)
	t.Cleanup(func() {
		if q != nil {
			q.db.Close()
		}
	})
	q.limit = limit
	first := &externalsource.Txn{CommitSeq: 11, Position: restartPosition(11)}
	_, err = q.Apply(t.Context(), first)
	require.NoError(t, err)
	large := &externalsource.Txn{CommitSeq: 12, Position: restartPosition(12), SourceCommitID: "12"}
	value := strings.Repeat("\xff", 1<<20)
	for i := 0; i < rowCount; i++ {
		large.Rows = append(large.Rows, externalsource.RowChange{SourceTable: "APP.T", After: []externalsource.Column{{Name: "ID", Value: strconv.Itoa(i)}, {Name: "V", Value: value, Raw: true}}})
	}
	if rowCount == 6 {
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		_, err = q.Apply(ctx, large)
		cancel()
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, uint64(11), q.Persisted().CommitSeq)
		next, err := q.next(11)
		require.NoError(t, err)
		require.Nil(t, next)
	}
	require.NoError(t, q.reclaim(11))
	applied, err := q.Apply(t.Context(), large)
	require.NoError(t, err)
	require.True(t, applied)
	require.NoError(t, q.db.Close())
	q, err = cfg.openFusionBuffer(dir, "task", initial, false)
	require.NoError(t, err)
	q.limit = limit
	require.Equal(t, large.Position, q.Persisted().Position)
	require.Equal(t, large.CommitSeq, q.Persisted().CommitSeq)
	applied, err = q.Apply(t.Context(), large)
	require.NoError(t, err)
	require.False(t, applied)
	got, err := q.next(11)
	require.NoError(t, err)
	require.Equal(t, large.SourceCommitID, got.SourceCommitID)
	require.Len(t, got.Rows, rowCount)
	for i, row := range got.Rows {
		if len(row.After) != 2 || row.After[0].Value != strconv.Itoa(i) || !row.After[1].Raw || row.After[1].Value != value {
			t.Fatalf("wrong row or binary value at index %d", i)
		}
	}
	after := &externalsource.Txn{CommitSeq: 13, Position: restartPosition(13)}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	_, err = q.Apply(ctx, after)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, q.reclaim(12))
	require.NoError(t, q.db.View(func(tx *bbolt.Tx) error {
		require.Zero(t, decodeUint64(tx.Bucket(fusionMeta).Get(fusionBytes)))
		key, _ := tx.Bucket(fusionRecords).Cursor().First()
		require.Nil(t, key)
		return nil
	}))
	_, err = q.Apply(t.Context(), after)
	require.NoError(t, err)
	got, err = q.next(11)
	require.NoError(t, err)
	require.Equal(t, after, got)
}

func TestFusionReadsLegacyRecord(t *testing.T) {
	q, err := (&Config{}).openFusionBuffer(t.TempDir(), "legacy", externalsource.Checkpoint{}, true)
	require.NoError(t, err)
	defer q.db.Close()
	legacy := &externalsource.Txn{CommitSeq: 1, SourceCommitID: "legacy"}
	for i := 0; i < 6; i++ {
		legacy.Rows = append(legacy.Rows, externalsource.RowChange{After: []externalsource.Column{{Name: "v", Raw: true, Value: strings.Repeat("\xfe", 1<<20)}}})
	}
	var buf bytes.Buffer
	require.NoError(t, gob.NewEncoder(&buf).Encode(legacy))
	require.NoError(t, q.db.Update(func(tx *bbolt.Tx) error {
		if err := tx.Bucket(fusionRecords).Put(encodeUint64(1), buf.Bytes()); err != nil {
			return err
		}
		return tx.Bucket(fusionMeta).Put(fusionBytes, encodeUint64(uint64(buf.Len())))
	}))
	got, err := q.next(0)
	require.NoError(t, err)
	require.Equal(t, legacy, got)
	next := *legacy
	next.CommitSeq = 2
	_, err = q.Apply(t.Context(), &next)
	require.NoError(t, err)
	require.NoError(t, q.reclaim(2))
	got, err = q.next(0)
	require.NoError(t, err)
	require.Nil(t, got)
	require.NoError(t, q.db.View(func(tx *bbolt.Tx) error {
		require.Zero(t, decodeUint64(tx.Bucket(fusionMeta).Get(fusionBytes)))
		return nil
	}))
}
