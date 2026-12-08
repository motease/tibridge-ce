// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

func TestSpilledBinlogCommit(t *testing.T) {
	for _, tc := range []struct {
		name        string
		bytes, rows int
	}{
		{"row budget", 64 << 20, 2}, {"byte budget", 500, 20000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{ServerUUID: "server", MaxTxnRows: tc.rows, CompleteTxnBytes: tc.bytes, SpillLargeTransactions: true}
			a := newAssembler(&cfg, "bin.1", 24, 8)
			require.NoError(t, a.begin(24, "some-gtid", 0))
			g := a.group
			defer g.closeSpill()
			var rows []externalsource.RowChange
			for i := 0; i < 7; i++ {
				row := externalsource.RowChange{SourceTable: "db.t", Op: externalsource.OpInsert, After: []externalsource.Column{{Name: "v", Value: strconv.Itoa(i) + "\xff", Raw: true}}}
				rows = append(rows, row)
				g.rows = append(g.rows, row)
				require.NoError(t, a.accountSharedRow())
			}
			require.NotNil(t, g.spill)
			require.False(t, a.pending())
			require.Equal(t, uint64(24), a.tick().Position.Offset)
			a.endSeal = "seal"
			txns, err := a.finish(99)
			require.NoError(t, err)
			require.Len(t, txns, 1)
			txn := txns[0]
			require.Nil(t, g.spill)
			require.Equal(t, rows, txn.Rows)
			require.Equal(t, "server:bin.1:24/0", txn.ID)
			require.Equal(t, "some-gtid", txn.SourceCommitID)
			require.Equal(t, (position{server: "server", file: "bin.1", pos: 99, seal: "seal"}).encode(), txn.Position)
			require.Equal(t, uint64(10), txn.CommitSeq)
			require.Nil(t, txn.Checkpoint)
		})
	}
}

func TestSpilledBinlogXAAndStrictConsumers(t *testing.T) {
	for _, allowed := range []bool{false, true} {
		cfg := Config{CompleteTxnBytes: 1, SpillLargeTransactions: allowed}
		a := newAssembler(&cfg, "bin.1", 4, 0)
		require.NoError(t, a.begin(4, "", 0))
		g := a.group
		defer g.closeSpill()
		g.rows = []externalsource.RowChange{{SourceTable: "db.t"}}
		err := a.accountSharedRow()
		if !allowed {
			require.ErrorContains(t, err, "complete transaction budget")
			require.Nil(t, g.spill)
			continue
		}
		require.NoError(t, err)
		file := g.spill.file
		require.ErrorContains(t, a.xaPrepared(50), "XA transactions are not supported")
		_, err = file.Stat()
		require.Error(t, err)
		require.Equal(t, uint32(4), a.reportedEnd)
	}
}

func TestSnapshotSpoolWaitsForOversizedCommit(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "queue")
	require.NoError(t, err)
	defer f.Close()
	q := &snapshotQueue{file: f, limit: 8192, space: make(chan struct{}, 1)}
	first := &externalsource.Txn{CommitSeq: 1}
	_, err = q.Apply(t.Context(), first)
	require.NoError(t, err)
	large := &externalsource.Txn{CommitSeq: 2}
	value := strings.Repeat("x", 1<<20)
	for i := 0; i < 6; i++ {
		large.Rows = append(large.Rows, externalsource.RowChange{After: []externalsource.Column{{Value: value + strconv.Itoa(i)}}})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	_, err = q.Apply(ctx, large)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, uint64(1), q.Watermark().CommitSeq)
	got, err := q.next()
	require.NoError(t, err)
	require.Equal(t, first, got)
	_, err = q.Apply(t.Context(), large)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { _, err := q.Apply(t.Context(), &externalsource.Txn{CommitSeq: 3}); done <- err }()
	got, err = q.next()
	require.NoError(t, err)
	require.Equal(t, large, got)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("reader did not release blocked writer")
	}
	require.Equal(t, uint64(3), q.Watermark().CommitSeq)
}

func TestSnapshotSpoolProductionRecord(t *testing.T) {
	if os.Getenv("TIBRIDGE_TEST_LARGE_TXN") == "" {
		t.Skip("set TIBRIDGE_TEST_LARGE_TXN=1 to exercise the former 128 MiB record boundary")
	}
	f, err := os.CreateTemp(t.TempDir(), "queue")
	require.NoError(t, err)
	defer f.Close()
	q := &snapshotQueue{file: f, limit: mysqlSnapshotSpoolLimit, space: make(chan struct{}, 1)}
	value := strings.Repeat("\xff", 1<<20)
	txn := &externalsource.Txn{CommitSeq: 1}
	for i := 0; i < 129; i++ {
		txn.Rows = append(txn.Rows, externalsource.RowChange{After: []externalsource.Column{{Name: "v", Value: value, Raw: true}}})
	}
	_, err = q.Apply(t.Context(), txn)
	require.NoError(t, err)
	require.Greater(t, q.write, int64(128<<20))
	got, err := q.next()
	require.NoError(t, err)
	require.Len(t, got.Rows, 129)
	for i, row := range got.Rows {
		if len(row.After) != 1 || !row.After[0].Raw || row.After[0].Value != value {
			t.Fatalf("incorrect payload in row %d", i)
		}
	}
	require.Zero(t, q.write)
}
