// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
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
