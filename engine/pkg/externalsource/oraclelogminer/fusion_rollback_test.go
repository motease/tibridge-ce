// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package oraclelogminer

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFusionRecoversRollbackAndCommitAtSameSCN(t *testing.T) {
	const xid = "0100020003000000"
	const anotherXID = "0100030004000000"
	start := minedRow{SCN: 10, Thread: 1, Op: opStart, XID: xid}
	insert := minedRow{SCN: 12, Thread: 1, Op: opInsert, XID: xid, Owner: "APP", Table: "ORDERS",
		Redo: `insert into "APP"."ORDERS"("ID") values ('rolled back');`}
	rollback := minedRow{SCN: 20, Thread: 1, Op: opRollback, XID: xid}
	commit := minedRow{SCN: 20, Thread: 1, Op: opCommit, XID: xid}
	newTrackedAssembler := func(t *testing.T) *assembler {
		t.Helper()
		a := newAssembler([]string{"APP.ORDERS"}, nil, "FREEPDB1.", 100)
		a.trackStarts(0)
		t.Cleanup(a.close)
		return a
	}
	scan := func(rows ...minedRow) func(func(minedRow) error) error {
		return func(consume func(minedRow) error) error {
			for _, row := range rows {
				if err := consume(row); err != nil {
					return err
				}
			}
			return nil
		}
	}

	t.Run("discard rolled back data and keep global commit order", func(t *testing.T) {
		live, recovered := newTrackedAssembler(t), newTrackedAssembler(t)
		live.completeTransactions = true
		live.completeTransaction = func(row minedRow) error {
			require.Equal(t, commit, row)
			if err := readRecoveredTransaction(recovered, row, scan(start, insert, rollback, commit)); err != nil {
				return err
			}
			return replaceRecoveredTransaction(live, recovered, row)
		}
		for _, row := range []minedRow{start, insert, rollback, commit,
			{SCN: 20, Thread: 1, Op: opStart, XID: anotherXID},
			{SCN: 20, Thread: 1, Op: opInsert, XID: anotherXID, Owner: "APP", Table: "ORDERS",
				Redo: `insert into "APP"."ORDERS"("ID") values ('committed');`},
			{SCN: 20, Thread: 1, Op: opCommit, XID: anotherXID},
		} {
			_, err := live.add(row)
			require.NoError(t, err)
		}
		txns, err := live.flush()
		require.NoError(t, err)
		require.Len(t, txns, 2)
		require.Empty(t, txns[0].Rows)
		require.Len(t, txns[1].Rows, 1)
		require.Equal(t, "committed", txns[1].Rows[0].After[0].Value)
		first, err := CommitSeq(commit.SCN, 0)
		require.NoError(t, err)
		require.Equal(t, first, txns[0].CommitSeq)
		require.Equal(t, first+1, txns[1].CommitSeq)
	})

	earlierRollback, otherThread, otherTransaction, partialRollback, laterInsert := rollback, rollback, rollback, rollback, insert
	earlierRollback.SCN--
	otherThread.Thread++
	otherTransaction.XID = anotherXID
	partialRollback.XID = xid[:8] + partialSequence
	laterInsert.SCN = commit.SCN
	gap := minedRow{SCN: 16, Thread: 1, Op: opMissingSCN}
	for _, test := range []struct {
		name, diagnostic string
		rows             []minedRow
	}{
		{"missing START", "no complete retained redo", []minedRow{rollback, commit}},
		{"missing COMMIT", "no complete retained redo", []minedRow{start, rollback}},
		{"duplicate COMMIT", "no complete retained redo", []minedRow{start, rollback, commit, commit}},
		{"different rollback SCN", "no complete retained redo", []minedRow{start, earlierRollback, commit}},
		{"different redo thread", "no complete retained redo", []minedRow{start, otherThread, commit}},
		{"different rollback XID", "no complete retained redo", []minedRow{{SCN: 10, Thread: 1, Op: opStart, XID: anotherXID}, otherTransaction, commit}},
		{"partial rollback XID", "no complete retained redo", []minedRow{start, insert, partialRollback, commit}},
		{"row after rollback", "no complete retained redo", []minedRow{start, insert, rollback, laterInsert, commit}},
		{"real redo gap", "missing redo", []minedRow{start, gap, rollback, commit}},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := readRecoveredTransaction(newTrackedAssembler(t), commit, scan(test.rows...))
			require.ErrorContains(t, err, test.diagnostic)
		})
	}
}
