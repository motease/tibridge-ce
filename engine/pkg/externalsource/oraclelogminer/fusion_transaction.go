// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package oraclelogminer

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// completeTransaction reconstructs a left-truncated transaction, including one
// whose ONLY record in the ordinary mining range is its COMMIT. Never infer
// irrelevance from the absence of selected DML. The ordinary window remains
// blocked until the complete transaction has been recovered.
func (m *miner) completeTransaction(ctx context.Context, a *assembler, commit minedRow) error {
	db := m.cfg.SnapshotDB
	if db == nil {
		db = m.cfg.DB
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "open transaction recovery session")
	}
	defer conn.Close()
	if err := SetSessionFormats(ctx, conn); err != nil {
		return err
	}
	var first sql.NullInt64
	// This is a search floor, NOT proof of transaction completeness. mine
	// checks every redo thread's continuity; reconstruction must find START.
	if err := conn.QueryRowContext(ctx, `SELECT MIN(FIRST_CHANGE#) FROM V$ARCHIVED_LOG
 WHERE RESETLOGS_CHANGE# = :1 AND NAME IS NOT NULL AND DELETED = 'NO' AND STATUS = 'A'
 AND FIRST_CHANGE# > 0 AND FIRST_CHANGE# <= :2 AND NEXT_CHANGE# > FIRST_CHANGE#`,
		m.resetlogs, commit.SCN).Scan(&first); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "find transaction recovery archives")
	}
	if !first.Valid || first.Int64 <= 0 {
		return incompleteTransaction(commit)
	}
	query, args, err := contentsQuery(m.cfg.PDB, m.cfg.Tables, m.cfg.Views, true, commit.XID, m.objects())
	if err != nil {
		return err
	}
	sub := newAssembler(m.cfg.Tables, m.cfg.Views, a.catalog, a.maxRows)
	defer sub.close()
	sub.trackStarts(0)
	sub.lobs, sub.nodict, sub.covered = a.lobs, a.nodict, a.covered
	sub.ignoreTableDDL = a.ignoreTableDDL
	sub.originTable, sub.originSite = a.originTable, a.originSite
	sub.originSites = append([]string(nil), a.originSites...)
	if err := readRecoveredTransaction(sub, commit, func(consume func(minedRow) error) error {
		return m.mine(ctx, conn, uint64(first.Int64), commit.SCN, fusionQuery(query), args, nil, consume)
	}); err != nil {
		return err
	}
	return replaceRecoveredTransaction(a, sub, commit)
}

func readRecoveredTransaction(sub *assembler, commit minedRow, scan func(func(minedRow) error) error) error {
	found := false
	var precedingRollback, rolledBackStart txnStart
	completeXID := len(commit.XID) == 16 && commit.XID != "0000000000000000" && !strings.HasSuffix(commit.XID, partialSequence)
	err := scan(func(r minedRow) error {
		if r.Op == opCommit && r.SCN == commit.SCN {
			if completeXID && r.XID == commit.XID && r.Thread == commit.Thread && !r.CSF {
				rolledBackStart = precedingRollback
			}
			sub.completeXID(&r)
			if r.XID != commit.XID || found {
				return incompleteTransaction(commit)
			}
			found = true
			return nil // Keep the open state; the original assembler commits it.
		}
		precedingRollback = txnStart{}
		if r.Op == opRollback && r.SCN == commit.SCN && r.Thread == commit.Thread &&
			completeXID && r.XID == commit.XID && !r.CSF && sub.csf == nil {
			// LogMiner can emit a full ROLLBACK immediately before a COMMIT
			// for the same XID and SCN. Keep proof of START while add discards
			// the rolled-back rows. The COMMIT keeps its global ordinal.
			precedingRollback = sub.starts[r.XID]
		}
		_, err := sub.add(r)
		return err
	})
	if err != nil {
		return err
	}
	if !found || sub.csf != nil {
		return incompleteTransaction(commit)
	}
	if rolledBackStart.scn != 0 && sub.starts[commit.XID].scn == 0 && sub.open[commit.XID] == nil {
		sub.starts[commit.XID] = rolledBackStart
	}
	if sub.starts[commit.XID].scn == 0 {
		return incompleteTransaction(commit)
	}
	return nil
}

// Gap diagnostics have no selected table or transaction identity. Keep them
// outside BOTH filters, including during single-XID reconstruction.
func fusionQuery(query string) string {
	return strings.Replace(query, "\n WHERE ", "\n WHERE OPERATION_CODE = 34 OR ", 1)
}

func incompleteTransaction(commit minedRow) error {
	return externalsource.RecoveryRequired(errUndecodable(fmt.Sprintf(
		"transaction %s committed at SCN %d has no complete retained redo from START; restore the older archives before resuming; the checkpoint must not pass this commit",
		commit.XID, commit.SCN)))
}

func replaceRecoveredTransaction(a, sub *assembler, commit minedRow) error {
	start := sub.starts[commit.XID]
	if start.scn == 0 || start.scn > commit.SCN {
		return incompleteTransaction(commit)
	}
	if old := a.open[commit.XID]; old != nil {
		old.rows.close()
	}
	a.open[commit.XID] = sub.txn(commit.XID, start.scn)
	delete(sub.open, commit.XID) // ownership, including spill files, transfers
	a.starts[commit.XID] = start
	if a.locks == nil {
		a.locks = map[string][]lobRowID{}
	}
	a.locks[commit.XID] = sub.locks[commit.XID]
	log.Info("oracle fusion recovered a transaction from earlier archives",
		zap.String("xid", commit.XID), zap.Uint64("startSCN", start.scn), zap.Uint64("commitSCN", commit.SCN))
	return nil
}
