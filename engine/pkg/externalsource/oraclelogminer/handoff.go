// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package oraclelogminer

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// HandoffCheckpoint returns the checkpoint of a capture that takes the
// tables over from another one, which holds every row committed up to scn,
// the current SCN, as a new snapshot does: mining restarts before the first
// change of every transaction open at scn and lookback before it, and the
// commits and DDL up to scn are skipped, so that every transaction that
// commits later is mined whole.
func HandoffCheckpoint(ctx context.Context, db *sql.DB, lookback time.Duration) (_ externalsource.Checkpoint, scn uint64, err error) {
	ckpt, err := pickSnapshot(ctx, db, lookback, false)
	if err != nil {
		return externalsource.Checkpoint{}, 0, err
	}
	scn, restart, _, err := parseSnapshotPosition(ckpt.Position)
	if err != nil {
		return externalsource.Checkpoint{}, 0, err
	}
	return handoffCheckpoint(restartPosition(restart), scn)
}

// InitializeIncremental records a user-confirmed, already loaded baseline.
// Mining rewinds to the log boundary as on resume. AfterSCN also checks START
// for every subsequent commit and recovers earlier redo when required.
func InitializeIncremental(ctx context.Context, db *sql.DB, store externalsource.TargetCheckpointStore, scn uint64) error {
	ckpt, err := ExportCheckpoint(scn, scn)
	if err != nil {
		return err
	}
	var current uint64
	if err := db.QueryRowContext(ctx, "SELECT MIN(CURRENT_SCN) FROM GV$DATABASE").Scan(&current); err != nil {
		return err
	}
	if scn >= current {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the Oracle baseline SCN must precede the current SCN")
	}
	return store.Save(ctx, ckpt)
}

// ExportCheckpoint is the checkpoint after targets were filled from an
// export of the rows committed up to scn (oradul_view_export.sql): mining
// restarts at restart, before every transaction open at scn, and the commits
// up to scn are skipped, as after a snapshot at scn.
func ExportCheckpoint(scn, restart uint64) (externalsource.Checkpoint, error) {
	if restart == 0 || restart > scn+1 {
		return externalsource.Checkpoint{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("export restart SCN %d does not precede its SCN %d", restart, scn))
	}
	ckpt, _, err := handoffCheckpoint(restartPosition(restart), scn)
	return ckpt, err
}

// SnapshotHandoff converts a completed fixed SCN snapshot into a log replay
// boundary, retaining the restart chosen before sampling its open transactions.
func SnapshotHandoff(snapshot externalsource.Checkpoint) (externalsource.Checkpoint, error) {
	scn, restart, copying, err := parseSnapshotPosition(snapshot.Position)
	if err != nil {
		return externalsource.Checkpoint{}, err
	}
	if !copying || CurrentSnapshot(snapshot.Position) {
		return externalsource.Checkpoint{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("handoff requires a fixed SCN snapshot")
	}
	return ExportCheckpoint(scn, restart)
}

// DamengHandoffCheckpoint is HandoffCheckpoint of a Dameng database, from
// its open transactions and archives.
func DamengHandoffCheckpoint(ctx context.Context, db *sql.DB) (_ externalsource.Checkpoint, scn uint64, err error) {
	restart, scn, err := damengRestart(ctx, db)
	if err != nil {
		return externalsource.Checkpoint{}, 0, err
	}
	return handoffCheckpoint(externalsource.Position{File: damengPositionFile, Offset: restart}, scn)
}

// handoffCheckpoint is the checkpoint that streams from position and skips
// what commits up to scn, as the one a snapshot at scn leaves.
func handoffCheckpoint(position externalsource.Position, scn uint64) (externalsource.Checkpoint, uint64, error) {
	seq, err := CommitSeq(scn, heartbeatOrder)
	if err != nil {
		return externalsource.Checkpoint{}, 0, errUnsupported(err.Error())
	}
	return externalsource.Checkpoint{Position: position, CommitSeq: seq}, scn, nil
}

// HandoffSCN recognizes only a complete Oracle mined-window heartbeat. A row
// transaction at H does not prove that all other commits at H were published.
// Position.Offset is the redo restart point, not the covered SCN.
func HandoffSCN(t *externalsource.Txn) uint64 {
	if t == nil || t.Snapshot || t.InitialSnapshot || t.ID != "" || t.SourceCommitID != "" || t.Checkpoint != nil || len(t.Rows) != 0 || len(t.Undecoded) != 0 ||
		t.SourceXID != 0 || t.Position.File != positionFile || t.Position.Offset == 0 {
		return 0
	}
	scn := CommitSCN(t.CommitSeq)
	seq, err := CommitSeq(scn, heartbeatOrder)
	if err != nil || scn == 0 || seq != t.CommitSeq {
		return 0
	}
	return scn
}
