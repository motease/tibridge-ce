// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0
package oraclelogminer

import (
	"context"
	"database/sql"
	"strconv"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// CurrentReadStart protects transactions open before a current-read View scan.
// The caller must durably mark every View dirty before acknowledging this
// per-database floor, and synchronize each DBLINK session to it before reading.
// Only commits at/below that floor are covered by the pending initial read;
// transactions committing later are retained even if they began much earlier.
func CurrentReadStart(ctx context.Context, db *sql.DB, lookback time.Duration) (externalsource.Checkpoint, error) {
	point, err := pickSnapshot(ctx, db, lookback, false)
	if err != nil {
		return externalsource.Checkpoint{}, err
	}
	scn, restart, _, err := parseSnapshotPosition(point.Position)
	if err != nil {
		return externalsource.Checkpoint{}, err
	}
	seq, err := CommitSeq(scn, heartbeatOrder)
	if err != nil {
		return externalsource.Checkpoint{}, err
	}
	return externalsource.Checkpoint{Position: restartPosition(restart), CommitSeq: seq, SourceCommitID: strconv.FormatUint(scn, 10)}, nil
}
