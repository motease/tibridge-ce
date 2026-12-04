// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0
package app

import (
	"context"
	"database/sql"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"go.uber.org/zap"
)

// No new checkpoint is published until every stopped target has been repaired
// and verified. A failed/unknown write, cancellation or Save failure leaves the
// old snapshot resumable by comparing the actual targets again. Current reads
// may include commits after this boundary; the View capture rereads their
// impact when replaying redo, as after an ordinary current-read snapshot.
func resumeCurrentSnapshot(ctx context.Context, source *sql.DB, lookback time.Duration,
	store externalsource.TargetCheckpointStore, previous externalsource.Checkpoint, repair func(context.Context) error,
) error {
	next, scn, err := oraclelogminer.HandoffCheckpoint(ctx, source, lookback)
	if err != nil {
		return err
	}
	if next.CommitSeq <= previous.CommitSeq {
		return errors.ErrExternalSourceFeed.GenWithStackByArgs("snapshot reconciliation waits for a source boundary after its saved snapshot")
	}
	log.Info("oracle applier reconciles an interrupted snapshot in place",
		zap.Stringer("position", previous.Position), zap.Uint64("restartBoundarySCN", scn))
	if err := repair(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := store.Save(ctx, next); err != nil {
		return err
	}
	log.Info("oracle applier completed snapshot reconciliation and saved its log checkpoint",
		zap.Stringer("position", next.Position), zap.Uint64("coveredSCN", scn))
	return nil
}
