// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// ReadOnlyGTIDApply synchronously commits one complete transaction and its
// coverage. before is the last acknowledged GTID set; after adds exactly this
// transaction, including a commit with no mapped rows. Returning nil must mean
// that both data and coverage are durable, not merely queued for an async sink.
// The owner must fence its task/target and verify before against its receipt.
// CommitSeq is session-local. Persist after together with txn.Position in a
// ReadOnlyCheckpoint, carrying its original PurgedGTIDs unchanged; a naked
// GTID set or physical position is not sufficient.
type ReadOnlyGTIDApply func(ctx context.Context, txn *externalsource.Txn, before, after string) error

// RunReadOnlySnapshot publishes the common baseline, then serially delivers
// transactions after its frontier from the SAME capture/spool. Publication must
// durably commit the baseline and its complete GTIDs before returning nil. No
// tail callback runs before that acknowledgment, even while capture continues.
//
// This is a live handoff, not a recovery coordinator: the spool is temporary.
// Any error stops delivery, including an ambiguous target commit. Do not restart
// by silently collecting a later snapshot or discarding the target receipt.
// The durable owner must reconcile its receipt and establish source continuity.
// This entry point is not wired into the production CLI yet.
func RunReadOnlySnapshot(ctx context.Context, cfg Config, limits ReadOnlySnapshotLimits,
	publish func(context.Context, *ReadOnlySnapshot) error, apply ReadOnlyGTIDApply,
) error {
	return RunReadOnlySnapshotWithIdle(ctx, cfg, limits, publish, apply, nil, 0)
}

func replayReadOnlyGTIDs(ctx context.Context, queue *snapshotQueue, coverage string, apply ReadOnlyGTIDApply) error {
	seen, err := parseWatermark(coverage)
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		txn, err := queue.next()
		if err != nil {
			return err
		}
		if txn == nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-queue.ready:
			}
			continue
		}
		next, err := applyReadOnlyGTID(ctx, seen, txn, apply)
		if err != nil {
			return err
		}
		seen = next
	}
}

func applyReadOnlyGTID(ctx context.Context, seen gomysql.GTIDSet, txn *externalsource.Txn, apply ReadOnlyGTIDApply) (gomysql.GTIDSet, error) {
	if txn.Snapshot || txn.Checkpoint != nil || len(txn.Undecoded) != 0 {
		return nil, errUnsupported("GTID handoff requires a complete decoded streaming transaction")
	}
	if txn.SourceCommitID == "" {
		if len(txn.Rows) == 0 && txn.ID == "" {
			return seen, nil // Heartbeats do not advance coverage or reach the owner.
		}
		return nil, errUnsupported("GTID handoff transaction is missing its GTID")
	}
	one, err := singleGTID(txn.SourceCommitID)
	if err != nil {
		return nil, err
	}
	if seen.Contain(one) {
		return nil, errPositionLost("GTID handoff observed an already published transaction")
	}
	next := seen.Clone()
	if err := next.Update(txn.SourceCommitID); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "extend GTID handoff coverage")
	}
	if err := apply(ctx, txn, seen.String(), next.String()); err != nil {
		return nil, err
	}
	return next, nil
}

// ResumeReadOnlySnapshot continues ONLY a fully published baseline/transaction
// receipt. The caller must load and fence that durable receipt and supply its
// admitted source schemas and target mapping. It never creates a new snapshot.
// Content and GTID coverage are verified on the same physical dump used for
// delivery. Lost proof files, modified history or mismatched coverage stop it.
func ResumeReadOnlySnapshot(ctx context.Context, cfg Config, checkpoint ReadOnlyCheckpoint, apply ReadOnlyGTIDApply) error {
	return ResumeReadOnlySnapshotWithIdle(ctx, cfg, checkpoint, apply, nil, 0)
}

type readOnlyResumeSink struct {
	seen      gomysql.GTIDSet
	apply     ReadOnlyGTIDApply
	idle      *readOnlyIdleState
	watermark externalsource.Checkpoint
}

func (s *readOnlyResumeSink) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	next, err := applyReadOnlyGTID(ctx, s.seen, txn, s.apply)
	if err != nil {
		return false, err
	}
	s.seen = next
	if s.idle != nil && txn.SourceCommitID != "" {
		s.idle.applied(txn, next.String())
	}
	s.watermark = externalsource.Checkpoint{Position: txn.Position, CommitSeq: txn.CommitSeq}
	return true, nil
}
func (s *readOnlyResumeSink) Watermark() externalsource.Checkpoint { return s.watermark }
