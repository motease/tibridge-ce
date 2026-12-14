// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"os"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

type persistedSnapshotSink interface {
	Persisted() externalsource.Checkpoint
}

func runConsistentSnapshot(ctx context.Context, cfg Config, start externalsource.Checkpoint, pos position, sink externalsource.TxnSink) (result error) {
	recovering := pos.file != "pending" || start.CommitSeq != 0 || pos.snapshot.table != 0 || pos.snapshot.key != ""
	if !pos.consistent || recovering && cfg.ResumeSnapshot == nil && cfg.PrepareClockSnapshot == nil {
		return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
			"an interrupted MySQL consistent snapshot cannot resume its expired read view; reconcile the target and checkpoint before starting a new snapshot"))
	}
	if pos.snapshot.tables != Fingerprint(cfg.snapshotTables()) {
		return errUnsupported("mapped tables changed before the consistent snapshot")
	}
	durable, ok := sink.(persistedSnapshotSink)
	if !ok {
		return errUnsupported("consistent snapshot requires target persisted checkpoint receipts")
	}
	// History may take minutes to verify on a slow but healthy connection.
	// Start the short snapshot establishment budget only once the proof is warm.
	prepared, err := prepareSnapshotProof(ctx, &cfg)
	if err != nil {
		return err
	}
	setup, stopSetup := context.WithCancel(ctx)
	if cfg.SnapshotStartTimeout > 0 {
		stopSetup()
		setup, stopSetup = context.WithTimeout(ctx, cfg.SnapshotStartTimeout)
	}
	defer stopSetup()
	workers := snapshotReaderCount(&cfg)
	if recovering {
		workers = 1 // Reconciliation stages into one atomic target transaction.
	}
	cfg.freezeClock = cfg.PrepareClockSnapshot != nil
	readers, boundary, closeRead, err := openSnapshotReaders(setup, &cfg, workers, prepared)
	if prepared != nil {
		prepared.Close()
	}
	if err != nil {
		return err
	}
	defer closeRead()
	if err := setup.Err(); err != nil {
		return err
	}
	if cfg.History != nil {
		// openSnapshotReaders verified these definitions under the same write
		// barrier as the binlog position. Persist them before the first marker,
		// including when reconciliation establishes a replacement read view.
		if err := cfg.History.Save(setup, boundary.file, boundary.pos, cfg.Tables); err != nil {
			return err
		}
	}
	cfg.snapshotClock = boundary.clock
	file, err := os.CreateTemp("", "ticdc-mysql-snapshot-*")
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "create MySQL snapshot spool")
	}
	defer os.Remove(file.Name())
	defer file.Close()
	q := &snapshotQueue{file: file, ready: make(chan struct{}, 1), limit: mysqlSnapshotSpoolLimit}
	if cfg.SpillLargeTransactions {
		q.space = make(chan struct{}, 1)
	}
	pos.file, pos.pos, pos.seal = boundary.file, boundary.pos, boundary.seal
	pos.snapshot.table, pos.snapshot.key = 0, ""
	marker := pos.encode()
	if boundary.seal != "" {
		marker, err = pos.withSeal(boundary.seal)
		if err != nil {
			return err
		}
	}
	markerSeq := start.CommitSeq + 1
	if markerSeq == 0 {
		return errUnsupported("MySQL snapshot recovery sequence overflow")
	}
	var clock *ClockSnapshotLifecycle
	if cfg.PrepareClockSnapshot != nil {
		window := &ReadWindow{
			Conn: readers[0], Clock: boundary.clock,
			Position: (position{server: cfg.ServerUUID, file: boundary.file, pos: boundary.pos, seal: boundary.seal}).encode(),
		}
		clock, err = cfg.PrepareClockSnapshot(setup, window, externalsource.Checkpoint{Position: marker, CommitSeq: markerSeq}, recovering)
		if clock != nil && clock.Close != nil {
			defer clock.Close()
		}
		if err != nil {
			return err
		}
		if clock == nil || clock.Complete == nil || clock.Close == nil {
			return errUnsupported("clock snapshot requires completion and cleanup owners")
		}
	}
	if err := setup.Err(); err != nil {
		return err
	}
	stopSetup()
	f := &flow{sink: sink, budget: flowBudget}
	if err := f.apply(ctx, &externalsource.Txn{Position: marker, CommitSeq: markerSeq, Snapshot: true}, 0); err != nil {
		return err
	}
	if err := waitSnapshotPersisted(ctx, durable, marker, markerSeq); err != nil {
		return err
	}
	log.Info("mysql consistent snapshot captures binlog during the copy", zap.Int("tables", len(cfg.Tables)), zap.Stringer("boundary", boundary))
	captureCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	finished := make(chan error, 1)
	// The task-wide boundary supersedes per-table gates. Complete source
	// transactions retain their identity; publication sequences are assigned
	// only after all snapshot chunks have been written.
	cfg.gates = nil
	cfg.startSeal = boundary.seal
	cfg.retentionCheckpoint = durable.Persisted
	if boundary.coverage != "" {
		cfg.failoverSeed, err = parseFailoverCoverage(boundary.coverage)
		if err != nil {
			return err
		}
	}
	// The spool acknowledges capture immediately, hiding a downstream View
	// sink's buffered group from stream's backpressure-based flush trigger.
	if cfg.Heartbeat <= 0 || cfg.Heartbeat > heartbeatInterval {
		cfg.Heartbeat = heartbeatInterval
	}
	go func(streamCfg Config) {
		finished <- stream(captureCtx, &streamCfg, boundary.file, boundary.pos, 0, &flow{sink: q, budget: flowBudget})
		cancel()
	}(cfg)
	defer func() {
		cancel()
		captureErr := <-finished
		if result != nil && errors.Is(result, context.Canceled) && captureErr != nil {
			result = captureErr
		}
	}()
	seq := markerSeq
	if clock != nil && clock.Reconcile != nil {
		err = clock.Reconcile(captureCtx, readers[0], marker)
	} else if recovering {
		if cfg.ResumeSnapshot == nil {
			return errUnsupported("interrupted snapshot has no reconciliation owner")
		}
		err = cfg.ResumeSnapshot(captureCtx, readers[0], marker)
	} else if len(readers) > 1 {
		seq, err = parallelSnapshot(captureCtx, &cfg, readers, pos, markerSeq, f)
	} else {
		seq, err = snapshotOnConnection(captureCtx, &cfg, readers[0], pos, markerSeq, f)
	}
	if err != nil {
		return err
	}
	if cfg.snapshotClock != nil {
		for _, reader := range readers {
			if err := cfg.snapshotClock.Verify(captureCtx, reader); err != nil {
				return err
			}
		}
	}
	closeRead()
	seq++
	completion := (position{server: cfg.ServerUUID, file: boundary.file, pos: boundary.pos, seal: boundary.seal}).encode()
	if err := f.apply(captureCtx, &externalsource.Txn{CommitSeq: seq, Position: completion, GTIDCoverage: boundary.coverage}, 0); err != nil {
		return err
	}
	if err := waitSnapshotPersisted(captureCtx, durable, completion, seq); err != nil {
		return err
	}
	if clock != nil {
		if err := clock.Complete(captureCtx, durable.Persisted()); err != nil {
			return err
		}
		clock.Close()
	}
	for {
		if err := captureCtx.Err(); err != nil {
			return err
		}
		txn, err := q.next()
		if err != nil {
			return err
		}
		if txn == nil {
			select {
			case <-captureCtx.Done():
			case <-q.ready:
			}
			continue
		}
		if txn.Checkpoint != nil {
			return errUnsupported("consistent capture cannot publish partial transaction checkpoints")
		}
		seq++
		txn.CommitSeq = seq
		if err := f.apply(captureCtx, txn, txnSize(txn)); err != nil {
			return err
		}
	}
}

func waitSnapshotPersisted(ctx context.Context, sink persistedSnapshotSink, position externalsource.Position, seq uint64) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		checkpoint := sink.Persisted()
		if checkpoint.CommitSeq == seq && checkpoint.Position == position {
			return nil
		}
		if checkpoint.CommitSeq > seq {
			return errPositionLost("target checkpoint advanced beyond the pending MySQL snapshot boundary")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
