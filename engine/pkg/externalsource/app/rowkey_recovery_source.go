// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package app

import (
	"context"
	"database/sql"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

func rowKeyRecoveryOracleConfig(o *Options, capture *Capture, db, snapshot, lob *sql.DB, stream *oraclelogminer.Stream) oraclelogminer.Config {
	return oraclelogminer.Config{
		DB: db, SnapshotDB: snapshot, LOBDB: lob, Stream: stream, PDB: o.Oracle.PDB,
		Tables: capture.Tables, Snapshot: capture.Snapshot, Views: capture.Views,
		ReadLOB: capture.ReadLOB, IgnoreColumns: capture.IgnoreColumns,
		IgnoreLOB: capture.IgnoreLOB, IgnoreNumbers: capture.IgnoreNumbers,
		LOBMaxBytes: o.LOBMaxBytes, LOBTxnMaxBytes: o.LOBTxnMaxBytes, LOBLookback: o.LOBLookback,
		PollInterval: o.PollInterval, Lag: o.LogMinerLag, MaxWindow: o.LogMinerWindow,
		Duty: o.LogMinerDuty, MaxDelay: o.LogMinerMaxDelay, TailInterval: o.LogMinerTailInterval,
		Progress: o.ProgressInterval, Flashback: oraclelogminer.FlashbackOn,
		NoDictionary: o.noDictionary(), TxnStateDir: o.LogMinerTxnStateDir,
		SnapshotPacer: o.snapshotPacer(),
	}
}

func recoveryCheckpoint(txn *externalsource.Txn) externalsource.Checkpoint {
	if txn.Checkpoint != nil {
		return *txn.Checkpoint
	}
	return externalsource.Checkpoint{Position: txn.Position, CommitSeq: txn.CommitSeq, SourceCommitID: txn.SourceCommitID, CommitTime: txn.CommitTime}
}

type rowKeyRecoverySnapshotSink struct {
	recovery  *rowKeyRecovery
	watermark externalsource.Checkpoint
	old       externalsource.Checkpoint
	ready     bool
}

func (s *rowKeyRecoverySnapshotSink) Watermark() externalsource.Checkpoint { return s.watermark }
func (s *rowKeyRecoverySnapshotSink) Persisted() externalsource.Checkpoint { return s.old }

func (s *rowKeyRecoverySnapshotSink) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	if !txn.Snapshot {
		if len(txn.Rows) != 0 || len(txn.Undecoded) != 0 {
			return false, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery did not receive a complete snapshot boundary")
		}
		checkpoint := recoveryCheckpoint(txn)
		if checkpoint.CommitSeq < s.old.CommitSeq {
			return false, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery snapshot would move the checkpoint backwards")
		}
		if err := s.recovery.store.withState(ctx, func(_ *sql.Tx, state *rowKeyRecoveryState) error {
			state.SnapshotEnd, state.Captured, state.Applied = checkpoint, checkpoint, checkpoint
			if state.SamePoint {
				if checkpoint.CommitSeq != state.Old.CommitSeq || checkpoint.Position != state.Old.Position {
					return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery snapshot is not the certified checkpoint image")
				}
				state.SnapshotEnd, state.Captured, state.Applied = state.Old, state.Old, state.Old
			}
			state.Phase = "plan"
			return nil
		}); err != nil {
			return false, err
		}
		s.ready = true
		// Stop before the source enters its stream. Incremental capture gets a
		// separate durable spool, never a guessed snapshot completion signal.
		return false, context.Canceled
	}
	type staged struct {
		object string
		record rowKeyRecoveryRecord
	}
	rows := make([]staged, 0, len(txn.Rows))
	for _, row := range txn.Rows {
		object := (*targetRowKeyIdentities)(nil)
		rule, found, err := s.recovery.recovery.router.Resolve(row.SourceTable)
		if err != nil {
			return false, err
		}
		if found {
			object = s.recovery.byTarget[rowKeyIdentityName(rule.TargetSchema, rule.TargetTable)]
		}
		if object == nil || row.Op != externalsource.OpInsert {
			return false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("row identity recovery snapshot contains an unexpected object or operation")
		}
		image, err := s.recovery.builder.RecoveryImage(ctx, row.SourceTable, row.After, false)
		if err != nil {
			return false, err
		}
		rows = append(rows, staged{object.object, rowKeyRecoveryRecord{Source: object.rule.Source, Image: image}})
	}
	if err := s.recovery.store.withState(ctx, func(tx *sql.Tx, state *rowKeyRecoveryState) error {
		if state.Phase != "snapshot" {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery snapshot is not collecting")
		}
		for _, row := range rows {
			state.NewRows++
			if err := s.recovery.store.putRow(ctx, tx, "new", row.object, recoveryRowID(state.NewRows), row.record); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return false, err
	}
	s.watermark = recoveryCheckpoint(txn)
	return true, nil
}

func (r *rowKeyRecovery) snapshot(ctx context.Context, cfg oraclelogminer.Config) error {
	cfg.Stream = nil
	for {
		state, _, err := r.store.load(ctx)
		if err != nil {
			return err
		}
		start := state.SnapshotStart
		if !state.SamePoint {
			start, err = oraclelogminer.PrepareSnapshot(ctx, cfg.SnapshotDB, cfg.PDB, cfg.Tables, r.store.o.SnapshotLookback, oraclelogminer.FlashbackOn)
			if err != nil {
				return err
			}
			log.Warn("external source row identity recovery cannot certify continuity; it retires old live IDs and inserts fresh IDs",
				zap.String("applier", r.store.o.ApplierName), zap.String("recoveryID", state.ID))
		}
		if err := r.store.withState(ctx, func(tx *sql.Tx, state *rowKeyRecoveryState) error {
			state.SnapshotStart, state.NewRows = start, 0
			return r.store.clearRows(ctx, tx, "new")
		}); err != nil {
			return err
		}
		staging := &rowKeyRecoverySnapshotSink{recovery: r, watermark: start, old: state.Old}
		err = r.source(ctx, cfg, start, staging)
		if !staging.ready && err == nil {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery snapshot stopped without its completion boundary")
		}
		if staging.ready {
			return nil
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if !state.SamePoint || !oraclelogminer.RecoverySnapshotExpired(err) {
			return err
		}
		// A dead historical MVCC/UNDO image cannot be combined with a fresh
		// scan. Nothing has touched the business tables: discard only staging
		// and explicitly downgrade identity continuity for the replacement.
		if err := r.store.withState(ctx, func(_ *sql.Tx, state *rowKeyRecoveryState) error {
			state.SamePoint = false
			state.SnapshotStart = externalsource.Checkpoint{}
			return nil
		}); err != nil {
			return err
		}
	}
}

type rowKeyRecoverySpoolSink struct {
	recovery   *rowKeyRecovery
	checkpoint atomic.Pointer[externalsource.Checkpoint]
	mu         sync.Mutex
	live       atomic.Pointer[externalsource.Applier]
	ready      chan struct{}
	once       sync.Once
}

func (s *rowKeyRecoverySpoolSink) Watermark() externalsource.Checkpoint {
	if live := s.live.Load(); live != nil {
		return live.Watermark()
	}
	return *s.checkpoint.Load()
}

func (s *rowKeyRecoverySpoolSink) Persisted() externalsource.Checkpoint {
	if live := s.live.Load(); live != nil {
		return live.Persisted()
	}
	return *s.checkpoint.Load()
}

func (s *rowKeyRecoverySpoolSink) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if live := s.live.Load(); live != nil {
		return live.Apply(ctx, txn)
	}
	if txn.Snapshot || len(txn.Undecoded) != 0 {
		return false, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery requires fully decoded private source transactions")
	}
	checkpoint := recoveryCheckpoint(txn)
	if txn.CommitSeq <= s.Watermark().CommitSeq {
		return false, nil
	}
	if checkpoint.CommitSeq != txn.CommitSeq {
		return false, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery cannot spool a held source checkpoint")
	}
	if err := s.recovery.store.withState(ctx, func(tx *sql.Tx, state *rowKeyRecoveryState) error {
		if state.Phase != "plan" && state.Phase != "apply" && state.Phase != "verify" && state.Phase != "catchup" {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery spool is no longer active")
		}
		if err := s.recovery.store.putRow(ctx, tx, "log", "", recoveryRowID(txn.CommitSeq), rowKeyRecoveryRecord{Txn: txn}); err != nil {
			return err
		}
		state.Captured = checkpoint
		state.LogRows++
		return nil
	}); err != nil {
		return false, err
	}
	s.checkpoint.Store(&checkpoint)
	s.once.Do(func() { close(s.ready) })
	return true, nil
}

type rowKeyRecoveryCheckpoint struct{ recovery *rowKeyRecovery }

func (s rowKeyRecoveryCheckpoint) Load(ctx context.Context) (externalsource.Checkpoint, bool, error) {
	state, found, err := s.recovery.store.load(ctx)
	return state.Applied, found, err
}

func (s rowKeyRecoveryCheckpoint) Save(ctx context.Context, checkpoint externalsource.Checkpoint) error {
	return s.recovery.store.withState(ctx, func(_ *sql.Tx, state *rowKeyRecoveryState) error {
		if checkpoint.CommitSeq < state.Applied.CommitSeq || checkpoint.CommitSeq > state.Captured.CommitSeq {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery checkpoint exceeds its durable incremental spool")
		}
		state.Applied = checkpoint
		return nil
	})
}

func (r *rowKeyRecovery) catchup(ctx context.Context, sink externalsource.DMLSink) error {
	store := rowKeyRecoveryCheckpoint{recovery: r}
	initial := false
	applier, start, err := externalsource.NewApplier(ctx, externalsource.ApplierConfig{
		Name: r.store.o.ApplierName, InitialSnapshot: &initial, MaxInflightTxns: 1,
	}, sink, r.builder, store)
	if err != nil {
		return err
	}
	cursor := recoveryRowID(start.CommitSeq)
	for {
		rows, err := r.store.readRows(ctx, "log", "", cursor, rowKeyIdentityBatch)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			if row.Record.Txn == nil {
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery incremental spool is incomplete")
			}
			if _, err := applier.Apply(ctx, row.Record.Txn); err != nil {
				return err
			}
			if err := waitRecoveryFlush(ctx, applier); err != nil {
				return err
			}
			if err := store.Save(ctx, applier.Watermark()); err != nil {
				return err
			}
			cursor = row.ID
		}
	}
	return nil
}

func (r *rowKeyRecovery) publish(ctx context.Context) error {
	tx, err := r.store.db.BeginTx(ctx, nil)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "begin row identity recovery publication")
	}
	defer tx.Rollback()
	state, found, err := r.store.loadTx(ctx, tx, true)
	if err != nil {
		return err
	}
	if !found || state.Phase != "catchup" || state.Applied != state.Captured || state.Completed != state.Planned {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery cannot publish incomplete snapshot or incremental coverage")
	}
	old, found, err := r.formal.LoadTx(ctx, tx)
	if err != nil {
		return err
	}
	if !found || old != state.Old {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery original checkpoint changed while writes were fenced")
	}
	if err := r.formal.SaveTx(ctx, tx, state.Applied); err != nil {
		return err
	}
	o := r.store.o
	ledger := o.target().quote(o.CheckpointSchema, "external_source_row_key_deletes")
	for _, applier := range []string{o.ApplierName, r.ledgerName} {
		if _, err := tx.ExecContext(ctx, o.target().rebind("DELETE FROM "+ledger+" WHERE applier_name = ?"), applier); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "retire completed row identity replay choices")
		}
	}
	for _, query := range []string{
		"DELETE FROM " + r.recovery.objectsTable + " WHERE applier_name = ?",
	} {
		if _, err := tx.ExecContext(ctx, o.target().rebind(query), o.ApplierName); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "retire completed row identity recovery replay state")
		}
	}
	if _, err := tx.ExecContext(ctx, o.target().rebind("DELETE FROM "+r.recovery.table+" WHERE applier_name = ? AND source_id = ?"), o.ApplierName, o.SourceID); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "complete row identity schema recovery")
	}
	state.Phase = "done"
	if err := r.store.putState(ctx, tx, state, false); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "publish row identity recovery")
	}
	for _, object := range r.objects {
		object.SetRecoveryGuard(nil)
	}
	r.recovery.pending, r.recovery.objects = false, nil
	r.store.o.rowKeyRecovery = false
	if r.completed != nil {
		close(r.completed)
	}
	log.Info("external source row identity recovery completed",
		zap.String("applier", o.ApplierName), zap.String("recoveryID", state.ID),
		zap.Bool("sameCheckpointImage", state.SamePoint), zap.Uint64("plannedRows", state.Planned),
		zap.Uint64("snapshotRows", state.NewRows), zap.Stringer("checkpointPosition", state.Applied.Position))
	return nil
}

func runRowKeyRecovery(ctx context.Context, r *rowKeyRecovery, cfg oraclelogminer.Config, sink pipelineSink) error {
	if len(cfg.Views) != 0 || cfg.Datafile != nil || cfg.Resnapshot != nil {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("row identity recovery adapter only supports raw Oracle tables")
	}
	for _, table := range cfg.Snapshot {
		if table.Query != "" || len(table.Extra) != 0 {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("row identity recovery cannot certify computed snapshot queries")
		}
	}
	if cfg.SnapshotDB == nil {
		cfg.SnapshotDB = cfg.DB
	}
	cfg.Flashback = oraclelogminer.FlashbackOn
	cfg.SnapshotParallel.Progress = nil
	cfg.SnapshotParallel.Workers = 1
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	g, work := errgroup.WithContext(ctx)
	g.Go(func() error { return sink.Run(work) })
	g.Go(func() error {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-work.Done():
				return nil
			case <-r.completed:
				return nil
			case <-ticker.C:
				if err := r.store.withState(work, func(_ *sql.Tx, _ *rowKeyRecoveryState) error { return nil }); err != nil {
					return err
				}
			}
		}
	})
	// Join every worker before returning: no old spool or sink may outlive
	// publication and start writing under the next ordinary runtime.
	result := r.run(work, cfg, sink)
	expectedShutdown := result == nil && work.Err() == nil
	cancel()
	sink.Close()
	background := g.Wait()
	if result != nil {
		return result
	}
	if expectedShutdown && errors.Is(background, context.Canceled) {
		return nil
	}
	return background
}

func (r *rowKeyRecovery) run(ctx context.Context, cfg oraclelogminer.Config, sink pipelineSink) (result error) {
	state, _, err := r.store.load(ctx)
	if err != nil {
		return err
	}
	if state.Phase == "old" {
		if err := r.stageTargets(ctx); err != nil {
			return err
		}
		state.Phase = "snapshot"
	}
	if state.Phase == "snapshot" {
		if err := r.snapshot(ctx, cfg); err != nil {
			return err
		}
	}
	state, _, err = r.store.load(ctx)
	if err != nil {
		return err
	}
	spool := &rowKeyRecoverySpoolSink{recovery: r, ready: make(chan struct{})}
	spool.checkpoint.Store(&state.Captured)
	captureCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	var sourceErr error
	go func() {
		sourceErr = r.source(captureCtx, cfg, state.Captured, spool)
		close(done)
		stop()
	}()
	defer func() {
		stop()
		<-done
		if errors.Is(result, context.Canceled) && sourceErr != nil {
			result = sourceErr
		}
	}()
	// This is required on catchup restart too: durable target staging alone
	// cannot certify that the native source can continue beyond its frontier.
	select {
	case <-spool.ready:
	case <-done:
		var lost *oraclelogminer.PositionLost
		var unavailable *oraclelogminer.RedoUnavailable
		if state.Phase == "plan" && state.SamePoint && (errors.As(sourceErr, &lost) || errors.As(sourceErr, &unavailable)) {
			if err := r.store.withState(ctx, func(tx *sql.Tx, state *rowKeyRecoveryState) error {
				state.SamePoint, state.Phase = false, "snapshot"
				state.NewRows, state.LogRows = 0, 0
				state.SnapshotStart = externalsource.Checkpoint{}
				for _, kind := range []string{"new", "log"} {
					if err := r.store.clearRows(ctx, tx, kind); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				return err
			}
			return r.run(ctx, cfg, sink)
		}
		if sourceErr == nil {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery capture stopped without replay coverage")
		}
		return sourceErr
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	if state.Phase != "catchup" {
		switch state.Phase {
		case "plan":
			if err := r.plan(captureCtx); err != nil {
				return err
			}
			fallthrough
		case "apply":
			if err := r.applyPlan(captureCtx, sink); err != nil {
				return err
			}
			fallthrough
		case "verify":
			if err := r.verify(captureCtx); err != nil {
				return err
			}
		default:
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("unknown row identity recovery phase")
		}
		if err := r.phase(captureCtx, "catchup"); err != nil {
			return err
		}
	}
	if err := r.catchup(captureCtx, sink); err != nil {
		return err
	}
	// Keep the same private capture and journal alive. Briefly serialize its
	// delivery while draining the final spool suffix and atomically switching
	// its downstream; no stop/reopen gap is introduced at publication.
	var live *externalsource.Applier
	if err := func() error {
		spool.mu.Lock()
		defer spool.mu.Unlock()
		if err := r.catchup(captureCtx, sink); err != nil {
			return err
		}
		if err := r.publish(captureCtx); err != nil {
			return err
		}
		o := r.store.o
		r.builder.SetRowKeyLedger(newTargetRowKeyLedger(r.store.db, o.target(), o.CheckpointSchema, o.ApplierName, false))
		formal := r.formal

		initial := false
		live, _, err = externalsource.NewApplier(captureCtx, externalsource.ApplierConfig{
			Name: o.ApplierName, InitialSnapshot: &initial, MaxInflightTxns: o.MaxInflightTxns,
			MaxInflightBytes: o.MaxInflightBytes, CheckpointInterval: o.CheckpointInterval, ProgressInterval: o.ProgressInterval,
		}, sink, r.builder, formal)
		if err != nil {
			return err
		}
		spool.live.Store(live)
		return nil
	}(); err != nil {
		return err
	}
	loopCtx, stopLoop := context.WithCancel(captureCtx)
	checkpointDone := make(chan error, 1)
	go func() {
		err := live.RunCheckpointLoop(loopCtx)
		checkpointDone <- err
		stop()
	}()
	<-done
	stopLoop()
	checkpointErr := <-checkpointDone
	if sourceErr != nil && !errors.Is(sourceErr, context.Canceled) {
		return sourceErr
	}
	if checkpointErr != nil && !errors.Is(checkpointErr, context.Canceled) {
		return checkpointErr
	}
	return sourceErr
}
