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

package externalsource

import (
	"context"
	"database/sql"
	"math"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

// DMLSink is the subset of the TiCDC sink used by the applier.
type DMLSink interface {
	AddDMLEvent(event *commonEvent.DMLEvent)
}

// TargetWriteGuard validates a MySQL-compatible target inside its write transaction.
// It must be safe to repeat and hold any required metadata locks until commit.
type TargetWriteGuard func(context.Context, *sql.Tx) error

// ApplierConfig configures an Applier.
type ApplierConfig struct {
	// TargetWriteGuard selects an immutable guard for a resolved target. A nil
	// selection preserves ordinary writes. Guards are local, never serialized.
	TargetWriteGuard func(schema, table string) TargetWriteGuard
	RuntimePolicies  *RuntimePolicies
	// AtomicApply, when set, durably writes a whole source transaction before
	// advancing progress. It owns mapping and validation and must return only
	// after COMMIT (or after proving a matching prior COMMIT). Events are not
	// submitted to the asynchronous, table-partitioned sink in this mode.
	AtomicApply   func(context.Context, *Txn) error
	Name          string
	CounterSchema string
	// InitialSnapshot overrides checkpoint-based detection when source setup
	// persists its starting position before constructing the applier.
	InitialSnapshot *bool
	// MaxInflightTxns bounds registered but not yet checkpointed transactions.
	MaxInflightTxns int
	// MaxInflightBytes bounds the bytes of the events handed to the sink but
	// not yet flushed; 0 does not bound them.
	MaxInflightBytes int64
	// CheckpointInterval is how often an advanced watermark is persisted.
	CheckpointInterval time.Duration
	// ProgressInterval is how often a summary of the applied work is logged
	// while there is any; 0 disables it.
	ProgressInterval time.Duration
}

// ApplyStats are cumulative applier counters.
type ApplyStats struct {
	Applied uint64
	Skipped uint64
	Events  uint64
	// Rows were handed to the sink, Written were flushed by it.
	Rows    uint64
	Written uint64
	// SnapshotRows and SnapshotWritten are the part of Rows and Written
	// that snapshot batches hold; the rest are source changes.
	SnapshotRows    uint64
	SnapshotWritten uint64
}

// Applier feeds committed source transactions into a TiCDC sink and keeps a
// durable checkpoint that only covers flushed transactions.
//
// Without AtomicApply, every event is written in safe mode (REPLACE / delete + replace), so any
// suffix after the durable checkpoint can be replayed after a crash without
// duplicate-key failures. Apply must be called from one goroutine, in source
// commit order.
type Applier struct {
	initialSnapshot bool
	streamingTables map[string]bool
	cfg             ApplierConfig
	sink            DMLSink
	builder         *Builder
	store           CheckpointStore
	progress        *Progress

	// accepted is the CommitSeq of the newest transaction handed to the
	// sink, or of the durable checkpoint at startup. Older transactions are
	// replays and are skipped.
	accepted uint64
	// appliedSeq orders target batches independently of source positions:
	// derived View results may arrive without another source transaction.
	appliedSeq uint64
	// counters of Stats, also read by the checkpoint loop
	applied, skipped, events, rows, written atomic.Uint64
	snapshotRows, snapshotWritten           atomic.Uint64
	// Latency of the latest confirmed sink batch, including its queue wait.
	lastSinkLatencyNS atomic.Int64
	// objects counts the rows the sink wrote per target table, for the
	// progress line the management page splits by object.
	objects *objectWritten
	// snapshotting is set while the transactions handed in are batches of
	// the initial snapshot.
	snapshotting     atomic.Bool
	incrementalStart atomic.Pointer[selfHealBoundary]
	snapshotEpoch    atomic.Uint64
	// Odd versions cover submission; an even version is comparable only once
	// the last write is flushed and its source boundary is durable. Heartbeats
	// do not invalidate a long comparison when no target rows changed.
	comparisonVersion atomic.Uint64
	comparisonWrite   atomic.Pointer[comparisonBoundary]
	// persisted is the checkpoint the store holds.
	persisted atomic.Pointer[Checkpoint]
}

type selfHealBoundary struct{ receipt, checkpoint uint64 }

type comparisonBoundary struct {
	receipt, checkpoint uint64
	held                bool
}

// TxnSink receives committed source transactions in commit order. The
// Applier implements it; a transforming stage, such as a materialized View,
// wraps it.
type TxnSink interface {
	// Apply hands one transaction over and reports whether it was new.
	Apply(ctx context.Context, txn *Txn) (bool, error)
	// Watermark is the newest checkpoint covered by flushed transactions.
	Watermark() Checkpoint
}

// DerivedTxnSink also accepts results of already accepted source work. All
// Apply and ApplyDerived calls must be serialized. A derived batch keeps a
// real source checkpoint and must have replayable row identities, just as
// a source transaction does; its returned sequence only tracks target writes.
type DerivedTxnSink interface {
	TxnSink
	ApplyDerived(ctx context.Context, txn *Txn) (uint64, error)
	AppliedSeq() uint64
}

var _ DerivedTxnSink = (*Applier)(nil)

// NewApplier creates an applier and loads its durable checkpoint.
func NewApplier(ctx context.Context, cfg ApplierConfig, sink DMLSink, builder *Builder, store CheckpointStore) (*Applier, Checkpoint, error) {
	if cfg.CheckpointInterval <= 0 {
		cfg.CheckpointInterval = time.Second
	}
	start, ok, err := store.Load(ctx)
	if err != nil {
		return nil, Checkpoint{}, err
	}
	log.Info("external source applier loaded checkpoint",
		zap.String("applier", cfg.Name), zap.Bool("found", ok),
		zap.Stringer("position", start.Position), zap.Uint64("commitSeq", start.CommitSeq),
		zap.String("sourceCommitID", start.SourceCommitID))
	a := &Applier{
		cfg:        cfg,
		sink:       sink,
		builder:    builder,
		store:      store,
		progress:   NewProgress(start, cfg.MaxInflightTxns, cfg.MaxInflightBytes),
		accepted:   start.CommitSeq,
		appliedSeq: start.CommitSeq,
		objects:    newObjectWritten(),
	}
	a.initialSnapshot = !ok
	if cfg.InitialSnapshot != nil {
		a.initialSnapshot = *cfg.InitialSnapshot
	}
	a.streamingTables = map[string]bool{}
	a.persisted.Store(&start)
	return a, start, nil
}

// Persisted returns the checkpoint the store holds: a restart resumes there.
// A source that tells its server which positions it no longer needs, such as
// PostgreSQL logical replication, must not tell it about later ones.
func (a *Applier) Persisted() Checkpoint { return *a.persisted.Load() }

// Flushed returns the target batch sequence of the last transaction the sink flushed
// together with every one handed in before it: the target holds their rows,
// whichever order the sink wrote its events in.
func (a *Applier) Flushed() uint64 { return a.progress.Flushed() }

// Accepted returns the CommitSeq of the newest accepted transaction.
func (a *Applier) Accepted() uint64 { return a.accepted }

// AppliedSeq is the target batch sequence of the last successful submission.
// Unlike Accepted it advances for derived results at the same source position.
func (a *Applier) AppliedSeq() uint64 { return a.appliedSeq }

// Stats returns cumulative counters.
func (a *Applier) Stats() ApplyStats {
	return ApplyStats{
		Applied: a.applied.Load(), Skipped: a.skipped.Load(), Events: a.events.Load(),
		Rows: a.rows.Load(), Written: a.written.Load(),
		SnapshotRows: a.snapshotRows.Load(), SnapshotWritten: a.snapshotWritten.Load(),
	}
}

// Apply hands one committed transaction to the sink. It returns false when the
// transaction is at or behind the accepted position and was skipped.
func (a *Applier) Apply(ctx context.Context, txn *Txn) (bool, error) {
	if txn.CommitSeq <= a.accepted {
		if txn.Snapshot {
			if err := a.builder.observeIdentitySnapshot(ctx, txn); err != nil {
				return false, err
			}
		}
		a.skipped.Add(1)
		return false, nil
	}
	if _, err := a.apply(ctx, txn); err != nil {
		return false, err
	}
	a.accepted = txn.CommitSeq
	return true, nil
}

// ApplyDerived writes a result without inventing a source transaction or
// changing replay de-duplication. Checkpoint may advance only over work the
// transforming stage has completed; the usual flush callbacks still gate it.
func (a *Applier) ApplyDerived(ctx context.Context, txn *Txn) (uint64, error) {
	if txn.Checkpoint == nil || txn.Checkpoint.CommitSeq > txn.CommitSeq || txn.CommitSeq > a.accepted {
		return 0, errors.ErrExternalSourceFeed.GenWithStackByArgs("derived result must carry a checkpoint of accepted source work")
	}
	return a.apply(ctx, txn)
}

func (a *Applier) apply(ctx context.Context, txn *Txn) (uint64, error) {
	if a.appliedSeq == math.MaxUint64 {
		return 0, errors.ErrExternalSourceFeed.GenWithStackByArgs("target batch sequence exhausted")
	}
	seq := max(a.appliedSeq+1, txn.CommitSeq)
	if len(txn.Rows) > 0 || txn.Snapshot {
		a.comparisonVersion.Add(1)
		defer a.comparisonVersion.Add(1)
		boundary := &comparisonBoundary{receipt: seq, checkpoint: txn.CommitSeq, held: txn.Checkpoint != nil}
		if last := a.comparisonWrite.Load(); last != nil && last.checkpoint >= boundary.checkpoint {
			boundary.checkpoint = last.checkpoint
			boundary.held = boundary.held || last.held
		}
		a.comparisonWrite.Store(boundary)
	}
	if txn.Snapshot {
		if !a.snapshotting.Swap(true) {
			a.snapshotEpoch.Add(1)
		}
		a.incrementalStart.Store(nil)
	} else {
		a.snapshotting.Store(false)
	}
	// Copy the envelope: View stages may retain the original transaction.
	copyTxn := *txn
	copyTxn.InitialSnapshot = a.initialSnapshot && txn.Snapshot
	for _, row := range txn.Rows {
		if a.streamingTables[normalizeIdent(row.SourceTable)] {
			copyTxn.InitialSnapshot = false
		}
	}
	var events []*commonEvent.DMLEvent
	if a.cfg.AtomicApply != nil {
		started := time.Now()
		if err := a.cfg.AtomicApply(ctx, &copyTxn); err != nil {
			return 0, err
		}
		if len(copyTxn.Rows) != 0 {
			a.lastSinkLatencyNS.Store(int64(time.Since(started)))
		}
	} else {
		var err error
		events, err = a.builder.build(ctx, &copyTxn, seq)
		if err != nil {
			return 0, err
		}
	}
	ckpt := Checkpoint{
		Position:       txn.Position,
		CommitSeq:      txn.CommitSeq,
		SourceCommitID: txn.SourceCommitID,
		CommitTime:     txn.CommitTime,
		GTIDCoverage:   txn.GTIDCoverage,
	}
	if txn.Checkpoint != nil {
		ckpt = *txn.Checkpoint
	}
	if !txn.Snapshot && ckpt.CommitSeq != 0 {
		a.incrementalStart.CompareAndSwap(nil, &selfHealBoundary{seq, ckpt.CommitSeq})
	}
	var bytes int64
	for _, ev := range events {
		bytes += ev.ApproximateSize
	}
	onFlush, err := a.progress.BeginTxn(ctx, seq, ckpt, len(events), bytes)
	if err != nil {
		return 0, err
	}
	// The keys of rows the transaction writes to tables keyed by
	// RowKeyColumn are pending until all its events are written.
	written := func() {}
	if a.builder != nil && a.builder.hasPending(seq) {
		if len(events) == 0 {
			a.builder.RowKeysWritten(seq)
		}
		var left atomic.Int64
		left.Store(int64(len(events)))
		written = func() {
			if left.Add(-1) == 0 {
				a.builder.RowKeysWritten(seq)
			}
		}
	}
	ordered, orderedMode := a.sink.(interface {
		SubmitOrdered(context.Context, *commonEvent.DMLEvent, uint64) error
	})
	if orderedMode && len(events) > 1 {
		return 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("cannot submit a split transaction to the ordered sink")
	}
	var rows uint64
	for _, ev := range events {
		if a.cfg.TargetWriteGuard != nil {
			name := ev.TableInfo.TableName
			if guard := a.cfg.TargetWriteGuard(name.Schema, name.Table); guard != nil {
				if ev.ExternalWrite == nil {
					ev.ExternalWrite = &commonEvent.ExternalWriteOptions{}
				}
				ev.ExternalWrite.BeforeWrite = guard
			}
		}
		// CommitTs < ReplicatingTs forces safe mode for this event.
		ev.ReplicatingTs = math.MaxUint64
		n := uint64(ev.Len())
		snapshot := txn.Snapshot
		ev.ExternalSnapshot = snapshot
		if a.cfg.CounterSchema != "" {
			ev.CommitCounter = &commonEvent.CommitCounter{Schema: a.cfg.CounterSchema, Applier: a.cfg.Name, Snapshot: snapshot}
		}
		submitted := time.Now()
		ev.AddPostFlushFunc(func() {
			a.lastSinkLatencyNS.Store(int64(time.Since(submitted)))
			if snapshot {
				a.snapshotWritten.Add(n)
			}
			a.written.Add(n)
			if info := ev.TableInfo; info != nil {
				a.objects.add(info.TableName.Schema, info.TableName.Table, n, snapshot)
			}
			written()
			onFlush()
		})
		rows += n
		if orderedMode {
			if err := ordered.SubmitOrdered(ctx, ev, txn.CommitSeq); err != nil {
				return 0, err
			}
		} else {
			a.sink.AddDMLEvent(ev)
		}
	}
	if a.cfg.AtomicApply != nil {
		rows = uint64(len(txn.Rows))
		a.written.Add(rows)
		if txn.Snapshot {
			a.snapshotWritten.Add(rows)
		}
	}
	if !txn.Snapshot {
		for _, row := range txn.Rows {
			a.streamingTables[normalizeIdent(row.SourceTable)] = true
		}
	}
	a.appliedSeq = seq
	a.applied.Add(1)
	a.events.Add(uint64(len(events)))
	a.rows.Add(rows)
	if txn.Snapshot {
		a.snapshotRows.Add(rows)
	}
	return seq, nil
}

// Snapshotting reports whether the last transaction handed in was a batch of
// the initial snapshot: while it is, the target tables hold part of the
// source rows only.
func (a *Applier) Snapshotting() bool { return a.snapshotting.Load() }

// SelfHealState permits automatic repair only after this run has observed
// incremental work and its boundary is durable. Epoch invalidates comparisons
// made before a new snapshot, even if that snapshot has since completed.
func (a *Applier) SelfHealState() (epoch uint64, ready bool) {
	epoch = a.snapshotEpoch.Load()
	boundary := a.incrementalStart.Load()
	ready = boundary != nil && !a.snapshotting.Load() && a.Flushed() >= boundary.receipt && a.Persisted().CommitSeq >= boundary.checkpoint
	return epoch, ready && epoch == a.snapshotEpoch.Load()
}

// SelfHealComparison returns a boundary only when target rows are fully covered
// by the persisted checkpoint. Call it again after comparison and require the
// same version; snapshot epochs alone cannot detect ordinary incremental DML.
// Held View output waits for a later checkpoint, including between derived
// batches whose rows have flushed but whose round is not yet published.
func (a *Applier) SelfHealComparison() (checkpoint Checkpoint, version uint64, ready bool) {
	version = a.comparisonVersion.Load()
	if version%2 != 0 {
		return Checkpoint{}, version, false
	}
	epoch, ready := a.SelfHealState()
	checkpoint = a.Persisted()
	if last := a.comparisonWrite.Load(); last != nil {
		ready = ready && a.Flushed() >= last.receipt && checkpoint.CommitSeq >= last.checkpoint &&
			(!last.held || checkpoint.CommitSeq > last.checkpoint)
	}
	return checkpoint, version, ready && epoch == a.snapshotEpoch.Load() && version == a.comparisonVersion.Load()
}

// MarkIncrementalResume is called before capture starts, after the source
// proves that its saved checkpoint resumes incremental work, with no initial
// or recovery snapshot pending. This also permits recovery of a capture that
// repeatedly fails before it can submit its first new transaction.
func (a *Applier) MarkIncrementalResume() {
	cp := a.Persisted()
	if cp.CommitSeq > 0 && a.accepted == cp.CommitSeq && a.appliedSeq == cp.CommitSeq {
		a.incrementalStart.CompareAndSwap(nil, &selfHealBoundary{checkpoint: cp.CommitSeq})
	}
}

// RunCheckpointLoop persists the watermark whenever it advances. On exit it
// makes a final best-effort save of everything already flushed.
func (a *Applier) RunCheckpointLoop(ctx context.Context) error {
	ticker := time.NewTicker(a.cfg.CheckpointInterval)
	defer ticker.Stop()
	var saved uint64
	report := a.progressReporter()
	save := func(ctx context.Context) error {
		ckpt, version, flushed := a.progress.checkpointState()
		if version == saved {
			return nil
		}
		if err := a.store.Save(ctx, ckpt); err != nil {
			return err
		}
		a.persisted.Store(&ckpt)
		if a.cfg.RuntimePolicies.DebugEnabled("checkpoint") {
			a.cfg.RuntimePolicies.DebugLog("checkpoint", "checkpoint persisted", map[string]any{"applier": a.cfg.Name, "commitSeq": ckpt.CommitSeq, "position": ckpt.Position, "flushedSeq": flushed, "version": version})
		}
		saved = version
		// no replay gives the transactions the checkpoint covers again
		if a.builder != nil {
			if err := a.builder.forgetRowKeys(ctx, ckpt.CommitSeq, flushed); err != nil {
				log.Warn("external source applier cannot drop row key ledger rows the checkpoint covers; they are dropped later",
					zap.String("applier", a.cfg.Name), zap.Error(err))
			}
		}
		return nil
	}
	var retry saveRetry
	for {
		select {
		case <-ctx.Done():
			finalCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := save(finalCtx); err != nil {
				log.Warn("external source applier final checkpoint save failed, the next start replays from the previous checkpoint",
					zap.String("applier", a.cfg.Name), zap.Error(err))
			}
			return context.Cause(ctx)
		case <-ticker.C:
			now := time.Now()
			if !retry.due(now) {
				report()
				continue
			}
			err := save(ctx)
			if err != nil && ctx.Err() != nil {
				continue
			}
			if err := retry.done(a.cfg.Name, a.cfg.CheckpointInterval, now, err); err != nil {
				return err
			}
			report()
		}
	}
}

// idleProgressInterval is how often an applier with nothing to write still
// logs its progress when its checkpoint moved: a reader of the log sees from
// it that a quiet stream is alive past a restart.
const idleProgressInterval = time.Minute

const (
	// checkpointSaveMaxBackoff caps the wait between two attempts to save a
	// checkpoint the store refused.
	checkpointSaveMaxBackoff = 30 * time.Second
	// checkpointSaveGiveUp is how long saving may fail in a row before the
	// pipeline fails: a target that short stalls keep busy recovers within
	// it, and a restart would replay and redo work that is already applied.
	checkpointSaveGiveUp = 10 * time.Minute
)

// saveRetry tracks a run of failed checkpoint saves. The checkpoint stays in
// memory while saves fail, and the next save that succeeds persists the
// latest one.
type saveRetry struct {
	since    time.Time
	failures int
	next     time.Time
	lastErr  error
}

func (r *saveRetry) due(now time.Time) bool { return !now.Before(r.next) }

// done records the result of an attempt made at now. It returns an error once
// saves have failed for checkpointSaveGiveUp.
func (r *saveRetry) done(name string, interval time.Duration, now time.Time, err error) error {
	if err == nil {
		if r.failures > 0 {
			log.Info("external source applier saves its checkpoint again",
				zap.String("applier", name), zap.Int("failedSaves", r.failures),
				zap.Duration("failedFor", now.Sub(r.since)), zap.NamedError("lastError", r.lastErr))
		}
		*r = saveRetry{}
		return nil
	}
	if r.failures == 0 {
		r.since = now
	}
	r.failures++
	r.lastErr = err
	failedFor := now.Sub(r.since)
	if failedFor >= checkpointSaveGiveUp {
		return errors.Annotatef(err, "checkpoint saves failed for %s", failedFor.Round(time.Second))
	}
	backoff := interval
	for i := 1; i < r.failures && backoff < checkpointSaveMaxBackoff; i++ {
		backoff *= 2
	}
	if backoff > checkpointSaveMaxBackoff {
		backoff = checkpointSaveMaxBackoff
	}
	r.next = now.Add(backoff)
	log.Warn("external source applier cannot save its checkpoint, it keeps the checkpoint and tries again",
		zap.String("applier", name), zap.Int("failedSaves", r.failures), zap.Duration("failedFor", failedFor),
		zap.Duration("retryIn", backoff), zap.Duration("giveUpAfter", checkpointSaveGiveUp), zap.Error(err))
	return nil
}

// progressReporter returns a function that logs, at most once per progress
// interval, what was applied since the previous report. An applier that only
// applies heartbeats reports once per idleProgressInterval, and only when
// they moved its checkpoint.
func (a *Applier) progressReporter() func() {
	if a.cfg.ProgressInterval <= 0 {
		return func() {}
	}
	last, since := a.Stats(), time.Now()
	logged, loggedPosition := time.Now(), ""
	return func() {
		window := time.Since(since)
		if window < a.cfg.ProgressInterval {
			return
		}
		now, inflight := a.Stats(), a.progress.Inflight()
		ckpt, _ := a.progress.Watermark()
		position := ""
		if !ckpt.Position.IsZero() {
			position = ckpt.Position.String()
		}
		if now.Rows == last.Rows && now.Written == last.Written && inflight == 0 &&
			!idleProgressDue(loggedPosition, position, time.Since(logged)) {
			// idle, or only heartbeats logged less than a minute ago
			last, since = now, time.Now()
			return
		}
		written := now.Written - last.Written
		snapshotWritten := now.SnapshotWritten - last.SnapshotWritten
		// The checkpoint moves past the snapshot before the sink writes its
		// last batches: only these counters tell snapshot rows from changes.
		log.Info("external source applier progress",
			zap.String("applier", a.cfg.Name), zap.Duration("window", window.Round(time.Second)),
			zap.Uint64("appliedTxns", now.Applied-last.Applied), zap.Uint64("queuedRows", now.Rows-last.Rows),
			zap.Uint64("writtenRows", written), zap.Float64("writtenRowsPerSecond", math.Round(float64(written)/window.Seconds()*10)/10),
			zap.Uint64("writtenSnapshotRows", snapshotWritten), zap.Uint64("writtenChangeRows", written-snapshotWritten),
			zap.Uint64("totalSnapshotRowsWritten", now.SnapshotWritten),
			zap.Uint64("totalChangeRowsWritten", now.Written-now.SnapshotWritten),
			zap.Uint64("backlogRows", a.Backlog()),
			zap.Duration("lastSinkLatency", time.Duration(a.lastSinkLatencyNS.Load())),
			zap.Uint64("events", now.Events-last.Events), zap.Uint64("skippedTxns", now.Skipped-last.Skipped),
			zap.Int("inflightTxns", inflight), zap.Stringer("checkpointPosition", ckpt.Position),
			zap.String("checkpointCommitID", ckpt.SourceCommitID), zap.String("checkpointCommitTime", ckpt.CommitTime),
			zap.String("totalWrittenByObject", a.objects.json()))
		last, since = now, time.Now()
		logged, loggedPosition = time.Now(), position
	}
}

// idleProgressDue reports whether an idle applier logs its progress: its
// checkpoint moved since the previous report, at least idleProgressInterval
// ago.
func idleProgressDue(loggedPosition, position string, sinceLogged time.Duration) bool {
	return position != "" && position != loggedPosition && sinceLogged >= idleProgressInterval
}

// Backlog is how many rows the applier handed to the sink and the sink has
// not written yet.
func (a *Applier) Backlog() uint64 {
	written, rows := a.written.Load(), a.rows.Load()
	if written >= rows {
		return 0
	}
	return rows - written
}

// Watermark returns the newest checkpoint covered by flushed transactions.
func (a *Applier) Watermark() Checkpoint {
	ckpt, _ := a.progress.Watermark()
	return ckpt
}
