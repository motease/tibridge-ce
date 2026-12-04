// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// ReadOnlyGTIDIdle synchronously commits time-only target work at an already
// acknowledged, verified source checkpoint. It must fence/check that receipt,
// preserve the entire checkpoint, and atomically commit its clock state with its
// results. Returning nil means durable completion, not asynchronous admission.
// It must not call back into this capture/delivery loop.
type ReadOnlyGTIDIdle func(context.Context, ReadOnlyCheckpoint) error

type readOnlyIdleSpec struct {
	apply    ReadOnlyGTIDIdle
	interval time.Duration
}

func readOnlyIdleOptions(idle ReadOnlyGTIDIdle, interval time.Duration) (*readOnlyIdleSpec, error) {
	if idle == nil && interval == 0 {
		return nil, nil
	}
	if idle == nil || interval <= 0 {
		return nil, errUnsupported("read-only idle delivery requires a callback and positive interval")
	}
	return &readOnlyIdleSpec{apply: idle, interval: interval}, nil
}

// RunReadOnlySnapshotWithIdle adds serialized time-only delivery after the
// publication owner has durably acknowledged the complete common baseline.
// The initial background capture only spools transactions; it never runs idle.
func RunReadOnlySnapshotWithIdle(ctx context.Context, cfg Config, limits ReadOnlySnapshotLimits,
	publish func(context.Context, *ReadOnlySnapshot) error, apply ReadOnlyGTIDApply,
	idle ReadOnlyGTIDIdle, interval time.Duration,
) error {
	if publish == nil || apply == nil {
		return errUnsupported("read-only snapshot handoff requires publication and durable transaction owners")
	}
	spec, err := readOnlyIdleOptions(idle, interval)
	if err != nil {
		return err
	}
	cfg.readOnlyIdle = spec
	_, err = collectReadOnlySnapshot(ctx, cfg, limits, publish, apply)
	return err
}

// ResumeReadOnlySnapshotWithIdle starts idle only after the actual continuation
// dump has verified the persisted full checkpoint. No new GTID is necessary.
func ResumeReadOnlySnapshotWithIdle(ctx context.Context, cfg Config, checkpoint ReadOnlyCheckpoint,
	apply ReadOnlyGTIDApply, idle ReadOnlyGTIDIdle, interval time.Duration,
) error {
	if apply == nil {
		return errUnsupported("read-only resume requires a durable transaction owner")
	}
	spec, err := readOnlyIdleOptions(idle, interval)
	if err != nil {
		return err
	}
	if _, err := checkpoint.validate(cfg.ServerUUID); err != nil {
		return err
	}
	seen, err := parseWatermark(checkpoint.GTIDs)
	if err != nil {
		return err
	}
	cfg.readOnlyIdle = spec
	sink := &readOnlyResumeSink{seen: seen, apply: apply, idle: newReadOnlyIdleState(checkpoint, spec)}
	err = runReadOnlyCheckpointStream(ctx, cfg, checkpoint, sink)
	if err == nil {
		return ctx.Err()
	}
	return err
}

// State is owned by the one synchronous delivery goroutine, never the initial
// capture goroutine. Timer scheduling is ephemeral; durable clock policy and
// completion belong to the target owner. Real transactions do not postpone it.
type readOnlyIdleState struct {
	point ReadOnlyCheckpoint
	spec  *readOnlyIdleSpec
	next  time.Time
}

func newReadOnlyIdleState(point ReadOnlyCheckpoint, spec *readOnlyIdleSpec) *readOnlyIdleState {
	if spec == nil {
		return nil
	}
	return &readOnlyIdleState{point: point, spec: spec, next: time.Now().Add(spec.interval)}
}

func (s *readOnlyIdleState) applied(txn *externalsource.Txn, after string) {
	if s == nil || txn.SourceCommitID == "" {
		return // Heartbeats must not create a newer physical/GTID checkpoint.
	}
	s.point.GTIDs, s.point.Position = after, txn.Position
}

func (s *readOnlyIdleState) tick(ctx context.Context, runtime *readOnlyRuntime) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s == nil || time.Now().Before(s.next) {
		return nil
	}
	if runtime == nil {
		return errUnsupported("read-only idle delivery requires the verified runtime guard")
	}
	// The due/sticky check is at actual delivery, after all earlier target work.
	// check releases its cancelable gate before entering the owner callback.
	if _, err := runtime.check(ctx, false); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.spec.apply(ctx, s.point); err != nil {
		return err
	}
	s.next = time.Now().Add(s.spec.interval)
	return nil
}

// Called only from source.stream's main loop, after the actual prefix proof and
// after all transactions/frontier validation of the preceding physical event.
// A rotated file must acquire its accepted prefix seal before becoming eligible.
// pending() is not suitable: quiet, unchanged checkpoints are eligible too.
func readOnlyIdleEligible(asm *assembler, f *flow) bool {
	return asm.group == nil && asm.prefix != nil && asm.endSeal != "" && !f.behind()
}

func replayReadOnlyGTIDsWithIdle(ctx context.Context, queue *snapshotQueue, point ReadOnlyCheckpoint,
	apply ReadOnlyGTIDApply, spec *readOnlyIdleSpec, runtime *readOnlyRuntime,
) error {
	if spec == nil {
		return replayReadOnlyGTIDs(ctx, queue, point.GTIDs, apply)
	}
	seen, err := parseWatermark(point.GTIDs)
	if err != nil {
		return err
	}
	sink := &readOnlyResumeSink{seen: seen, apply: apply, idle: newReadOnlyIdleState(point, spec)}
	return replayReadOnlyIdle(ctx, queue, sink, runtime)
}

func replayReadOnlyIdle(ctx context.Context, queue *snapshotQueue, sink *readOnlyResumeSink, runtime *readOnlyRuntime) error {
	for {
		// Check before every dequeue, not only when empty: sustained traffic must
		// not starve clock work. All queue records are complete transactions.
		if err := sink.idle.tick(ctx, runtime); err != nil {
			return err
		}
		txn, err := queue.next()
		if err != nil {
			return err
		}
		if txn == nil {
			timer := time.NewTimer(time.Until(sink.idle.next))
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-queue.ready:
			case <-timer.C:
			}
			timer.Stop()
			continue // ready may be stale; always recheck the actual queue.
		}
		if _, err := sink.Apply(ctx, txn); err != nil {
			return err
		}
	}
}
