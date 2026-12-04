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
	"time"
)

// SnapshotPacer spaces the work of the serial snapshot queue. A zero value
// keeps the original unthrottled behavior.
type SnapshotPacer struct {
	BatchPause  time.Duration
	ObjectPause time.Duration
	Runtime     *RuntimePolicies
}

// AfterBatch waits after a snapshot batch reached the target.
func (p SnapshotPacer) AfterBatch(ctx context.Context) error {
	if p.Runtime != nil {
		return WaitPolicy(ctx, func() time.Duration { batch, _ := p.Runtime.Current().Policy.SnapshotPauses(); return batch })
	}
	return Wait(ctx, p.BatchPause)
}

// BetweenObjects waits before the snapshot queue starts its next table or
// View.
func (p SnapshotPacer) BetweenObjects(ctx context.Context) error {
	if p.Runtime != nil {
		return WaitPolicy(ctx, func() time.Duration { _, object := p.Runtime.Current().Policy.SnapshotPauses(); return object })
	}
	return Wait(ctx, p.ObjectPause)
}

// Wait is a context-aware pause used by bounded source work queues.
func Wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// SnapshotParallel configures a snapshot that reads its objects in slices on
// several sessions at once.
type SnapshotParallel struct {
	// Workers is how many sessions read slices at once; 1 or less keeps the
	// serial snapshot.
	Workers int
	// Slices is how many slices an object is read in, 0 for twice Workers.
	Slices int
	// MinRows is the fewest rows of the table that bounds the slices of an
	// object for it to be sliced; a smaller one is read whole, in one slice,
	// still in parallel with the others.
	MinRows int64
	// SliceRows, when above 0, pages the slices of a View keyed by row hash
	// (watermark): each page the next SliceRows values of the column of the
	// base table the slices are bounded by, read by its index, so that each
	// query reads as few rows as a fast plan serves.
	SliceRows int64
	// Progress, when set, keeps the progress of each object of a parallel
	// snapshot, which a restart resumes object by object: the snapshot
	// plans and reads every object on its own, so that one slow object
	// holds back no other. Without it the objects are all planned first.
	Progress SnapshotProgressStore
}

// SnapshotProgressStore keeps, in the target, the progress records of a
// parallel snapshot: which objects are done, and the plans and the slices
// done of those being read. A record is saved before the batches whose
// checkpoint names it are written, and never changes after.
type SnapshotProgressStore interface {
	// Next returns an id after those of every record kept.
	Next(ctx context.Context) (uint64, error)
	// Save keeps a record, durably.
	Save(ctx context.Context, id uint64, data []byte) error
	// Load returns a record, nil when there is none.
	Load(ctx context.Context, id uint64) ([]byte, error)
	// Clear drops the records but keep, which a snapshot that resumes from
	// it needs, and every record when keep is 0.
	Clear(ctx context.Context, keep uint64) error
}

// SnapshotProgressPruner can retire immutable records strictly older than the
// durable source checkpoint's record. Watermarks alone do not authorize pruning.
type SnapshotProgressPruner interface {
	PruneBefore(ctx context.Context, record uint64) error
}
