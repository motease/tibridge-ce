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
	"sync"
	"sync/atomic"

	"golang.org/x/sync/semaphore"
)

// Checkpoint is the durable resume point: every source transaction at or
// before it has been written to the target.
type Checkpoint struct {
	Position       Position
	CommitSeq      uint64
	SourceCommitID string
	CommitTime     string
	// GTIDCoverage is populated only by MySQL failover checkpoints.
	GTIDCoverage string `json:",omitempty"`
}

type txnState struct {
	// seq orders target batches, independently of the source checkpoint.
	seq       uint64
	ckpt      Checkpoint
	remaining atomic.Int32
	done      bool
	// weight is what the transaction holds of the byte budget.
	weight int64
}

// Progress tracks in-flight transactions and computes the low watermark: the
// newest transaction such that it and every earlier transaction are flushed.
// The sink writes events concurrently, so completion order differs from
// commit order; the watermark never passes an unflushed transaction.
//
// Progress also provides back-pressure: at most maxInflight transactions may
// be registered but not yet covered by the watermark, and the transactions not
// yet flushed hold at most maxBytes bytes, or are a single larger one.
type Progress struct {
	slots    chan struct{}
	bytes    *semaphore.Weighted
	maxBytes int64

	mu        sync.Mutex
	pending   []*txnState
	watermark Checkpoint
	version   uint64
	// flushed is the target batch sequence of the last transaction flushed
	// with every one registered before it.
	flushed uint64
}

// NewProgress creates a tracker starting from a durable checkpoint; maxBytes 0
// does not bound the bytes in flight.
func NewProgress(start Checkpoint, maxInflight int, maxBytes int64) *Progress {
	if maxInflight <= 0 {
		maxInflight = 4096
	}
	p := &Progress{slots: make(chan struct{}, maxInflight), watermark: start, maxBytes: maxBytes}
	if maxBytes > 0 {
		p.bytes = semaphore.NewWeighted(maxBytes)
	}
	return p
}

// Begin registers a transaction with n events of the given bytes and returns
// the callback to run once per flushed event. Transactions must be registered
// in commit order. Begin blocks while an in-flight limit is reached.
func (p *Progress) Begin(ctx context.Context, ckpt Checkpoint, n int, bytes int64) (func(), error) {
	return p.BeginTxn(ctx, ckpt.CommitSeq, ckpt, n, bytes)
}

// BeginTxn registers target batch seq, whose source checkpoint ckpt may be
// held back. Derived batches can share a source checkpoint.
func (p *Progress) BeginTxn(ctx context.Context, seq uint64, ckpt Checkpoint, n int, bytes int64) (func(), error) {
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	st := &txnState{seq: seq, ckpt: ckpt}
	if p.bytes != nil && bytes > 0 {
		st.weight = min(bytes, p.maxBytes)
		if err := p.bytes.Acquire(ctx, st.weight); err != nil {
			<-p.slots
			return nil, context.Cause(ctx)
		}
	}
	st.remaining.Store(int32(n))
	p.mu.Lock()
	p.pending = append(p.pending, st)
	p.mu.Unlock()
	if n == 0 {
		p.finish(st)
		return func() {}, nil
	}
	return func() {
		if st.remaining.Add(-1) == 0 {
			p.finish(st)
		}
	}, nil
}

func (p *Progress) finish(st *txnState) {
	if st.weight > 0 {
		p.bytes.Release(st.weight)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	st.done = true
	advanced := 0
	for advanced < len(p.pending) && p.pending[advanced].done {
		p.watermark = p.pending[advanced].ckpt
		p.flushed = max(p.flushed, p.pending[advanced].seq)
		advanced++
	}
	if advanced == 0 {
		return
	}
	for i := 0; i < advanced; i++ {
		p.pending[i] = nil
		<-p.slots
	}
	p.pending = p.pending[advanced:]
	p.version++
}

// Watermark returns the current low watermark and a version that changes
// whenever the watermark advances.
func (p *Progress) Watermark() (Checkpoint, uint64) {
	ckpt, version, _ := p.checkpointState()
	return ckpt, version
}

// checkpointState reads source coverage and target completion in one snapshot.
func (p *Progress) checkpointState() (Checkpoint, uint64, uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.watermark, p.version, p.flushed
}

// Flushed returns the target batch sequence of the last transaction flushed together
// with every one registered before it: their rows are all in the target.
func (p *Progress) Flushed() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.flushed
}

// Inflight returns the number of registered transactions not yet covered by
// the watermark.
func (p *Progress) Inflight() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.pending)
}
