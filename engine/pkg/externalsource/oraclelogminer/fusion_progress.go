// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0
package oraclelogminer

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"go.etcd.io/bbolt"
	"go.uber.org/zap"
)

// Observations never participate in capture acknowledgement or reclamation.
// Each operation has one owner. The reporter reads atomics only, never a live
// bbolt transaction, source session, View or target checkpoint implementation.
type fusionOperation struct {
	started atomic.Int64
	elapsed atomic.Int64
}

func (o *fusionOperation) start() func() {
	start := time.Now()
	o.started.Store(start.UnixNano())
	return func() {
		// Clear active time before publishing the completed duration so a
		// concurrent sample cannot count the same long wait twice.
		o.started.Store(0)
		o.elapsed.Add(int64(time.Since(start)))
	}
}

func (o *fusionOperation) sample(now time.Time) (time.Duration, time.Duration) {
	elapsed := time.Duration(o.elapsed.Load())
	if started := o.started.Load(); started != 0 {
		active := max(time.Duration(0), now.Sub(time.Unix(0, started)))
		return elapsed + active, active
	}
	return elapsed, 0
}

type fusionBufferObservation struct {
	revision         int
	bytes, oldestSeq uint64
}

type fusionProgress struct {
	buffer                                                     atomic.Pointer[fusionBufferObservation]
	encode, update, capacityWait, read, reclaim, consumerApply fusionOperation
	delivered, persisted                                       atomic.Uint64
}

func observeFusionBuffer(tx *bbolt.Tx) *fusionBufferObservation {
	first, _ := tx.Bucket(fusionRecords).Cursor().First()
	return &fusionBufferObservation{revision: tx.ID(), bytes: decodeUint64(tx.Bucket(fusionMeta).Get(fusionBytes)), oldestSeq: decodeUint64(first)}
}

// Writers release the bbolt lock before publishing observations. A later
// committed revision wins even if the earlier writer was descheduled.
func (p *fusionProgress) publish(next *fusionBufferObservation) {
	if next == nil {
		return
	}
	for {
		old := p.buffer.Load()
		if old != nil && old.revision >= next.revision || p.buffer.CompareAndSwap(old, next) {
			return
		}
	}
}

type fusionProgressSample struct {
	bytes, oldestSeq, delivered, persisted                     uint64
	encode, update, capacityWait, read, reclaim, consumerApply time.Duration
	updateActive, applyActive, reclaimActive                   time.Duration
}

func (p *fusionProgress) sample(now time.Time) fusionProgressSample {
	s := fusionProgressSample{delivered: p.delivered.Load(), persisted: p.persisted.Load()}
	if b := p.buffer.Load(); b != nil {
		s.bytes, s.oldestSeq = b.bytes, b.oldestSeq
	}
	s.encode, _ = p.encode.sample(now)
	s.update, s.updateActive = p.update.sample(now)
	s.capacityWait, _ = p.capacityWait.sample(now)
	s.read, _ = p.read.sample(now)
	s.reclaim, s.reclaimActive = p.reclaim.sample(now)
	s.consumerApply, s.applyActive = p.consumerApply.sample(now)
	return s
}

func (q *fusionBuffer) reportProgress(now time.Time, previous *fusionProgressSample) {
	s := q.progress.sample(now)
	delta := func(current, last time.Duration) time.Duration { return max(time.Duration(0), current-last) }
	wait := delta(s.capacityWait, previous.capacityWait)
	changed := s.bytes != previous.bytes || s.delivered != previous.delivered || s.persisted != previous.persisted
	if !changed && wait < time.Second && s.updateActive < 30*time.Second && s.applyActive < 30*time.Second && s.reclaimActive < 30*time.Second {
		*previous = s
		return
	}
	reason := "buffered replay"
	switch {
	case wait >= time.Second:
		reason = "buffer capacity"
	case s.applyActive >= 30*time.Second:
		reason = "consumer apply"
	case s.updateActive >= 30*time.Second:
		reason = "buffer update"
	case s.reclaimActive >= 30*time.Second:
		reason = "buffer reclaim"
	}
	log.Info("oracle fusion buffer progress", zap.String("reason", reason),
		zap.Uint64("bufferBytes", s.bytes), zap.Uint64("bufferLimitBytes", q.limit), zap.Uint64("oldestBufferedSeq", s.oldestSeq),
		zap.Uint64("captureSeq", q.Watermark().CommitSeq), zap.Uint64("deliveredSeq", s.delivered), zap.Uint64("targetPersistedSeq", s.persisted),
		zap.Duration("encodeElapsed", delta(s.encode, previous.encode)), zap.Duration("bufferFullWait", wait),
		zap.Duration("bufferUpdateElapsed", delta(s.update, previous.update)), zap.Duration("bufferReadElapsed", delta(s.read, previous.read)),
		zap.Duration("reclaimElapsed", delta(s.reclaim, previous.reclaim)), zap.Duration("consumerApplyElapsed", delta(s.consumerApply, previous.consumerApply)),
		zap.Duration("bufferUpdateActiveFor", s.updateActive), zap.Duration("consumerApplyActiveFor", s.applyActive), zap.Duration("reclaimActiveFor", s.reclaimActive))
	*previous = s
}

func (q *fusionBuffer) startProgress(ctx context.Context) func() {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		previous := q.progress.sample(time.Now())
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case now := <-ticker.C:
				q.reportProgress(now, &previous)
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { close(stop); <-done }) }
}
