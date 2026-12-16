// SPDX-License-Identifier: Apache-2.0
package mysql

import (
	"context"
	"sync"
	"time"
)

const windowBytes int64 = 32 << 20

type ticket struct {
	lsn   uint64
	size  int64
	since time.Time
}
type admission struct {
	mu      sync.Mutex
	fifo    []ticket
	bytes   int64
	waiters int
	blocked int64
	changed chan struct{}
}
type windowStats struct {
	HeadLSN                    uint64
	Age                        time.Duration
	Count, CommitWaiters       int
	PayloadBytes, PendingBytes int64
}

// One dispatcher. An oversized transaction needs the whole window.
func (a *admission) acquire(ctx context.Context, in submission, limit int) error {
	size := max(1, in.ev.GetSize())
	for {
		a.mu.Lock()
		if len(a.fifo) == 0 || (len(a.fifo) < limit && size <= windowBytes-a.bytes) {
			a.fifo = append(a.fifo, ticket{in.lsn, size, time.Now()})
			a.bytes += size
			a.blocked = 0
			a.mu.Unlock()
			return nil
		}
		a.blocked = size
		if a.changed == nil {
			a.changed = make(chan struct{})
		}
		ch := a.changed
		a.mu.Unlock()
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ch:
		}
	}
}
func (a *admission) release() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.bytes -= a.fifo[0].size
	a.fifo = a.fifo[1:]
	if a.changed != nil {
		close(a.changed)
		a.changed = nil
	}
}
func (a *admission) waiting(n int) { a.mu.Lock(); a.waiters += n; a.mu.Unlock() }
func (a *admission) snapshot() windowStats {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.fifo) == 0 {
		return windowStats{}
	}
	h := a.fifo[0]
	return windowStats{h.lsn, time.Since(h.since), len(a.fifo), a.waiters, a.bytes, a.blocked}
}
