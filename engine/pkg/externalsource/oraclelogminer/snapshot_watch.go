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

package oraclelogminer

import (
	"context"
	"os"
	"runtime/pprof"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"go.uber.org/zap"
)

// SnapshotStallLimit is how long a snapshot read may make no progress at the
// source before it is canceled, for a session whose reads time out after
// readTimeout: twice that and ten minutes, so a read the driver ends by its
// own timeout never trips it. 0 disables the watch.
func SnapshotStallLimit(readTimeout time.Duration) time.Duration {
	if readTimeout <= 0 {
		return 0
	}
	return 2*readTimeout + 10*time.Minute
}

// snapshotStallGrace is how long a snapshot read whose query was canceled
// may take to return before the process ends.
var snapshotStallGrace = 5 * time.Minute

// snapshotStallExit ends the process; a test replaces it.
var snapshotStallExit = func() {
	_ = pprof.Lookup("goroutine").WriteTo(os.Stderr, 2)
	_ = log.Sync()
	os.Exit(1)
}

// snapshotWatch is the progress of one snapshot read at the source.
type snapshotWatch struct {
	last     atomic.Int64
	flushing atomic.Bool
}

func (w *snapshotWatch) progress() { w.last.Store(time.Now().UnixNano()) }

// flush runs fn, a write to the target, which is not progress at the source
// but not a stall of it either.
func (w *snapshotWatch) flush(fn func() error) error {
	w.flushing.Store(true)
	defer func() {
		w.progress()
		w.flushing.Store(false)
	}()
	return fn()
}

// watchSnapshot cancels the query of a snapshot read of table that makes no
// progress at the source for limit, and ends the process when the read still
// has not returned snapshotStallGrace later: a driver that misses its read
// timeout or the cancellation, or a cursor close the database never answers,
// would otherwise hold the View for good. Its checkpoint resumes the process,
// as after a crash; the stacks on stderr tell where the read was held. The
// returned func stops the watch.
func watchSnapshot(table string, limit time.Duration, cancel context.CancelFunc) (*snapshotWatch, func()) {
	w := &snapshotWatch{}
	w.progress()
	if limit <= 0 {
		return w, func() {}
	}
	stop := make(chan struct{})
	go func() {
		tick := time.NewTicker(min(limit/4, time.Minute))
		defer tick.Stop()
		var canceled time.Time
		for {
			select {
			case <-stop:
				return
			case now := <-tick.C:
				if !canceled.IsZero() {
					if now.Sub(canceled) >= snapshotStallGrace {
						log.Error("oracle logminer snapshot read did not end after its query was canceled; "+
							"the process exits, its stacks are on stderr, and its checkpoint resumes it",
							zap.String("table", table), zap.Duration("grace", snapshotStallGrace))
						snapshotStallExit()
						return
					}
					continue
				}
				if w.flushing.Load() {
					continue
				}
				if idle := now.Sub(time.Unix(0, w.last.Load())); idle >= limit {
					log.Warn("oracle logminer snapshot read made no progress at the source; it cancels the query "+
						"and reads the object again", zap.String("table", table), zap.Duration("idle", idle), zap.Duration("limit", limit))
					cancel()
					canceled = now
				}
			}
		}
	}()
	return w, func() { close(stop) }
}
