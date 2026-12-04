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

package parallelsnapshot

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource/snapshotstatus"
	"go.uber.org/zap"
)

// WatchInterval is how often a Watch logs the objects a snapshot still
// copies.
var WatchInterval = time.Minute

// Watch tells which objects a parallel snapshot still copies, so that a
// slow one is named while the others go on, and when it ends. Its methods
// may be called from the workers and the sink at once.
type Watch struct {
	source  string
	names   []string
	mu      sync.Mutex
	began   time.Time
	started []time.Time
	took    []time.Duration
	rows    []int64
	copied  []bool
	// resumed are the objects a restarted snapshot copied before; progress
	// is when rows were last written or an object copied.
	resumed  int
	progress time.Time
	// Of the status (snapshotstatus): the sessions, the checkpoint resumed,
	// and the objects that stream, of a hybrid snapshot.
	workers        int
	resumedFrom    string
	resumedReading int
	hybrid         bool
	streaming      int
}

// NewWatch watches the objects of a snapshot of source ("watermark", "oracle
// logminer"); copied marks those a restarted snapshot copied before.
func NewWatch(source string, names []string, copied []bool) *Watch {
	w := &Watch{source: source, names: names, began: time.Now(), started: make([]time.Time, len(names)),
		took: make([]time.Duration, len(names)), rows: make([]int64, len(names)), copied: append([]bool(nil), copied...)}
	w.progress = w.began
	for _, c := range copied {
		if c {
			w.resumed++
		}
	}
	return w
}

// Describe sets what the status of the snapshot tells besides its objects:
// how many sessions copy them, and the checkpoint a restart resumed, if any,
// with the objects it reads on from where it left them.
func (w *Watch) Describe(workers int, resumedFrom string, resumedReading int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.workers, w.resumedFrom, w.resumedReading = workers, resumedFrom, resumedReading
}

// Streaming tells, of a hybrid snapshot, how many objects stream.
func (w *Watch) Streaming(n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.hybrid, w.streaming = true, n
}

// Start tells that a worker began to copy object i, or a slice of it.
func (w *Watch) Start(i int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started[i].IsZero() {
		w.started[i] = time.Now()
	}
}

// Add counts rows of object i the snapshot applied.
func (w *Watch) Add(i int, rows int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.rows[i] += rows
	if rows > 0 {
		w.progress = time.Now()
	}
}

// Done tells that object i is copied, and returns its rows and how long it
// took.
func (w *Watch) Done(i int) (int64, time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.copied[i] = true
	w.progress = time.Now()
	if !w.started[i].IsZero() {
		w.took[i] = time.Since(w.started[i]).Round(time.Second)
	}
	return w.rows[i], w.took[i]
}

// Status returns the status of the snapshot in phase.
func (w *Watch) Status(phase string) snapshotstatus.Status {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	s := snapshotstatus.Status{Source: w.source, Phase: phase, Workers: w.workers, Objects: len(w.names),
		ObjectsResumed: w.resumed, ObjectsResumedReading: w.resumedReading, Hybrid: w.hybrid, ObjectsStreaming: w.streaming, ResumedFrom: w.resumedFrom,
		StartedAt: snapshotstatus.Stamp(w.began), LastProgressAt: snapshotstatus.Stamp(w.progress),
		LastProgressAgeSeconds: now.Sub(w.progress).Seconds()}
	var copying []snapshotstatus.Object
	slowest := -1
	for i, name := range w.names {
		s.Rows += w.rows[i]
		switch {
		case w.copied[i]:
			s.ObjectsDone++
			if w.took[i] > 0 && (slowest < 0 || w.took[i] > w.took[slowest]) {
				slowest = i
			}
		case w.started[i].IsZero():
			s.ObjectsWaiting++
		default:
			s.ObjectsReading++
			o := snapshotstatus.Object{Name: name, Rows: w.rows[i], Seconds: now.Sub(w.started[i]).Seconds(), NoRowYet: w.rows[i] == 0}
			if o.NoRowYet && o.Seconds > s.FirstRowWaitSeconds {
				s.FirstRowWaitSeconds = o.Seconds
			}
			copying = append(copying, o)
		}
	}
	if elapsed := now.Sub(w.began).Seconds(); elapsed > 0 {
		s.RowsPerSecond = float64(s.Rows) / elapsed
	}
	sort.Slice(copying, func(a, b int) bool { return copying[a].Seconds > copying[b].Seconds })
	switch {
	case len(copying) > 0:
		// the object being copied longest holds up the end
		s.Slowest = &copying[0]
	case slowest >= 0:
		s.Slowest = &snapshotstatus.Object{Name: w.names[slowest], Rows: w.rows[slowest], Seconds: w.took[slowest].Seconds()}
	}
	if len(copying) > snapshotstatus.TopCopying {
		copying = copying[:snapshotstatus.TopCopying]
	}
	s.Copying = copying
	return s
}

// Copied returns how many objects are copied.
func (w *Watch) Copied() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, c := range w.copied {
		if c {
			n++
		}
	}
	return n
}

// copying lists the objects being copied, the longest first, as
// "name (rows rows, duration)", or "name (no row yet, duration)" for one
// still planned or whose query has not given its first row.
func (w *Watch) copying() (list []string, waiting, copied int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	type item struct {
		name string
		took time.Duration
		rows int64
	}
	var items []item
	for i, name := range w.names {
		switch {
		case w.copied[i]:
			copied++
		case w.started[i].IsZero():
			waiting++
		default:
			items = append(items, item{name, time.Since(w.started[i]).Round(time.Second), w.rows[i]})
		}
	}
	sort.Slice(items, func(a, b int) bool { return items[a].took > items[b].took })
	for _, it := range items {
		if it.rows == 0 {
			// planning, or its query sorts or computes before its first row
			list = append(list, fmt.Sprintf("%s (no row yet, %s)", it.name, it.took))
			continue
		}
		list = append(list, fmt.Sprintf("%s (%d rows, %s)", it.name, it.rows, it.took))
	}
	return list, waiting, copied
}

// Reading returns how many objects are being copied, and the one of them
// copied longest, with how long.
func (w *Watch) Reading() (int, string, time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var (
		n       int
		slowest string
		first   time.Time
	)
	for i, started := range w.started {
		if w.copied[i] || started.IsZero() {
			continue
		}
		n++
		if first.IsZero() || started.Before(first) {
			slowest, first = w.names[i], started
		}
	}
	if first.IsZero() {
		return n, "", 0
	}
	return n, slowest, time.Since(first)
}

// Run logs the objects still copied every WatchInterval until stop is called.
// Once every other object is copied, the ones left are the snapshot's
// blockers: they are logged as such.
//
// It logs the status of the snapshot (snapshotstatus) as it starts, and every
// snapshotstatus.Interval.
func (w *Watch) Run(ctx context.Context) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	snapshotstatus.Log(w.Status(snapshotstatus.PhaseCopying))
	go func() {
		ticker := time.NewTicker(WatchInterval)
		defer ticker.Stop()
		status := time.NewTicker(snapshotstatus.Interval)
		defer status.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-status.C:
				snapshotstatus.Log(w.Status(snapshotstatus.PhaseCopying))
				continue
			case <-ticker.C:
			}
			list, waiting, copied := w.copying()
			if len(list) == 0 {
				continue
			}
			fields := []zap.Field{zap.Strings("copying", list), zap.Int("waiting", waiting),
				zap.Int("copied", copied), zap.Int("objects", len(w.names))}
			if waiting == 0 && copied > 0 {
				log.Warn(w.source+" snapshot waits only for the objects it still copies: they hold up the end of the snapshot",
					fields...)
			} else {
				log.Info(w.source+" snapshot still copies objects", fields...)
			}
		}
	}()
	return cancel
}

// Finished logs the object that took longest to copy, and the status of the
// snapshot done.
func (w *Watch) Finished() {
	snapshotstatus.Log(w.Status(snapshotstatus.PhaseDone))
	w.mu.Lock()
	defer w.mu.Unlock()
	slowest := -1
	for i, took := range w.took {
		if took > 0 && (slowest < 0 || took > w.took[slowest]) {
			slowest = i
		}
	}
	if slowest < 0 {
		return
	}
	log.Info(w.source+" snapshot copied its objects; the slowest held up its end", zap.String("slowest", w.names[slowest]),
		zap.Int64("rows", w.rows[slowest]), zap.Duration("duration", w.took[slowest]),
		zap.Duration("snapshot", time.Since(w.began).Round(time.Second)))
}
