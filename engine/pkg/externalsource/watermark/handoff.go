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

package watermark

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// Handoff hands a table capture over to the log-based capture of the
// source, which streams from a position it took before Begun closed. The
// log replays every change after that position in commit order, and the
// applier writes each as an upsert or a delete, so the targets converge
// once they hold every row committed before it: the capture goes on until
// its durable checkpoint covers, of every table, the largest watermark read
// after Begun closed, a whole read of every table it reads whole, and a read
// of the keys of every small table, and then calls Covered. Stop, closed
// after Covered, drains the remaining writes and ends the capture with
// ErrExternalSourceHandedOver, before the targets are compared; the
// writes of the windows meanwhile are of rows as they were after that
// position, which the log brings to their latest state.
//
// The deletes of the large tables and the updates of the tables captured by
// a key or not at all are not covered: the targets of those are compared
// before the log takes over.
type Handoff struct {
	// Polling is called once the snapshot is done and the windows poll, when
	// the log-based capture may take its position.
	Polling func()
	Begun   <-chan struct{}
	Covered func()
	Stop    <-chan struct{}
}

// handoffDue is what a table still needs once the log-based capture took
// its position: a durable window up to mark, when marked, and a durable whole
// read of the table or of its keys, when whole, which read tells was done.
// A table of a hidden version needs a window open above (open), which opened
// tells was read: the version of a row moves up with a later change of
// another row of its block (ORA_ROWSCN without ROWDEPENDENCIES), above the
// windows read after it, but never below the last window that read it. A
// base table of a View pipeline whose deletes a sweep of its keys finds
// needs a durable sweep (sweep), which swept tells was done.
type handoffDue struct {
	mark   string
	marked bool
	whole  bool
	read   bool
	open   bool
	opened bool
	sweep  bool
	swept  bool
}

// handoffCover is what a window or a whole read covered of a table once the
// checkpoint covers seq: up to high, or the whole table.
type handoffCover struct {
	seq    uint64
	source string
	high   string
	whole  bool
	open   bool
	sweep  bool
}

// committedVersionDialect is a dialect whose window bound of a hidden
// version (Max of MarkVersion) can be below the versions of transactions that
// already committed.
type committedVersionDialect interface {
	// CommittedVersion returns the largest hidden version of a transaction
	// that committed before the call.
	CommittedVersion(ctx context.Context) (string, error)
}

type handoffProgress struct {
	due      map[string]*handoffDue
	pending  []handoffCover
	signaled bool
	started  time.Time
	reported time.Time
}

// checkHandoff refuses a hand-over that the log-based capture cannot take:
// a View polled itself by a table pipeline. A View pipeline polls the base
// tables of its Views, which the log-based View pipeline captures.
func (r *runner) checkHandoff() error {
	if r.cfg.Handoff == nil || r.viewMode() {
		return nil
	}
	var views []string
	for _, t := range r.tables {
		if t.Table.View {
			views = append(views, t.Table.Source)
		}
	}
	if len(views) > 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the log-based capture of a table applier cannot read Views; map them in a view-sync applier: " +
				strings.Join(views, ", "))
	}
	return nil
}

// stepHandoff starts covering the tables once Begun closed, records what
// the durable checkpoint covers, calls Covered once it covers every table,
// and ends the capture once Stop closed.
func (r *runner) stepHandoff(ctx context.Context, now time.Time) error {
	h := r.cfg.Handoff
	if h == nil {
		return nil
	}
	select {
	case <-h.Stop:
		log.Info("watermark capture drains pending writes before the hand over comparison",
			zap.Uint64("commitSeq", r.seq), zap.Uint64("persistedSeq", r.durable.Persisted().CommitSeq))
		if err := r.drainHandoff(ctx); err != nil {
			return err
		}
		return errors.ErrExternalSourceHandedOver.GenWithStackByArgs("the log-based capture takes over")
	default:
	}
	if r.handoff == nil {
		select {
		case <-h.Begun:
		default:
			return nil
		}
		if err := r.startHandoff(ctx, now); err != nil {
			return err
		}
	}
	p := r.handoff
	persisted := r.durable.Persisted()
	i := 0
	for ; i < len(p.pending) && p.pending[i].seq <= persisted.CommitSeq && persisted.Position.File == streamFile; i++ {
		c := p.pending[i]
		due, ok := p.due[c.source]
		if !ok {
			continue
		}
		if c.whole {
			due.whole = false
		} else if c.sweep {
			due.sweep = false
		} else if due.marked && (!due.open || c.open) {
			// covered once the window reached the watermark taken after Begun
			before, err := markAfter(r.markType(c.source), due.mark, c.high)
			if err != nil {
				return err
			}
			if !before {
				due.marked = false
			}
		}
		if !due.marked && !due.whole && !due.sweep {
			delete(p.due, c.source)
		}
	}
	p.pending = p.pending[i:]
	if len(p.due) > 0 && (p.reported.IsZero() || now.Sub(p.reported) >= 30*time.Second) {
		log.Info("watermark handoff waits for table coverage and durable writes", p.progressFields(now, r.seq, persisted)...)
		p.reported = now
	}
	if len(p.due) == 0 && !p.signaled {
		p.signaled = true
		log.Info("watermark capture covers every row committed before the log-based capture took its position")
		h.Covered()
	}
	return nil
}

// drainHandoff stops reading base tables and waits for every submitted row
// to become durable. Heartbeats release View refreshes held by their pacing;
// once the rows are covered, stop heartbeats too and drain the last one. This
// avoids chasing an ever advancing sequence when checkpoint saves are slower
// than the polling interval.
func (r *runner) drainHandoff(ctx context.Context) error {
	rowsThrough := r.seq
	heartbeat := func() error {
		r.seq++
		_, err := r.sink.Apply(ctx, &externalsource.Txn{CommitSeq: r.seq, Position: r.position()})
		return err
	}
	if err := heartbeat(); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		persisted := r.durable.Persisted()
		if persisted.Position.File == streamFile && persisted.CommitSeq >= r.seq {
			return r.saveMarks(ctx)
		}
		if err := externalsource.Wait(ctx, min(r.cfg.PollInterval, time.Second)); err != nil {
			return err
		}
		if r.durable.Persisted().CommitSeq < rowsThrough {
			if err := heartbeat(); err != nil {
				return err
			}
		}
	}
}

// startHandoff takes what each table needs to be covered: the largest
// watermark, read after Begun closed, of the tables with one, and a whole read
// of the tables read whole and of the keys of the small ones. Every such table
// is read at once: its MAX, its window of a hidden version, its whole read.
func (r *runner) startHandoff(ctx context.Context, now time.Time) error {
	p := &handoffProgress{due: map[string]*handoffDue{}, started: now}
	var (
		tables     []*Table
		strategies []Strategy
		asked      []*state
	)
	for _, t := range r.tables {
		due := &handoffDue{}
		if marked(t.Strategy) {
			due.marked = true
			due.open = t.Strategy.Type == MarkVersion
			tables, strategies, asked = append(tables, t.Table), append(strategies, t.Strategy), append(asked, t)
			// a settled change gate would not ask for its MAX
			t.gate, t.nextPoll, t.windowRaw = "", now, ""
		}
		if t.Strategy.Kind == KindFull || marked(t.Strategy) && t.Small {
			// read at once, even without --wm-whole-read-interval
			due.whole = true
		}
		if r.sweeps(t) {
			// swept at once, even without --wm-key-sweep-interval
			due.sweep = true
		}
		if due.marked || due.whole || due.sweep {
			p.due[t.Table.Source] = due
		}
	}
	if len(tables) > 0 {
		highs, err := r.d.MaxAll(ctx, tables, strategies)
		if err != nil {
			return err
		}
		committed := ""
		for i, t := range asked {
			p.due[t.Table.Source].mark = highs[i]
			c, ok := r.d.(committedVersionDialect)
			if !ok || t.Strategy.Type != MarkVersion {
				continue
			}
			// The window bound of a hidden version is below the oldest open
			// transaction; the rows committed before Begun may be above it.
			if committed == "" {
				if committed, err = c.CommittedVersion(ctx); err != nil {
					return err
				}
			}
			p.due[t.Table.Source].mark = committed
		}
	}
	r.handoff = p
	return nil
}

// Report obligations separately from their completion. Keep the diagnostic
// sample bounded even for captures with thousands of base tables.
func (p *handoffProgress) progressFields(now time.Time, submitted uint64, persisted externalsource.Checkpoint) []zap.Field {
	var windows, open, whole, sweep int
	names := make([]string, 0, 6)
	for name, due := range p.due {
		if due.marked {
			windows++
		}
		if due.open && !due.opened {
			open++
		}
		if due.whole && !due.read {
			whole++
		}
		if due.sweep && !due.swept {
			sweep++
		}
		names = append(names, name)
		sort.Strings(names)
		if len(names) > 5 {
			names = names[:5]
		}
	}
	type sample struct {
		Table             string `json:"table"`
		RequiredWatermark string `json:"requiredWatermark"`
		Window            bool   `json:"window"`
		OpenRead          bool   `json:"openRead"`
		WholeRead         bool   `json:"wholeRead"`
		KeySweep          bool   `json:"keySweep"`
	}
	samples := make([]sample, 0, len(names))
	for _, name := range names {
		d := p.due[name]
		samples = append(samples, sample{name, d.mark, d.marked, d.open && !d.opened, d.whole && !d.read, d.sweep && !d.swept})
	}
	var firstPending, lastPending uint64
	if len(p.pending) > 0 {
		firstPending, lastPending = p.pending[0].seq, p.pending[len(p.pending)-1].seq
	}
	return []zap.Field{zap.Duration("elapsed", now.Sub(p.started)), zap.Int("remainingTables", len(p.due)),
		zap.Int("remainingWatermarks", windows), zap.Int("pendingOpenReads", open), zap.Int("pendingWholeReads", whole),
		zap.Int("pendingKeySweeps", sweep), zap.Int("pendingDurableCovers", len(p.pending)),
		zap.Uint64("firstPendingSeq", firstPending), zap.Uint64("lastPendingSeq", lastPending),
		zap.Uint64("submittedSeq", submitted), zap.Uint64("persistedSeq", persisted.CommitSeq),
		zap.String("persistedStream", persisted.Position.File), zap.Any("pendingTableSamples", samples)}
}

// coverWindow records that the rows of a table up to high are read, once
// the checkpoint covers the transactions applied so far.
func (r *runner) coverWindow(source, high string) {
	if r.handoff != nil {
		r.handoff.pending = append(r.handoff.pending, handoffCover{seq: r.seq, source: source, high: high})
	}
}

// handoffWantsOpen reports whether the next window of a table is read open
// above for the hand-over (handoffDue.open).
func (r *runner) handoffWantsOpen(source string) bool {
	if r.handoff == nil {
		return false
	}
	due, ok := r.handoff.due[source]
	return ok && due.open && !due.opened
}

// coverOpen records a window of a table read open above: every row whose
// version moved above its last window is read, as far as the watermark taken
// after Begun.
func (r *runner) coverOpen(source string) {
	due, ok := r.handoff.due[source]
	if !ok {
		return
	}
	due.opened = true
	r.handoff.pending = append(r.handoff.pending, handoffCover{seq: r.seq, source: source, high: due.mark, open: true})
}

// coverEmpty records that a table holds no watermark: every row read before
// is covered.
func (r *runner) coverEmpty(source string) {
	if r.handoff == nil {
		return
	}
	if due, ok := r.handoff.due[source]; ok && due.marked {
		// a window up to the watermark taken after Begun covers it
		r.handoff.pending = append(r.handoff.pending, handoffCover{seq: r.seq, source: source, high: due.mark})
	}
}

// coverWhole records a whole read of a table or of its keys.
func (r *runner) coverWhole(source string) {
	if r.handoff == nil {
		return
	}
	if due, ok := r.handoff.due[source]; ok {
		due.read = true
	}
	r.handoff.pending = append(r.handoff.pending, handoffCover{seq: r.seq, source: source, whole: true})
}

// coverSweep records a sweep of the keys of a base table.
func (r *runner) coverSweep(source string) {
	if r.handoff == nil {
		return
	}
	if due, ok := r.handoff.due[source]; ok {
		due.swept = true
	}
	r.handoff.pending = append(r.handoff.pending, handoffCover{seq: r.seq, source: source, sweep: true})
}

// handoffWantsSweep reports whether the keys of a base table are to be swept
// for the hand-over, which no sweep since its start did.
func (r *runner) handoffWantsSweep(source string) bool {
	if r.handoff == nil {
		return false
	}
	due, ok := r.handoff.due[source]
	return ok && due.sweep && !due.swept
}

// handoffWantsWhole reports whether a table is to be read whole, or its keys,
// for the hand-over, which no read since its start did.
func (r *runner) handoffWantsWhole(source string) bool {
	if r.handoff == nil {
		return false
	}
	due, ok := r.handoff.due[source]
	return ok && due.whole && !due.read
}

func (r *runner) markType(source string) MarkType {
	if t := r.byName[source]; t != nil {
		return t.Strategy.Type
	}
	return MarkOther
}

// IsPosition reports whether a checkpoint position was written by the
// watermark source.
func IsPosition(p externalsource.Position) bool {
	return p.File == streamFile || strings.HasPrefix(p.File, snapshotFile)
}
