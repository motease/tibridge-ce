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
	"encoding/json"
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleslice"
	"github.com/pingcap/ticdc/pkg/externalsource/parallelsnapshot"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// snapshotObjects is the position of a parallel snapshot of tables,
// followed by the plan of the snapshot (snapshotPlan) and the progress
// record that SnapshotParallel.Progress keeps: the tables copied, and the
// key after which each table being copied resumes.
const snapshotObjects = snapshotFile + "/objects:"

// tableProgressInterval is how often a parallel snapshot of tables logs how
// far it got.
const tableProgressInterval = 15 * time.Second

// parallelTables reports whether the snapshot copies its tables on several
// sessions at once: with more than one worker, a store of its progress,
// and a dialect of more than one session.
func (r *runner) parallelTables() bool {
	if _, postgres := r.d.(*Postgres); postgres && !r.cfg.SnapshotOnly {
		return false
	}
	par := r.cfg.SnapshotParallel
	return par.Workers > 1 && par.Progress != nil && len(r.tables) > 1
}

// tablePlanner reads the tables of a parallel snapshot, each in one slice
// in the order of its key, from where a checkpoint left it.
type tablePlanner struct {
	r *runner
	// watch tells the tables being copied, and the slowest.
	watch *parallelsnapshot.Watch
	// marks are the watermarks the tables took as they started, each
	// written by the session that planned the table.
	marks []string
	// known are the watermarks saved when the snapshot started, by
	// source, which the tables copied before a restart took.
	known map[string]string
	// plans are the slices of the Views keyed by row hash read in slices,
	// each set before any of them is read.
	plans []*oracleslice.Plan
}

// prepareTable makes table i ready, when Config.Prepare does so as its
// snapshot starts: it describes the table in place, which its state
// shares. The session that copies the table makes it ready before it reads
// it, the others after the snapshot (prepareRest).
func (r *runner) prepareTable(ctx context.Context, i int) error {
	if r.cfg.Prepare == nil || r.prepared[i] {
		return nil
	}
	start := time.Now()
	c, err := r.cfg.Prepare(ctx, i)
	if err != nil {
		return err
	}
	*r.cfg.Tables[i] = *c
	r.prepared[i] = true
	if took := time.Since(start); took > time.Second {
		log.Info("watermark snapshot made a table ready", zap.String("table", c.Table.Source),
			zap.Stringer("strategy", c.Strategy), zap.Duration("duration", took.Round(time.Millisecond)))
	}
	return nil
}

// prepareRest makes ready, on SnapshotParallel.Workers sessions at once, the
// tables not made ready yet, as those a restarted snapshot copied before,
// and their states then.
func (r *runner) prepareRest(ctx context.Context) error {
	if r.cfg.Prepare == nil {
		return nil
	}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(1, r.cfg.SnapshotParallel.Workers))
	for i := range r.tables {
		if !r.prepared[i] {
			g.Go(func() error { return r.prepareTable(gctx, i) })
		}
	}
	if err := g.Wait(); err != nil {
		return err
	}
	r.byName = make(map[string]*state, len(r.tables))
	for _, t := range r.tables {
		r.byName[t.Table.Source] = t
		if t.Small && t.keys == nil {
			// the keys the windows read before a read of all of them
			t.keys = map[string][]externalsource.Column{}
		}
	}
	return nil
}

// Plan takes the watermark the windows of table i start from, before any
// of its rows is read: its largest one less the safety lag, which a table
// without an index on the column reads whole.
func (p *tablePlanner) Plan(ctx context.Context, i int) (int, []byte, error) {
	p.watch.Start(i)
	if err := p.r.prepareTable(ctx, i); err != nil {
		return 0, nil, err
	}
	c := p.r.cfg.Tables[i]
	if _, ok := p.known[c.Table.Source]; ok || !marked(c.Strategy) {
		return p.slices(ctx, i)
	}
	start := time.Now()
	current, err := currentMarks(ctx, p.r.d, []*Captured{c}, p.r.cfg.SafetyLag, p.r.cfg.SnapshotOnly)
	if err != nil {
		return 0, nil, err
	}
	if took := time.Since(start); took > time.Second {
		log.Info("watermark snapshot took the watermark of a table", zap.String("table", c.Table.Source),
			zap.String("watermark", current[c.Table.Source]), zap.Duration("duration", took.Round(time.Millisecond)))
	}
	p.marks[i] = current[c.Table.Source]
	return p.slices(ctx, i)
}

// tablePlan is the plan of a table a progress record keeps: the slices of a
// View keyed by row hash, none when it is read whole.
type tablePlan struct {
	Slices *oracleslice.Plan `json:"slices,omitempty"`
}

// slices plans the slices of a View keyed by row hash, which its slices read
// unordered, each the rows of a range of values of a column whose base
// table index serves it, instead of ordering all its rows before the first
// comes; other tables are read whole, as one slice.
func (p *tablePlanner) slices(ctx context.Context, i int) (int, []byte, error) {
	t := p.r.cfg.Tables[i].Table
	s, ok := p.r.d.(Slicer)
	if !t.RowKey || !t.View || !ok || !s.Slices() {
		return 1, []byte("table"), nil
	}
	par := p.r.cfg.SnapshotParallel
	perTable := par.Slices
	if perTable <= 0 {
		perTable = 2 * max(1, par.Workers)
	}
	planCtx, cancel := context.WithTimeout(ctx, planBudget)
	defer cancel()
	plan, reason, err := s.SlicePlan(planCtx, t, t.SnapshotKey, perTable, par.MinRows)
	if err != nil && ctx.Err() == nil && planCtx.Err() != nil {
		log.Warn("watermark snapshot reads a View whole that it could not plan in slices in time",
			zap.String("view", t.Source), zap.Duration("budget", planBudget), zap.Error(err))
		plan, reason, err = nil, "no slices planned within "+planBudget.String(), nil
	}
	if err != nil {
		return 0, nil, err
	}
	if plan == nil {
		log.Info("watermark snapshot reads a View without a key of its rows whole", zap.String("view", t.Source),
			zap.String("reason", reason))
		return 1, []byte("table"), nil
	}
	data, err := json.Marshal(tablePlan{Slices: plan})
	if err != nil {
		return 0, nil, err
	}
	p.plans[i] = plan
	log.Info("watermark snapshot reads a View without a key of its rows in slices", zap.String("view", t.Source),
		zap.String("column", plan.Column), zap.Int("slices", plan.Slices()), zap.String("boundsFrom", plan.Driver),
		zap.Int64("boundsTableRows", plan.DriverRows))
	return plan.Slices(), data, nil
}

// Resume takes again the plan a progress record kept of table i.
func (p *tablePlanner) Resume(_ context.Context, i int, data []byte) (int, error) {
	if len(data) == 0 || data[0] != '{' {
		return 1, nil
	}
	var plan tablePlan
	if err := json.Unmarshal(data, &plan); err != nil || plan.Slices == nil {
		return 0, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid watermark snapshot plan of " +
			p.r.cfg.Tables[i].Table.Source)
	}
	p.plans[i] = plan.Slices
	return plan.Slices.Slices(), nil
}

// readSlice reads slice s of the plan of a View keyed by row hash, unordered:
// the rows alike hold the same value of its column, so that they are all
// in it, and a restart reads it again whole.
func (p *tablePlanner) readSlice(ctx context.Context, i, s int, cursor []byte,
	emit func([]externalsource.RowChange, []byte) error,
) error {
	plan := p.plans[i]
	lo, hasLo, hi, hasHi, null := plan.Range(s)
	pager, ok := p.r.d.(Pager)
	rows := p.r.cfg.SnapshotParallel.SliceRows
	if null || !ok || rows <= 0 || plan.DriverColumn == "" {
		where, args := plan.Where(s, 1)
		return p.readRows(ctx, i, where, args, nil, nil, emit)
	}
	// pages of the slice, each ended by its last value of the column, which
	// a restart reads the slice after
	after := false
	if cursor != nil {
		if err := json.Unmarshal(cursor, &lo); err != nil {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid watermark snapshot page cursor")
		}
		hasLo, after = true, true
	}
	for {
		end, more, err := pager.PageEnd(ctx, plan, lo, hasLo, after, hi, hasHi, rows)
		if err != nil {
			return err
		}
		if !more {
			return nil
		}
		ended, err := json.Marshal(end)
		if err != nil {
			return err
		}
		where, args := plan.PageWhere(lo, hasLo, after, end, 1)
		if err := p.readRows(ctx, i, where, args, cursor, ended, emit); err != nil {
			return err
		}
		lo, hasLo, after, cursor = end, true, true, ended
	}
}

// readRows reads the rows of where of table i unordered and hands them over
// in batches: those before the last with the cursor from, the last with the
// cursor to, where a restart reads on.
func (p *tablePlanner) readRows(ctx context.Context, i int, where string, args []string, from, to []byte,
	emit func([]externalsource.RowChange, []byte) error,
) error {
	t := p.r.tables[i]
	var batch []externalsource.RowChange
	err := p.r.d.Read(ctx, t.Table, nil, nil, where, args, func(cols []externalsource.Column, _ string) error {
		if len(batch) >= p.r.cfg.BatchRows {
			if err := emit(batch, from); err != nil {
				return err
			}
			batch = nil
		}
		batch = append(batch, externalsource.RowChange{SourceTable: t.Table.Source, Op: externalsource.OpInsert, After: cols})
		return nil
	})
	if err == nil && len(batch) > 0 {
		err = emit(batch, to)
	}
	return err
}

func (p *tablePlanner) Read(ctx context.Context, i, slice int, cursor []byte,
	emit func([]externalsource.RowChange, []byte) error,
) error {
	p.watch.Start(i)
	// a table a restart reads on was made ready before it, not in this run
	if err := p.r.prepareTable(ctx, i); err != nil {
		return err
	}
	if p.plans[i] != nil {
		return p.readSlice(ctx, i, slice, cursor, emit)
	}
	var key []snapshotKeyValue
	if cursor != nil {
		if err := json.Unmarshal(cursor, &key); err != nil {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid watermark snapshot key cursor")
		}
	}
	t := p.r.tables[i]
	_, err := p.r.readWhole(ctx, t, &snapshotProgress{table: i, key: key,
		out: func(rows []externalsource.RowChange, at snapshotProgress) error {
			var c []byte
			if len(at.key) > 0 {
				var err error
				if c, err = json.Marshal(at.key); err != nil {
					return err
				}
			}
			return emit(rows, c)
		}})
	return err
}

// copyTablesParallel copies the tables not copied yet on
// SnapshotParallel.Workers sessions at once, a table on each, so that a
// table slow to read holds back no other (parallelsnapshot.RunObjects).
// Each batch is checkpointed with a progress record, saved before it, of
// the tables copied and of the key each table being copied got to, which a
// restart resumes from.
func (r *runner) copyTablesParallel(ctx context.Context, progress snapshotProgress) (int64, error) {
	par := r.cfg.SnapshotParallel
	store := par.Progress
	if store == nil {
		return 0, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
			"the checkpoint is of a parallel snapshot of tables, which resumes from a progress store this capture has not")
	}
	digest := r.cfg.PlanDigest
	if r.cfg.Prepare == nil {
		digest = snapshotPlan(r.cfg.Tables)
	}
	state := parallelsnapshot.NewState(len(r.tables))
	var keep uint64
	if progress.objects != "" {
		d, idText, _ := strings.Cut(progress.objects, ".")
		id, err := strconv.ParseUint(idText, 10, 64)
		if d != digest || err != nil {
			return 0, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
				"watermark snapshot plan changed; restore the original object order, keys and range, or restart the full snapshot")
		}
		data, err := store.Load(ctx, id)
		if err != nil {
			return 0, err
		}
		if data == nil {
			log.Warn("watermark snapshot copies every table again: the target holds no progress record of its checkpoint",
				zap.String("progress", progress.objects))
		} else {
			if state, err = parallelsnapshot.DecodeState(data, len(r.tables)); err != nil {
				return 0, err
			}
			keep = id
		}
	}
	if err := store.Clear(ctx, keep); err != nil {
		return 0, err
	}
	next, err := store.Next(ctx)
	if err != nil {
		return 0, err
	}
	names := make([]string, len(r.tables))
	copied := make([]bool, len(r.tables))
	for i, t := range r.tables {
		names[i], copied[i] = t.Table.Source, state.Objects[i].Done
	}
	planner := &tablePlanner{r: r, watch: parallelsnapshot.NewWatch("watermark", names, copied),
		marks: make([]string, len(r.tables)), known: maps.Clone(r.marks), plans: make([]*oracleslice.Plan, len(r.tables))}
	sink := &tableSink{ctx: ctx, r: r, store: store, digest: digest, next: next, record: keep, planner: planner,
		state: state, start: time.Now(), lastLogged: time.Now()}
	done, resumed := state.Counts()
	log.Info("watermark parallel snapshot of tables starts", zap.Int("workers", par.Workers),
		zap.Int("tables", len(r.tables)), zap.Int("tablesCopied", done), zap.Int("tablesResumed", resumed))
	resumedFrom := ""
	if progress.objects != "" {
		resumedFrom = snapshotObjects + progress.objects
	}
	planner.watch.Describe(par.Workers, resumedFrom, resumed)
	stop := planner.watch.Run(ctx)
	err = parallelsnapshot.RunObjects(ctx, par.Workers, planner, state, sink)
	stop()
	if err != nil {
		return sink.rows, err
	}
	planner.watch.Finished()
	if !r.cfg.SnapshotOnly {
		// the windows poll every table
		err = r.prepareRest(ctx)
	}
	return sink.rows, err
}

// tableSink applies the batches of a parallel snapshot of tables, each
// checkpointed with the progress record saved before it.
type tableSink struct {
	ctx     context.Context
	r       *runner
	store   externalsource.SnapshotProgressStore
	digest  string
	planner *tablePlanner
	state   *parallelsnapshot.State
	// record is the progress record the batches name, next the id of the
	// next one.
	record, next uint64
	rows         int64

	start, lastLogged time.Time
}

// Planned saves the watermark table i took, before any of its rows is
// written: the windows read again the rows that change while it is copied.
func (s *tableSink) Planned(i int) error {
	mark := s.planner.marks[i]
	if mark == "" {
		return nil
	}
	src := s.r.tables[i].Table.Source
	current := map[string]string{src: mark}
	if err := s.r.startAtSnapshotEnd(current); err != nil {
		return err
	}
	if err := s.r.cfg.Marks.Save(s.ctx, current, false); err != nil {
		return err
	}
	s.r.marks[src] = current[src]
	if s.r.saved == nil {
		s.r.saved = map[string]string{}
	}
	s.r.saved[src] = current[src]
	return nil
}

func (s *tableSink) Batch(i, _ int, rows []externalsource.RowChange) error {
	// every batch moves the cursor of its table: saved before the batch
	// that names it is written
	if err := s.store.Save(s.ctx, s.next, s.state.Encode()); err != nil {
		return err
	}
	s.record = s.next
	s.next++
	pos := externalsource.Position{File: snapshotObjects + s.digest + "." + strconv.FormatUint(s.record, 10), Offset: uint64(i)}
	if err := s.r.apply(s.ctx, rows, &pos); err != nil {
		return err
	}
	s.planner.watch.Add(i, int64(len(rows)))
	s.rows += int64(len(rows))
	return nil
}

func (s *tableSink) SliceDone(int, int) error { return nil }

func (s *tableSink) ObjectDone(i int) error {
	t := s.r.tables[i]
	// The snapshot was a whole read.
	t.nextWhole = time.Now().Add(s.r.cfg.WholeReadInterval)
	rows, took := s.planner.watch.Done(i)
	log.Info("watermark snapshot copied a table", zap.String("table", t.Table.Source),
		zap.Stringer("strategy", t.Strategy), zap.Int64("rows", rows), zap.Duration("duration", took))
	return nil
}

// Interval is how often the snapshot logs its progress.
func (s *tableSink) Interval() time.Duration { return tableProgressInterval }

// Tick logs how far the snapshot got: the tables copied, those being
// copied, and the one of them that started first.
func (s *tableSink) Tick() error {
	done, _ := s.state.Counts()
	reading, slowest, since := s.planner.watch.Reading()
	log.Info("watermark snapshot progress", zap.Int64("rowsWritten", s.rows), zap.Int("tablesDone", done),
		zap.Int("tables", len(s.state.Objects)), zap.Int("tablesReading", reading), zap.String("slowestObject", slowest),
		zap.Int64("slowestElapsedSeconds", int64(since.Seconds())),
		zap.Int64("rowsPerSecond", int64(float64(s.rows)/time.Since(s.start).Seconds())))
	s.lastLogged = time.Now()
	return nil
}
