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
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleslice"
	"github.com/pingcap/ticdc/pkg/externalsource/parallelsnapshot"
	"go.uber.org/zap"
)

// Slicer is implemented by a dialect that reads a table or View in slices
// of the values of a column (oracleslice), which a parallel snapshot reads
// at once.
type Slicer interface {
	// Slices reports whether the dialect slices at all.
	Slices() bool
	// SlicePlan slices t into up to slices ranges, nil and why when it
	// reads t whole.
	SlicePlan(ctx context.Context, t *Table, candidates []string, slices int, minRows int64) (*oracleslice.Plan, string, error)
}

// Pager is implemented by a Slicer that reads a slice in pages: each the
// values of the driver column of the plan that its index gives next.
type Pager interface {
	PageEnd(ctx context.Context, p *oracleslice.Plan, lo string, hasLo, after bool, hi string, hasHi bool, rows int64) (string, bool, error)
}

func (o *Oracle) Slices() bool { return !o.Dameng }

func (o *Oracle) PageEnd(ctx context.Context, p *oracleslice.Plan, lo string, hasLo, after bool, hi string, hasHi bool,
	rows int64,
) (string, bool, error) {
	conn, err := o.DB.Conn(ctx)
	if err != nil {
		return "", false, err
	}
	defer conn.Close()
	if err := oracleslice.Session(ctx, conn); err != nil {
		return "", false, err
	}
	return oracleslice.PageEnd(ctx, conn, p, lo, hasLo, after, hi, hasHi, rows)
}

func (o *Oracle) SlicePlan(ctx context.Context, t *Table, candidates []string, slices int, minRows int64,
) (*oracleslice.Plan, string, error) {
	conn, err := o.DB.Conn(ctx)
	if err != nil {
		return nil, "", err
	}
	defer conn.Close()
	if err := oracleslice.Session(ctx, conn); err != nil {
		return nil, "", err
	}
	ot := o.table(t)
	cols := make([]oracleslice.Column, len(ot.cols))
	for i, c := range ot.cols {
		cols[i] = oracleslice.Column{Name: c.Name, DataType: c.DataType, Nullable: c.Nullable}
	}
	return oracleslice.Slice(ctx, conn, oracleslice.Request{
		Owner: ot.owner, Name: ot.name, Columns: cols, Candidates: candidates, Slices: slices, MinRows: minRows,
	})
}

// viewsCopied reports whether a parallel snapshot of Views copied any.
func viewsCopied(views string) bool {
	low, bits, _ := strings.Cut(views, ".")
	return views != "" && (low != "0" || bits != "")
}

// planBudget bounds the slice planning of a View of a parallel snapshot,
// which reads the bounds of its slices from a base table: a View it does
// not plan in time is read whole.
var planBudget = 2 * time.Minute

// viewPlanner plans and reads the Views of a parallel snapshot.
type viewPlanner struct {
	r       *runner
	s       Slicer
	perView int
	minRows int64
	// plans are the plans of the Views, each written by the session that
	// planned it before any of its slices is read.
	plans []*oracleslice.Plan
	// watch tells the Views being copied, and the slowest.
	watch *parallelsnapshot.Watch
}

func (p *viewPlanner) Plan(ctx context.Context, i int) (int, []byte, error) {
	p.watch.Start(i)
	v := p.r.cfg.Views[i]
	planCtx, cancel := context.WithTimeout(ctx, planBudget)
	defer cancel()
	plan, reason, err := p.s.SlicePlan(planCtx, v.Table, v.Table.Key, p.perView, p.minRows)
	if err != nil && ctx.Err() == nil && planCtx.Err() != nil {
		log.Warn("watermark snapshot reads a View whole that it could not plan in slices in time",
			zap.String("view", v.Table.Source), zap.Duration("budget", planBudget), zap.Error(err))
		plan, reason, err = nil, "no slices planned within "+planBudget.String(), nil
	}
	if err != nil {
		return 0, nil, err
	}
	p.plans[i] = plan
	if plan == nil {
		log.Info("watermark snapshot reads a View whole", zap.String("view", v.Table.Source), zap.String("reason", reason))
		return 1, []byte("whole"), nil
	}
	log.Info("watermark snapshot reads a View in slices", zap.String("view", v.Table.Source),
		zap.String("column", plan.Column), zap.Int("slices", plan.Slices()),
		zap.String("boundsFrom", plan.Driver), zap.Int64("boundsTableRows", plan.DriverRows))
	return plan.Slices(), []byte("slices:" + plan.Key()), nil
}

// Resume is not called: a View the snapshot did not copy whole is copied
// again from its start.
func (p *viewPlanner) Resume(context.Context, int, []byte) (int, error) {
	return 0, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("a parallel snapshot of Views resumes no slices")
}

func (p *viewPlanner) Read(ctx context.Context, i, slice int, _ []byte,
	emit func([]externalsource.RowChange, []byte) error,
) error {
	v := p.r.cfg.Views[i]
	p.watch.Start(i)
	var (
		where      string
		args       []string
		batch      []externalsource.RowChange
		batchBytes int
	)
	if plan := p.plans[i]; plan != nil {
		where, args = plan.Where(slice, 1)
	}
	err := p.r.d.Read(ctx, v.Table, nil, nil, where, args, func(cols []externalsource.Column, _ string) error {
		batch = append(batch, externalsource.RowChange{SourceTable: v.Table.Source, Op: externalsource.OpInsert, After: cols})
		batchBytes += bindingRowBytes(cols)
		if len(batch) >= p.r.cfg.BatchRows || p.r.bindingDisk != nil && batchBytes >= bindingBatchBytes {
			err := emit(batch, nil)
			batchBytes = 0
			batch = nil
			return err
		}
		return nil
	})
	if err == nil && len(batch) > 0 {
		err = emit(batch, nil)
	}
	return err
}

// copyViewsParallel copies the Views not copied yet in slices that
// SnapshotParallel.Workers sessions read at once. A View is planned when a
// session is free for it and read as soon as it is planned, so that a View
// slow to plan or to read holds back no other
// (parallelsnapshot.RunObjects). Each batch is checkpointed with the Views
// copied before it, which a restart does not copy again; the others it
// copies from their start, as their slices of rows as they are now may
// differ.
func (r *runner) copyViewsParallel(ctx context.Context, s Slicer, progress snapshotProgress) (int64, error) {
	par := r.cfg.SnapshotParallel
	workers := max(1, par.Workers)
	perView := par.Slices
	if perView <= 0 {
		perView = 2 * workers
	}
	views := r.cfg.Views
	copied := make([]bool, len(views))
	if progress.views != "" {
		var err error
		if copied, err = parallelsnapshot.Decode(progress.views, len(views)); err != nil {
			return 0, err
		}
	} else {
		for i := 0; i < progress.table && i < len(views); i++ {
			copied[i] = true
		}
	}
	state := parallelsnapshot.NewState(len(views))
	for i := range copied {
		state.Objects[i].Done = copied[i]
	}
	names := make([]string, len(views))
	for i, v := range views {
		names[i] = v.Table.Source
	}
	planner := &viewPlanner{r: r, s: s, perView: perView, minRows: par.MinRows, plans: make([]*oracleslice.Plan, len(views)),
		watch: parallelsnapshot.NewWatch("watermark", names, copied)}
	done, _ := state.Counts()
	log.Info("watermark parallel snapshot of Views starts", zap.Int("workers", workers), zap.Int("views", len(views)),
		zap.Int("viewsCopied", done))
	sink := &viewSliceSink{ctx: ctx, r: r, copied: copied, watch: planner.watch, slices: make([]int, len(views))}
	resumedFrom := ""
	if progress.views != "" {
		resumedFrom = snapshotViews + progress.views
	}
	planner.watch.Describe(workers, resumedFrom, 0)
	stop := planner.watch.Run(ctx)
	err := parallelsnapshot.RunObjects(ctx, workers, planner, state, sink)
	stop()
	if err == nil {
		planner.watch.Finished()
	}
	return sink.total, err
}

// viewSliceSink applies the batches of a parallel snapshot of Views, each
// checkpointed with the Views copied before it.
type viewSliceSink struct {
	ctx    context.Context
	r      *runner
	copied []bool
	watch  *parallelsnapshot.Watch
	// slices count the slices of each View.
	slices []int
	total  int64
}

func (s *viewSliceSink) Planned(int) error { return nil }

func (s *viewSliceSink) Batch(i, _ int, rows []externalsource.RowChange) error {
	low := 0
	for low < len(s.copied) && s.copied[low] {
		low++
	}
	pos := &externalsource.Position{File: snapshotViews + parallelsnapshot.Encode(s.copied), Offset: uint64(low)}
	if err := s.r.apply(s.ctx, rows, pos); err != nil {
		return err
	}
	s.watch.Add(i, int64(len(rows)))
	s.total += int64(len(rows))
	return nil
}

func (s *viewSliceSink) SliceDone(i, _ int) error {
	s.slices[i]++
	return nil
}

func (s *viewSliceSink) ObjectDone(i int) error {
	s.copied[i] = true
	rows, took := s.watch.Done(i)
	log.Info("watermark snapshot copied a View", zap.String("view", s.r.cfg.Views[i].Table.Source),
		zap.Int64("rows", rows), zap.Int("slices", s.slices[i]), zap.Duration("duration", took))
	return nil
}
