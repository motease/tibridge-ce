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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// A View pipeline (Config.Bindings set) maintains Views from their base
// tables instead of polling the Views: the snapshot copies the Views
// (Config.Views), and the windows read the base tables (Config.Tables),
// whose rows go to the View sink as changes, which finds the View rows they
// reach and reads those again. A change carries the row as it is now, and
// the bindings it had before - the columns the View joins, groups and keys
// it by - from a cache of the bindings of every base row, so that the sink
// also reads again the View rows the base row left: a row that moved from
// one group to another is a delete of its old bindings and an insert of
// its new row. The cache is built from the base tables at every start; a
// binding that changed while the pipeline was down is not known, which
// leaves the View row it left to the comparison.

// viewCommitPrefix starts the commit ID of a change of a View pipeline,
// which tells the View sink a change from a snapshot batch; it is not an
// SCN, so the sink reads the source as it is now.
const viewCommitPrefix = "wm-"

// rowHashColumn holds, in the cache, the hash of the whole row the targets
// hold, when it is known: of every row of a base table read whole, which no
// window reads changes of, so that the bindings the targets hold tell a row
// that changed while the pipeline was stopped; and of the rows a window
// read, so that a row read again as it was, as the rows within the safety
// lag are after a start, refreshes no View row. No column of a database has
// its name.
const rowHashColumn = "\x00row"

// withHash appends the hash of row, the whole row, to its bindings.
func withHash(bindings, row []externalsource.Column) []externalsource.Column {
	return withRowHash(bindings, hashOf(row))
}

func withRowHash(bindings []externalsource.Column, hash uint64) []externalsource.Column {
	return append(bindings, externalsource.Column{Name: rowHashColumn, Value: strconv.FormatUint(hash, 16)})
}

// hashed reports whether cached columns hold the hash of their row.
func hashed(cols []externalsource.Column) bool {
	return len(cols) > 0 && cols[len(cols)-1].Name == rowHashColumn
}

// bindingsOf returns cached columns without the hash of the row.
func bindingsOf(cols []externalsource.Column) []externalsource.Column {
	if n := len(cols); n > 0 && cols[n-1].Name == rowHashColumn {
		return cols[:n-1]
	}
	return cols
}

// viewMode reports whether the runner maintains Views from base tables.
func (r *runner) viewMode() bool { return r.cfg.Bindings != nil }

// sweeps reports whether the deletes of a base table of a View pipeline are
// found by sweeps of its keys: no whole read covers it. A table without a
// key of its rows (KindNone) is not swept: the hand-over comparison repairs
// its rows.
func (r *runner) sweeps(t *state) bool {
	return r.viewMode() && !t.Small && t.Strategy.Kind != KindFull && t.Strategy.Kind != KindNone
}

// bindingColumns returns the columns of a base table the cache keeps: its
// key and the bindings of the Views.
func (r *runner) bindingColumns(t *Table) []string {
	cols := append([]string(nil), t.Key...)
	for _, b := range r.cfg.Bindings[t.Source] {
		found := false
		for _, c := range cols {
			found = found || strings.EqualFold(c, b)
		}
		if !found {
			cols = append(cols, b)
		}
	}
	return cols
}

// buildCache reads the bindings of every base row. It also takes what the
// whole reads compare with, which a snapshot of the tables takes otherwise:
// the hashes of the rows of a base table read whole, and the keys of a Small
// one, so that the first whole read sends only the rows that changed.
func (r *runner) buildCache(ctx context.Context, fresh bool) error {
	r.cache = make(map[string]map[string][]externalsource.Column, len(r.tables))
	var publish sync.Mutex
	return r.prepareBases(ctx, "bindings", func(ctx context.Context, d Dialect, t *state, progress *bindingProgress) error {
		if t.Table.RowKey && t.Strategy.Kind == KindNone {
			// The windows do not follow this keyless base. The snapshot
			// copies its View rows, and the handover compares them whole.
			return nil
		}
		start := time.Now()
		cols := r.bindingColumns(t.Table)
		full := t.Strategy.Kind == KindFull
		// Merge the hidden-version pre-read only when the binding projection
		// already contains the whole row. Widening a large table just to avoid
		// a scan can cost more network and memory than the small first window.
		prime := fresh && Marked(t.Strategy) && t.Strategy.Type == MarkVersion &&
			r.marks[t.Table.Source] != "" && coversColumns(t.Table, cols)
		read := cols
		var mark *Strategy
		if full || prime {
			read = nil
		}
		if prime {
			mark = &t.Strategy
		}
		rows := map[string][]externalsource.Column{}
		hashes := map[string]cached{}
		keys := map[string][]externalsource.Column{}
		project := bindingProjection(cols)
		err := d.Read(ctx, t.Table, read, mark, "", nil, func(row []externalsource.Column, value string) error {
			key, keyCols, err := keyOf(t.Table, row)
			if err != nil {
				return err
			}
			rows[key] = project(row)
			above := false
			if prime {
				above, err = markAfter(t.Strategy.Type, value, r.marks[t.Table.Source])
				if err != nil {
					return err
				}
			}
			if full || above {
				hash := hashOf(row)
				rows[key] = withRowHash(rows[key], hash)
				if full {
					hashes[key] = cached{hash: hash}
				}
			}
			if t.Small {
				keys[key] = keyCols
			}
			progress.rows.Add(1)
			return nil
		})
		if err != nil {
			return err
		}
		if full {
			t.rows = hashes
		}
		if t.Small {
			t.keys, t.keysWhole = keys, true
		}
		t.bindingsPrimed = prime
		// The table reads own their maps. Publish them and initialize shared
		// aggregate state serially; callbacks must never overlap.
		publish.Lock()
		defer publish.Unlock()
		r.cache[t.Table.Source] = rows
		if r.cfg.OnCache != nil {
			if err := r.cfg.OnCache(t.Table.Source, rows); err != nil {
				return err
			}
		}
		log.Info("watermark View capture read the bindings of a base table",
			zap.String("table", t.Table.Source), zap.Strings("columns", cols), zap.Int("rows", len(rows)),
			zap.Bool("hashesPrimed", prime),
			zap.Duration("duration", time.Since(start).Round(time.Millisecond)))
		return nil
	})
}

func coversColumns(t *Table, names []string) bool {
	if len(t.Columns) == 0 {
		return false
	}
	for _, c := range t.Columns {
		if !wanted(names, c.Name) {
			return false
		}
	}
	return true
}

// bindingProjection resolves a stable query projection once per read, rather
// than comparing every column name for each of millions of rows.
func bindingProjection(names []string) func([]externalsource.Column) []externalsource.Column {
	var indexes []int
	return func(row []externalsource.Column) []externalsource.Column {
		if indexes == nil {
			indexes = make([]int, 0, len(names))
			for _, name := range names {
				for i, c := range row {
					if strings.EqualFold(name, c.Name) {
						indexes = append(indexes, i)
						break
					}
				}
			}
		}
		cols := make([]externalsource.Column, len(indexes))
		for i, at := range indexes {
			cols[i] = row[at]
		}
		return cols
	}
}

// pick returns the columns of a row named by cols, in their order, which
// sameBindings compares by.
func pick(row []externalsource.Column, cols []string) []externalsource.Column {
	out := make([]externalsource.Column, 0, len(cols))
	for _, name := range cols {
		for _, c := range row {
			if strings.EqualFold(c.Name, name) {
				out = append(out, c)
				break
			}
		}
	}
	return out
}

// sameBindings reports whether two images of a row have the same bindings.
func sameBindings(a, b []externalsource.Column) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || a[i].Null != b[i].Null || a[i].Value != b[i].Value {
			return false
		}
	}
	return true
}

// viewChanges turns the rows a window or a whole read of base tables
// applies into the changes of the View sink: an insert of the row as it is
// now, after a delete of the bindings it had when they changed; a delete
// with the bindings the row had. It keeps the cache up to date, and returns
// the bindings it changed.
func (r *runner) viewChanges(rows []externalsource.RowChange) ([]externalsource.RowChange, bindingDelta) {
	out := make([]externalsource.RowChange, 0, len(rows))
	changed := bindingDelta{}
	for _, ch := range rows {
		t := r.byName[ch.SourceTable]
		if t == nil {
			out = append(out, ch)
			continue
		}
		cache := r.cache[ch.SourceTable]
		cols := r.bindingColumns(t.Table)
		switch ch.Op {
		case externalsource.OpInsert:
			key, _, err := keyOf(t.Table, ch.After)
			if err != nil {
				out = append(out, ch)
				continue
			}
			now := pick(ch.After, cols)
			if len(ch.LOBs) == 0 {
				// the whole row, without LOB values left out
				now = withHash(now, ch.After)
			}
			before, ok := cache[key]
			if ok && hashed(before) && hashed(now) && sameBindings(before, now) {
				// read again as the targets hold it
				continue
			}
			if ok && !sameBindings(bindingsOf(before), bindingsOf(now)) {
				out = append(out, externalsource.RowChange{SourceTable: ch.SourceTable, Op: externalsource.OpDelete, Before: bindingsOf(before)})
			}
			if !ok || !sameBindings(before, now) {
				changed.set(ch.SourceTable, key, now)
			}
			cache[key] = now
			out = append(out, ch)
		case externalsource.OpDelete:
			key, _, err := keyOf(t.Table, ch.Before)
			if err == nil {
				if before, ok := cache[key]; ok {
					ch.Before = bindingsOf(before)
					changed.set(ch.SourceTable, key, nil)
				}
				delete(cache, key)
			}
			out = append(out, ch)
		default:
			out = append(out, ch)
		}
	}
	return out, changed
}

// sweepDeletes reads the keys of a base table that no whole read covers,
// and sends the deletes of the cached rows whose keys it no longer has, once
// the source confirms them gone: the View rows they reached are read again.
func (r *runner) sweepDeletes(ctx context.Context, t *state) error {
	if r.bindingDisk != nil {
		return r.sweepDiskDeletes(ctx, t)
	}
	if summed, err := r.sumDeletes(ctx, t); summed || err != nil {
		return err
	}
	tbl := t.Table
	cache := r.cache[tbl.Source]
	start := time.Now()
	seen := make(map[string]struct{}, len(cache))
	fresh := map[string][]externalsource.Column{}
	err := r.d.Read(ctx, tbl, tbl.Key, nil, "", nil, func(cols []externalsource.Column, _ string) error {
		key, keyCols, err := keyOf(tbl, cols)
		seen[key] = struct{}{}
		if _, ok := cache[key]; !ok && err == nil {
			fresh[key] = keyCols
		}
		return err
	})
	if err != nil {
		return err
	}
	gone := map[string][]externalsource.Column{}
	for key, before := range cache {
		if _, ok := seen[key]; !ok {
			_, cols, err := keyOf(tbl, before)
			if err != nil {
				return err
			}
			gone[key] = cols
		}
	}
	log.Info("watermark View capture read the keys of a base table", zap.String("table", tbl.Source),
		zap.Int("keys", len(seen)), zap.Int("vanished", len(gone)), zap.Int("new", len(fresh)),
		zap.Duration("duration", time.Since(start).Round(time.Millisecond)))
	if err := r.sendDeletes(ctx, t, gone); err != nil {
		return err
	}
	return r.sendNew(ctx, t, fresh)
}

// sendNew reads the rows of the keys the cache lacks, which a window has
// not read, as of a table without a watermark column, and applies them as
// inserts: the View rows they reach are read again. A row a window reads
// meanwhile is read twice, which converges.
func (r *runner) sendNew(ctx context.Context, t *state, fresh map[string][]externalsource.Column) error {
	if len(fresh) == 0 {
		return nil
	}
	if r.bindingDisk != nil {
		return r.sendDiskNew(ctx, t, fresh)
	}
	rows, err := r.readRows(ctx, t.Table, fresh)
	if err != nil {
		return err
	}
	log.Info("watermark View capture inserts the base rows the windows did not read",
		zap.String("table", t.Table.Source), zap.Int("rows", len(rows)))
	for from := 0; from < len(rows); from += r.cfg.BatchRows {
		if err := r.apply(ctx, rows[from:min(from+r.cfg.BatchRows, len(rows))], nil); err != nil {
			return err
		}
	}
	return nil
}

// sendDeletes sends the deletes of the base rows whose keys vanished, once
// the source confirms them gone.
func (r *runner) sendDeletes(ctx context.Context, t *state, gone map[string][]externalsource.Column) error {
	if len(gone) == 0 {
		return nil
	}
	confirmed, err := r.confirmGone(ctx, t.Table, gone)
	if err != nil {
		return err
	}
	rows := make([]externalsource.RowChange, 0, len(confirmed))
	for key, cols := range confirmed {
		delete(t.seen, key)
		rows = append(rows, externalsource.RowChange{SourceTable: t.Table.Source, Op: externalsource.OpDelete, Before: cols})
	}
	log.Info("watermark View capture deletes the base rows that vanished from the source",
		zap.String("table", t.Table.Source), zap.Int("rows", len(rows)))
	return r.apply(ctx, rows, nil)
}

// viewCommitID is the commit ID of a change of a View pipeline.
func viewCommitID(seq uint64) string { return viewCommitPrefix + strconv.FormatUint(seq, 10) }

// reconcileCommitPrefix starts the commit ID of a change the comparison of
// the bindings at a start made (reconcile): its deletes ask for the View
// rows their bindings reach to be read again, and the rows may still be.
const reconcileCommitPrefix = viewCommitPrefix + "r-"

// IsReconcile reports whether the commit ID of a View change is of the
// comparison of the bindings at a start, whose deletes do not tell that
// their rows are gone.
func IsReconcile(commitID string) bool { return strings.HasPrefix(commitID, reconcileCommitPrefix) }

// copyViews copies the Views from the one of index from, each in one read,
// as the snapshot of a View pipeline, or in slices, in parallel, with a
// dialect that slices them (copyViewsParallel).
func (r *runner) copyViews(ctx context.Context, progress snapshotProgress) (int64, error) {
	if s, ok := r.d.(Slicer); ok && s.Slices() && (r.cfg.SnapshotParallel.Workers > 1 || progress.views != "") {
		return r.copyViewsParallel(ctx, s, progress)
	}
	from := progress.table
	var total int64
	for i := from; i < len(r.cfg.Views); i++ {
		v := r.cfg.Views[i]
		if i > from {
			if err := r.cfg.SnapshotPacer.BetweenObjects(ctx); err != nil {
				return total, err
			}
		}
		pos := &externalsource.Position{File: snapshotFile, Offset: uint64(i)}
		var (
			batch      []externalsource.RowChange
			batchBytes int
			n          int64
		)
		err := r.d.Read(ctx, v.Table, nil, nil, "", nil, func(cols []externalsource.Column, _ string) error {
			n++
			batch = append(batch, externalsource.RowChange{SourceTable: v.Table.Source, Op: externalsource.OpInsert, After: cols})
			batchBytes += bindingRowBytes(cols)
			if len(batch) >= r.cfg.BatchRows || r.bindingDisk != nil && batchBytes >= bindingBatchBytes {
				err := r.apply(ctx, batch, pos)
				batchBytes = 0
				batch = nil
				return err
			}
			return nil
		})
		if err == nil {
			err = r.apply(ctx, batch, pos)
		}
		if err != nil {
			return total, err
		}
		total += n
		log.Info("watermark snapshot copied a View", zap.String("view", v.Table.Source), zap.Int64("rows", n))
	}
	return total, nil
}
