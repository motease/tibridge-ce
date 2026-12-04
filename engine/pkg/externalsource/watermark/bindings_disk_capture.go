// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package watermark

import (
	"context"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

func (r *runner) buildDiskCache(ctx context.Context, fresh bool) error {
	for _, t := range r.tables {
		if t.Table.RowKey && t.Strategy.Kind == KindNone {
			continue
		}
		r.bindingDisk.tables[t.Table.Source] = r.bindingDisk.table("current", t.Table.Source)
	}
	err := r.prepareBases(ctx, "bindings", func(ctx context.Context, d Dialect, t *state, progress *bindingProgress) error {
		rows := r.bindingDisk.tables[t.Table.Source]
		if rows == nil {
			return nil
		}
		cols := r.bindingColumns(t.Table)
		full := t.Strategy.Kind == KindFull
		prime := fresh && Marked(t.Strategy) && t.Strategy.Type == MarkVersion && r.marks[t.Table.Source] != "" && coversColumns(t.Table, cols)
		read := cols
		var mark *Strategy
		if full || prime {
			read = nil
		}
		if prime {
			mark = &t.Strategy
		}
		project := bindingProjection(cols)
		start := time.Now()
		err := d.Read(ctx, t.Table, read, mark, "", nil, func(row []externalsource.Column, value string) error {
			key, _, err := keyOf(t.Table, row)
			if err != nil {
				return err
			}
			binding := project(row)
			above := false
			if prime {
				above, err = markAfter(t.Strategy.Type, value, r.marks[t.Table.Source])
				if err != nil {
					return err
				}
			}
			if full || above {
				hash := hashOf(row)
				binding = withRowHash(binding, hash)
			}
			if err := rows.set(key, binding); err != nil {
				return err
			}
			rows.count++
			progress.rows.Add(1)
			return nil
		})
		if err != nil {
			return err
		}
		if err := rows.flush(); err != nil {
			return err
		}
		// The complete disk image also supplies Small-table key checks. Keep
		// the coverage flag used by handoff, without a second growing key map.
		t.rows, t.keys = nil, nil
		if t.Small {
			t.keysWhole = true
		}
		t.bindingsPrimed = prime
		log.Info("watermark View capture read the bindings of a base table", zap.String("table", t.Table.Source), zap.Int("rows", rows.count), zap.String("storage", "disk"), zap.Duration("duration", time.Since(start)))
		return nil
	})
	if err != nil {
		return err
	}
	// Aggregate consumers run serially after all source cursors have closed.
	// They receive an iterator, never an invitation to materialize another map.
	for _, t := range r.tables {
		rows := r.bindingDisk.tables[t.Table.Source]
		if rows != nil && r.cfg.OnCacheRows != nil {
			if err := r.cfg.OnCacheRows(t.Table.Source, func(visit func([]externalsource.Column) error) error {
				return rows.each(ctx, func(_ string, cols []externalsource.Column) error { return visit(cols) })
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *runner) primeDiskHashes(ctx context.Context) error {
	return r.prepareBases(ctx, "hashes", func(ctx context.Context, d Dialect, t *state, progress *bindingProgress) error {
		tbl, s := t.Table, t.Strategy
		low, ok := r.marks[tbl.Source]
		if t.bindingsPrimed || !Marked(s) || !ok || low == "" {
			return nil
		}
		cache := r.bindingDisk.tables[tbl.Source]
		if cache == nil {
			return nil
		}
		project := bindingProjection(r.bindingColumns(tbl))
		where := markColumn(d, tbl, s) + " > " + d.MarkParam(tbl, s, 1)
		n, start := 0, time.Now()
		err := d.Read(ctx, tbl, nil, &s, where, []string{low}, func(row []externalsource.Column, _ string) error {
			key, _, err := keyOf(tbl, row)
			if err != nil {
				return err
			}
			_, exists, err := cache.get(key)
			if err != nil {
				return err
			}
			if exists {
				if err := cache.set(key, withHash(project(row), row)); err != nil {
					return err
				}
				n++
			}
			progress.rows.Add(1)
			return nil
		})
		if err != nil {
			return err
		}
		if err := cache.flush(); err != nil {
			return err
		}
		log.Info("watermark View capture read the rows its first windows read again", zap.String("table", tbl.Source), zap.Int("rows", n), zap.Duration("duration", time.Since(start)))
		return nil
	})
}

func (r *runner) diskViewChanges(rows []externalsource.RowChange) ([]externalsource.RowChange, bindingDelta, error) {
	out := make([]externalsource.RowChange, 0, len(rows))
	changed := bindingDelta{}
	for _, ch := range rows {
		t := r.byName[ch.SourceTable]
		cache := r.bindingDisk.tables[ch.SourceTable]
		if t == nil || cache == nil {
			out = append(out, ch)
			continue
		}
		switch ch.Op {
		case externalsource.OpInsert:
			key, _, err := keyOf(t.Table, ch.After)
			if err != nil {
				return nil, nil, err
			}
			now := pick(ch.After, r.bindingColumns(t.Table))
			if len(ch.LOBs) == 0 {
				now = withHash(now, ch.After)
			}
			before, exists, err := cache.get(key)
			if err != nil {
				return nil, nil, err
			}
			if exists && hashed(before) && hashed(now) && sameBindings(before, now) {
				continue
			}
			if exists && !sameBindings(bindingsOf(before), bindingsOf(now)) {
				out = append(out, externalsource.RowChange{SourceTable: ch.SourceTable, Op: externalsource.OpDelete, Before: bindingsOf(before)})
			}
			if !exists || !sameBindings(before, now) {
				changed.set(ch.SourceTable, key, now)
			}
			if !exists {
				cache.count++
			}
			if err := cache.set(key, now); err != nil {
				return nil, nil, err
			}
		case externalsource.OpDelete:
			key, _, err := keyOf(t.Table, ch.Before)
			if err != nil {
				return nil, nil, err
			}
			before, exists, err := cache.get(key)
			if err != nil {
				return nil, nil, err
			}
			if exists {
				ch.Before = bindingsOf(before)
				changed.set(ch.SourceTable, key, nil)
				cache.count--
			}
			if err := cache.remove(key); err != nil {
				return nil, nil, err
			}
		}
		out = append(out, ch)
	}
	return out, changed, nil
}

type bindingWrite struct {
	seq   uint64
	bytes int
}

// Bound the estimated input retained by asynchronous writers, not just the
// number of rows. Source scans have already released admission before reaching
// these callbacks. One oversized row still needs room to make progress.
func (r *runner) waitBindingWrites(ctx context.Context, snapshot bool) error {
	if r.bindingDisk == nil {
		return nil
	}
	var heartbeatAt time.Time
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		persisted := r.durable.Persisted().CommitSeq
		n := 0
		for n < len(r.bindingWrites) && r.bindingWrites[n].seq <= persisted {
			r.bindingWriteBytes -= r.bindingWrites[n].bytes
			n++
		}
		r.bindingWrites = r.bindingWrites[n:]
		if r.bindingWriteBytes < 32<<20 {
			return ctx.Err()
		}
		// Watermark View stages flush grouped/paced work on heartbeats, not
		// on a separate goroutine. Waiting without one can deadlock the very
		// group that fills this budget. Snapshot positions must never be
		// replaced by a streaming heartbeat before their copy is complete.
		if !snapshot && time.Since(heartbeatAt) >= time.Second {
			r.seq++
			if _, err := r.sink.Apply(ctx, &externalsource.Txn{CommitSeq: r.seq, Position: r.position()}); err != nil {
				return err
			}
			heartbeatAt = time.Now()
		}
		if err := externalsource.Wait(ctx, 10*time.Millisecond); err != nil {
			return err
		}
	}
}

func (r *runner) trackBindingWrite(rows []externalsource.RowChange) {
	if r.bindingDisk == nil {
		return
	}
	n := 0
	for _, row := range rows {
		n += bindingRowBytes(row.Before) + bindingRowBytes(row.After) + len(row.SourceTable)
	}
	if n == 0 {
		return
	}
	r.bindingWrites = append(r.bindingWrites, bindingWrite{seq: r.seq, bytes: n})
	r.bindingWriteBytes += n
}
