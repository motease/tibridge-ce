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
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"strconv"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// The bindings cache of a View pipeline is kept next to the checkpoint, so
// that a restart knows the bindings the targets hold: a base row that moved
// to another group, or was deleted, while the pipeline was down left a View
// row that only its old bindings reach. The store holds an image of the
// cache at a durable checkpoint, and a journal of the bindings each
// transaction changes, written before the transaction goes to the sink;
// the image and the records up to the checkpoint a restart resumes from are
// the bindings of the targets, which are compared with those of the source
// then: the View rows that the bindings of a row reach in either are read
// again.

// BindingStore keeps the bindings cache of a View pipeline.
type BindingStore interface {
	// Load returns the image, empty when there is none, the commit sequence
	// it was taken at, and the journal records after it up to upTo, in
	// order; it removes the records after upTo, which no target holds.
	Load(ctx context.Context, upTo uint64) (image []byte, imageSeq uint64, journal [][]byte, err error)
	// Append stores the journal record of the transaction of seq.
	Append(ctx context.Context, seq uint64, record []byte) error
	// Replace stores the image taken at seq, and removes the records up to
	// it.
	Replace(ctx context.Context, seq uint64, image []byte) error
}

// bindingCol is a column of a stored binding; f holds the flags.
type bindingCol struct {
	N string `json:"n"`
	V string `json:"v,omitempty"`
	F uint8  `json:"f,omitempty"`
}

const (
	flagNull = 1 << iota
	flagKey
	flagRaw
	flagBits
)

// bindingDelta holds bindings by base table and row key; nil bindings are
// those of a deleted row.
type bindingDelta map[string]map[string][]externalsource.Column

func (d bindingDelta) set(table, key string, cols []externalsource.Column) {
	if d[table] == nil {
		d[table] = map[string][]externalsource.Column{}
	}
	d[table][key] = cols
}

func encodeBindingsContext(ctx context.Context, d bindingDelta) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	w := bufio.NewWriter(zw)
	str := func(v string) {
		b, _ := json.Marshal(v)
		w.Write(b)
	}
	w.WriteByte('{')
	firstTable := true
	for table, rows := range d {
		if !firstTable {
			w.WriteByte(',')
		}
		firstTable = false
		str(table)
		w.WriteString(":{")
		firstRow := true
		for key, cols := range rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !firstRow {
				w.WriteByte(',')
			}
			firstRow = false
			str(key)
			w.WriteByte(':')
			if cols == nil {
				w.WriteString("null")
				continue
			}
			w.WriteByte('[')
			for i, c := range cols {
				if i > 0 {
					w.WriteByte(',')
				}
				var f uint8
				if c.Null {
					f |= flagNull
				}
				if c.Key {
					f |= flagKey
				}
				if c.Raw {
					f |= flagRaw
				}
				if c.Bits {
					f |= flagBits
				}
				w.WriteString(`{"n":`)
				str(c.Name)
				if c.Value != "" {
					w.WriteString(`,"v":`)
					str(c.Value)
				}
				if f != 0 {
					w.WriteString(`,"f":`)
					w.WriteString(strconv.Itoa(int(f)))
				}
				w.WriteByte('}')
			}
			w.WriteByte(']')
		}
		w.WriteByte('}')
	}
	w.WriteByte('}')
	if err := w.Flush(); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeBindings(data []byte) (bindingDelta, error) {
	return decodeBindingsFrom(bytes.NewReader(data))
}

func decodeBindingsFrom(src io.Reader) (bindingDelta, error) {
	zr, err := gzip.NewReader(src)
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	decoder := json.NewDecoder(zr)
	if err := bindingDelimiter(decoder, '{'); err != nil {
		return nil, err
	}
	d := bindingDelta{}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		table, ok := token.(string)
		if !ok {
			return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid binding table name")
		}
		if err := bindingDelimiter(decoder, '{'); err != nil {
			return nil, err
		}
		m := map[string][]externalsource.Column{}
		for decoder.More() {
			token, err := decoder.Token()
			if err != nil {
				return nil, err
			}
			key, ok := token.(string)
			if !ok {
				return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid binding key")
			}
			var bc []bindingCol
			if err := decoder.Decode(&bc); err != nil {
				return nil, err
			}
			if bc == nil {
				m[key] = nil
				continue
			}
			cols := make([]externalsource.Column, len(bc))
			for i, c := range bc {
				cols[i] = bindingColumn(c.N, c.V, c.F)
			}
			m[key] = cols
		}
		if err := bindingDelimiter(decoder, '}'); err != nil {
			return nil, err
		}
		d[table] = m
	}
	if err := bindingDelimiter(decoder, '}'); err != nil {
		return nil, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err != nil {
			return nil, err
		}
		return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("trailing binding data")
	}
	return d, nil
}

func bindingDelimiter(decoder *json.Decoder, want json.Delim) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token != want {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid binding image")
	}
	return nil
}

// loadBindings returns the bindings the targets hold at the checkpoint of
// seq, false when the store has no image.
func (r *runner) loadBindings(ctx context.Context, seq uint64) (bindingDelta, bool, error) {
	if store, ok := r.cfg.BindingStore.(BindingSnapshotStore); ok {
		held := bindingDelta{}
		partitioned := true
		found, err := store.LoadSnapshot(ctx, seq, func(table string, src io.Reader) (err error) {
			if table == "" {
				partitioned = false
				held, err = decodeBindingsFrom(src)
			} else {
				held[table], err = decodeBindingTable(src)
			}
			return err
		}, func(record []byte) error {
			delta, err := decodeBindings(record)
			if err != nil {
				return err
			}
			applyBindingDelta(held, delta)
			// Replayed records are newer than the published table images.
			// They must be folded in before compaction removes the journal.
			r.markDirtyBindings(delta)
			return nil
		})
		if err != nil {
			return nil, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load the bindings of the View pipeline")
		}
		r.partitionedBindings = found && partitioned
		return held, found, nil
	}
	image, imageSeq, journal, err := r.cfg.BindingStore.Load(ctx, seq)
	if err != nil || len(image) == 0 || imageSeq > seq {
		return nil, false, err
	}
	held, err := decodeBindings(image)
	if err != nil {
		return nil, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode the bindings of the View pipeline")
	}
	for _, record := range journal {
		d, err := decodeBindings(record)
		if err != nil {
			return nil, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode the bindings of the View pipeline")
		}
		applyBindingDelta(held, d)
	}
	return held, true, nil
}

func applyBindingDelta(held, delta bindingDelta) {
	for table, rows := range delta {
		for key, cols := range rows {
			if cols == nil {
				delete(held[table], key)
			} else {
				held.set(table, key, cols)
			}
		}
	}
}

// saveImage stores the cache as the image at seq.
func (r *runner) saveImage(ctx context.Context, seq uint64) error {
	if r.bindingDisk != nil {
		return r.saveDiskImage(ctx, seq)
	}
	start := time.Now()
	if store, ok := r.cfg.BindingStore.(BindingSnapshotStore); ok {
		tables := make(map[string]bool, len(r.cache))
		for table := range r.cache {
			tables[table] = !r.partitionedBindings || r.dirtyBindings[table]
		}
		progress := &bindingProgress{}
		stop := progress.report(ctx, "save bindings", 1, len(tables))
		defer stop()
		stats, err := store.ReplaceSnapshot(ctx, seq, tables, func(table string, dst io.Writer) error {
			err := encodeBindingTable(ctx, dst, r.cache[table], progress)
			if err == nil {
				progress.tables.Add(1)
			}
			return err
		})
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save the bindings of the View pipeline")
		}
		r.partitionedBindings, r.dirtyBindings, r.journalRows = true, nil, 0
		log.Info("watermark View capture saved its bindings", zap.Uint64("seq", seq), zap.Int64("bytes", stats.Bytes),
			zap.Int64("parts", stats.Parts), zap.Duration("encodeDuration", stats.EncodeDuration),
			zap.Duration("writeDuration", stats.WriteDuration), zap.Duration("commitDuration", stats.CommitDuration),
			zap.Duration("cleanupDuration", stats.CleanupDuration),
			zap.Duration("duration", time.Since(start).Round(time.Millisecond)))
		return nil
	}
	data, err := encodeBindingsContext(ctx, bindingDelta(r.cache))
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode the bindings of the View pipeline")
	}
	if err := r.cfg.BindingStore.Replace(ctx, seq, data); err != nil {
		return err
	}
	r.journalRows = 0
	log.Info("watermark View capture saved its bindings", zap.Uint64("seq", seq), zap.Int("bytes", len(data)),
		zap.Duration("duration", time.Since(start).Round(time.Millisecond)))
	return nil
}

// journal stores the bindings the transaction of seq changes, before it
// goes to the sink.
func (r *runner) journal(ctx context.Context, seq uint64, d bindingDelta) error {
	if r.cfg.BindingStore == nil || len(d) == 0 {
		return nil
	}
	data, err := encodeBindingsContext(ctx, d)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode the bindings of the View pipeline")
	}
	if err := r.cfg.BindingStore.Append(ctx, seq, data); err != nil {
		return err
	}
	r.markDirtyBindings(d)
	for _, rows := range d {
		r.journalRows += len(rows)
	}
	r.journalSeq = seq
	return nil
}

func (r *runner) markDirtyBindings(d bindingDelta) {
	if r.dirtyBindings == nil {
		r.dirtyBindings = map[string]bool{}
	}
	for table := range d {
		r.dirtyBindings[table] = true
	}
}

// compactBindings replaces the journal by an image once it holds as many
// rows as an eighth of the cache, and the checkpoint covers it: the cache
// is then the bindings of the targets.
func (r *runner) compactBindings(ctx context.Context) error {
	if r.cfg.BindingStore == nil || r.journalRows == 0 {
		return nil
	}
	cached := 0
	for _, rows := range r.cache {
		cached += len(rows)
	}
	if r.bindingDisk != nil {
		for _, rows := range r.bindingDisk.tables {
			cached += rows.count
		}
	}
	persisted := r.durable.Persisted()
	if r.journalRows < max(4096, cached/8) || persisted.Position.File != streamFile || persisted.CommitSeq < r.journalSeq {
		return nil
	}
	return r.saveImage(ctx, persisted.CommitSeq)
}

// reconcile turns the bindings the targets hold into changes: the View rows
// that the bindings of a row reach, in the targets or in the source, if
// they differ, are read again, as deletes, whose images of bindings meet
// the contract of any View (an update or an insert asks for every column);
// their commit IDs tell that the rows may still be (IsReconcile). It keeps
// them to apply once the windows start; the journal takes the bindings with
// the last batch, so that a restart before the targets hold it compares
// again.
func (r *runner) reconcile(held bindingDelta) {
	moved, gone, added, changed := 0, 0, 0, 0
	var rows []externalsource.RowChange
	d := bindingDelta{}
	for _, t := range r.tables {
		source := t.Table.Source
		now, cached := r.cache[source]
		if !cached {
			// An untracked keyless base is not an empty table: its old
			// bindings are left to the full View comparison at handover.
			continue
		}
		before := held[source]
		// The cache of a table read whole holds the hashes of its rows; of
		// another, the windows read again what changed while it was stopped,
		// and a row whose bindings did not change keeps the hash the targets
		// hold.
		full := t.Strategy.Kind == KindFull
		for key, cols := range before {
			current, ok := now[key]
			switch {
			case !ok:
				gone++
				rows = append(rows, externalsource.RowChange{SourceTable: source, Op: externalsource.OpDelete, Before: bindingsOf(cols)})
				d.set(source, key, nil)
			case !sameBindings(bindingsOf(cols), bindingsOf(current)):
				moved++
				rows = append(rows,
					externalsource.RowChange{SourceTable: source, Op: externalsource.OpDelete, Before: bindingsOf(cols)},
					externalsource.RowChange{SourceTable: source, Op: externalsource.OpDelete, Before: bindingsOf(current)})
				d.set(source, key, current)
			case full && !sameBindings(cols, current):
				// a row read whole that changed in other columns
				changed++
				rows = append(rows, externalsource.RowChange{SourceTable: source, Op: externalsource.OpDelete, Before: bindingsOf(current)})
				d.set(source, key, current)
			case !full:
				now[key] = cols
			}
		}
		for key, cols := range now {
			if _, ok := before[key]; !ok {
				added++
				rows = append(rows, externalsource.RowChange{SourceTable: source, Op: externalsource.OpDelete, Before: bindingsOf(cols)})
				d.set(source, key, cols)
			}
		}
	}
	for from := 0; from < len(rows); from += r.cfg.BatchRows {
		r.pendingViews = append(r.pendingViews, viewBatch{rows: rows[from:min(from+r.cfg.BatchRows, len(rows))]})
	}
	if len(r.pendingViews) != 0 {
		r.pendingViews[len(r.pendingViews)-1].bindings = d
	}
	log.Info("watermark View capture compared the bindings the targets hold with the source",
		zap.Int("moved", moved), zap.Int("vanished", gone), zap.Int("new", added), zap.Int("changed", changed))
}

// primeHashes reads, before a snapshot copies the Views, the rows the
// first windows read again, those above the watermarks they start from, and
// keeps the hashes of their rows: as the Views are copied after it, a row
// that the windows read as it was refreshes no View row. Without it, a
// table whose newest rows share the last second, as a bulk update leaves
// them, has its View rows refreshed again for each.
func (r *runner) primeHashes(ctx context.Context) error {
	return r.prepareBases(ctx, "hashes", func(ctx context.Context, d Dialect, t *state, progress *bindingProgress) error {
		tbl, s := t.Table, t.Strategy
		low, ok := r.marks[tbl.Source]
		if t.bindingsPrimed || !Marked(s) || !ok || low == "" {
			return nil
		}
		cache, cols := r.cache[tbl.Source], r.bindingColumns(tbl)
		project := bindingProjection(cols)
		where := markColumn(d, tbl, s) + " > " + d.MarkParam(tbl, s, 1)
		n, start := 0, time.Now()
		err := d.Read(ctx, tbl, nil, &s, where, []string{low}, func(row []externalsource.Column, _ string) error {
			key, _, err := keyOf(tbl, row)
			if err != nil {
				return err
			}
			if _, ok := cache[key]; ok {
				cache[key] = withHash(project(row), row)
				n++
			}
			progress.rows.Add(1)
			return nil
		})
		if err != nil {
			return err
		}
		log.Info("watermark View capture read the rows its first windows read again", zap.String("table", tbl.Source),
			zap.Int("rows", n), zap.Duration("duration", time.Since(start).Round(time.Millisecond)))
		return nil
	})
}

// viewBatch is a transaction of View changes the windows start with, and
// the bindings it changes.
type viewBatch struct {
	rows     []externalsource.RowChange
	bindings bindingDelta
}

// startBindings loads the bindings the targets hold and builds the cache
// from the source; the View rows their differences reach are read again
// once the windows start. A snapshot that starts anew stores the cache.
func (r *runner) startBindings(ctx context.Context, start externalsource.Checkpoint, fresh bool) error {
	if r.bindingDisk != nil {
		return r.startDiskBindings(ctx, start, fresh)
	}
	var (
		held bindingDelta
		ok   bool
		err  error
	)
	if r.cfg.BindingStore != nil && !fresh {
		if held, ok, err = r.loadBindings(ctx, start.CommitSeq); err != nil {
			return err
		}
	}
	if err := r.buildCache(ctx, fresh); err != nil {
		return err
	}
	if fresh {
		if err := r.primeHashes(ctx); err != nil {
			return err
		}
	}
	switch {
	case r.cfg.BindingStore == nil:
	case ok:
		r.reconcile(held)
	default:
		if !fresh && start.CommitSeq > 0 {
			log.Warn("watermark View capture has no bindings of the targets: the View rows that the base rows moved " +
				"or deleted while it was stopped left are not read again; compare the Views to repair them")
		}
		return r.saveImage(ctx, r.seq)
	}
	return nil
}

// applyPendingViews applies the changes the comparison of the bindings
// made, before the first window.
func (r *runner) applyPendingViews(ctx context.Context) error {
	if r.bindingDisk != nil {
		return r.applyDiskPendingViews(ctx)
	}
	for _, b := range r.pendingViews {
		r.seq++
		if err := r.journal(ctx, r.seq, b.bindings); err != nil {
			return err
		}
		txn := &externalsource.Txn{
			CommitSeq: r.seq, Position: r.position(), Rows: b.rows,
			SourceCommitID: reconcileCommitPrefix + strconv.FormatUint(r.seq, 10),
		}
		if _, err := r.sink.Apply(ctx, txn); err != nil {
			return err
		}
	}
	r.pendingViews = nil
	return nil
}
