// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package watermark

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

func (r *runner) startDiskBindings(ctx context.Context, start externalsource.Checkpoint, fresh bool) error {
	held := map[string]*diskBindingTable{}
	get := func(table string) *diskBindingTable {
		if held[table] == nil {
			held[table] = r.bindingDisk.table("old", table)
		}
		return held[table]
	}
	found := false
	if r.cfg.BindingStore != nil && !fresh {
		store, ok := r.cfg.BindingStore.(BindingSnapshotStore)
		if !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("disk View bindings require a streaming snapshot store")
		}
		partitioned := true
		var err error
		found, err = store.LoadSnapshot(ctx, start.CommitSeq, func(table string, src io.Reader) error {
			if table == "" {
				partitioned = false
				return decodeLegacyBindingRows(ctx, src, func(table, key string, cols []externalsource.Column) error {
					t := get(table)
					t.count++
					return t.set(key, cols)
				})
			}
			t := get(table)
			return decodeBindingRows(ctx, src, func(key string, cols []externalsource.Column) error {
				_, exists, err := t.get(key)
				if err != nil {
					return err
				}
				if exists {
					return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("duplicate binding key")
				}
				t.count++
				return t.set(key, cols)
			})
		}, func(record []byte) error {
			// Old journals may be large: stream them as well, rather than
			// materializing a second full map on recovery.
			return decodeLegacyBindingRows(ctx, bytes.NewReader(record), func(table, key string, cols []externalsource.Column) error {
				if r.dirtyBindings == nil {
					r.dirtyBindings = map[string]bool{}
				}
				r.dirtyBindings[table] = true
				t := get(table)
				_, exists, err := t.get(key)
				if err != nil {
					return err
				}
				if cols == nil {
					if exists {
						t.count--
					}
					return t.remove(key)
				}
				if !exists {
					t.count++
				}
				return t.set(key, cols)
			})
		})
		if err != nil {
			return err
		}
		r.partitionedBindings = found && partitioned
	}
	if err := r.buildDiskCache(ctx, fresh); err != nil {
		return err
	}
	if fresh {
		if err := r.primeDiskHashes(ctx); err != nil {
			return err
		}
	}
	if found {
		if err := r.reconcileDisk(ctx, held); err != nil {
			return err
		}
		for _, t := range held {
			if err := t.clear(); err != nil {
				return err
			}
		}
		return nil
	}
	if r.cfg.BindingStore == nil {
		return nil
	}
	if !fresh && start.CommitSeq > 0 {
		log.Warn("watermark View capture has no bindings of the targets: compare the Views to repair moved or deleted rows")
	}
	return r.saveDiskImage(ctx, r.seq)
}

func decodeBindingRows(ctx context.Context, src io.Reader, visit func(string, []externalsource.Column) error) error {
	z, err := gzip.NewReader(src)
	if err != nil {
		return bindingIO(err)
	}
	defer z.Close()
	d := json.NewDecoder(z)
	var header bindingHeader
	if err := d.Decode(&header); err != nil {
		return bindingIO(err)
	}
	if header.Version != 2 {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("unsupported binding table version")
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var record bindingRecord
		if err := d.Decode(&record); err != nil {
			if err == io.EOF {
				return nil
			}
			return bindingIO(err)
		}
		if len(record.Values) > len(header.Columns) || len(record.Flags) != len(record.Values) {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid binding row")
		}
		cols := make([]externalsource.Column, len(record.Values))
		for i, value := range record.Values {
			cols[i] = bindingColumn(header.Columns[i], string(value), record.Flags[i])
		}
		if err := visit(string(record.Key), cols); err != nil {
			return err
		}
	}
}

func decodeLegacyBindingRows(ctx context.Context, src io.Reader, visit func(string, string, []externalsource.Column) error) error {
	z, err := gzip.NewReader(src)
	if err != nil {
		return bindingIO(err)
	}
	defer z.Close()
	d := json.NewDecoder(z)
	if err := bindingDelimiter(d, '{'); err != nil {
		return err
	}
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return bindingIO(err)
		}
		table, ok := token.(string)
		if !ok {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid binding table")
		}
		if err := bindingDelimiter(d, '{'); err != nil {
			return err
		}
		for d.More() {
			if err := ctx.Err(); err != nil {
				return err
			}
			token, err := d.Token()
			if err != nil {
				return bindingIO(err)
			}
			key, ok := token.(string)
			if !ok {
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid binding key")
			}
			var record []bindingCol
			if err := d.Decode(&record); err != nil {
				return bindingIO(err)
			}
			var cols []externalsource.Column
			if record != nil {
				cols = make([]externalsource.Column, len(record))
			}
			for i, col := range record {
				cols[i] = bindingColumn(col.N, col.V, col.F)
			}
			if err := visit(table, key, cols); err != nil {
				return err
			}
		}
		if err := bindingDelimiter(d, '}'); err != nil {
			return err
		}
	}
	if err := bindingDelimiter(d, '}'); err != nil {
		return err
	}
	var trailing any
	if err := d.Decode(&trailing); err != io.EOF {
		if err != nil {
			return bindingIO(err)
		}
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("trailing binding data")
	}
	return nil
}

func (r *runner) saveDiskImage(ctx context.Context, seq uint64) error {
	store, ok := r.cfg.BindingStore.(BindingSnapshotStore)
	if !ok {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("disk View bindings require a streaming snapshot store")
	}
	tables := map[string]bool{}
	for name := range r.bindingDisk.tables {
		tables[name] = !r.partitionedBindings || r.dirtyBindings[name]
	}
	progress := &bindingProgress{}
	stop := progress.report(ctx, "save bindings", 1, len(tables))
	defer stop()
	start := time.Now()
	stats, err := store.ReplaceSnapshot(ctx, seq, tables, func(table string, dst io.Writer) error {
		err := r.bindingDisk.tables[table].encode(ctx, dst, progress)
		if err == nil {
			progress.tables.Add(1)
		}
		return err
	})
	if err != nil {
		return err
	}
	r.partitionedBindings, r.dirtyBindings, r.journalRows = true, nil, 0
	log.Info("watermark View capture saved its bindings", zap.Uint64("seq", seq), zap.Int64("bytes", stats.Bytes),
		zap.Int64("parts", stats.Parts), zap.Duration("encodeDuration", stats.EncodeDuration),
		zap.Duration("writeDuration", stats.WriteDuration), zap.Duration("commitDuration", stats.CommitDuration),
		zap.Duration("cleanupDuration", stats.CleanupDuration), zap.Duration("duration", time.Since(start)))
	return nil
}

type diskViewBatch struct {
	Rows     []externalsource.RowChange
	Bindings bindingDelta
}

func (r *runner) reconcileDisk(ctx context.Context, held map[string]*diskBindingTable) error {
	r.pendingBindingDisk = r.bindingDisk.table("pending", "")
	var batch diskViewBatch
	batch.Bindings = bindingDelta{}
	bytesUsed, count := 0, 0
	flush := func() error {
		if len(batch.Rows) == 0 {
			return nil
		}
		var data bytes.Buffer
		if err := gob.NewEncoder(&data).Encode(batch); err != nil {
			return bindingIO(err)
		}
		if err := r.pendingBindingDisk.set(fmt.Sprintf("%020d", count), []externalsource.Column{{Value: data.String(), Raw: true}}); err != nil {
			return err
		}
		count++
		batch = diskViewBatch{Bindings: bindingDelta{}}
		bytesUsed = 0
		return nil
	}
	add := func(table, key string, current []externalsource.Column, images ...[]externalsource.Column) error {
		for _, image := range images {
			batch.Rows = append(batch.Rows, externalsource.RowChange{SourceTable: table, Op: externalsource.OpDelete, Before: bindingsOf(image)})
			bytesUsed += bindingRowBytes(image) + len(table) + len(key)
		}
		batch.Bindings.set(table, key, current)
		if len(batch.Rows) >= r.cfg.BatchRows || bytesUsed >= bindingBatchBytes {
			return flush()
		}
		return nil
	}
	for _, state := range r.tables {
		source := state.Table.Source
		now, exists := r.bindingDisk.tables[source]
		if !exists {
			continue
		}
		before := held[source]
		if before != nil {
			err := before.each(ctx, func(key string, cols []externalsource.Column) error {
				current, exists, err := now.get(key)
				if err != nil {
					return err
				}
				switch {
				case !exists:
					return add(source, key, nil, cols)
				case !sameBindings(bindingsOf(cols), bindingsOf(current)):
					return add(source, key, current, cols, current)
				case state.Strategy.Kind == KindFull && !sameBindings(cols, current):
					return add(source, key, current, current)
				case state.Strategy.Kind != KindFull && !sameBindings(cols, current):
					return now.set(key, cols)
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		if err := now.each(ctx, func(key string, cols []externalsource.Column) error {
			if before != nil {
				_, exists, err := before.get(key)
				if err != nil {
					return err
				}
				if exists {
					return nil
				}
			}
			return add(source, key, cols, cols)
		}); err != nil {
			return err
		}
	}
	if err := flush(); err != nil {
		return err
	}
	log.Info("watermark View capture compared its bindings on disk", zap.Int("batches", count))
	return nil
}

func (r *runner) applyDiskPendingViews(ctx context.Context) error {
	if r.pendingBindingDisk == nil {
		return nil
	}
	err := r.pendingBindingDisk.each(ctx, func(_ string, cols []externalsource.Column) error {
		var batch diskViewBatch
		if len(cols) != 1 {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid pending binding batch")
		}
		if err := gob.NewDecoder(bytes.NewBufferString(cols[0].Value)).Decode(&batch); err != nil {
			return bindingIO(err)
		}
		if err := r.waitBindingWrites(ctx, false); err != nil {
			return err
		}
		r.seq++
		if err := r.journal(ctx, r.seq, batch.Bindings); err != nil {
			return err
		}
		_, err := r.sink.Apply(ctx, &externalsource.Txn{CommitSeq: r.seq, Position: r.position(), Rows: batch.Rows, SourceCommitID: reconcileCommitPrefix + strconv.FormatUint(r.seq, 10)})
		if err == nil {
			r.trackBindingWrite(batch.Rows)
		}
		return err
	})
	if err != nil {
		return err
	}
	return r.pendingBindingDisk.clear()
}

func bindingRowBytes(cols []externalsource.Column) int {
	n := 128 + len(cols)*128
	for _, c := range cols {
		n += len(c.Name) + len(c.Value)
	}
	return n
}
