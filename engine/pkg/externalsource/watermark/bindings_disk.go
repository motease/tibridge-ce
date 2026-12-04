// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package watermark

import (
	"context"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"

	"github.com/cockroachdb/pebble"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// These are shared by all tables, old/current images and sweep workspaces of
// one runner. There is no decoded full-table cache. Pebble's block cache keeps
// hot reads in memory; each scan writes indexed batches, not one fsync per row.
const bindingBlockCacheBytes = 64 << 20
const bindingMemTableBytes = 8 << 20
const bindingBatchBytes = 1 << 20
const bindingBatchRows = 1024

type diskBindings struct {
	db      *pebble.DB
	dir     string
	tables  map[string]*diskBindingTable
	all     []*diskBindingTable
	handles map[string]*diskBindingTable
}

type diskBindingTable struct {
	owner  *diskBindings
	prefix []byte
	batch  *pebble.Batch
	count  int
	writes int
}

func bindingIO(err error) error {
	if err == nil {
		return nil
	}
	return errors.WrapError(errors.ErrExternalSourceFeed, err, "access View binding scratch state")
}

func openDiskBindings() (*diskBindings, error) {
	dir := os.Getenv("TICDC_SOURCE_STATE_DIR")
	if dir == "" {
		cache, err := os.UserCacheDir()
		if err != nil {
			return nil, bindingIO(err)
		}
		dir = filepath.Join(cache, "ticdc")
	}
	if !filepath.IsAbs(dir) {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("TICDC_SOURCE_STATE_DIR must be an absolute persistent directory")
	}
	dir = filepath.Join(dir, "watermark-bindings")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, bindingIO(err)
	}
	dir, err := os.MkdirTemp(dir, "run-")
	if err != nil {
		return nil, bindingIO(err)
	}
	cache := pebble.NewCache(bindingBlockCacheBytes)
	db, err := pebble.Open(dir, &pebble.Options{Cache: cache, MemTableSize: bindingMemTableBytes,
		MemTableStopWritesThreshold: 2, MaxConcurrentCompactions: func() int { return 1 }, DisableWAL: true})
	cache.Unref()
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, bindingIO(err)
	}
	return &diskBindings{db: db, dir: dir, tables: map[string]*diskBindingTable{}}, nil
}

func (d *diskBindings) table(namespace, name string) *diskBindingTable {
	// Namespace/table strings are length-delimited; source identifiers cannot
	// alias a pending journal or another table even when containing separators.
	prefix := binary.AppendUvarint(nil, uint64(len(namespace)))
	prefix = append(prefix, namespace...)
	prefix = binary.AppendUvarint(prefix, uint64(len(name)))
	prefix = append(prefix, name...)
	if d.handles == nil {
		d.handles = map[string]*diskBindingTable{}
	}
	if t := d.handles[string(prefix)]; t != nil {
		return t
	}
	t := &diskBindingTable{owner: d, prefix: prefix, batch: d.db.NewIndexedBatch()}
	d.all = append(d.all, t)
	d.handles[string(prefix)] = t
	return t
}

func (d *diskBindings) close() error {
	for _, t := range d.all {
		_ = t.close()
	}
	err := d.db.Close()
	if err != nil {
		return bindingIO(err)
	}
	// This directory was created exclusively by this run. It contains no
	// checkpoint: recovery always uses the durable target image and journal.
	return bindingIO(os.RemoveAll(d.dir))
}

func (t *diskBindingTable) key(key string) []byte {
	return append(append([]byte(nil), t.prefix...), key...)
}

func (t *diskBindingTable) get(key string) ([]externalsource.Column, bool, error) {
	value, closer, err := t.batch.Get(t.key(key))
	if err == pebble.ErrNotFound {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, bindingIO(err)
	}
	defer closer.Close()
	cols, err := decodeDiskBinding(value)
	return cols, err == nil, err
}

func encodeDiskBinding(cols []externalsource.Column) []byte {
	out := binary.AppendUvarint(nil, uint64(len(cols)))
	for _, c := range cols {
		out = binary.AppendUvarint(out, uint64(len(c.Name)))
		out = append(out, c.Name...)
		out = binary.AppendUvarint(out, uint64(len(c.Value)))
		out = append(out, c.Value...)
		out = append(out, bindingFlags(c))
	}
	return out
}

func decodeDiskBinding(data []byte) ([]externalsource.Column, error) {
	bad := func() ([]externalsource.Column, error) {
		return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid View binding scratch record")
	}
	n, size := binary.Uvarint(data)
	if size <= 0 || n > uint64(len(data))/3 {
		return bad()
	}
	data = data[size:]
	cols := make([]externalsource.Column, int(n))
	read := func() (string, bool) {
		n, size := binary.Uvarint(data)
		if size <= 0 || n > uint64(len(data)-size) {
			return "", false
		}
		value := string(data[size : size+int(n)])
		data = data[size+int(n):]
		return value, true
	}
	for i := range cols {
		name, ok := read()
		if !ok {
			return bad()
		}
		value, ok := read()
		if !ok || len(data) == 0 {
			return bad()
		}
		cols[i] = bindingColumn(name, value, data[0])
		data = data[1:]
	}
	if len(data) != 0 {
		return bad()
	}
	return cols, nil
}

func (t *diskBindingTable) set(key string, cols []externalsource.Column) error {
	if err := t.batch.Set(t.key(key), encodeDiskBinding(cols), nil); err != nil {
		return bindingIO(err)
	}
	t.writes++
	if t.batch.Len() >= bindingBatchBytes || t.writes >= bindingBatchRows {
		return t.flush()
	}
	return nil
}

func (t *diskBindingTable) remove(key string) error {
	if err := t.batch.Delete(t.key(key), nil); err != nil {
		return bindingIO(err)
	}
	t.writes++
	if t.batch.Len() >= bindingBatchBytes || t.writes >= bindingBatchRows {
		return t.flush()
	}
	return nil
}

func (t *diskBindingTable) flush() error {
	if t.writes == 0 {
		return nil
	}
	if err := t.batch.Commit(pebble.NoSync); err != nil {
		return bindingIO(err)
	}
	t.batch.Reset()
	t.writes = 0
	return nil
}

func prefixEnd(prefix []byte) []byte {
	end := append([]byte(nil), prefix...)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 255 {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

func (t *diskBindingTable) each(ctx context.Context, visit func(string, []externalsource.Column) error) error {
	if err := t.flush(); err != nil {
		return err
	}
	it, err := t.owner.db.NewIter(&pebble.IterOptions{LowerBound: t.prefix, UpperBound: prefixEnd(t.prefix)})
	if err != nil {
		return bindingIO(err)
	}
	defer it.Close()
	for it.First(); it.Valid(); it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		cols, err := decodeDiskBinding(it.Value())
		if err != nil {
			return err
		}
		if err := visit(string(it.Key()[len(t.prefix):]), cols); err != nil {
			return err
		}
	}
	return bindingIO(it.Error())
}

func (t *diskBindingTable) clear() error {
	if err := t.flush(); err != nil {
		return err
	}
	if err := t.owner.db.DeleteRange(t.prefix, prefixEnd(t.prefix), pebble.NoSync); err != nil {
		return bindingIO(err)
	}
	t.count = 0
	return nil
}

func (t *diskBindingTable) close() error { return bindingIO(t.batch.Close()) }

// BindingRows visits one row at a time, using bounded buffers. Implementations
// may visit in any order; consumers must not retain the complete input.
type BindingRows func(func([]externalsource.Column) error) error

// A source image can be streamed into scratch without decoding an entire table
// into a map. The target's version 2 representation remains unchanged.
func (t *diskBindingTable) encode(ctx context.Context, dst io.Writer, progress *bindingProgress) error {
	return encodeBindingRows(ctx, dst, func(visit func(string, []externalsource.Column) error) error { return t.each(ctx, visit) }, progress)
}
