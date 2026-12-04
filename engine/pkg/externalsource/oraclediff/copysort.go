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

package oraclediff

import (
	"bufio"
	"container/heap"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/tidb/pkg/types"
)

// The copies give the rows of a table in the order of its blocks, the
// merge wants them in key order: a copySorter sorts them, in memory while
// the sorters of all tables hold less than their budget, and beyond it in
// sorted runs on disk that are merged as they are read. Rows are kept as the
// text of their values, and sorted by the target datums of their key, as
// compareKeys orders them.

// copyRow is a row of a sorter: the datums of its key, and its values.
type copyRow struct {
	key []types.Datum
	rec []byte
}

// copySorter sorts the rows of one table.
type copySorter struct {
	t     *table
	dir   string
	rows  []copyRow
	bytes int64
	runs  []string
}

// sortBudget is the memory the sorters of a comparison share.
type sortBudget struct {
	limit, used int64
	sorters     []*copySorter
}

func (b *sortBudget) newSorter(t *table, dir string) *copySorter {
	s := &copySorter{t: t, dir: dir}
	b.sorters = append(b.sorters, s)
	return s
}

// key returns the datums of the key of the values of t.cols.
func (s *copySorter) key(cols []externalsource.Column) ([]types.Datum, error) {
	t := s.t
	key := make([]types.Datum, len(t.keys))
	for i, k := range t.keys {
		c := t.cols[k]
		d, lossy, err := c.oracleDatum(t.oracleConv, cols[k])
		if err != nil {
			return nil, errors.Annotatef(err, "read %s", t.source)
		}
		if lossy {
			return nil, t.lossyKey(c, cols[k].Value)
		}
		key[i] = d
	}
	return key, nil
}

// add keeps a row of s; the largest sorter goes to disk when the sorters
// hold more than the budget.
func (b *sortBudget) add(s *copySorter, key []types.Datum, cols []externalsource.Column) error {
	rec := encodeCopyRow(cols)
	size := int64(len(rec)) + int64(len(key))*72 + 48
	s.rows = append(s.rows, copyRow{key: key, rec: rec})
	s.bytes += size
	b.used += size
	if b.used <= b.limit {
		return nil
	}
	largest := s
	for _, o := range b.sorters {
		if o.bytes > largest.bytes {
			largest = o
		}
	}
	b.used -= largest.bytes
	return largest.spill()
}

// drop forgets the rows of a sorter whose table failed.
func (b *sortBudget) drop(s *copySorter) {
	b.used -= s.bytes
	s.rows, s.bytes = nil, 0
}

func (s *copySorter) sort() error {
	var err error
	sort.SliceStable(s.rows, func(i, j int) bool {
		c, e := compareKeys(s.rows[i].key, s.rows[j].key)
		if e != nil && err == nil {
			err = e
		}
		return c < 0
	})
	return err
}

// spill writes the rows in memory to a sorted run.
func (s *copySorter) spill() error {
	if len(s.rows) == 0 {
		return nil
	}
	if err := s.sort(); err != nil {
		return err
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return errors.WrapError(errors.ErrExternalSourceDiff, err, "create "+s.dir)
	}
	path := filepath.Join(s.dir, "run-"+strconv.Itoa(len(s.runs)))
	f, err := os.Create(path)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceDiff, err, "create "+path)
	}
	w := bufio.NewWriterSize(f, 1<<20)
	var n [binary.MaxVarintLen64]byte
	for _, r := range s.rows {
		w.Write(n[:binary.PutUvarint(n[:], uint64(len(r.rec)))])
		w.Write(r.rec)
	}
	err = w.Flush()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceDiff, err, "write "+path)
	}
	s.runs = append(s.runs, path)
	s.rows, s.bytes = nil, 0
	return nil
}

// sorted returns the rows of s in key order, as the values of t.cols; next
// returns nil at the end. close releases the runs.
func (s *copySorter) sorted() (next func() ([]externalsource.Column, error), closeRuns func(), err error) {
	if len(s.runs) == 0 {
		if err := s.sort(); err != nil {
			return nil, nil, err
		}
		rows := s.rows
		s.rows = nil
		i := 0
		return func() ([]externalsource.Column, error) {
			if i == len(rows) {
				return nil, nil
			}
			r := rows[i]
			rows[i] = copyRow{}
			i++
			return s.t.decodeCopyRow(r.rec)
		}, func() {}, nil
	}
	if err := s.spill(); err != nil {
		return nil, nil, err
	}
	h := &runHeap{}
	closeRuns = func() {
		for _, r := range h.all {
			r.f.Close()
		}
	}
	for _, path := range s.runs {
		f, err := os.Open(path)
		if err != nil {
			closeRuns()
			return nil, nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "open "+path)
		}
		r := &runReader{s: s, f: f, r: bufio.NewReaderSize(f, 1<<20), path: path}
		h.all = append(h.all, r)
		ok, err := r.advance()
		if err != nil {
			closeRuns()
			return nil, nil, err
		}
		if ok {
			h.items = append(h.items, r)
		}
	}
	heap.Init(h)
	return func() ([]externalsource.Column, error) {
		if h.err != nil {
			return nil, h.err
		}
		if len(h.items) == 0 {
			return nil, nil
		}
		r := h.items[0]
		cols := r.cols
		ok, err := r.advance()
		if err != nil {
			return nil, err
		}
		if ok {
			heap.Fix(h, 0)
		} else {
			heap.Pop(h)
		}
		return cols, h.err
	}, closeRuns, nil
}

// runReader reads a sorted run.
type runReader struct {
	s    *copySorter
	f    *os.File
	r    *bufio.Reader
	path string
	key  []types.Datum
	cols []externalsource.Column
}

func (r *runReader) advance() (bool, error) {
	n, err := binary.ReadUvarint(r.r)
	if err == io.EOF {
		return false, nil
	}
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceDiff, err, "read "+r.path)
	}
	rec := make([]byte, n)
	if _, err := io.ReadFull(r.r, rec); err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceDiff, err, "read "+r.path)
	}
	if r.cols, err = r.s.t.decodeCopyRow(rec); err != nil {
		return false, err
	}
	if r.key, err = r.s.key(r.cols); err != nil {
		return false, err
	}
	return true, nil
}

type runHeap struct {
	all, items []*runReader
	err        error
}

func (h *runHeap) Len() int { return len(h.items) }
func (h *runHeap) Less(i, j int) bool {
	c, err := compareKeys(h.items[i].key, h.items[j].key)
	if err != nil && h.err == nil {
		h.err = err
	}
	return c < 0
}
func (h *runHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *runHeap) Push(x any)    { h.items = append(h.items, x.(*runReader)) }
func (h *runHeap) Pop() any {
	n := len(h.items)
	x := h.items[n-1]
	h.items = h.items[:n-1]
	return x
}

// A row is kept as, per value: a byte of flags (null, raw), the length of
// the text and the text.
const (
	copyNull byte = 1 << iota
	copyRaw
)

func encodeCopyRow(cols []externalsource.Column) []byte {
	size := 0
	for _, c := range cols {
		size += 1 + binary.MaxVarintLen64 + len(c.Value)
	}
	b := make([]byte, 0, size)
	for _, c := range cols {
		var flags byte
		if c.Null {
			flags |= copyNull
		}
		if c.Raw {
			flags |= copyRaw
		}
		b = append(b, flags)
		b = binary.AppendUvarint(b, uint64(len(c.Value)))
		b = append(b, c.Value...)
	}
	return b
}

// decodeCopyRow reads the values of t.cols back.
func (t *table) decodeCopyRow(b []byte) ([]externalsource.Column, error) {
	cols := make([]externalsource.Column, len(t.cols))
	for i, c := range t.cols {
		if len(b) == 0 {
			return nil, errors.ErrExternalSourceDiff.GenWithStackByArgs("a sorted row of " + t.source + " is cut short")
		}
		flags := b[0]
		n, w := binary.Uvarint(b[1:])
		if w <= 0 || uint64(len(b)-1-w) < n {
			return nil, errors.ErrExternalSourceDiff.GenWithStackByArgs("a sorted row of " + t.source + " is cut short")
		}
		b = b[1+w:]
		cols[i] = externalsource.Column{Name: c.source, Value: string(b[:n]), Null: flags&copyNull != 0, Raw: flags&copyRaw != 0}
		b = b[n:]
	}
	return cols, nil
}
