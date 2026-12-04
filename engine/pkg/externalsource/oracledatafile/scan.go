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

// Package oracledatafile reads table rows from copies of Oracle datafiles
// (RMAN BACKUP AS COPY), without an Oracle instance: 10g and 11g, little-endian
// platforms, heap tables with their partitions, migrated and chained rows,
// rows of more than 255 columns, and BasicFile LOBs.
package oracledatafile

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"time"
)

// Column is a column of a table, in SEGMENT_COLUMN_ID order: hidden columns,
// such as the unused ones, take their place in the rows too.
type Column struct {
	Name string
	// Type is the data type as ALL_TAB_COLS names it (Supported).
	Type string
	// Default is the value, in the snapshot text format, of a NOT NULL
	// column that a row does not store: 11g adds a NOT NULL column with a
	// default to the dictionary only, so the rows written before have none.
	Default *string

	kind kind
}

// Table is a heap table and the data object ids of its segments: the table,
// or its partitions and subpartitions.
type Table struct {
	Owner, Name string
	Objds       []uint32
	Columns     []Column
}

// Value is the value of a column in the text format of the SQL snapshot; Raw
// marks the bytes of a BLOB.
type Value struct {
	Text string
	Null bool
	Raw  bool
}

// Row is a row of a table, its values in the order of Table.Columns.
type Row struct {
	Table  *Table
	RID    RID
	Values []Value
}

// PendingKind tells why a row was not read from the copy.
type PendingKind int

const (
	// Uncommitted: the row is locked by a transaction the block does not show
	// as committed. Its committed value is the one before that transaction,
	// unless the transaction committed (and its blocks were not cleaned out).
	Uncommitted PendingKind = iota + 1
	// UncommittedDelete: the row was deleted by such a transaction.
	UncommittedDelete
	// Broken: the pieces of a migrated or chained row were copied at
	// different times and do not make up the row.
	Broken
)

func (k PendingKind) String() string {
	switch k {
	case Uncommitted:
		return "uncommitted"
	case UncommittedDelete:
		return "uncommitted delete"
	case Broken:
		return "broken chain"
	}
	return fmt.Sprintf("PendingKind(%d)", int(k))
}

// Pending is a row that has to be read from the database instead: by its
// ROWID, made of Objd and RID, as of the SCN of the copy.
type Pending struct {
	Table *Table
	Objd  uint32
	RID   RID
	Kind  PendingKind
	XID   string // Uncommitted*: the transaction holding the row
}

// Options of a scan.
type Options struct {
	// Charset and NCharset are NLS_CHARACTERSET and NLS_NCHAR_CHARACTERSET.
	Charset, NCharset string
	// Workers parse blocks in parallel; 0 is GOMAXPROCS.
	Workers int
	// IOWorkers read the deferred rows, a few random blocks each, in
	// parallel; 0 is Workers. Raise it for files read over a network.
	IOWorkers int
	// MaxLOBBytes fails the scan on a larger LOB; 0 is no limit.
	MaxLOBBytes int64
	// Extents, when set, are the only blocks read, by relative file number:
	// those of the segments of the tables, their LOB segments and LOB
	// indexes (DBA_EXTENTS). Without them every block is read.
	Extents map[uint32][]Extent
	// Progress is called every ProgressEvery from the goroutine that emits.
	Progress      func(Progress)
	ProgressEvery time.Duration
	// AssumeCommitted takes every locked row as committed: its stored value
	// is emitted, and a locked delete is a delete. It holds for copies no
	// transaction was writing to, as those of a read-only tablespace (which
	// Oracle sets only once its transactions ended), whose locks are only
	// committed transactions the blocks were not cleaned out of. Broken rows
	// stay pending.
	AssumeCommitted bool
}

// Extent is a range of blocks of a file.
type Extent struct {
	Block, Blocks int
}

// Progress of a scan.
type Progress struct {
	Blocks, TotalBlocks int64
	Rows                int64
}

// Result of a scan.
type Result struct {
	Blocks      int64 // blocks read
	TableBlocks int64 // blocks of the tables
	Rows        int64 // rows emitted
	Deferred    int64 // rows read after the scan: migrated, chained, LOBs in the LOB index
	Deleted     int64
	LOBs        int64
	LOBBytes    int64
	MaxBlockSCN uint64 // highest SCN of a block of the tables
	Pending     []Pending
}

// ScanError is a row or block the scan cannot read.
type ScanError struct {
	Table  string
	RID    RID
	Column string
	Err    error
}

func (e *ScanError) Error() string {
	s := "datafile row " + e.RID.String()
	if e.Table != "" {
		s = e.Table + " " + s
	}
	if e.Column != "" {
		s += " column " + e.Column
	}
	return s + ": " + e.Err.Error()
}

func (e *ScanError) Unwrap() error { return e.Err }

// chunkBlocks is how many blocks a worker reads and parses at a time.
const chunkBlocks = 1024

// deferredGroup is how many deferred rows a worker reads at a time.
const deferredGroup = 256

type deferred struct {
	table *Table
	rid   RID
}

type chunkResult struct {
	rows     []*Row
	deferred []deferred
	pending  []Pending
	lobs     []lobEntry
	blocks   int64
	tables   int64
	deleted  int64
	lobCount int64
	lobBytes int64
	maxSCN   uint64
}

type scanner struct {
	set    *Set
	opt    Options
	dec    *decoder
	byObjd map[uint32]*Table
	lobs   lobIndex // complete once the blocks are read
}

// Scan reads the rows of the tables from the copies and emits them in the
// order of the blocks, then the deferred rows in ROWID order: the same copies
// always give the same sequence. Rows the copy cannot give are returned as
// Pending, in ROWID order. emit is called from one goroutine.
func (s *Set) Scan(ctx context.Context, tables []*Table, opt Options, emit func(*Row) error) (*Result, error) {
	dec, err := newDecoder(opt.Charset, opt.NCharset, nil)
	if err != nil {
		return nil, err
	}
	sc := &scanner{set: s, opt: opt, dec: dec, byObjd: map[uint32]*Table{}, lobs: lobIndex{}}
	for _, t := range tables {
		for i := range t.Columns {
			c := &t.Columns[i]
			if c.kind = kindOf(c.Type); c.kind == 0 {
				return nil, fmt.Errorf("%s.%s column %s: type %s is not supported", t.Owner, t.Name, c.Name, c.Type)
			}
		}
		for _, o := range t.Objds {
			if other := sc.byObjd[o]; other != nil {
				return nil, fmt.Errorf("%s.%s and %s.%s share the data object %d: clustered tables are not supported",
					other.Owner, other.Name, t.Owner, t.Name, o)
			}
			sc.byObjd[o] = t
		}
	}
	workers := opt.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	type chunk struct {
		file   *File
		lo, hi int
	}
	var chunks []chunk
	var total int64
	for _, f := range s.Files {
		for _, r := range ranges(f, opt.Extents) {
			for lo := r.Block; lo < r.Block+r.Blocks; lo += chunkBlocks {
				chunks = append(chunks, chunk{f, lo, min(lo+chunkBlocks, r.Block+r.Blocks)})
			}
			total += int64(r.Blocks)
		}
	}

	res := &Result{}
	var defers []deferred
	last := time.Now()
	report := func() {
		if opt.Progress != nil && time.Since(last) >= opt.ProgressEvery {
			opt.Progress(Progress{Blocks: res.Blocks, TotalBlocks: total, Rows: res.Rows})
			last = time.Now()
		}
	}
	consume := func(r *chunkResult) error {
		for _, row := range r.rows {
			if err := emit(row); err != nil {
				return err
			}
		}
		res.Rows += int64(len(r.rows))
		res.Blocks += r.blocks
		res.TableBlocks += r.tables
		res.Deleted += r.deleted
		res.LOBs += r.lobCount
		res.LOBBytes += r.lobBytes
		res.MaxBlockSCN = max(res.MaxBlockSCN, r.maxSCN)
		res.Pending = append(res.Pending, r.pending...)
		defers = append(defers, r.deferred...)
		for _, e := range r.lobs {
			sc.lobs.add(e)
		}
		report()
		return nil
	}

	// 1. the blocks, in order
	bufs := make([][]byte, workers)
	blocks := make([][]byte, workers)
	for i := range bufs {
		bufs[i] = make([]byte, chunkBlocks*s.BlockSize)
		blocks[i] = make([]byte, s.BlockSize)
	}
	err = ordered(ctx, workers, len(chunks), func(w, i int) (*chunkResult, error) {
		c := chunks[i]
		return sc.chunk(c.file, c.lo, c.hi, bufs[w], blocks[w])
	}, consume)
	if err != nil {
		return nil, err
	}

	// 2. the deferred rows, the LOB indexes now complete
	sort.Slice(defers, func(i, j int) bool { return defers[i].rid.less(defers[j].rid) })
	res.Deferred = int64(len(defers))
	groups := (len(defers) + deferredGroup - 1) / deferredGroup
	io := max(workers, opt.IOWorkers)
	for len(blocks) < io {
		blocks = append(blocks, make([]byte, s.BlockSize))
	}
	err = ordered(ctx, io, groups, func(w, i int) (*chunkResult, error) {
		return sc.deferredRows(defers[i*deferredGroup:min((i+1)*deferredGroup, len(defers))], blocks[w])
	}, consume)
	if err != nil {
		return nil, err
	}
	sort.Slice(res.Pending, func(i, j int) bool { return res.Pending[i].RID.less(res.Pending[j].RID) })
	if opt.Progress != nil {
		opt.Progress(Progress{Blocks: res.Blocks, TotalBlocks: total, Rows: res.Rows})
	}
	return res, nil
}

// ranges returns the block ranges of a file to read, sorted and merged:
// its extents, or the whole file.
func ranges(f *File, extents map[uint32][]Extent) []Extent {
	if extents == nil {
		return []Extent{{Block: 1, Blocks: f.Blocks - 1}}
	}
	es := append([]Extent(nil), extents[f.Rfile]...)
	sort.Slice(es, func(i, j int) bool { return es[i].Block < es[j].Block })
	var out []Extent
	for _, e := range es {
		lo, hi := max(e.Block, 1), min(e.Block+e.Blocks, f.Blocks)
		if lo >= hi {
			continue
		}
		if n := len(out); n > 0 && lo <= out[n-1].Block+out[n-1].Blocks {
			out[n-1].Blocks = max(out[n-1].Blocks, hi-out[n-1].Block)
			continue
		}
		out = append(out, Extent{Block: lo, Blocks: hi - lo})
	}
	return out
}

// chunk parses blocks lo..hi-1 of a file.
func (sc *scanner) chunk(f *File, lo, hi int, buf, block []byte) (*chunkResult, error) {
	bs := sc.set.BlockSize
	buf = buf[:(hi-lo)*bs]
	if _, err := f.f.ReadAt(buf, int64(lo)*int64(bs)); err != nil {
		return nil, fmt.Errorf("%s: %v", f.Path, err)
	}
	r := &chunkResult{blocks: int64(hi - lo)}
	for i := 0; i < hi-lo; i++ {
		b := buf[i*bs : (i+1)*bs]
		if b[0] != typeData {
			continue
		}
		dba := f.Rfile<<22 | uint32(lo+i)
		switch b[ktbbhOff] {
		case 2:
			if err := sc.indexBlock(b, dba, r); err != nil {
				return nil, err
			}
		case 1:
			t := sc.byObjd[le32(b[ktbbhOff+4:])]
			if t == nil {
				continue
			}
			if err := sc.tableBlock(t, b, dba, block, r); err != nil {
				return nil, err
			}
		}
	}
	return r, nil
}

func (sc *scanner) indexBlock(b []byte, dba uint32, r *chunkResult) error {
	if verify(b) != nil {
		// an index block of some other object, being written: LOB index
		// blocks of the tables are checked when a LOB needs them
		return nil
	}
	h, err := parseHeader(b)
	if err != nil {
		return nil
	}
	entries, err := lobIndexEntries(b, h)
	if err != nil {
		return &ScanError{RID: RID{DBA: dba}, Err: fmt.Errorf("LOB index block: %v", err)}
	}
	r.lobs = append(r.lobs, entries...)
	return nil
}

func (sc *scanner) tableBlock(t *Table, b []byte, dba uint32, block []byte, r *chunkResult) error {
	name := t.Owner + "." + t.Name
	fail := func(rid RID, err error) error { return &ScanError{Table: name, RID: rid, Err: err} }
	if err := verify(b); err != nil {
		return fail(RID{DBA: dba}, err)
	}
	h, err := parseHeader(b)
	if err != nil {
		return fail(RID{DBA: dba}, err)
	}
	if h.rdba != dba {
		return fail(RID{DBA: dba}, fmt.Errorf("block claims to be %d.%d", h.rdba>>22, h.rdba&0x3fffff))
	}
	r.tables++
	r.maxSCN = max(r.maxSCN, h.scn)
	if h.ntab == 0 {
		return nil // formatted, never used
	}
	if h.ntab != 1 {
		return fail(RID{DBA: dba}, fmt.Errorf("%d tables in the block: clustered tables are not supported", h.ntab))
	}
	for slot, off := range rowSlots(b, h) {
		if off < 0 {
			continue
		}
		rid := RID{DBA: dba, Slot: uint16(slot)}
		p, err := parseRow(b, off)
		if err != nil {
			return fail(rid, err)
		}
		if p.flag&rowHead == 0 {
			continue // a piece, read when its row is
		}
		lock, locked := sc.lockOf(h, p)
		if p.flag&rowDel != 0 {
			r.deleted++
			if locked {
				r.pending = append(r.pending, Pending{Table: t, Objd: h.objd, RID: rid, Kind: UncommittedDelete, XID: lock.xid()})
			}
			continue
		}
		if locked {
			r.pending = append(r.pending, Pending{Table: t, Objd: h.objd, RID: rid, Kind: Uncommitted, XID: lock.xid()})
			continue
		}
		if p.flag&rowFirst == 0 || p.flag&rowLast == 0 {
			r.deferred = append(r.deferred, deferred{t, rid})
			continue
		}
		row, later, err := sc.row(t, rid, p.cols, nil, block, r)
		if isMismatch(err) {
			r.pending = append(r.pending, Pending{Table: t, Objd: h.objd, RID: rid, Kind: Broken})
			continue
		}
		if err != nil {
			return err
		}
		if later {
			r.deferred = append(r.deferred, deferred{t, rid})
			continue
		}
		r.rows = append(r.rows, row)
	}
	return nil
}

// lobReadLimit bounds the stored bytes of a LOB read before its value is
// checked against MaxLOBBytes, as the SQL snapshot checks it: the bytes of
// the value, UTF-8 for text. A character LOB stored as AL16UTF16 (2 bytes a
// character) has at least half as many bytes in UTF-8, so only one of more
// than twice the limit is too large unread; a 5M-character ASCII CLOB is 10MB
// stored and 5MB read.
func lobReadLimit(k kind, width int, max int64) int64 {
	if max <= 0 || k == kindBLOB || width != 2 {
		return max
	}
	return 2 * max
}

func isMismatch(err error) bool {
	var m *lobMismatch
	return errors.As(err, &m)
}

// lockOf is lockOf of the scan: no row is locked when AssumeCommitted.
func (sc *scanner) lockOf(h *blockHeader, p *piece) (itl, bool) {
	if sc.opt.AssumeCommitted {
		return itl{}, false
	}
	return lockOf(h, p)
}

// lockOf returns the ITL of a locked row the block does not show as committed.
func lockOf(h *blockHeader, p *piece) (itl, bool) {
	if p.lock == 0 {
		return itl{}, false
	}
	i := int(p.lock) - 1
	if i >= len(h.itls) {
		return itl{}, true
	}
	return h.itls[i], !h.itls[i].committed()
}

// row decodes the values of a row. With no LOB index (x nil), later reports a
// LOB that needs it.
func (sc *scanner) row(t *Table, rid RID, cols [][]byte, x lobIndex, block []byte, r *chunkResult) (_ *Row, later bool, _ error) {
	name := t.Owner + "." + t.Name
	if len(cols) > len(t.Columns) {
		return nil, false, &ScanError{Table: name, RID: rid,
			Err: fmt.Errorf("the row has %d columns, the dictionary %d: the table changed after the copy", len(cols), len(t.Columns))}
	}
	vals := make([]Value, len(t.Columns))
	for i := range t.Columns {
		c := &t.Columns[i]
		if i >= len(cols) || cols[i] == nil {
			// Trailing NULLs are not stored, nor the values of columns added
			// to the dictionary only.
			if i >= len(cols) && c.Default != nil {
				vals[i] = Value{Text: *c.Default}
			} else {
				vals[i] = Value{Null: true}
			}
			continue
		}
		fail := func(err error) error { return &ScanError{Table: name, RID: rid, Column: c.Name, Err: err} }
		if !c.kind.lob() {
			v, err := sc.dec.scalar(c.kind, cols[i])
			if err != nil {
				return nil, false, fail(fmt.Errorf("%v (bytes %x)", err, cols[i]))
			}
			vals[i] = Value{Text: v}
			continue
		}
		loc, err := parseLocator(cols[i])
		if err != nil {
			return nil, false, fail(err)
		}
		if x == nil && loc.needsIndex() {
			return nil, true, nil
		}
		data, err := sc.set.readLOB(loc, x, lobReadLimit(c.kind, loc.width, sc.opt.MaxLOBBytes), block)
		if err != nil {
			var big *LOBTooLargeError
			if errors.As(err, &big) && c.kind != kindBLOB && loc.width == 2 {
				// the stored bytes are 2 a character: as text, at least half
				big.Bytes, big.AtLeast = big.Bytes/2, true
			}
			return nil, false, fail(err)
		}
		v := Value{Raw: c.kind == kindBLOB, Text: string(data)}
		if !v.Raw {
			switch {
			case loc.width == 2: // a CLOB of a varying-width character set, or an NCLOB
				v.Text, err = decodeUTF16(data)
			case c.kind == kindNCLOB:
				v.Text, err = sc.dec.ntext(data)
			default:
				v.Text, err = sc.dec.text(data)
			}
			if err != nil {
				return nil, false, fail(err)
			}
			if sc.opt.MaxLOBBytes > 0 && int64(len(v.Text)) > sc.opt.MaxLOBBytes {
				return nil, false, fail(&LOBTooLargeError{Bytes: int64(len(v.Text))})
			}
		}
		vals[i] = v
		r.lobCount++
		r.lobBytes += int64(len(data))
	}
	return &Row{Table: t, RID: rid, Values: vals}, false, nil
}

// deferredRows reads rows by their head ROWID: migrated and chained rows,
// whose pieces it follows, and rows of LOBs in the LOB index.
func (sc *scanner) deferredRows(ds []deferred, block []byte) (*chunkResult, error) {
	r := &chunkResult{}
	// the rows of a group are in ROWID order: their pieces often share blocks
	cache := map[uint32][]byte{}
	for _, d := range ds {
		name := d.table.Owner + "." + d.table.Name
		head, h, err := sc.piece(d.rid, cache)
		if err != nil {
			return nil, &ScanError{Table: name, RID: d.rid, Err: err}
		}
		cols := append([][]byte(nil), head.cols...)
		var pend *Pending
		broken := false
		p := head
		for hops := 0; p.hasNext && !broken; hops++ {
			if hops > 1000 {
				return nil, &ScanError{Table: name, RID: d.rid, Err: fmt.Errorf("row chain loop")}
			}
			next, nh, err := sc.piece(p.next, cache)
			switch {
			case err != nil, nh.objd != h.objd, next.flag&rowDel != 0, next.flag&rowHead != 0,
				next.flag&rowFirst != 0 && next.hrid != d.rid:
				// pieces copied at different times, or reused since
				broken = true
				continue
			}
			if lock, locked := sc.lockOf(nh, next); locked && pend == nil {
				pend = &Pending{Table: d.table, Objd: h.objd, RID: d.rid, Kind: Uncommitted, XID: lock.xid()}
			}
			nc := next.cols
			if p.flag&rowNext != 0 && next.flag&rowPrev != 0 && len(cols) > 0 && len(nc) > 0 {
				// a column split across pieces: N on this piece, P on the next
				last := len(cols) - 1
				cols[last] = append(append([]byte(nil), cols[last]...), nc[0]...)
				nc = nc[1:]
			}
			cols = append(cols, nc...)
			p = next
		}
		switch {
		case broken || p.flag&rowLast == 0:
			r.pending = append(r.pending, Pending{Table: d.table, Objd: h.objd, RID: d.rid, Kind: Broken})
		case pend != nil:
			r.pending = append(r.pending, *pend)
		default:
			row, _, err := sc.row(d.table, d.rid, cols, sc.lobs, block, r)
			if isMismatch(err) {
				r.pending = append(r.pending, Pending{Table: d.table, Objd: h.objd, RID: d.rid, Kind: Broken})
				continue
			}
			if err != nil {
				return nil, err
			}
			r.rows = append(r.rows, row)
		}
	}
	return r, nil
}

// piece reads the row piece at rid, its values detached from the block,
// which stays in cache.
func (sc *scanner) piece(rid RID, cache map[uint32][]byte) (*piece, *blockHeader, error) {
	block, ok := cache[rid.DBA]
	if !ok {
		block = make([]byte, sc.set.BlockSize)
		if err := sc.set.readBlock(rid.DBA, block); err != nil {
			return nil, nil, err
		}
		cache[rid.DBA] = block
	}
	if block[0] != typeData || block[ktbbhOff] != 1 {
		return nil, nil, fmt.Errorf("block %d.%d is no table block", rid.File(), rid.Block())
	}
	if err := verify(block); err != nil {
		return nil, nil, err
	}
	h, err := parseHeader(block)
	if err != nil {
		return nil, nil, err
	}
	offs := rowSlots(block, h)
	if h.ntab != 1 || int(rid.Slot) >= len(offs) || offs[rid.Slot] < 0 {
		return nil, h, fmt.Errorf("no row in slot %d", rid.Slot)
	}
	p, err := parseRow(block, offs[rid.Slot])
	if err != nil {
		return nil, h, err
	}
	return p.detach(), h, nil
}

// ordered runs work(worker, i) for i in 0..jobs-1 on n workers and consumes
// the results in the order of i, from the calling goroutine.
func ordered[T any](ctx context.Context, n, jobs int, work func(w, i int) (T, error), consume func(T) error) error {
	if jobs == 0 {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		i   int
		v   T
		err error
	}
	todo := make(chan int)
	done := make(chan result, n)
	// bounds the results waiting for an earlier one
	window := make(chan struct{}, 2*n)
	var wg sync.WaitGroup
	for w := 0; w < n; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := range todo {
				v, err := work(w, i)
				select {
				case done <- result{i, v, err}:
				case <-ctx.Done():
					return
				}
			}
		}(w)
	}
	go func() {
		defer close(todo)
		for i := 0; i < jobs; i++ {
			select {
			case window <- struct{}{}:
			case <-ctx.Done():
				return
			}
			select {
			case todo <- i:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		wg.Wait()
		close(done)
	}()
	waiting := map[int]result{}
	next := 0
	for r := range done {
		waiting[r.i] = r
		for {
			w, ok := waiting[next]
			if !ok {
				break
			}
			delete(waiting, next)
			if w.err != nil {
				return w.err
			}
			if err := consume(w.v); err != nil {
				return err
			}
			<-window
			next++
		}
	}
	if next < jobs {
		if err := ctx.Err(); err != nil {
			return err
		}
		return fmt.Errorf("scan stopped after %d of %d parts", next, jobs)
	}
	return nil
}
