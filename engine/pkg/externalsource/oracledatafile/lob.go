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

package oracledatafile

import (
	"errors"
	"fmt"
	"sort"
)

// BasicFile LOBs, the 10g and 11g default, checked against block dumps of 11g.
//
// The row holds a locator, big-endian: 2 bytes of maximum length (0x0054), 2
// of version, 4 of flags (first byte: 1 BLOB, 2 CLOB, 4 NCLOB; 0x04 in the
// second: storage in row enabled), 2 bytes per character (2: the text is
// AL16UTF16), the 10-byte LOB id. With storage in row enabled an inode
// follows; otherwise it is the LOB index entry of page 0:
//
//	size 2, flag 1 (0x08: data in row), 1 spare, full chunks 4, bytes in the
//	last chunk 2, version 6, then the data in row or the addresses of the
//	first chunks (up to 12 in a row, 4 in the LOB index)
//
// The LOB index holds the other chunk addresses: key LOB id + first page (4
// bytes), 32 bytes of data = 8 addresses. A LOB data block (type 0x28) has the
// LOB id at 24, its page number at 44 (little-endian) and the data from 56 up
// to the tail (8132 bytes in an 8K block); in a freelist (MSSM) tablespace the
// type is 0x1b, the layout the same. One chunk is one block: LOBs with
// larger chunks are not supported.
const lobDataOff = 56

type lobLocator struct {
	width int    // bytes per character: 2 means stored as AL16UTF16
	lobid string // 10 bytes
	inode *lobInode
}

type lobInode struct {
	inRow  bool
	blocks uint32 // full chunks
	last   int    // bytes in the last chunk
	data   []byte // data in row
	dbas   []uint32
}

func parseLocator(b []byte) (*lobLocator, error) {
	if len(b) < 20 {
		return nil, fmt.Errorf("LOB locator of %d bytes", len(b))
	}
	if b[4] != 1 && b[4] != 2 && b[4] != 4 {
		return nil, fmt.Errorf("LOB locator of type 0x%02x (flags % x): only BasicFile LOBs are supported", b[4], b[4:8])
	}
	l := &lobLocator{width: int(be16(b[8:])), lobid: string(b[10:20])}
	if len(b) > 20 {
		in, err := parseInode(b[20:])
		if err != nil {
			return nil, err
		}
		l.inode = in
	}
	return l, nil
}

func parseInode(b []byte) (*lobInode, error) {
	if len(b) < 16 {
		return nil, fmt.Errorf("LOB inode of %d bytes", len(b))
	}
	size := int(be16(b))
	if size < 16 || size > len(b) {
		return nil, fmt.Errorf("LOB inode size %d of %d bytes", size, len(b))
	}
	in := &lobInode{inRow: b[2]&0x08 != 0, blocks: be32(b[4:]), last: int(be16(b[8:]))}
	rest := b[16:size]
	if in.inRow {
		if in.blocks != 0 || in.last > len(rest) {
			return nil, fmt.Errorf("LOB data in row: %d blocks, %d of %d bytes", in.blocks, in.last, len(rest))
		}
		in.data = append([]byte{}, rest[:in.last]...)
		return in, nil
	}
	for i := 0; i+4 <= len(rest); i += 4 {
		if d := be32(rest[i:]); d != 0 {
			in.dbas = append(in.dbas, d)
		}
	}
	return in, nil
}

func (in *lobInode) pages() int {
	n := int(in.blocks)
	if in.last > 0 {
		n++
	}
	return n
}

// needsIndex reports whether reading the LOB needs the LOB index.
func (l *lobLocator) needsIndex() bool {
	return l.inode == nil || !l.inode.inRow && len(l.inode.dbas) < l.inode.pages()
}

// lobEntry is a live entry of a LOB index.
type lobEntry struct {
	lobid string
	page  uint32
	data  []byte
}

// lobIndex holds the live entries of the LOB indexes: LOB id -> first page ->
// 32 bytes of data.
type lobIndex map[string]map[uint32][]byte

func (x lobIndex) add(e lobEntry) {
	m := x[e.lobid]
	if m == nil {
		m = map[uint32][]byte{}
		x[e.lobid] = m
	}
	m[e.page] = e.data
}

// lobIndexEntries returns the entries of an index leaf block of a LOB index,
// none for any other index block. The index header (kdxco, 16 bytes, then
// kdxle, 20 bytes) sits where a table block has kdbh; row offsets are
// relative to it. A row is flag, lock, the fixed data (kdxledsz bytes at
// header+28), then the key columns as a length byte and bytes; flag 0x01
// marks a deleted entry. Only LOB indexes have 32 bytes of fixed data, and
// their keys are a 10-byte LOB id and a 4-byte page; their reclaim entries
// have keys of the same lengths that no locator holds.
func lobIndexEntries(b []byte, h *blockHeader) ([]lobEntry, error) {
	// The header follows the ITLs at once in a freelist (MSSM) tablespace, 8
	// bytes later in an ASSM one; a leaf header has its row directory, of 2
	// bytes per row, right after it (kdxcofbo = 36 + 2*rows).
	k, nro := -1, 0
	for _, c := range []int{h.itle + assmExtra, h.itle} {
		if c+36 > len(b)-4 || b[c] != 0 {
			continue
		}
		if n := int(int16(le16(b[c+8:]))); n >= 0 && int(int16(le16(b[c+10:]))) == 36+2*n && c+36+2*n <= len(b)-4 {
			k, nro = c, n
			break
		}
	}
	if k < 0 || b[k+28] != 32 {
		return nil, nil // branch block, or not a LOB index
	}
	var out []lobEntry
	for i := 0; i < nro; i++ {
		o := k + int(le16(b[k+36+2*i:]))
		if o+2+32+1+10+1+4 > len(b)-4 {
			return nil, blockErrorf("LOB index row %d at %d past the block end", i, o)
		}
		if b[o]&0x01 != 0 {
			continue
		}
		q := o + 2 + 32
		if b[q] != 10 || b[q+11] != 4 {
			continue
		}
		out = append(out, lobEntry{lobid: string(b[q+1 : q+11]), page: be32(b[q+12:]),
			data: append([]byte{}, b[o+2:o+2+32]...)})
	}
	return out, nil
}

// readLOB returns the bytes of a LOB. x may be nil when !loc.needsIndex().
func (s *Set) readLOB(loc *lobLocator, x lobIndex, maxBytes int64, buf []byte) ([]byte, error) {
	in := loc.inode
	entries := x[loc.lobid]
	if in == nil {
		d, ok := entries[0]
		if !ok {
			return nil, fmt.Errorf("LOB %x: no inode in the row or in the LOB index", loc.lobid)
		}
		var err error
		if in, err = parseInode(d); err != nil {
			return nil, fmt.Errorf("LOB %x: %v", loc.lobid, err)
		}
	}
	if in.inRow {
		return in.data, nil
	}
	bs := s.BlockSize
	usable := bs - lobDataOff - 4
	total := int64(in.blocks)*int64(usable) + int64(in.last)
	if maxBytes > 0 && total > maxBytes {
		return nil, &LOBTooLargeError{Bytes: total}
	}
	npages := in.pages()
	dbas := make([]uint32, npages)
	copy(dbas, in.dbas)
	starts := make([]uint32, 0, len(entries))
	for p := range entries {
		if p >= uint32(len(in.dbas)) {
			starts = append(starts, p)
		}
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })
	for _, st := range starts {
		d := entries[st]
		for j := 0; j+4 <= len(d); j += 4 {
			if p := int(st) + j/4; p < npages && dbas[p] == 0 {
				dbas[p] = be32(d[j:])
			}
		}
	}
	for p, dba := range dbas {
		if dba == 0 {
			return nil, &lobMismatch{fmt.Sprintf("LOB %x: page %d of %d is in no LOB index entry", loc.lobid, p, npages)}
		}
	}
	out := make([]byte, 0, int(total))
	// Pages in consecutive blocks are read at once: one request through an
	// agent instead of one per block.
	run := make([]byte, 0, lobRun*bs)
	for p := 0; p < npages; {
		n := 1
		for p+n < npages && n < lobRun && dbas[p+n] == dbas[p]+uint32(n) && dbas[p+n]>>22 == dbas[p]>>22 {
			n++
		}
		run = run[:n*bs]
		if err := s.readBlocks(dbas[p], n, run); err != nil {
			var o *outside
			if errors.As(err, &o) {
				return nil, &lobMismatch{fmt.Sprintf("LOB %x page %d: %v", loc.lobid, p, err)}
			}
			return nil, fmt.Errorf("LOB %x page %d: %v", loc.lobid, p, err)
		}
		for i := 0; i < n; i++ {
			if err := s.lobPage(loc, p+i, dbas[p+i], run[i*bs:(i+1)*bs]); err != nil {
				return nil, err
			}
			out = append(out, run[i*bs+lobDataOff:(i+1)*bs-4]...)
		}
		p += n
	}
	return out[:total], nil
}

// lobRun bounds the LOB pages read at once.
const lobRun = 64

// lobPage checks that a block is page p of a LOB.
func (s *Set) lobPage(loc *lobLocator, p int, dba uint32, buf []byte) error {
	{
		if err := verify(buf); err != nil {
			return &lobMismatch{fmt.Sprintf("LOB %x page %d (block %d.%d): %v", loc.lobid, p, dba>>22, dba&0x3fffff, err)}
		}
		if buf[0] != typeLob && buf[0] != typeLobFL || string(buf[24:34]) != loc.lobid || int(le32(buf[44:])) != p {
			return &lobMismatch{fmt.Sprintf("LOB %x page %d: block %d.%d holds type 0x%02x, LOB %x page %d", loc.lobid, p,
				dba>>22, dba&0x3fffff, buf[0], buf[24:34], le32(buf[44:]))}
		}
	}
	return nil
}

// lobMismatch is a LOB whose pages do not match its locator: they were read
// at another time than the row (a fuzzy copy, a live datafile), and reused.
// The row is read by ROWID instead.
type lobMismatch struct{ msg string }

func (e *lobMismatch) Error() string { return e.msg }

// LOBTooLargeError is a LOB over the limit of Options.MaxLOBBytes: Bytes of
// its value, UTF-8 for text, or at least Bytes when AtLeast, for a character
// LOB too large to read, whose stored AL16UTF16 bytes are twice as many as
// its characters.
type LOBTooLargeError struct {
	Bytes   int64
	AtLeast bool
}

func (e *LOBTooLargeError) Error() string { return "LOB of " + e.Size() + " bytes" }

// Size is the size of the value: "N" or "at least N".
func (e *LOBTooLargeError) Size() string {
	if e.AtLeast {
		return fmt.Sprintf("at least %d", e.Bytes)
	}
	return fmt.Sprintf("%d", e.Bytes)
}
