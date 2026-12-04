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
	"encoding/binary"
	"fmt"
)

// Data block layout of a little-endian platform, 10g and 11g, checked against
// block dumps (ALTER SYSTEM DUMP DATAFILE) of both:
//
//	kcbh   20 bytes  cache header: type, format, rdba, SCN base and wrap, seq, flag, checksum
//	ktbbh            transaction header: type at 20 (1 table, 2 index), data object id at 24,
//	                 ITL count (one byte) at 36, ITLs of 24 bytes from 44; ASSM blocks have 8
//	                 more bytes after the ITLs
//	kdbh   14 bytes  data header: flag, ntab, nrow, first free slot, free space begin and end
//	kdbt   4*ntab    table directory: first row-directory slot and row count per table
//	kdbr   2*nrow    row directory: row offsets relative to kdbh; free slots chain from kdbh+4
//	...              rows, growing from the end of the block
//	tail   4 bytes   (SCN base & 0xffff) << 16 | type << 8 | seq
const (
	typeData   = 0x06
	typeHeader = 0x0b
	typeLob    = 0x28 // PAGETABLE MANAGED LOB BLOCK: a LOB in an ASSM tablespace
	typeLobFL  = 0x1b // LOB BLOCK: a LOB in a freelist (MSSM) tablespace, the same layout

	ktbbhOff  = 20
	itlOff    = 44
	itlSize   = 24
	kdbhSize  = 14
	assmExtra = 8
	flagCksum = 0x04
)

// Row flag bits, fb in block dumps: K C H D F L P N.
const (
	rowCluKey = 0x80
	rowCluMem = 0x40
	rowHead   = 0x20
	rowDel    = 0x10
	rowFirst  = 0x08
	rowLast   = 0x04
	rowPrev   = 0x02
	rowNext   = 0x01
)

func le16(b []byte) uint16 { return binary.LittleEndian.Uint16(b) }
func le32(b []byte) uint32 { return binary.LittleEndian.Uint32(b) }
func be16(b []byte) uint16 { return binary.BigEndian.Uint16(b) }
func be32(b []byte) uint32 { return binary.BigEndian.Uint32(b) }

// RID is the address of a row piece: the relative data block address (relative
// file number << 22 | block number) and the slot in the row directory.
type RID struct {
	DBA  uint32
	Slot uint16
}

// File is the relative file number of the block.
func (r RID) File() uint32 { return r.DBA >> 22 }

// Block is the block number in its file.
func (r RID) Block() uint32 { return r.DBA & 0x3fffff }

func (r RID) String() string { return fmt.Sprintf("%d.%d.%d", r.File(), r.Block(), r.Slot) }

func (r RID) less(o RID) bool { return r.DBA < o.DBA || r.DBA == o.DBA && r.Slot < o.Slot }

type itl struct {
	usn, slot uint16
	sqn       uint32
	flag      uint16 // C 0x8000, B 0x4000, U 0x2000, T 0x1000
}

// committed reports whether the ITL is marked committed: C, or U (upper bound
// commit). A transaction whose blocks were written before it committed and
// never cleaned out shows neither, so "not committed" means "unknown".
func (i itl) committed() bool { return i.flag&0xa000 != 0 }

func (i itl) xid() string { return fmt.Sprintf("%d.%d.%d", i.usn, i.slot, i.sqn) }

type blockHeader struct {
	rdba uint32
	scn  uint64
	objd uint32
	typ  byte // ktbbh type: 1 table, 2 index
	itls []itl
	kdbh int // offset of kdbh, or of the index header in an index block
	itle int // end of the ITLs
	ntab int
	nrow int
}

type blockError struct{ msg string }

func (e *blockError) Error() string { return e.msg }

func blockErrorf(format string, args ...any) error { return &blockError{fmt.Sprintf(format, args...)} }

func blockSCN(b []byte) uint64 { return uint64(le16(b[12:]))<<32 | uint64(le32(b[8:])) }

// verify checks the tail and, when the block carries one, the checksum: a
// block copied while DBWR was writing it fails one of them. RMAN copies never
// hold such a block.
func verify(b []byte) error {
	n := len(b)
	want := le32(b[8:])<<16 | uint32(b[0])<<8 | uint32(b[14])
	if tail := le32(b[n-4:]); tail != want {
		return blockErrorf("fractured block: tail %08x, want %08x", tail, want)
	}
	if b[15]&flagCksum != 0 {
		var x uint16
		for i := 0; i < n; i += 2 {
			x ^= le16(b[i:])
		}
		if x != 0 {
			return blockErrorf("bad checksum: xor %04x", x)
		}
	}
	return nil
}

// parseHeader parses the header of a transaction (table or index) block.
func parseHeader(b []byte) (*blockHeader, error) {
	h := &blockHeader{
		rdba: le32(b[4:]),
		scn:  blockSCN(b),
		objd: le32(b[ktbbhOff+4:]),
		typ:  b[ktbbhOff],
	}
	// The ITL count is the single byte at 36; byte 37 is something else (seen
	// 0x20 and 0xf5 on 2 of 8,355 blocks, 0 elsewhere).
	itc := int(b[ktbbhOff+16])
	if itc == 0 || itlOff+itc*itlSize+assmExtra+kdbhSize > len(b)-4 {
		return nil, blockErrorf("bad ITL count %d", itc)
	}
	h.itls = make([]itl, itc)
	for i := range h.itls {
		p := b[itlOff+i*itlSize:]
		h.itls[i] = itl{usn: le16(p[0:]), slot: le16(p[2:]), sqn: le32(p[4:]), flag: le16(p[16:]) & 0xf000}
	}
	base := itlOff + itc*itlSize
	h.itle = base
	if h.typ != 1 {
		h.kdbh = base + assmExtra // index blocks: see lobIndexEntries
		return h, nil
	}
	// ASSM blocks have 8 bytes between the ITLs and kdbh, freelist (MSSM)
	// blocks none: the free space begins right after the row directory.
	// A formatted block that never held a row has ntab 0.
	for _, empty := range []bool{false, true} {
		for _, extra := range []int{assmExtra, 0} {
			k := base + extra
			ntab, nrow := int(b[k+1]), int(le16(b[k+2:]))
			if empty && ntab == 0 && nrow == 0 || !empty && ntab > 0 && int(le16(b[k+6:])) == kdbhSize+4*ntab+2*nrow {
				h.kdbh, h.ntab, h.nrow = k, ntab, nrow
				return h, nil
			}
		}
	}
	return nil, blockErrorf("no data header after %d ITLs", itc)
}

// rowSlots returns the absolute offsets of the rows of the only table of the
// block, -1 for an empty slot.
func rowSlots(b []byte, h *blockHeader) []int {
	k := h.kdbh
	first, n := int(le16(b[k+kdbhSize:])), int(le16(b[k+kdbhSize+2:]))
	rd := k + kdbhSize + 4*h.ntab
	if rd+2*(first+n) > len(b)-4 {
		return nil
	}
	// Free row-directory entries hold the next free slot, from kdbhfrre on
	// (checked against a block with deletes: frre=8, chain 8 21 24 26 28 34).
	free := map[int]bool{}
	for i, guard := int(int16(le16(b[k+4:]))), 0; i >= 0 && i < h.nrow && guard <= h.nrow; guard++ {
		free[i] = true
		i = int(int16(le16(b[rd+2*i:])))
	}
	fseo := int(le16(b[k+8:])) // rows lie between the end of the free space and the tail
	offs := make([]int, n)
	for i := range offs {
		o := int(le16(b[rd+2*(first+i):]))
		if free[first+i] || o < fseo || k+o >= len(b)-4 {
			offs[i] = -1
			continue
		}
		offs[i] = k + o
	}
	return offs
}

// piece is one row piece.
type piece struct {
	flag, lock byte
	cols       [][]byte // nil = NULL
	next       RID      // without the L flag: the next piece
	hasNext    bool
	hrid       RID // F without H (the destination of a migrated row): its head
}

// parseRow parses the row piece at off. A deleted piece keeps its data until
// the space is reused; it is read when it can be, for a delete that is not
// known to be committed.
func parseRow(b []byte, off int) (*piece, error) {
	if off+2 > len(b)-4 {
		return nil, blockErrorf("row offset %d out of the block", off)
	}
	if b[off]&rowDel != 0 {
		p, err := parsePiece(b, off, b[off]&^rowDel)
		if err != nil {
			p = &piece{}
		}
		p.flag, p.lock = b[off], b[off+1]
		return p, nil
	}
	return parsePiece(b, off, b[off])
}

// parsePiece parses a row piece: flag, lock, column count, the head pointer
// (F without H), the next piece (without L), then the columns as a length
// byte (0xff NULL, 0xfe: 2 more bytes, little-endian) and the bytes. Row
// pointers are 4 bytes of block address and 2 of slot, big-endian.
func parsePiece(b []byte, off int, flag byte) (*piece, error) {
	end := len(b) - 4
	if off+3 > end {
		return nil, blockErrorf("row header at %d past the block end", off)
	}
	p := &piece{flag: flag, lock: b[off+1]}
	q := off + 2
	cc := int(b[q])
	q++
	readRID := func() (RID, error) {
		if q+6 > end {
			return RID{}, blockErrorf("row pointer at %d past the block end", q)
		}
		r := RID{DBA: be32(b[q:]), Slot: be16(b[q+4:])}
		q += 6
		return r, nil
	}
	var err error
	if p.flag&rowHead != 0 && p.flag&rowFirst == 0 {
		// head of a migrated row: only the pointer to the row
		p.next, err = readRID()
		p.hasNext = true
		return p, err
	}
	if p.flag&(rowCluKey|rowCluMem) != 0 {
		return nil, blockErrorf("cluster rows are not supported")
	}
	if p.flag&rowHead == 0 && p.flag&rowFirst != 0 {
		if p.hrid, err = readRID(); err != nil {
			return nil, err
		}
	}
	if p.flag&rowLast == 0 {
		// Not the last piece: the next one follows, with or without N, which
		// only says that the last column continues there.
		if p.next, err = readRID(); err != nil {
			return nil, err
		}
		p.hasNext = true
	}
	p.cols = make([][]byte, cc)
	for i := range p.cols {
		if q >= end {
			return nil, blockErrorf("column %d past the block end", i)
		}
		l := int(b[q])
		q++
		switch l {
		case 0xff:
			continue
		case 0xfe:
			if q+2 > end {
				return nil, blockErrorf("length of column %d past the block end", i)
			}
			l = int(le16(b[q:]))
			q += 2
		}
		if q+l > end {
			return nil, blockErrorf("column %d of %d bytes past the block end", i, l)
		}
		p.cols[i] = b[q : q+l]
		q += l
	}
	return p, nil
}

// detach copies the column values out of the read buffer.
func (p *piece) detach() *piece {
	c := *p
	c.cols = make([][]byte, len(p.cols))
	for i, v := range p.cols {
		if v != nil {
			c.cols[i] = append([]byte{}, v...)
		}
	}
	return &c
}
