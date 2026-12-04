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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"time"
)

// Source is the bytes of a datafile: a local copy, or a live datafile read
// through an agent on the database host.
type Source interface {
	io.ReaderAt
	Size() int64
	Close() error
}

type localSource struct{ *os.File }

func (l localSource) Size() int64 {
	st, err := l.Stat()
	if err != nil {
		return 0
	}
	return st.Size()
}

// Header is what the datafile header tells about a file.
type Header struct {
	BlockSize int
	Rfile     uint32 // relative file number, the top 10 bits of its block addresses
	// CheckpointSCN is the SCN of the file: every change below it is in the
	// file. CheckpointTime is its time, in the database's clock.
	CheckpointSCN  uint64
	CheckpointTime string
	// FuzzySCN is the absolute fuzzy SCN of a copy: 0 when it is consistent
	// at its checkpoint (offline, read-only or cold copy), else the highest
	// SCN of a block in it (an online copy).
	FuzzySCN uint64
}

// ParseHeader reads block 0, the OS header (block size at 20), and block 1,
// the datafile header (kcvfh): checkpoint SCN at 484 (base) and 488 (wrap),
// its time at 492, the absolute fuzzy SCN at 384 and 388. 12.2 sets the top
// bit of a wrap as a format flag; 10g and 11g never do. head holds at least
// the first two blocks.
func ParseHeader(head []byte) (Header, error) {
	if len(head) < 32 {
		return Header{}, fmt.Errorf("datafile of %d bytes", len(head))
	}
	bs := int(le32(head[20:]))
	switch bs {
	case 2048, 4096, 8192, 16384, 32768:
	default:
		return Header{}, fmt.Errorf("block 0 gives a block size of %d: not a datafile of a little-endian platform", bs)
	}
	if len(head) < 2*bs {
		return Header{}, fmt.Errorf("datafile of %d bytes, blocks of %d", len(head), bs)
	}
	b := head[bs : 2*bs]
	if b[0] != typeHeader {
		return Header{}, fmt.Errorf("block 1 has type 0x%02x, not a datafile header", b[0])
	}
	if err := verify(b); err != nil {
		return Header{}, fmt.Errorf("datafile header: %v", err)
	}
	wrap := func(off int) uint64 { return uint64(le16(b[off:]) & 0x7fff) }
	t := le32(b[492:])
	sec, t := t%60, t/60
	mi, t := t%60, t/60
	hh, t := t%24, t/24
	dd, t := t%31+1, t/31
	mm, yy := t%12+1, t/12+1988
	return Header{
		BlockSize:      bs,
		Rfile:          le32(b[4:]) >> 22,
		CheckpointSCN:  wrap(488)<<32 | uint64(le32(b[484:])),
		CheckpointTime: fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", yy, mm, dd, hh, mi, sec),
		FuzzySCN:       wrap(388)<<32 | uint64(le32(b[384:])),
	}, nil
}

// VerifyBlock checks a formatted block: its tail, and its checksum when it
// carries one. A block read while DBWR writes it fails; read it again.
// Unformatted (zero) blocks pass.
func VerifyBlock(b []byte) error {
	if b[0] == 0 {
		return nil
	}
	return verify(b)
}

// File is one datafile.
type File struct {
	Path   string
	Blocks int
	Header

	f Source
}

// Set is the datafiles that hold the segments of the tables to read.
type Set struct {
	BlockSize int
	Files     []*File // in relative file number order
	byRfile   map[uint32]*File
}

// Open opens datafile copies: RMAN image copies (BACKUP AS COPY) or cold
// copies, of the same database and block size.
func Open(paths []string) (*Set, error) {
	srcs := make([]Source, 0, len(paths))
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			for _, s := range srcs {
				s.Close()
			}
			return nil, err
		}
		srcs = append(srcs, localSource{f})
	}
	return OpenSources(paths, srcs)
}

// OpenSources opens datafiles of the same database and block size; names
// name them in errors. The set closes the sources.
func OpenSources(names []string, srcs []Source) (_ *Set, err error) {
	s := &Set{byRfile: map[uint32]*File{}}
	defer func() {
		if err != nil {
			for _, src := range srcs {
				src.Close()
			}
		}
	}()
	for i, src := range srcs {
		f, err := openFile(names[i], src)
		if err != nil {
			return nil, err
		}
		if dup := s.byRfile[f.Rfile]; dup != nil {
			return nil, fmt.Errorf("%s and %s have the same relative file number %d: "+
				"files of different tablespaces of a database with more than 1023 files are not supported", dup.Path, f.Path, f.Rfile)
		}
		if s.BlockSize == 0 {
			s.BlockSize = f.BlockSize
		} else if f.BlockSize != s.BlockSize {
			return nil, fmt.Errorf("%s has blocks of %d bytes, %s of %d", f.Path, f.BlockSize, s.Files[0].Path, s.BlockSize)
		}
		s.byRfile[f.Rfile] = f
		s.Files = append(s.Files, f)
	}
	if len(s.Files) == 0 {
		return nil, fmt.Errorf("no datafile")
	}
	sort.Slice(s.Files, func(i, j int) bool { return s.Files[i].Rfile < s.Files[j].Rfile })
	return s, nil
}

func openFile(name string, src Source) (*File, error) {
	head := make([]byte, 2*32768)
	var h Header
	// The header of a live datafile can be read while it is written.
	for try := 1; ; try++ {
		n, err := src.ReadAt(head, 0)
		if err != nil && err != io.EOF {
			return nil, fmt.Errorf("%s: %v", name, err)
		}
		if h, err = ParseHeader(head[:n]); err == nil {
			break
		} else if try == 5 {
			return nil, fmt.Errorf("%s: %v", name, err)
		}
		time.Sleep(time.Duration(try) * 10 * time.Millisecond)
	}
	if b, ok := src.(interface{ SetBlockSize(int) }); ok {
		b.SetBlockSize(h.BlockSize)
	}
	return &File{Path: name, Blocks: int(src.Size() / int64(h.BlockSize)), Header: h, f: src}, nil
}

// Close closes the files.
func (s *Set) Close() {
	for _, f := range s.Files {
		if f.f != nil {
			f.f.Close()
		}
	}
}

// MinCheckpointSCN is the lowest checkpoint SCN of the files: every change
// committed below it is in the set.
func (s *Set) MinCheckpointSCN() uint64 {
	low := s.Files[0].CheckpointSCN
	for _, f := range s.Files {
		low = min(low, f.CheckpointSCN)
	}
	return low
}

// Digest identifies the copies: a snapshot that resumes must read the same.
func (s *Set) Digest() string {
	h := sha256.New()
	for _, f := range s.Files {
		fmt.Fprintf(h, "%d:%d:%d:%d;", f.Rfile, f.Blocks, f.CheckpointSCN, f.FuzzySCN)
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// outside is a block address the set does not hold: a file not among the
// copies, or past the end of one (allocated after it was copied or opened).
type outside struct{ msg string }

func (e *outside) Error() string { return e.msg }

// readBlocks reads n consecutive blocks from a relative data block address
// into b, which holds n blocks.
func (s *Set) readBlocks(dba uint32, n int, b []byte) error {
	f := s.byRfile[dba>>22]
	if f == nil {
		return s.readBlock(dba, b)
	}
	first := int(dba & 0x3fffff)
	if first+n > f.Blocks {
		return &outside{fmt.Sprintf("blocks %d to %d of %s: past its end (%d blocks)", first, first+n-1, f.Path, f.Blocks)}
	}
	if _, err := f.f.ReadAt(b[:n*s.BlockSize], int64(first)*int64(s.BlockSize)); err != nil && err != io.EOF {
		return err
	}
	return nil
}

// readBlock reads the block at a relative data block address into b.
func (s *Set) readBlock(dba uint32, b []byte) error {
	f := s.byRfile[dba>>22]
	if f == nil {
		return &outside{fmt.Sprintf("block %d of relative file %d: the file is not among the copies", dba&0x3fffff, dba>>22)}
	}
	n := int(dba & 0x3fffff)
	if n >= f.Blocks {
		return &outside{fmt.Sprintf("block %d of %s: past its end (%d blocks)", n, f.Path, f.Blocks)}
	}
	if _, err := f.f.ReadAt(b, int64(n)*int64(len(b))); err != nil && err != io.EOF {
		return err
	}
	return nil
}

func (f *File) String() string {
	return f.Path + " (file " + strconv.FormatUint(uint64(f.Rfile), 10) + ")"
}
