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
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"time"
)

// A pack holds the blocks of a datafile that a snapshot reads: the two
// header blocks and the extents of the tables, LOB segments and LOB indexes,
// each block read whole (a block DBWR is writing is read again). It is what
// an agent writes on the database host from the live datafile, to be copied
// to the applier and read there as the datafile, its other blocks as zeros:
//
//	"ODFPACK1" | uint32 length of the header (little-endian) | header (JSON) | blocks of the ranges, in order
const packMagic = "ODFPACK1"

// PackHeader describes a pack.
type PackHeader struct {
	Path      string   `json:"path"` // the datafile it was read from
	BlockSize int      `json:"block_size"`
	Size      int64    `json:"size"` // of the datafile
	Ranges    []Extent `json:"ranges"`
	// Rereads counts the blocks read again because DBWR was writing them.
	Rereads int    `json:"rereads"`
	Written string `json:"written"`
}

// WritePack reads the header blocks and the extents of a datafile into w.
// A block that is not whole is read again, retries times at most.
func WritePack(w io.Writer, path string, src io.ReaderAt, size int64, extents []Extent, retries int) (*PackHeader, error) {
	head := make([]byte, 2*32768)
	n, err := src.ReadAt(head, 0)
	if err != nil && err != io.EOF {
		return nil, err
	}
	var h Header
	for try := 0; ; try++ {
		if h, err = ParseHeader(head[:n]); err == nil {
			break
		}
		if try == retries {
			return nil, fmt.Errorf("%s: %v", path, err)
		}
		time.Sleep(time.Duration(try+1) * 5 * time.Millisecond)
		if n, err = src.ReadAt(head, 0); err != nil && err != io.EOF {
			return nil, err
		}
	}
	bs := h.BlockSize
	blocks := int(size / int64(bs))
	f := &File{Blocks: blocks, Header: h}
	ph := &PackHeader{Path: path, BlockSize: bs, Size: size,
		Ranges: append([]Extent{{Block: 0, Blocks: 2}}, ranges(f, map[uint32][]Extent{h.Rfile: extents})...)}
	// block 1 is in the first range of the extents when an extent starts at
	// 1, which none does; merge to be safe
	ph.Ranges = mergeRanges(ph.Ranges)
	raw, err := json.Marshal(ph)
	if err != nil {
		return nil, err
	}
	bw := bufio.NewWriterSize(w, 1<<20)
	var l [4]byte
	binary.LittleEndian.PutUint32(l[:], uint32(len(raw)))
	if _, err := bw.WriteString(packMagic); err != nil {
		return nil, err
	}
	if _, err := bw.Write(l[:]); err != nil {
		return nil, err
	}
	if _, err := bw.Write(raw); err != nil {
		return nil, err
	}
	const step = 1024
	buf := make([]byte, step*bs)
	for _, r := range ph.Ranges {
		for lo := r.Block; lo < r.Block+r.Blocks; lo += step {
			k := min(step, r.Block+r.Blocks-lo)
			part := buf[:k*bs]
			if _, err := src.ReadAt(part, int64(lo)*int64(bs)); err != nil && err != io.EOF {
				return nil, err
			}
			for i := 0; i < k; i++ {
				b := part[i*bs : (i+1)*bs]
				for try := 0; VerifyBlock(b) != nil; try++ {
					if try == retries {
						return nil, fmt.Errorf("%s block %d is not whole after %d reads: %v", path, lo+i, try+1, VerifyBlock(b))
					}
					time.Sleep(time.Duration(try+1) * 5 * time.Millisecond)
					if _, err := src.ReadAt(b, int64(lo+i)*int64(bs)); err != nil && err != io.EOF {
						return nil, err
					}
					ph.Rereads++
				}
			}
			if _, err := bw.Write(part); err != nil {
				return nil, err
			}
		}
	}
	return ph, bw.Flush()
}

func mergeRanges(rs []Extent) []Extent {
	sort.Slice(rs, func(i, j int) bool { return rs[i].Block < rs[j].Block })
	var out []Extent
	for _, r := range rs {
		if n := len(out); n > 0 && r.Block <= out[n-1].Block+out[n-1].Blocks {
			out[n-1].Blocks = max(out[n-1].Blocks, r.Block+r.Blocks-out[n-1].Block)
			continue
		}
		out = append(out, r)
	}
	return out
}

// PackSource reads a pack as its datafile: blocks outside its ranges read
// as zeros, unformatted blocks.
type PackSource struct {
	f      *os.File
	Header PackHeader
	data   int64   // offset of the first block in the pack
	starts []int64 // offset of each range's blocks, relative to data
}

// OpenPack opens a pack file.
func OpenPack(path string) (*PackSource, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	var pre [12]byte
	if _, err := io.ReadFull(f, pre[:]); err != nil || string(pre[:8]) != packMagic {
		f.Close()
		return nil, fmt.Errorf("%s is not a datafile pack", path)
	}
	raw := make([]byte, binary.LittleEndian.Uint32(pre[8:]))
	if _, err := io.ReadFull(f, raw); err != nil {
		f.Close()
		return nil, fmt.Errorf("%s: %v", path, err)
	}
	p := &PackSource{f: f, data: int64(12 + len(raw))}
	if err := json.Unmarshal(raw, &p.Header); err != nil || p.Header.BlockSize <= 0 {
		f.Close()
		return nil, fmt.Errorf("%s: bad pack header: %v", path, err)
	}
	var off int64
	for _, r := range p.Header.Ranges {
		p.starts = append(p.starts, off)
		off += int64(r.Blocks) * int64(p.Header.BlockSize)
	}
	if st, err := f.Stat(); err != nil || st.Size() != p.data+off {
		f.Close()
		return nil, fmt.Errorf("%s: truncated pack", path)
	}
	return p, nil
}

// Size is the size of the datafile.
func (p *PackSource) Size() int64 { return p.Header.Size }

// Close closes the pack.
func (p *PackSource) Close() error { return p.f.Close() }

// ReadAt reads the datafile bytes at off, block by block.
func (p *PackSource) ReadAt(b []byte, off int64) (int, error) {
	bs := int64(p.Header.BlockSize)
	done := 0
	for done < len(b) {
		pos := off + int64(done)
		if pos >= p.Header.Size {
			return done, io.EOF
		}
		block := int(pos / bs)
		within := pos % bs
		n := int(min(bs-within, int64(len(b)-done)))
		i := sort.Search(len(p.Header.Ranges), func(i int) bool {
			r := p.Header.Ranges[i]
			return r.Block+r.Blocks > block
		})
		if i < len(p.Header.Ranges) && p.Header.Ranges[i].Block <= block {
			r := p.Header.Ranges[i]
			// read the rest of the range at once
			n = int(min(int64(r.Block+r.Blocks)*bs-pos, int64(len(b)-done)))
			at := p.data + p.starts[i] + int64(block-r.Block)*bs + within
			if _, err := p.f.ReadAt(b[done:done+n], at); err != nil {
				return done, err
			}
		} else {
			clear(b[done : done+n])
		}
		done += n
	}
	return done, nil
}

// OpenPacks opens packs as a datafile set: scan them with their ranges as
// the extents (PackExtents).
func OpenPacks(paths []string) (*Set, error) {
	srcs := make([]Source, 0, len(paths))
	for _, p := range paths {
		src, err := OpenPack(p)
		if err != nil {
			for _, s := range srcs {
				s.Close()
			}
			return nil, err
		}
		srcs = append(srcs, src)
	}
	return OpenSources(paths, srcs)
}

// PackExtents returns the ranges the packs of a set hold, as Options.Extents.
func PackExtents(s *Set) map[uint32][]Extent {
	out := map[uint32][]Extent{}
	for _, f := range s.Files {
		if p, ok := f.f.(*PackSource); ok {
			out[f.Rfile] = append(out[f.Rfile], p.Header.Ranges...)
		}
	}
	return out
}
