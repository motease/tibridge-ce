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

package oracleogg

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// errFeed marks a feed that cannot be read safely: a sequence gap, a file
// that shrank or grew after it was sealed, or malformed XML.
var errFeed = errors.New("unreadable GoldenGate feed")

func feedErrorf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errFeed, fmt.Sprintf(format, args...))
}

// feedPosition is the byte offset right after the last consumed element of a
// feed file.
type feedPosition struct {
	File   string
	Offset int64
}

// emitFunc receives each complete transaction and the position right after it.
type emitFunc func(ctx context.Context, tx Transaction, end feedPosition) error

// scanResult describes how far a scan got.
type scanResult struct {
	// next is the offset after the last consumed element; bytes after it are
	// an incomplete element that a later scan reads again.
	next   int64
	sealed bool
}

// scanFile parses file from offset up to limit (exclusive) and emits every
// complete transaction. Parsing stops quietly at an incomplete element.
func scanFile(ctx context.Context, f *os.File, name string, offset, limit int64, emit emitFunc) (scanResult, error) {
	res := scanResult{next: offset}
	if limit <= offset {
		return res, nil
	}
	capture := &captureReader{r: io.NewSectionReader(f, offset, limit-offset), base: offset}
	d := xml.NewDecoder(capture)
	d.Strict = true
	abs := func() int64 { return offset + d.InputOffset() }

	rootSeen := offset > 0
	var (
		inTxn     bool
		timestamp string
		updates   []rawUpdate
	)
	for {
		before := abs()
		tok, err := d.RawToken()
		if err != nil {
			if isIncomplete(err) {
				return res, nil
			}
			return res, feedErrorf("%s at byte %d: %v", name, before, err)
		}
		switch t := tok.(type) {
		case xml.ProcInst:
			if before != 0 || t.Target != "xml" {
				return res, feedErrorf("%s at byte %d: unexpected processing instruction %q", name, before, t.Target)
			}
			if enc := procInstParam(string(t.Inst), "encoding"); enc != "" && !strings.EqualFold(enc, "UTF-8") {
				return res, feedErrorf("%s: encoding %q is not supported, configure ENCODING UTF-8", name, enc)
			}
		case xml.Comment, xml.Directive:
		case xml.CharData:
			if len(bytes.TrimSpace(t)) != 0 {
				return res, feedErrorf("%s at byte %d: unexpected text", name, before)
			}
		case xml.StartElement:
			switch {
			case t.Name.Local == rootElement && !rootSeen && !inTxn:
				rootSeen = true
				res.next = abs()
				capture.discard(res.next)
			case t.Name.Local == "transaction" && rootSeen && !inTxn:
				inTxn, updates, timestamp = true, nil, attr(t, "timestamp")
			case t.Name.Local == "dbupdate" && inTxn:
				end, complete, err := skipElement(d, abs)
				if err != nil {
					return res, feedErrorf("%s at byte %d: %v", name, before, err)
				}
				if !complete {
					return res, nil
				}
				u, err := decodeUpdate(capture.slice(before, end))
				if err != nil {
					return res, feedErrorf("%s at byte %d: %v", name, before, err)
				}
				updates = append(updates, u)
				capture.discard(end)
			default:
				return res, feedErrorf("%s at byte %d: unexpected element <%s>", name, before, t.Name.Local)
			}
		case xml.EndElement:
			switch {
			case t.Name.Local == "transaction" && inTxn:
				if err := emitTransaction(ctx, name, timestamp, updates, abs(), emit); err != nil {
					return res, err
				}
				inTxn = false
				res.next = abs()
				capture.discard(res.next)
			case t.Name.Local == rootElement && rootSeen:
				if inTxn {
					// GoldenGate 19.1 can close the document at a rollover
					// without closing its last transaction. Accept exactly
					// that shape: every dbupdate of it is complete.
					if len(updates) == 0 {
						return res, feedErrorf("%s at byte %d: the document closes inside an empty transaction", name, before)
					}
					if err := emitTransaction(ctx, name, timestamp, updates, before, emit); err != nil {
						return res, err
					}
					inTxn = false
				}
				res.next, res.sealed = abs(), true
				// Only whitespace may follow the root.
				rest, err := io.ReadAll(io.NewSectionReader(f, res.next, limit-res.next))
				if err != nil {
					return res, err
				}
				if len(bytes.TrimSpace(rest)) != 0 {
					return res, feedErrorf("%s: data follows the closed document at byte %d", name, res.next)
				}
				return res, nil
			default:
				return res, feedErrorf("%s at byte %d: unexpected end element </%s>", name, before, t.Name.Local)
			}
		}
	}
}

func emitTransaction(ctx context.Context, name, timestamp string, updates []rawUpdate, end int64, emit emitFunc) error {
	tx, err := buildTransaction(timestamp, updates)
	if err != nil {
		return feedErrorf("%s transaction ending at byte %d: %v", name, end, err)
	}
	return emit(ctx, tx, feedPosition{File: name, Offset: end})
}

// skipElement consumes tokens up to the end of the element whose start tag was
// just read and returns the offset after its end tag.
func skipElement(d *xml.Decoder, abs func() int64) (int64, bool, error) {
	depth := 1
	for depth > 0 {
		tok, err := d.RawToken()
		if err != nil {
			if isIncomplete(err) {
				return 0, false, nil
			}
			return 0, false, err
		}
		switch tok.(type) {
		case xml.StartElement:
			depth++
		case xml.EndElement:
			depth--
		}
	}
	return abs(), true, nil
}

func isIncomplete(err error) bool {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var syntax *xml.SyntaxError
	return errors.As(err, &syntax) && strings.Contains(strings.ToLower(syntax.Msg), "unexpected eof")
}

func attr(e xml.StartElement, name string) string {
	for _, a := range e.Attr {
		if a.Name.Local == name {
			return a.Value
		}
	}
	return ""
}

func procInstParam(inst, name string) string {
	i := strings.Index(inst, name+"=")
	if i < 0 || len(inst) < i+len(name)+2 {
		return ""
	}
	v := inst[i+len(name)+1:]
	quote := v[0]
	if quote != '"' && quote != '\'' {
		return ""
	}
	if j := strings.IndexByte(v[1:], quote); j >= 0 {
		return v[1 : j+1]
	}
	return ""
}

// captureReader keeps the bytes read from r, starting at absolute offset
// base, so that complete elements can be decoded from their raw bytes.
type captureReader struct {
	r    io.Reader
	buf  []byte
	base int64
}

func (c *captureReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.buf = append(c.buf, p[:n]...)
	return n, err
}

func (c *captureReader) slice(start, end int64) []byte {
	return c.buf[start-c.base : end-c.base]
}

func (c *captureReader) discard(upto int64) {
	c.buf = c.buf[upto-c.base:]
	c.base = upto
}

// markupLimit returns the offset right after the last '>' in [from, size), so
// that a scan never stops inside a tag or a multi-byte character. It returns
// from when there is no '>'.
func markupLimit(f *os.File, from, size int64) (int64, error) {
	const block = 64 * 1024
	buf := make([]byte, block)
	for end := size; end > from; {
		start := max(from, end-block)
		n, err := f.ReadAt(buf[:end-start], start)
		if err != nil && !errors.Is(err, io.EOF) {
			return 0, err
		}
		if i := bytes.LastIndexByte(buf[:n], '>'); i >= 0 {
			return start + int64(i) + 1, nil
		}
		end = start
	}
	return from, nil
}

// follower reads a feed directory from a position, file by file.
type follower struct {
	cfg    FeedConfig
	seq    uint64
	name   string
	offset int64
	// sealed is set once the root of the current file is closed.
	sealed bool
	guard  func() error
	emit   emitFunc
}

func (fl *follower) fileName(seq uint64) string {
	return fmt.Sprintf("%s%0*d", fl.cfg.Prefix, fl.digits(), seq)
}

// digits keeps the sequence width of the current file name.
func (fl *follower) digits() int {
	return len(fl.name) - len(fl.cfg.Prefix)
}

// nextFile reports whether the successor of the current file exists and
// fails on a sequence gap.
func (fl *follower) nextFile() (bool, error) {
	entries, err := os.ReadDir(fl.cfg.Directory)
	if err != nil {
		return false, err
	}
	var lowestAfter uint64
	found := false
	for _, e := range entries {
		seq, err := ParseFeedSequence(fl.cfg.Prefix, e.Name())
		if err != nil || seq <= fl.seq {
			continue
		}
		if !found || seq < lowestAfter {
			lowestAfter, found = seq, true
		}
	}
	if !found {
		return false, nil
	}
	if lowestAfter != fl.seq+1 {
		return false, feedErrorf("sequence gap after %s: the next file is sequence %d", fl.name, lowestAfter)
	}
	return true, nil
}

// step consumes what is available and reports whether it made progress.
func (fl *follower) step(ctx context.Context) (bool, error) {
	if err := fl.guard(); err != nil {
		return false, err
	}
	// Check the successor before reading the current file: GoldenGate closes
	// a file before it creates the next one, so the read below then sees all
	// of the current file.
	hasNext, err := fl.nextFile()
	if err != nil {
		return false, err
	}
	f, err := os.Open(filepath.Join(fl.cfg.Directory, fl.name))
	if err != nil {
		return false, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return false, err
	}
	size := info.Size()
	if size < fl.offset {
		return false, feedErrorf("%s shrank from at least %d to %d bytes", fl.name, fl.offset, size)
	}
	if fl.sealed {
		if size > fl.offset {
			rest, err := io.ReadAll(io.NewSectionReader(f, fl.offset, size-fl.offset))
			if err != nil {
				return false, err
			}
			if len(bytes.TrimSpace(rest)) != 0 {
				return false, feedErrorf("%s grew after its document was closed at byte %d", fl.name, fl.offset)
			}
		}
	} else if size > fl.offset {
		limit, err := markupLimit(f, fl.offset, size)
		if err != nil {
			return false, err
		}
		res, err := scanFile(ctx, f, fl.name, fl.offset, limit, fl.emit)
		if err != nil {
			return false, err
		}
		progressed := res.next != fl.offset || res.sealed
		fl.offset, fl.sealed = res.next, res.sealed
		if progressed {
			return true, nil
		}
	}
	if !hasNext {
		return false, nil
	}
	if !fl.sealed {
		// GoldenGate 19.1 leaves the root open when a Pump stops after its
		// last complete transaction. Only whitespace may remain.
		rest, err := io.ReadAll(io.NewSectionReader(f, fl.offset, size-fl.offset))
		if err != nil {
			return false, err
		}
		if len(bytes.TrimSpace(rest)) != 0 {
			return false, feedErrorf("%s was rotated with an incomplete element after byte %d", fl.name, fl.offset)
		}
	}
	fl.seq++
	fl.name = fl.fileName(fl.seq)
	fl.offset, fl.sealed = 0, false
	return true, nil
}

// firstFile returns the lowest sequence file of the feed, or "" if none.
func firstFile(dir, prefix string) (string, uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", 0, err
	}
	name, lowest := "", uint64(0)
	for _, e := range entries {
		seq, err := ParseFeedSequence(prefix, e.Name())
		if err != nil {
			continue
		}
		if name == "" || seq < lowest {
			name, lowest = e.Name(), seq
		}
	}
	return name, lowest, nil
}

// follow reads the feed from start until ctx is done or an error occurs.
func follow(ctx context.Context, cfg FeedConfig, start feedPosition, guard func() error, emit emitFunc) error {
	fl := &follower{cfg: cfg, guard: guard, emit: emit}
	poll := cfg.PollInterval
	if poll <= 0 {
		poll = time.Second
	}
	for fl.name == "" {
		if start.File != "" {
			seq, err := ParseFeedSequence(cfg.Prefix, start.File)
			if err != nil {
				return err
			}
			fl.seq, fl.name, fl.offset = seq, start.File, start.Offset
			break
		}
		name, seq, err := firstFile(cfg.Directory, cfg.Prefix)
		if err != nil {
			return err
		}
		if name != "" {
			fl.seq, fl.name = seq, name
			break
		}
		if err := sleep(ctx, poll); err != nil {
			return nil
		}
	}
	for {
		progressed, err := fl.step(ctx)
		if err != nil {
			return err
		}
		if progressed {
			continue
		}
		if err := sleep(ctx, poll); err != nil {
			return nil
		}
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
