// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0
package externalsource

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
)

const rowErrorSegmentBytes = 64 << 20

type rowErrorBatchKey struct{}

// BeginBatch only defers durability inside a caller-owned boundary. The caller
// must finish before returning output or acknowledging source progress. Payloads
// go directly to disk; a batch never retains rows in memory.
func (r *RowErrors) BeginBatch(ctx context.Context) (context.Context, func() error) {
	if r == nil {
		return ctx, func() error { return nil }
	}
	return context.WithValue(ctx, rowErrorBatchKey{}, r), r.Flush
}

func (r *RowErrors) Flush() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.flushLocked()
}

func (r *RowErrors) flushLocked() (err error) {
	if r.failed != nil {
		return r.failed
	}
	defer func() {
		if err != nil {
			r.failed = err
		}
	}()
	if r.pending == 0 {
		return nil
	}
	if err = r.file.Sync(); err != nil {
		return rowErrorIO(err)
	}
	if err = r.saveSummary(); err != nil {
		return err
	}
	r.pending = 0
	r.pendingBytes = 0
	info, err := r.file.Stat()
	if err != nil {
		return rowErrorIO(err)
	}
	if info.Size() < r.segmentBytes {
		return nil
	}
	if err = r.file.Close(); err != nil {
		return rowErrorIO(err)
	}
	if err = os.Rename(filepath.Join(r.dir, "rows.jsonl"), r.segmentName(r.summary.Segment)); err != nil {
		return rowErrorIO(err)
	}
	if err = syncRowErrorDirectory(r.dir); err != nil {
		return err
	}
	r.file, err = os.OpenFile(filepath.Join(r.dir, "rows.jsonl"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return rowErrorIO(err)
	}
	if err = r.file.Sync(); err != nil {
		return rowErrorIO(err)
	}
	r.summary.Segment++
	return r.saveSummary()
}

func (r *RowErrors) segmentName(n uint64) string {
	return filepath.Join(r.dir, fmt.Sprintf("rows-%012d.jsonl", n))
}

func syncRowErrorDirectory(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return rowErrorIO(err)
	}
	defer f.Close()
	if err = f.Sync(); err != nil {
		return rowErrorIO(err)
	}
	return nil
}

func rowErrorTail(f *os.File, offset int64) (string, error) {
	n := min(offset, int64(4096))
	data := make([]byte, n)
	if _, err := f.ReadAt(data, offset-n); err != nil {
		return "", err
	}
	if offset > 0 && data[len(data)-1] != '\n' {
		return "", io.ErrUnexpectedEOF
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

// Summary is a recoverable index, never authority to advance a source checkpoint.
// Verify its boundary before seeking. Legacy/missing summaries stream once;
// subsequent restarts read only the unsummarized tail, not historical LOBs.
func (r *RowErrors) recover() error {
	archives, err := filepath.Glob(filepath.Join(r.dir, "rows-*.jsonl"))
	if err != nil {
		return rowErrorIO(err)
	}
	sort.Strings(archives)
	for i, name := range archives {
		if name != r.segmentName(uint64(i+1)) {
			return RecoveryRequired(rowErrorIO(fmt.Errorf("row error journal has a missing segment before %s", filepath.Base(name))))
		}
	}
	var saved RowErrorSummary
	data, readErr := os.ReadFile(filepath.Join(r.dir, "summary.json"))
	valid := readErr == nil && json.Unmarshal(data, &saved) == nil && saved.Version == 1 && saved.Sources != nil && saved.Offset >= 0 && saved.Segment > 0
	if valid && saved.Segment > uint64(len(archives)+1) {
		return RecoveryRequired(rowErrorIO(fmt.Errorf("row error journal is missing archived segments")))
	}
	if valid {
		file := r.file
		if saved.Segment <= uint64(len(archives)) {
			file, err = os.Open(r.segmentName(saved.Segment))
			if err != nil {
				return rowErrorIO(err)
			}
		}
		tail, e := rowErrorTail(file, saved.Offset)
		if file != r.file {
			file.Close()
		}
		if e != nil || tail != saved.TailSHA256 {
			return RecoveryRequired(rowErrorIO(fmt.Errorf("persisted row error journal boundary is missing or changed")))
		}
	}
	start, offset := uint64(1), int64(0)
	if valid {
		r.summary = saved
		start, offset = saved.Segment, saved.Offset
	}
	for segment := start; segment <= uint64(len(archives)+1); segment++ {
		file := r.file
		active := segment == uint64(len(archives)+1)
		if !active {
			file, err = os.Open(r.segmentName(segment))
			if err != nil {
				return rowErrorIO(err)
			}
		}
		err = r.recoverTail(file, offset, active)
		if !active {
			file.Close()
		}
		if err != nil {
			return err
		}
		offset = 0
	}
	r.summary.Segment = uint64(len(archives) + 1)
	end, err := r.file.Seek(0, io.SeekEnd)
	if err != nil {
		return rowErrorIO(err)
	}
	if end > 0 {
		var last [1]byte
		if _, err = r.file.ReadAt(last[:], end-1); err != nil {
			return rowErrorIO(err)
		}
		if last[0] != '\n' {
			if _, err = r.file.WriteString("\n"); err != nil {
				return rowErrorIO(err)
			}
		}
	}
	if err = r.file.Sync(); err != nil {
		return rowErrorIO(err)
	}
	return r.saveSummary()
}

func (r *RowErrors) recoverTail(f *os.File, offset int64, active bool) error {
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return rowErrorIO(err)
	}
	d := json.NewDecoder(f)
	end := offset
	for {
		// Skip payload materialization during recovery.
		var record struct{ At, Source string }
		err := d.Decode(&record)
		if err == io.EOF {
			return nil
		}
		if err == io.ErrUnexpectedEOF && active {
			if err = f.Truncate(end); err == nil {
				return nil
			}
		}
		if err != nil {
			return rowErrorIO(err)
		}
		r.summary.Count++
		r.recoveredRecords++
		r.summary.Sources[record.Source]++
		r.summary.UpdatedAt = record.At
		end = offset + d.InputOffset()
	}
}
