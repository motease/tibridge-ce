// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclediff

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/gob"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/fsutil"
	"go.etcd.io/bbolt"
)

type snapshotRecoveryInsert struct {
	Key, Literal string
}

func (s *snapshotRecovery) close() error {
	err := s.db.Close()
	if e := s.owner.Close(); err == nil {
		err = e
	}
	return err
}

func (s *snapshotRecovery) finish() error {
	// Keep ownership through unlink, so another recovery cannot open the old
	// checkpoint between closing its index and removing the verified staging.
	if err := s.db.Close(); err != nil {
		s.owner.Close()
		return recoveryError(err)
	}
	defer s.owner.Close()
	if err := os.Remove(s.path); err != nil {
		return recoveryError(err)
	}
	if s.state.Version == 2 {
		if err := os.Remove(s.path + ".rows"); err != nil && !os.IsNotExist(err) {
			return recoveryError(err)
		}
	}
	return recoverySyncDir(filepath.Dir(s.path))
}

func (s *snapshotRecovery) segmentPath(seq uint64) string {
	return filepath.Join(s.path+".rows", strconv.FormatUint(seq, 10)+".gz")
}

// Keep recovery readers from consuming the final disk reserve. Waiting in the
// current stream preserves its counts instead of triggering a full scan retry.
// Deletion and output bypass this gate because they reclaim existing staging.
func (s *snapshotRecovery) waitForSpace(ctx context.Context) error {
	if time.Since(s.lastSpaceCheck) < time.Second {
		return ctx.Err()
	}
	probe := s.diskInfo
	if probe == nil {
		probe = fsutil.GetDiskInfo
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := probe(filepath.Dir(s.path))
		if err != nil {
			return recoveryError(err)
		}
		if info.Avail > max(uint64(1), (info.All+19)/20) {
			s.lastSpaceCheck = time.Now()
			s.diskWaiting.Store(false)
			return nil
		}
		s.diskWaiting.Store(true)
		timer := time.NewTimer(30 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func recoverySyncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return recoveryError(err)
	}
	defer f.Close()
	return recoveryError(f.Sync())
}

// Each segment contains one bounded source batch, including its stable output
// keys. The framing bounds decompression and gzip checks the payload checksum.
func (s *snapshotRecovery) stageSegment(rows []snapshotRecoveryInsert) error {
	slices.SortFunc(rows, func(a, b snapshotRecoveryInsert) int { return strings.Compare(a.Key, b.Key) })
	// SQL literals can contain arbitrary bytes. Gob preserves strings exactly;
	// JSON would replace invalid UTF8 and could silently alter binary values.
	var payload bytes.Buffer
	if err := gob.NewEncoder(&payload).Encode(rows); err != nil {
		return recoveryError(err)
	}
	raw := payload.Bytes()
	var buf bytes.Buffer
	buf.WriteString("TICDCR02")
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(raw)))
	buf.Write(size[:])
	z, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return recoveryError(err)
	}
	if _, err := z.Write(raw); err != nil {
		return recoveryError(err)
	}
	if err := z.Close(); err != nil {
		return recoveryError(err)
	}
	path := s.segmentPath(s.state.SegmentTail + 1)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return recoveryError(err)
	}
	// Only an unpublished file from a failed transaction can occupy this ID.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return recoveryError(err)
	}
	defer f.Close()
	if _, err := f.Write(buf.Bytes()); err != nil {
		return recoveryError(err)
	}
	if err := f.Sync(); err != nil {
		return recoveryError(err)
	}
	if err := f.Close(); err != nil {
		return recoveryError(err)
	}
	if err := recoverySyncDir(filepath.Dir(path)); err != nil {
		return err
	}
	if s.state.SegmentTail == 0 {
		if err := recoverySyncDir(filepath.Dir(s.path)); err != nil {
			return err
		}
	}
	s.state.SegmentTail++
	s.state.SegmentBytes += uint64(buf.Len())
	s.state.SegmentRawBytes += uint64(len(raw))
	return nil
}

func (s *snapshotRecovery) readSegment(seq uint64) ([]snapshotRecoveryInsert, uint64, uint64, error) {
	file, err := os.ReadFile(s.segmentPath(seq))
	if err != nil {
		return nil, 0, 0, recoveryError(err)
	}
	if len(file) < 16 || string(file[:8]) != "TICDCR02" {
		return nil, 0, 0, shardError("invalid snapshot recovery segment header")
	}
	rawSize := binary.BigEndian.Uint64(file[8:16])
	if rawSize > uint64(^uint(0)>>1)-1 {
		return nil, 0, 0, shardError("invalid snapshot recovery segment size")
	}
	z, err := gzip.NewReader(bytes.NewReader(file[16:]))
	if err != nil {
		return nil, 0, 0, recoveryError(err)
	}
	defer z.Close()
	raw, err := io.ReadAll(io.LimitReader(z, int64(rawSize)+1))
	if err != nil {
		return nil, 0, 0, recoveryError(err)
	}
	if uint64(len(raw)) != rawSize {
		return nil, 0, 0, shardError("snapshot recovery segment size changed")
	}
	var rows []snapshotRecoveryInsert
	if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(&rows); err != nil {
		return nil, 0, 0, recoveryError(err)
	}
	if len(rows) == 0 {
		return nil, 0, 0, shardError("empty snapshot recovery segment")
	}
	return rows, uint64(len(file)), rawSize, nil
}

// Only files outside the durable pending interval may be collected. In
// particular, a target ACK alone does not make a segment reclaimable.
func (s *snapshotRecovery) cleanSegments() error {
	if s.state.Version != 2 {
		return nil
	}
	if s.state.SegmentDone > s.state.SegmentTail || s.state.SegmentOffset < 0 ||
		(s.state.SegmentDone == s.state.SegmentTail && s.state.SegmentOffset != 0) ||
		(s.state.Phase == "verify" && s.state.SegmentDone != s.state.SegmentTail) {
		return shardError("invalid snapshot recovery segment cursor")
	}
	dir, err := os.Open(s.path + ".rows")
	if os.IsNotExist(err) {
		if s.state.SegmentDone != s.state.SegmentTail {
			return shardError("snapshot recovery segments missing")
		}
		return nil
	}
	if err != nil {
		return recoveryError(err)
	}
	defer dir.Close()
	var pending uint64
	for {
		// Large snapshots can have many segments. Startup and reclamation
		// retain only a bounded directory page, not the entire file list.
		entries, err := dir.ReadDir(256)
		if err != nil && err != io.EOF {
			return recoveryError(err)
		}
		for _, entry := range entries {
			seq, err := strconv.ParseUint(strings.TrimSuffix(entry.Name(), ".gz"), 10, 64)
			if err != nil || entry.Name() != strconv.FormatUint(seq, 10)+".gz" || entry.IsDir() {
				return shardError("unexpected snapshot recovery segment file")
			}
			if seq > s.state.SegmentDone && seq <= s.state.SegmentTail {
				pending++
				continue
			}
			if err := s.removeSegment(seq); err != nil {
				return err
			}
		}
		if err == io.EOF {
			break
		}
	}
	if pending != s.state.SegmentTail-s.state.SegmentDone {
		return shardError("snapshot recovery segments missing")
	}
	return recoveryError(dir.Sync())
}

func (s *snapshotRecovery) removeSegment(seq uint64) error {
	path := s.segmentPath(seq)
	info, err := os.Stat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return recoveryError(err)
	}
	if err := os.Remove(path); err != nil {
		return recoveryError(err)
	}
	s.reclaimedBytes.Add(info.Size())
	return nil
}

func (s *snapshotRecovery) updateSpace() {
	s.formatVersion.Store(int64(s.state.Version))
	if info, err := os.Stat(s.path); err == nil {
		s.indexBytes.Store(info.Size())
	}
	s.payloadBytes.Store(int64(s.state.SegmentBytes))
	s.payloadRawBytes.Store(int64(s.state.SegmentRawBytes))
}

// Once deletion is committed, none of the comparison indexes are needed.
// Copy only the small recovery state, then atomically replace the index file.
// The separate owner lock spans both inodes; interrupted replacement retries
// safely, without needing enough free disk to copy the old multi GiB index.
func (s *snapshotRecovery) releaseIndex() error {
	if s.state.IndexReleased || (s.state.Phase != "write" && s.state.Phase != "verify") {
		return nil
	}
	tmp := s.path + ".compact"
	if err := os.Remove(tmp); err != nil && !os.IsNotExist(err) {
		return recoveryError(err)
	}
	next, err := bbolt.Open(tmp, 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return recoveryError(err)
	}
	before := s.state
	s.state.IndexReleased = true
	err = next.Update(func(tx *bbolt.Tx) error {
		for _, name := range [][]byte{recoveryMeta, recoveryKeys, recoveryCounts, recoveryRemaining, recoveryNext, recoveryInserts} {
			if _, err := tx.CreateBucket(name); err != nil {
				return err
			}
		}
		return s.save(tx)
	})
	if err == nil {
		err = os.Rename(tmp, s.path)
	}
	if err != nil {
		s.state = before
		next.Close()
		return recoveryError(err)
	}
	oldSize := s.indexBytes.Load()
	old := s.db
	s.db = next
	err = old.Close()
	s.updateSpace()
	s.reclaimedBytes.Add(max(0, oldSize-s.indexBytes.Load()))
	if err != nil {
		return recoveryError(err)
	}
	return recoverySyncDir(filepath.Dir(s.path))
}

func (s *snapshotRecovery) writeSegments(ctx context.Context) error {
	if s.state.Phase != "write" && s.state.Phase != "verify" {
		return nil
	}
	if err := s.releaseIndex(); err != nil {
		return err
	}
	t, r := s.v.t, s.v.r
	var names []string
	for _, c := range t.cols {
		names = append(names, common.QuoteName(c.target.Name.O))
	}
	names = append(names, common.QuoteName(t.targetCols[t.rowKey].Name.O))
	for s.state.SegmentDone < s.state.SegmentTail {
		if err := ctx.Err(); err != nil {
			return err
		}
		seq := s.state.SegmentDone + 1
		rows, size, rawSize, err := s.readSegment(seq)
		if err != nil {
			return err
		}
		if s.state.SegmentOffset >= len(rows) || size > s.state.SegmentBytes || rawSize > s.state.SegmentRawBytes {
			return shardError("invalid snapshot recovery segment progress")
		}
		for offset := s.state.SegmentOffset; offset < len(rows); {
			if err := ctx.Err(); err != nil {
				return err
			}
			var values []string
			bytes := 0
			for offset < len(rows) && len(values) < linkedBatchRows {
				value := rows[offset].Literal
				if len(values) > 0 && bytes+len(value) > linkedBatchBytes {
					break
				}
				values = append(values, value)
				bytes += len(value)
				offset++
			}
			if err := externalsource.WriteRowKeyRepair(ctx, r.o.TiDB, t.rowKeyWriteSQL(names, values)); err != nil {
				return err
			}
			r.written.Add(int64(len(values)))
			before := s.state
			s.state.WriteCursor = rows[offset-1].Key
			s.state.SegmentOffset = offset
			if offset == len(rows) {
				s.state.SegmentDone = seq
				s.state.SegmentOffset = 0
				s.state.SegmentBytes -= size
				s.state.SegmentRawBytes -= rawSize
			}
			if err := s.db.Update(s.save); err != nil {
				s.state = before
				return recoveryError(err)
			}
		}
		if err := s.removeSegment(seq); err != nil {
			return err
		}
		s.updateSpace()
	}
	if err := s.cleanSegments(); err != nil {
		return err
	}
	return s.changePhase("verify")
}
