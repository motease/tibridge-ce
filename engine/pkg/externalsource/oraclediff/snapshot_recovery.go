// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
// SPDX-License-Identifier: Apache-2.0

package oraclediff

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/fsutil"
	"github.com/pingcap/tidb/pkg/types"
	"go.etcd.io/bbolt"
	"go.uber.org/zap"
)

const snapshotRecoveryPageRows = 4096

// These batch limits came from view_refresh_batch.go and also bound ordinary snapshot recovery.
const linkedBatchRows = 200
const linkedBatchBytes = 4 << 20

var (
	recoveryMeta      = []byte("meta")
	recoveryKeys      = []byte("keys")
	recoveryCounts    = []byte("counts")
	recoveryRemaining = []byte("remaining")
	recoveryNext      = []byte("next")
	recoveryInserts   = []byte("inserts")
)

// A target page is published with its cursor in one durable transaction. No
// target writes occur until the complete fixed SCN source read has succeeded.
// Output cursors advance only AFTER target commit; a crash replays an idempotent
// batch. The final receipt always rechecks actual target payloads in this run.
type snapshotRecoveryState struct {
	Version                                                  int
	Identity, Phase, TargetCursor, DeleteCursor, WriteCursor string
	TargetRows, SourceRows                                   uint64
	Expected                                                 ShardDigest
	SegmentTail, SegmentDone, SegmentBytes, SegmentRawBytes  uint64
	SegmentOffset                                            int
	IndexReleased                                            bool
}

type snapshotRecovery struct {
	v              *snapshotShardVerifier
	db             *bbolt.DB
	owner          *bbolt.DB
	path           string
	state          snapshotRecoveryState
	pageRows       int
	phase          atomic.Value
	diskWaiting    atomic.Bool
	formatVersion  atomic.Int64
	lastSpaceCheck time.Time
	diskInfo       func(string) (*fsutil.DiskInfo, error)

	indexLookups, indexLookupNanos, indexStageNanos, indexWorkers atomic.Int64
	indexBytes, payloadBytes, payloadRawBytes, reclaimedBytes     atomic.Int64
}

func recoveryError(err error) error {
	if err != nil && errors.ErrExternalSourceCheckpoint.Equal(err) {
		return err
	}
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "persist snapshot recovery")
}

func openSnapshotRecovery(v *snapshotShardVerifier, part int) (*snapshotRecovery, error) {
	if err := os.MkdirAll(v.dir, 0o700); err != nil {
		return nil, recoveryError(err)
	}
	path := filepath.Join(v.dir, "recovery-"+strconv.Itoa(part)+".db")
	// The stable owner lock also covers atomic replacement of the large index.
	owner, err := bbolt.Open(path+".lock", 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, recoveryError(err)
	}
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		owner.Close()
		return nil, recoveryError(err)
	}
	s := &snapshotRecovery{v: v, db: db, owner: owner, path: path, pageRows: snapshotRecoveryPageRows, diskInfo: v.recoveryDiskInfo}
	s.state = snapshotRecoveryState{Version: 2, Identity: v.identity + "/" + strconv.Itoa(part), Phase: "target"}
	err = db.Update(func(tx *bbolt.Tx) error {
		for _, name := range [][]byte{recoveryMeta, recoveryKeys, recoveryCounts, recoveryRemaining, recoveryNext, recoveryInserts} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		if raw := tx.Bucket(recoveryMeta).Get(recoveryMeta); raw != nil {
			var saved snapshotRecoveryState
			if err := json.Unmarshal(raw, &saved); err != nil {
				return err
			}
			if (saved.Version != 1 && saved.Version != 2) || saved.Identity != s.state.Identity {
				return shardError("snapshot recovery identity changed")
			}
			switch saved.Phase {
			case "target", "source", "delete", "write", "verify":
			default:
				return shardError("invalid snapshot recovery phase")
			}
			s.state = saved
		}
		return s.save(tx)
	})
	if err != nil {
		s.close()
		return nil, recoveryError(err)
	}
	if err := s.cleanSegments(); err != nil {
		s.close()
		return nil, err
	}
	s.updateSpace()
	s.phase.Store(s.state.Phase)
	return s, nil
}

func (s *snapshotRecovery) save(tx *bbolt.Tx) error {
	raw, err := json.Marshal(s.state)
	if err != nil {
		return err
	}
	return tx.Bucket(recoveryMeta).Put(recoveryMeta, raw)
}

func recoveryCount(b *bbolt.Bucket, key []byte) uint64 {
	value := b.Get(key)
	if len(value) == 8 {
		return binary.BigEndian.Uint64(value)
	}
	return 0
}

func putRecoveryCount(b *bbolt.Bucket, key []byte, n uint64) error {
	var value [8]byte
	binary.BigEndian.PutUint64(value[:], n)
	return b.Put(key, value[:])
}

func (s *snapshotRecovery) changePhase(phase string) error {
	s.state.Phase = phase
	if err := s.db.Update(s.save); err != nil {
		return recoveryError(err)
	}
	s.phase.Store(phase)
	return nil
}

func (s *snapshotRecovery) watch() func() {
	r := s.v.r
	r.tidbRows.Store(int64(s.state.TargetRows))
	r.oracleRows.Store(int64(s.state.SourceRows))
	start := time.Now()
	last := start
	lastTarget, lastSource := r.tidbRows.Load(), r.oracleRows.Load()
	report := func() {
		now := time.Now()
		target, source := r.tidbRows.Load(), r.oracleRows.Load()
		seconds := max(now.Sub(last).Seconds(), 1)
		log.Info("oracle snapshot recovery progress", zap.String("source", s.v.t.source), zap.Uint64("scn", r.o.AsOfSCN),
			zap.String("phase", s.phase.Load().(string)), zap.Duration("elapsed", time.Since(start).Round(time.Second)),
			zap.Int64("targetRows", target), zap.Int64("sourceRows", source),
			zap.Float64("targetRowsPerSecond", float64(max(0, target-lastTarget))/seconds),
			zap.Float64("sourceRowsPerSecond", float64(max(0, source-lastSource))/seconds),
			zap.Int64("writtenRows", r.written.Load()), zap.Int64("deletedRows", r.deleted.Load()),
			zap.Int64("indexLookups", s.indexLookups.Load()),
			zap.Duration("indexLookupTime", time.Duration(s.indexLookupNanos.Load())),
			zap.Duration("indexStageTime", time.Duration(s.indexStageNanos.Load())),
			zap.Int64("indexReadConcurrency", s.indexWorkers.Load()),
			zap.Int64("recoveryFormatVersion", s.formatVersion.Load()),
			zap.Int64("recoveryDBBytes", s.indexBytes.Load()),
			zap.Int64("pendingPayloadBytes", s.payloadBytes.Load()),
			zap.Int64("pendingPayloadRawBytes", s.payloadRawBytes.Load()),
			zap.Int64("reclaimedBytes", s.reclaimedBytes.Load()),
			zap.Bool("waitingForDiskSpace", s.diskWaiting.Load()))
		last, lastTarget, lastSource = now, target, source
	}
	report()
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(30 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
				report()
			}
		}
	}()
	return func() { close(done); wg.Wait(); report() }
}

func (s *snapshotRecovery) readTarget(ctx context.Context) error {
	t, r := s.v.t, s.v.r
	keyName := common.QuoteName(t.targetCols[t.rowKey].Name.O)
	for s.state.Phase == "target" {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.waitForSpace(ctx); err != nil {
			return err
		}
		err := s.db.Update(func(tx *bbolt.Tx) error {
			where := ""
			var args []any
			if s.state.TargetCursor != "" {
				where, args = " WHERE "+keyName+" > ?", []any{s.state.TargetCursor}
			}
			suffix := " ORDER BY " + keyName + " LIMIT " + strconv.Itoa(s.pageRows)
			n, err := r.readRowKeyTargetQuery(ctx, t, nil, where, args, suffix, func(_ []types.Datum, key, hash string, _ bool) error {
				if key == "" || key == s.state.TargetCursor {
					return shardError("invalid snapshot recovery key cursor")
				}
				value, err := hex.DecodeString(hash)
				if err != nil {
					return err
				}
				valid := byte(0)
				if prefix, _, _ := strings.Cut(key, "#"); prefix == hash {
					valid = 1
					b := tx.Bucket(recoveryCounts)
					if err := putRecoveryCount(b, value, recoveryCount(b, value)+1); err != nil {
						return err
					}
				}
				if err := tx.Bucket(recoveryKeys).Put([]byte(key), append(value, valid)); err != nil {
					return err
				}
				s.state.TargetCursor = key
				return nil
			})
			if err != nil {
				return err
			}
			s.state.TargetRows += uint64(n)
			if n < int64(s.pageRows) {
				s.state.Phase = "source"
			}
			return s.save(tx)
		})
		if err != nil {
			return recoveryError(err)
		}
		s.updateSpace()
	}
	s.phase.Store(s.state.Phase)
	return nil
}

// An interrupted source stream cannot prove absence. Its counts and pending
// writes are discarded together before retry; committed target pages survive.
func (s *snapshotRecovery) readSource(ctx context.Context) error {
	r, t := s.v.r, s.v.t
	session := &session{r: r}
	defer func() {
		session.reset()
		if session.lobs != nil {
			session.lobs.reset()
		}
	}()
	return r.withOracle(ctx, session.forTable(t), "stage snapshot recovery", func(conn *sql.Conn) error {
		if err := s.db.Update(func(tx *bbolt.Tx) error {
			for _, name := range [][]byte{recoveryRemaining, recoveryNext, recoveryInserts} {
				if err := tx.DeleteBucket(name); err != nil {
					return err
				}
				if _, err := tx.CreateBucket(name); err != nil {
					return err
				}
			}
			s.state.SourceRows, s.state.Expected = 0, ShardDigest{}
			s.state.SegmentTail, s.state.SegmentDone, s.state.SegmentOffset = 0, 0, 0
			s.state.SegmentBytes, s.state.SegmentRawBytes = 0, 0
			return s.save(tx)
		}); err != nil {
			return recoveryError(err)
		}
		if err := s.cleanSegments(); err != nil {
			return err
		}
		s.updateSpace()
		r.oracleRows.Store(0)
		batch := make([]snapshotRecoveryRow, 0, s.pageRows)
		batchBaseBytes := cap(batch) * snapshotRecoveryRowBytes
		batchBytes := batchBaseBytes
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			if err := s.stageSourceBatch(ctx, batch); err != nil {
				return err
			}
			r.oracleRows.Add(int64(len(batch)))
			clear(batch)
			batch, batchBytes = batch[:0], batchBaseBytes
			return nil
		}
		datums, present := make([]types.Datum, len(t.targetCols)), make([]bool, len(t.targetCols))
		for _, c := range t.cols {
			present[c.target.Offset] = true
		}
		scan := *t
		scan.unordered = true
		err := scan.readOracle(ctx, conn, "", nil, func(row []types.Datum) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if scan.lossyRow(row) {
				return shardError("source row cannot be represented exactly")
			}
			for i, c := range t.cols {
				datums[c.target.Offset] = row[i]
			}
			hash, _, err := externalsource.ManagedRowHash(t.targetCols, t.rowKey, datums, present, t.targetManaged)
			if err != nil {
				return err
			}
			size := compareRowMemory(row) + snapshotRecoveryCountBytes
			if len(batch) > 0 && batchBytes+size > linkedBatchBytes {
				if err := flush(); err != nil {
					return err
				}
			}
			batch = append(batch, snapshotRecoveryRow{hash: hash, row: row})
			batchBytes += size
			if len(batch) >= s.pageRows || batchBytes >= linkedBatchBytes {
				return flush()
			}
			return nil
		})
		if err != nil {
			return err
		}
		if err := flush(); err != nil {
			return err
		}
		return s.changePhase("delete")
	})
}

// Each page holds bounded metadata and at most one bounded target statement.
// Remaining counts and the cursor are committed together after its target ACK.
func (s *snapshotRecovery) deleteExtra(ctx context.Context) error {
	t, r := s.v.t, s.v.r
	keyName := common.QuoteName(t.targetCols[t.rowKey].Name.O)
	for s.state.Phase == "delete" {
		if err := ctx.Err(); err != nil {
			return err
		}
		var keys []string
		counts := map[string]uint64{}
		last := ""
		more := false
		err := s.db.View(func(tx *bbolt.Tx) error {
			cur := tx.Bucket(recoveryKeys).Cursor()
			k, v := cur.First()
			if s.state.DeleteCursor != "" {
				k, v = cur.Seek([]byte(s.state.DeleteCursor))
				if string(k) == s.state.DeleteCursor {
					k, v = cur.Next()
				}
			}
			rows := 0
			for ; k != nil; k, v = cur.Next() {
				if rows >= s.pageRows || len(keys) >= linkedBatchRows {
					more = true
					break
				}
				if len(v) != 17 {
					return shardError("invalid staged snapshot target record")
				}
				last = string(k)
				if v[16] == 1 {
					hash := string(v[:16])
					left, ok := counts[hash]
					if !ok {
						left = recoveryCount(tx.Bucket(recoveryRemaining), v[:16])
					}
					if left > 0 {
						counts[hash] = left - 1
						rows++
						continue
					}
				}
				keys = append(keys, quoteString(string(k)))
				rows++
			}
			return nil
		})
		if err != nil {
			return recoveryError(err)
		}
		if len(keys) > 0 {
			if err := externalsource.WriteRowKeyRepair(ctx, r.o.TiDB, t.rowKeyDeleteSQL(keyName, keys, true)); err != nil {
				return err
			}
			r.deleted.Add(int64(len(keys)))
		}
		if err := s.db.Update(func(tx *bbolt.Tx) error {
			for hash, left := range counts {
				if err := putRecoveryCount(tx.Bucket(recoveryRemaining), []byte(hash), left); err != nil {
					return err
				}
			}
			if last != "" {
				s.state.DeleteCursor = last
			}
			if !more {
				s.state.Phase = "write"
			}
			return s.save(tx)
		}); err != nil {
			return recoveryError(err)
		}
	}
	s.phase.Store(s.state.Phase)
	return nil
}

func (s *snapshotRecovery) writeMissing(ctx context.Context) error {
	if s.state.Version == 2 {
		return s.writeSegments(ctx)
	}
	t, r := s.v.t, s.v.r
	var names []string
	for _, c := range t.cols {
		names = append(names, common.QuoteName(c.target.Name.O))
	}
	names = append(names, common.QuoteName(t.targetCols[t.rowKey].Name.O))
	for s.state.Phase == "write" {
		if err := ctx.Err(); err != nil {
			return err
		}
		var values []string
		last := ""
		more := false
		err := s.db.View(func(tx *bbolt.Tx) error {
			cur := tx.Bucket(recoveryInserts).Cursor()
			k, v := cur.First()
			if s.state.WriteCursor != "" {
				k, v = cur.Seek([]byte(s.state.WriteCursor))
				if string(k) == s.state.WriteCursor {
					k, v = cur.Next()
				}
			}
			size := 0
			for ; k != nil; k, v = cur.Next() {
				if len(values) > 0 && (len(values) >= linkedBatchRows || size+len(v) > linkedBatchBytes) {
					more = true
					break
				}
				last = string(k)
				values = append(values, string(v))
				size += len(v)
			}
			return nil
		})
		if err != nil {
			return recoveryError(err)
		}
		if len(values) > 0 {
			if err := externalsource.WriteRowKeyRepair(ctx, r.o.TiDB, t.rowKeyWriteSQL(names, values)); err != nil {
				return err
			}
			r.written.Add(int64(len(values)))
		}
		before := s.state
		if last != "" {
			s.state.WriteCursor = last
		}
		if !more {
			s.state.Phase = "verify"
		}
		if err := s.db.Update(s.save); err != nil {
			s.state = before
			return recoveryError(err)
		}
	}
	s.phase.Store(s.state.Phase)
	if s.state.Phase == "verify" {
		// All legacy output is durably acknowledged. No source rescan or
		// payload migration is needed: retain its digest and reclaim the old
		// index before the potentially long final target verification.
		before := s.state
		s.state.Version = 2
		if err := s.db.Update(s.save); err != nil {
			s.state = before
			return recoveryError(err)
		}
		return s.releaseIndex()
	}
	return nil
}

func (s *snapshotRecovery) run(ctx context.Context) (ShardDigest, error) {
	stop := s.watch()
	defer stop()
	if s.state.Phase == "target" {
		if err := s.readTarget(ctx); err != nil {
			return ShardDigest{}, err
		}
	}
	if s.state.Phase == "source" {
		if err := s.readSource(ctx); err != nil {
			return ShardDigest{}, err
		}
	}
	if err := s.deleteExtra(ctx); err != nil {
		return ShardDigest{}, err
	}
	if err := s.writeMissing(ctx); err != nil {
		return ShardDigest{}, err
	}
	equal, err := s.v.r.verifyShard(ctx, s.v.t, nil, s.state.Expected)
	if err != nil {
		return ShardDigest{}, err
	}
	if !equal {
		// A cached image cannot establish the current target after external changes.
		// Keep the source checkpoint, but invalidate this attempt before retrying.
		if err := s.db.Update(func(tx *bbolt.Tx) error {
			for _, name := range [][]byte{recoveryKeys, recoveryCounts, recoveryRemaining, recoveryNext, recoveryInserts} {
				if err := tx.DeleteBucket(name); err != nil {
					return err
				}
				if _, err := tx.CreateBucket(name); err != nil {
					return err
				}
			}
			s.state = snapshotRecoveryState{Version: s.state.Version, Identity: s.state.Identity, Phase: "target"}
			return s.save(tx)
		}); err != nil {
			return ShardDigest{}, recoveryError(err)
		}
		if err := s.cleanSegments(); err != nil {
			return ShardDigest{}, err
		}
		return ShardDigest{}, shardError("snapshot recovery verification failed; staged target invalidated")
	}
	return s.state.Expected, nil
}
