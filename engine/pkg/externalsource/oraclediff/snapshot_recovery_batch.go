// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclediff

import (
	"context"
	"encoding/hex"
	"slices"
	"strings"
	"time"
	"unsafe"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/tidb/pkg/types"
	"go.etcd.io/bbolt"
	"golang.org/x/sync/errgroup"
)

type snapshotRecoveryRow struct {
	hash string
	row  []types.Datum
}

type snapshotRecoveryCount struct {
	key        []byte
	start, end int
	held       uint64
}

// Include batch metadata and the hash strings as well as the retained Datums.
// Like the other bounded readers, one oversized row is allowed on its own.
const (
	snapshotRecoveryRowBytes   = int(unsafe.Sizeof(snapshotRecoveryRow{}))
	snapshotRecoveryCountBytes = int(unsafe.Sizeof(snapshotRecoveryCount{})) + 48
)

// The first lookups are useful work, not an extra probe query. Only pay for
// concurrent reads when their observed cost exceeds cached Btree traversal.
func snapshotRecoveryReadWorkers(keys int, sampled int, elapsed time.Duration) int {
	if keys < 32 || sampled == 0 || elapsed < time.Duration(sampled)*100*time.Microsecond {
		return 1
	}
	return 4
}

// Target counts are immutable throughout the source phase. Each worker owns
// its read transaction, and all readers close before the write transaction
// starts: a writer's mmap growth must never wait on one of its own readers.
// Retaining the counts avoids reading the same cold page again when staging.
func snapshotRecoveryReadCounts(ctx context.Context, db *bbolt.DB, counts []snapshotRecoveryCount) (int, error) {
	sampled := min(16, len(counts))
	start := time.Now()
	if err := snapshotRecoveryPrefetch(ctx, db, counts[:sampled], 1); err != nil {
		return 1, err
	}
	remaining := counts[sampled:]
	workers := snapshotRecoveryReadWorkers(len(remaining), sampled, time.Since(start))
	return workers, snapshotRecoveryPrefetch(ctx, db, remaining, workers)
}

func snapshotRecoveryPrefetch(ctx context.Context, db *bbolt.DB, counts []snapshotRecoveryCount, workers int) error {
	if len(counts) == 0 {
		return ctx.Err()
	}
	read := func(ctx context.Context, part []snapshotRecoveryCount) error {
		return recoveryError(db.View(func(tx *bbolt.Tx) error {
			bucket := tx.Bucket(recoveryCounts)
			for i := range part {
				if err := ctx.Err(); err != nil {
					return err
				}
				part[i].held = recoveryCount(bucket, part[i].key)
			}
			return nil
		}))
	}
	if workers == 1 {
		return read(ctx, counts)
	}
	group, groupCtx := errgroup.WithContext(ctx)
	for i := range workers {
		part := counts[len(counts)*i/workers : len(counts)*(i+1)/workers]
		group.Go(func() error { return read(groupCtx, part) })
	}
	return group.Wait()
}

func (s *snapshotRecovery) stageSourceBatch(ctx context.Context, rows []snapshotRecoveryRow) error {
	if len(rows) == 0 {
		return ctx.Err()
	}
	if err := s.waitForSpace(ctx); err != nil {
		return err
	}
	// Keep source order within equal hashes, including the rows beyond the
	// target's multiplicity. The final digest is independent of row order.
	slices.SortStableFunc(rows, func(a, b snapshotRecoveryRow) int { return strings.Compare(a.hash, b.hash) })
	counts := make([]snapshotRecoveryCount, 0, len(rows))
	for i := 0; i < len(rows); {
		end := i + 1
		for end < len(rows) && rows[end].hash == rows[i].hash {
			end++
		}
		key, err := hex.DecodeString(rows[i].hash)
		if err != nil {
			return recoveryError(err)
		}
		counts = append(counts, snapshotRecoveryCount{key: key, start: i, end: end})
		i = end
	}
	start := time.Now()
	workers, err := snapshotRecoveryReadCounts(ctx, s.db, counts)
	s.indexLookupNanos.Add(int64(time.Since(start)))
	s.indexWorkers.Store(int64(workers))
	if err != nil {
		return err
	}
	s.indexLookups.Add(int64(len(counts)))
	start = time.Now()
	defer func() { s.indexStageNanos.Add(int64(time.Since(start))) }()
	rk := &rowKeyCompare{t: s.v.t, history: true}
	before := s.state
	err = s.db.Update(func(tx *bbolt.Tx) error {
		remaining, nextIDs := tx.Bucket(recoveryRemaining), tx.Bucket(recoveryNext)
		keys, inserts := tx.Bucket(recoveryKeys), tx.Bucket(recoveryInserts)
		var pending []snapshotRecoveryInsert
		for _, count := range counts {
			seen := recoveryCount(remaining, count.key)
			next := uint64(0)
			if seen+uint64(count.end-count.start) > count.held {
				next = recoveryCount(nextIDs, count.key)
			}
			for _, entry := range rows[count.start:count.end] {
				if err := ctx.Err(); err != nil {
					return err
				}
				seen++
				if seen > count.held {
					var id string
					for {
						next++
						if next > uint64(^uint32(0)) {
							return shardError("snapshot content multiplicity exceeds key capacity")
						}
						id = externalsource.RowKey(entry.hash, uint32(next))
						if keys.Get([]byte(id)) == nil && inserts.Get([]byte(id)) == nil {
							break
						}
					}
					values := append(append([]types.Datum(nil), entry.row...), types.NewStringDatum(id))
					literal, err := rk.missingLiteral(values)
					if err != nil {
						return err
					}
					if s.state.Version == 1 {
						if err := inserts.Put([]byte(id), []byte(literal)); err != nil {
							return err
						}
					} else {
						pending = append(pending, snapshotRecoveryInsert{Key: id, Literal: literal})
					}
				}
				if err := s.state.Expected.add(entry.row[:len(s.v.t.cols)]); err != nil {
					return err
				}
				s.state.SourceRows++
			}
			if err := putRecoveryCount(remaining, count.key, seen); err != nil {
				return err
			}
			if next != 0 {
				if err := putRecoveryCount(nextIDs, count.key, next); err != nil {
					return err
				}
			}
		}
		// Payload and directory entries must be durable before metadata can
		// publish this batch. A failed transaction leaves only an orphan file.
		if len(pending) > 0 {
			if err := s.stageSegment(pending); err != nil {
				return err
			}
		}
		return s.save(tx)
	})
	if err != nil {
		s.state = before
	}
	s.updateSpace()
	return recoveryError(err)
}
