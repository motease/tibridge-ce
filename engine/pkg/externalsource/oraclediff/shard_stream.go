// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclediff

import (
	"context"
	"database/sql"

	"github.com/pingcap/tidb/pkg/types"
)

func (r *runner) completeShard(ctx context.Context, j *job, p *ShardTable, rg *keyRange, part int, expected ShardDigest) error {
	equal, err := r.verifyShard(ctx, j.table, rg, expected)
	if err != nil {
		return err
	}
	if !equal {
		return shardError("target differs after shard repair")
	}
	if p.Done == nil {
		p.Done = map[int]ShardDigest{}
	}
	p.Done[part] = expected
	if err = r.o.Shards.Save(); err != nil {
		delete(p.Done, part)
		return err
	}
	r.chunksDone.Add(1)
	return nil
}

func (r *runner) runTableShards(ctx context.Context, s *session, j *job, p *ShardTable, ranges []*keyRange) error {
	pending := make([]bool, len(ranges))
	for i, rg := range ranges {
		if expected, ok := p.Done[i]; ok {
			equal, err := r.verifyShard(ctx, j.table, rg, expected)
			if err != nil {
				return err
			}
			if equal {
				r.chunksDone.Add(1)
				continue
			}
		}
		pending[i] = true
	}
	for i := 0; i < len(ranges); {
		if !pending[i] {
			i++
			continue
		}
		end := i + 1
		if j.table.targetCols != nil && ranges[i] != nil && !ranges[i].null {
			for end < len(ranges) && pending[end] && ranges[end] != nil && !ranges[end].null {
				end++
			}
		}
		if end > i+1 {
			if err := r.streamShards(ctx, s, j, p, ranges, i, end); err != nil {
				return err
			}
		} else {
			expected, err := r.repairShard(ctx, s, j, ranges[i])
			if err != nil {
				return err
			}
			if err = r.completeShard(ctx, j, p, ranges[i], i, expected); err != nil {
				return err
			}
		}
		i = end
	}
	return nil
}

// streamShards reads adjacent non-NULL content ranges with one ordered cursor.
// Only the current range's comparison state is retained. A durable receipt is
// published when the next boundary is observed, or after a successful EOF.
func (r *runner) streamShards(ctx context.Context, s *session, j *job, p *ShardTable, ranges []*keyRange, start, end int) error {
	at := start
	return r.withOracle(ctx, s.forTable(j.table), "stream snapshot shards", func(conn *sql.Conn) error {
		// at advances only after durable completion. A transient read failure opens
		// a new cursor from this unfinished range, never from the original start.
		if at == end {
			return nil
		}
		span := &keyRange{col: ranges[at].col, chunk: chunk{lo: ranges[at].lo, hi: ranges[end-1].hi}}
		where, args, err := span.oracleWhere(j.table)
		if err != nil {
			return err
		}
		scan := *j.table
		scan.keys = []int{span.col}
		scan.unordered = false
		scan.outerViewRange = r.o.ViewStreamOuterFilter && scan.view && (span.lo != nil || span.hi != nil)
		var rk *rowKeyCompare
		defer func() {
			if rk != nil {
				rk.closeMissing()
			}
		}()
		var digest ShardDigest
		prepare := func() error {
			if rk != nil {
				return nil
			}
			var err error
			rk, err = r.rowKeyTarget(ctx, j, ranges[at])
			return err
		}
		finish := func() error {
			if err := prepare(); err != nil {
				return err
			}
			if err := r.rowKeyRepair(ctx, j, rk); err != nil {
				return err
			}
			if err := r.completeShard(ctx, j, p, ranges[at], at, digest); err != nil {
				return err
			}
			rk.closeMissing()
			rk = nil
			digest = ShardDigest{}
			at++
			return nil
		}
		var previous *types.Datum
		err = scan.readOracle(ctx, conn, where, args, func(row []types.Datum) error {
			value := &row[span.col]
			if err := span.check(value); err != nil {
				return err
			}
			if previous != nil {
				order, err := compareDatums(previous, value)
				if err != nil {
					return err
				}
				if order > 0 {
					// An ordering violation invalidates any boundaries inferred from this
					// stream. Do not let a later invocation trust its published prefix.
					for part := start; part < at; part++ {
						delete(p.Done, part)
					}
					if err := r.o.Shards.Save(); err != nil {
						return err
					}
					r.chunksDone.Add(-int64(at - start))
					return shardError("source shard stream is not ordered")
				}
			}
			copyValue := *value
			previous = &copyValue
			if scan.lossyRow(row) {
				return shardError("source row cannot be represented exactly")
			}
			for ranges[at].hi != nil {
				order, err := compareDatums(value, ranges[at].hi)
				if err != nil {
					return err
				}
				if order < 0 {
					break
				}
				if err := finish(); err != nil {
					return err
				}
			}
			if err := prepare(); err != nil {
				return err
			}
			if err := digest.add(row[:len(scan.cols)]); err != nil {
				return err
			}
			r.oracleRows.Add(1)
			return rk.source(row)
		})
		if err != nil {
			return err
		}
		for at < end {
			if err := finish(); err != nil {
				return err
			}
		}
		return nil
	})
}
