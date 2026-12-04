// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclediff

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleslice"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/ticdc/pkg/fsutil"
)

// NewSnapshotShardVerifier shares normalization, target verification and repair
// with scn-sync, but stores receipts in the snapshot's target progress record.
// conn, when nonnil, is borrowed for planning metadata and is never closed here.
func NewSnapshotShardVerifier(ctx context.Context, o Options, source string, plan *oracleslice.Plan, scn uint64, conn *sql.Conn) (oraclelogminer.SnapshotShardVerifier, error) {
	o.AsOfSCN, o.Threads, o.MaxDiffs, o.Scan = scn, 1, 10000, tablediff.ScanRows
	o.Fix, o.SerialRepair, o.RowKeySnapshot, o.SpillRowKeyRows = true, true, true, true
	o.Shards = &ShardProgress{Save: func() error { return nil }}
	if err := validateShards(&o); err != nil {
		return nil, err
	}
	router, err := externalsource.NewRouter(o.Mapping)
	if err != nil {
		return nil, err
	}
	r := &runner{o: &o, router: router, loader: externalsource.NewSchemaLoader(o.TiDB), start: time.Now()}
	s := &session{r: r, conn: conn, borrowed: conn != nil}
	defer func() {
		if conn == nil {
			s.reset()
		}
		if s.lobs != nil {
			s.lobs.reset()
		}
	}()
	t, err := r.newTable(ctx, s, source)
	if err != nil {
		return nil, err
	}
	if err := r.validateShardTarget(ctx, t); err != nil {
		return nil, err
	}
	identity, err := r.shardIdentity(t)
	if err != nil {
		return nil, err
	}
	p := &ShardTable{Identity: identity}
	if plan != nil {
		p.Column, p.Bounds, p.Null = plan.Column, plan.Bounds, plan.Null
	}
	ranges, err := p.ranges(t)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "bind snapshot shard plan")
	}
	// Bind the receipt to the partition as well as schema/mapping/SCN.
	identity = hashShardPlan(raw)
	persistent := o.OutputDir != ""
	dir := filepath.Join(o.OutputDir, "snapshot-shards", identity)
	if persistent {
		err = os.MkdirAll(dir, 0o700)
	} else {
		dir, err = os.MkdirTemp("", "ticdc-snapshot-shards-")
	}
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create snapshot shard scratch")
	}
	o.OutputDir = dir
	return &snapshotShardVerifier{r: r, t: t, ranges: ranges, identity: identity, digests: make([]ShardDigest, len(ranges)), dir: dir, persistent: persistent}, nil
}

type snapshotShardReceipt struct {
	Identity string      `json:"identity"`
	Digest   ShardDigest `json:"digest"`
}

type snapshotShardVerifier struct {
	r                *runner
	t                *table
	ranges           []*keyRange
	identity         string
	digests          []ShardDigest
	offsets          []int
	dir              string
	persistent       bool
	recoveryDiskInfo func(string) (*fsutil.DiskInfo, error)
}

func (v *snapshotShardVerifier) Observe(part int, rows []externalsource.RowChange) error {
	if part < 0 || part >= len(v.ranges) {
		return shardError("invalid snapshot slice")
	}
	cols := make([]externalsource.Column, len(v.t.cols))
	if len(v.offsets) != len(cols) {
		v.offsets = make([]int, len(cols))
	}
	for _, change := range rows {
		for i, c := range v.t.cols {
			at := v.offsets[i]
			if at >= len(change.After) || change.After[at].Name != c.source {
				at = -1
				for k, value := range change.After {
					if value.Name == c.source {
						at = k
						break
					}
				}
				if at < 0 {
					return shardError("snapshot row lacks a compared column")
				}
				v.offsets[i] = at
			}
			cols[i] = change.After[at]
		}
		row, err := v.t.oracleRow(cols)
		if err != nil {
			return err
		}
		if v.t.lossyRow(row) {
			return shardError("snapshot row loses precision")
		}
		if rg := v.ranges[part]; rg != nil {
			if err := rg.check(&row[rg.col]); err != nil {
				return err
			}
		}
		if err := v.digests[part].add(row[:len(v.t.cols)]); err != nil {
			return err
		}
	}
	return nil
}

func (v *snapshotShardVerifier) receipt(part int, digest ShardDigest) ([]byte, error) {
	raw, err := json.Marshal(snapshotShardReceipt{Identity: v.identity + "/" + strconv.Itoa(part), Digest: digest})
	return raw, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode snapshot shard receipt")
}

func (v *snapshotShardVerifier) Complete(ctx context.Context, part int) ([]byte, error) {
	if part < 0 || part >= len(v.ranges) {
		return nil, shardError("invalid snapshot slice")
	}
	equal, err := v.r.verifyShard(ctx, v.t, v.ranges[part], v.digests[part])
	if err != nil {
		return nil, err
	}
	if !equal {
		return nil, shardError("acknowledged snapshot shard differs from its source rows")
	}
	return v.receipt(part, v.digests[part])
}

func (v *snapshotShardVerifier) Resume(ctx context.Context, part int, raw []byte) ([]byte, error) {
	if part < 0 || part >= len(v.ranges) {
		return nil, shardError("invalid snapshot slice")
	}
	if len(raw) != 0 {
		var receipt snapshotShardReceipt
		if err := json.Unmarshal(raw, &receipt); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode snapshot shard receipt")
		}
		if receipt.Identity != v.identity+"/"+strconv.Itoa(part) {
			return nil, shardError("snapshot shard identity changed")
		}
		equal, err := v.r.verifyShard(ctx, v.t, v.ranges[part], receipt.Digest)
		if err != nil {
			return nil, err
		}
		if equal {
			return raw, nil
		}
	}
	// Content keyed whole-object recovery must not retain every target row in
	// memory. Existing bounded ranges and stable exchange identities keep their
	// own repair protocol. All paths verify actual target values before receipt.
	if v.dir != "" && v.r.o.AsOfSCN != 0 && v.t.targetCols != nil && v.t.exchange == nil &&
		v.ranges[part] == nil && v.t.rng == nil && len(v.t.filters) == 0 {
		recovery, err := openSnapshotRecovery(v, part)
		if err != nil {
			return nil, err
		}
		expected, err := recovery.run(ctx)
		if err != nil {
			recovery.close()
			return nil, err
		}
		// Heavy staging survives failures only. Losing the small receipt before
		// its outer checkpoint commits is safe: the next attempt rechecks source.
		if err := recovery.finish(); err != nil {
			return nil, err
		}
		return v.receipt(part, expected)
	}
	s := &session{r: v.r}
	defer func() {
		s.reset()
		if s.lobs != nil {
			s.lobs.reset()
		}
	}()
	j := &job{table: v.t, scan: v.t, result: &Result{Source: v.t.source}, stream: v.t.targetCols == nil}
	defer func() {
		if j.journal != nil {
			_ = j.journal.close()
		}
	}()
	expected, err := v.r.repairShard(ctx, s, j, v.ranges[part])
	if err != nil {
		return nil, err
	}
	equal, err := v.r.verifyShard(ctx, v.t, v.ranges[part], expected)
	if err != nil {
		return nil, err
	}
	if !equal {
		return nil, shardError("snapshot shard repair verification failed")
	}
	return v.receipt(part, expected)
}

func (v *snapshotShardVerifier) Close() error {
	if v.persistent {
		return nil
	}
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, os.RemoveAll(v.dir), "remove snapshot shard scratch")
}

func hashShardPlan(raw []byte) string { sum := sha256.Sum256(raw); return hex.EncodeToString(sum[:]) }
