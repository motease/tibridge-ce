// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclediff

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/types"
)

// ShardDigest is an order-independent multiset digest. Addition modulo 2^256,
// unlike XOR, retains duplicate multiplicity. Only normalized business values
// are hashed; generated identities and target-owned values are not source data.
type ShardDigest struct {
	Rows uint64   `json:"rows"`
	Sum  [32]byte `json:"sum"`
}

func (d *ShardDigest) add(row []types.Datum) error {
	h := sha256.New()
	var size [8]byte
	for _, v := range row {
		if v.IsNull() {
			h.Write([]byte{0})
			continue
		}
		value, err := v.ToString()
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceDiff, err, "hash shard row")
		}
		h.Write([]byte{1})
		binary.BigEndian.PutUint64(size[:], uint64(len(value)))
		h.Write(size[:])
		h.Write([]byte(value))
	}
	sum := h.Sum(nil)
	carry := uint16(0)
	for i := 31; i >= 0; i-- {
		carry += uint16(d.Sum[i]) + uint16(sum[i])
		d.Sum[i] = byte(carry)
		carry >>= 8
	}
	d.Rows++
	return nil
}

// ShardTable retains a fixed partition and its verified results, never row images.
// Bounds use the source snapshot's canonical text; the intervals are [lo, hi).
type ShardTable struct {
	Identity string              `json:"identity"`
	Column   string              `json:"column,omitempty"`
	Bounds   []string            `json:"bounds,omitempty"`
	Null     bool                `json:"null,omitempty"`
	Done     map[int]ShardDigest `json:"done,omitempty"`
}

// ShardProgress is owned by one stopped-target fixed-SCN operation. Save must
// durably persist Tables before returning. Callers bind it to their task and SCN.
type ShardProgress struct {
	Tables map[string]*ShardTable
	Save   func() error
}

func shardError(reason string) error {
	return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fixed SCN shards: " + reason)
}

// Range repair must not change another completed range through target side effects.
func (r *runner) validateShardTarget(ctx context.Context, t *table) error {
	if t.keyedWrites {
		return shardError("secondary unique keys require whole target reconciliation")
	}
	checks := []struct {
		query, reason string
		args          []any
	}{
		{"SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?", "target triggers", []any{t.schema, t.targetTable}},
		{"SELECT COUNT(*) FROM information_schema.KEY_COLUMN_USAGE WHERE REFERENCED_TABLE_NAME IS NOT NULL AND ((TABLE_SCHEMA=? AND TABLE_NAME=?) OR (REFERENCED_TABLE_SCHEMA=? AND REFERENCED_TABLE_NAME=?))", "foreign key dependencies", []any{t.schema, t.targetTable, t.schema, t.targetTable}},
	}
	for _, check := range checks {
		var n int
		if err := r.o.TiDB.QueryRowContext(ctx, check.query, check.args...).Scan(&n); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		if n != 0 {
			return shardError(check.reason + " require whole target reconciliation")
		}
	}
	return nil
}

func (r *runner) shardIdentity(t *table) (string, error) {
	columns := make([]any, 0, len(t.cols))
	for _, c := range t.cols {
		columns = append(columns, []any{c.source, c.oracleType, c.target})
	}
	raw, err := json.Marshal([]any{1, r.o.AsOfSCN, r.o.Mapping, t.source, t.schema, t.targetTable, t.definition, columns, t.keys, r.o.Filters[t.source], r.o.Ranges[t.source], r.o.TimeZone})
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode shard identity")
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func (p *ShardTable) ranges(t *table) ([]*keyRange, error) {
	if p.Column == "" {
		if len(p.Bounds) != 0 || p.Null {
			return nil, shardError("invalid whole object range")
		}
		for i := range p.Done {
			if i != 0 {
				return nil, shardError("receipt is outside whole object range")
			}
		}
		return []*keyRange{nil}, nil
	}
	col := -1
	for i, c := range t.cols {
		if c.source == p.Column {
			col = i
			break
		}
	}
	if col < 0 {
		return nil, shardError("saved range column is missing")
	}
	bounds := make([]types.Datum, len(p.Bounds))
	for i, v := range p.Bounds {
		d, lossy, err := t.cols[col].oracleDatum(t.oracleConv, externalsource.Column{Name: p.Column, Value: v})
		if err != nil {
			return nil, err
		}
		if lossy || d.IsNull() {
			return nil, shardError("saved range bound is lossy")
		}
		if i > 0 {
			n, err := compareDatums(&bounds[i-1], &d)
			if err != nil {
				return nil, err
			}
			if n >= 0 {
				return nil, shardError("unordered saved ranges")
			}
		}
		bounds[i] = d
	}
	var ranges []*keyRange
	for _, c := range chunks(bounds) {
		ranges = append(ranges, &keyRange{col: col, chunk: c})
	}
	if p.Null {
		ranges = append(ranges, &keyRange{col: col, null: true})
	}
	for i := range p.Done {
		if i < 0 || i >= len(ranges) {
			return nil, shardError("receipt is outside saved ranges")
		}
	}
	return ranges, nil
}

func (r *runner) shardPlan(ctx context.Context, s *session, j *job) (*ShardTable, error) {
	t := j.table
	identity, err := r.shardIdentity(t)
	if err != nil {
		return nil, err
	}
	if p := r.o.Shards.Tables[t.source]; p != nil {
		if p.Identity != identity {
			return nil, shardError("mapping or schema changed; retain progress and explicitly restart the snapshot")
		}
		if _, err := p.ranges(t); err != nil {
			return nil, err
		}
		return p, nil
	}
	p := &ShardTable{Identity: identity, Done: map[int]ShardDigest{}}
	if t.targetCols == nil {
		if r.o.ChunkRows > 0 {
			err = r.withOracle(ctx, s.forTable(t), "split "+t.source, func(conn *sql.Conn) error {
				_, p.Bounds, err = t.boundaryTexts(ctx, conn, r.o.ChunkRows)
				return err
			})
			if err != nil {
				return nil, err
			}
			p.Column = t.cols[t.keys[0]].source
		}
	} else if r.o.ChunkRows > 0 && t.rng == nil && len(t.filters) == 0 {
		col, _ := r.rangeColumn(ctx, j, r.rule(t.source))
		if col >= 0 {
			var rows int
			if err = r.o.TiDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+t.targetName()).Scan(&rows); err != nil {
				return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			if rows > r.o.ChunkRows {
				bounds, err := r.rangeBounds(ctx, t, t.cols[col], rows)
				if err != nil {
					return nil, err
				}
				if len(bounds) > 0 {
					p.Column, p.Null = t.cols[col].source, true
					for _, d := range bounds {
						v, err := d.ToString()
						if err != nil {
							return nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "encode shard bound")
						}
						p.Bounds = append(p.Bounds, v)
					}
				}
			}
		}
	}
	if r.o.Shards.Tables == nil {
		r.o.Shards.Tables = map[string]*ShardTable{}
	}
	r.o.Shards.Tables[t.source] = p
	if err := r.o.Shards.Save(); err != nil {
		return nil, err
	}
	return p, nil
}

func (r *runner) targetShardDigest(ctx context.Context, t *table, rg *keyRange) (ShardDigest, bool, error) {
	var digest ShardDigest
	where, args, err := rg.tidbWhere(t)
	if err != nil {
		return digest, false, err
	}
	filters, err := t.filterSQL(&args, false)
	if err != nil {
		return digest, false, err
	}
	if len(filters) > 0 {
		if where == "" {
			where = " WHERE "
		} else {
			where += " AND "
		}
		where += strings.Join(filters, " AND ")
	}
	if t.targetCols != nil && t.exchange == nil {
		// A payload digest alone cannot prove that repairing a different range
		// will not REPLACE this row through its physical content key. Validate
		// the same key/hash invariant as RowKeyTally before trusting a receipt.
		valid := true
		row := make([]types.Datum, len(t.cols))
		_, err := r.readRowKeyTargetRows(ctx, t, rg, where, args, func(values []types.Datum, key, hash string, _ bool) error {
			prefix, _, _ := strings.Cut(key, "#")
			valid = valid && prefix == hash
			for i, c := range t.cols {
				row[i] = values[c.target.Offset]
			}
			return digest.add(row)
		})
		return digest, valid, err
	}
	scan := *t
	scan.unordered = true
	err = scan.readTiDB(ctx, r.o.TiDB, where, args, func(row []types.Datum) error {
		if t.exchange.DeletesSoftly() && len(row) > len(t.cols) && !row[len(t.cols)].IsNull() && row[len(t.cols)].GetString() == t.exchange.Values.Delete {
			return nil
		}
		if rg != nil {
			if err := rg.check(&row[rg.col]); err != nil {
				return err
			}
		}
		return digest.add(row[:len(t.cols)])
	})
	r.tidbRows.Add(int64(digest.Rows))
	return digest, true, err
}

func (r *runner) verifyShard(ctx context.Context, t *table, rg *keyRange, expected ShardDigest) (bool, error) {
	actual, valid, err := r.targetShardDigest(ctx, t, rg)
	return err == nil && valid && actual == expected, err
}

func (r *runner) repairShard(ctx context.Context, s *session, j *job, rg *keyRange) (ShardDigest, error) {
	t := j.table
	if t.targetCols != nil {
		rk, err := r.rowKeyTarget(ctx, j, rg)
		if err != nil {
			return ShardDigest{}, err
		}
		defer rk.closeMissing()
		var expected ShardDigest
		err = r.withOracle(ctx, s.forTable(t), "read snapshot shard", func(conn *sql.Conn) error {
			rk.resetSource()
			expected = ShardDigest{}
			where, args, err := rg.oracleWhereWhole(t)
			if err != nil {
				return err
			}
			return t.readOracle(ctx, conn, where, args, func(row []types.Datum) error {
				if t.lossyRow(row) {
					return shardError("source row cannot be represented exactly")
				}
				if err := expected.add(row[:len(t.cols)]); err != nil {
					return err
				}
				r.oracleRows.Add(1)
				return rk.source(row)
			})
		})
		if err != nil {
			return ShardDigest{}, err
		}
		if err := r.rowKeyRepair(ctx, j, rk); err != nil {
			return ShardDigest{}, err
		}
		return expected, nil
	}
	// Keyed repairs already use bounded batches and delete target-only keys.
	// Repeat only this shard when a batch filled the difference budget.
	c := chunk{}
	if rg != nil {
		scan := *t
		scan.filters = append([]columnFilter(nil), t.filters...)
		add := func(op string, values ...types.Datum) {
			scan.filters = append(scan.filters, columnFilter{col: t.cols[rg.col], Predicate: tablediff.Predicate{Op: op, Values: values}})
		}
		if rg.null {
			add("is_null")
		} else {
			add("is_not_null")
			if rg.lo != nil {
				add("ge", *rg.lo)
			}
			if rg.hi != nil {
				add("lt", *rg.hi)
			}
		}
		original := j.table
		j.table, t = &scan, &scan
		defer func() { j.table = original }()
	}
	for pass := 0; pass < maxRepairPasses; pass++ {
		var stats mergeStats
		var diffs []*difference
		err := r.withOracle(ctx, s.forTable(t), "compare snapshot shard", func(conn *sql.Conn) error {
			var err error
			stats, diffs, err = r.compareChunk(ctx, conn, t, c, r.o.MaxDiffs)
			return err
		})
		if err != nil {
			return ShardDigest{}, err
		}
		if len(diffs) == 0 && !stats.stopped {
			return stats.digest, nil
		}
		before := j.result.Written + j.result.Deleted
		if err := r.fixChunk(ctx, s, j, diffs, time.Now()); err != nil {
			return ShardDigest{}, err
		}
		if j.remainingRows != 0 || j.result.Lossy != 0 || j.result.Written+j.result.Deleted == before {
			return ShardDigest{}, shardError("shard repair did not converge")
		}
	}
	return ShardDigest{}, shardError("shard repair exceeded the batch limit")
}

func (rg *keyRange) oracleWhereWhole(t *table) (string, []any, error) {
	if rg != nil {
		return rg.oracleWhere(t)
	}
	var args []any
	conds, err := t.filterSQL(&args, true)
	return where(conds), args, err
}

func (r *runner) runShards(ctx context.Context, jobs []*job) {
	s := &session{r: r}
	defer func() {
		s.reset()
		if s.lobs != nil {
			s.lobs.reset()
		}
	}()
	r.phase.Store(1)
	for _, j := range jobs {
		t, err := r.newTable(ctx, s, j.result.Source)
		if err != nil {
			j.fail(err)
			continue
		}
		if err := r.validateShardTarget(ctx, t); err != nil {
			j.fail(err)
			continue
		}
		j.table, j.scan = t, t
		j.result.Target = t.schema + "." + t.targetTable
		j.stream = t.targetCols == nil
		p, err := r.shardPlan(ctx, s, j)
		if err == nil {
			var ranges []*keyRange
			ranges, err = p.ranges(t)
			if err == nil {
				r.chunks.Add(int64(len(ranges)))
				err = r.runTableShards(ctx, s, j, p, ranges)
			}
		}
		if err != nil {
			j.fail(err)
		}
		r.finish(ctx, s, j)
		r.tablesDone.Add(1)
	}
}

func validateShards(o *Options) error {
	if o.Shards == nil {
		return nil
	}
	if o.Shards.Save == nil || o.AsOfSCN == 0 || !o.Fix || !o.SerialRepair || o.Threads != 1 || o.SkipRepairVerification || o.Datafile != nil || o.Scan != tablediff.ScanRows || len(o.Keys) != 0 || len(o.Ranges) != 0 || o.Rolling != 0 {
		return shardError("requires one exclusive writer, a fixed SCN and verified full result repair")
	}
	targets := map[string]bool{}
	if o.Mapping != nil {
		for _, rule := range o.Mapping.Tables {
			name := strings.ToLower(rule.TargetSchema + "\x00" + rule.TargetTable)
			if targets[name] {
				return shardError("each source requires a separate target")
			}
			targets[name] = true
		}
	}
	return nil
}

// Keep SCNs decimal strings in JSON, avoiding precision loss in management clients.
func pendingSCN(b SCNResultBaseline) (uint64, error) {
	if b.Phase != "pending" {
		return 0, nil
	}
	n, err := strconv.ParseUint(b.PendingSCN, 10, 64)
	if err != nil || n == 0 {
		return 0, shardError("pending round has no fixed SCN; explicitly reconcile legacy progress")
	}
	return n, nil
}
