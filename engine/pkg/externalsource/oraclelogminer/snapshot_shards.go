// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclelogminer

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleslice"
)

// SnapshotShardFactory binds a verifier to the exact source plan and SCN.
// A nil verifier retains the legacy snapshot protocol for that object. A nonnil
// connection is borrowed from the planner and remains owned by it.
type SnapshotShardFactory func(context.Context, string, *oracleslice.Plan, uint64, *sql.Conn) (SnapshotShardVerifier, error)

// SnapshotShardVerifier retains only compact summaries. Observe runs before
// Apply mutates the rows. Complete runs after every preceding target write is
// acknowledged; Resume verifies a completed slice or repairs it at the same SCN.
// Empty receipts denote incomplete work, never permission to skip source reads.
type SnapshotShardVerifier interface {
	Observe(int, []externalsource.RowChange) error
	Complete(context.Context, int) ([]byte, error)
	Resume(context.Context, int, []byte) ([]byte, error)
	Close() error
}

type objectShardProof struct {
	Plan   []byte         `json:"plan"`
	Slices map[int][]byte `json:"slices"`
}

func (s *objectsSink) encodeProgress() ([]byte, error) {
	raw := s.state.Encode()
	if len(s.proofs) == 0 {
		return raw, nil
	}
	var out map[string]json.RawMessage
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode snapshot progress")
	}
	proofs, err := json.Marshal(s.proofs)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode snapshot shard proofs")
	}
	out["shards"] = proofs
	raw, err = json.Marshal(out)
	return raw, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode snapshot progress")
}

func (p *objectPlanner) shardVerifier(ctx context.Context, i int, data []byte, conn *sql.Conn) (SnapshotShardVerifier, error) {
	if p.m.cfg.SnapshotShards == nil || p.asIs {
		return nil, nil
	}
	var plan objectPlan
	if err := json.Unmarshal(data, &plan); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode snapshot shard plan")
	}
	object := p.objects[i]
	if plan.ClockTemplate != "" || object.ClockSCN || object.SnapshotClockQuery != "" || len(object.Extra) != 0 {
		return nil, nil
	}
	return p.m.cfg.SnapshotShards(ctx, object.Name, plan.Slices, p.scn, conn)
}

func (s *objectsSink) prepareShards(resumed bool) error {
	s.verifiers = map[int]SnapshotShardVerifier{}
	if s.proofs == nil {
		s.proofs = map[int]*objectShardProof{}
	}
	if s.m.cfg.SnapshotShards == nil || s.store == nil {
		return nil
	}
	if !resumed {
		if s.base == 0 {
			return nil
		}
		// Legacy serial or missing progress cannot prove any completed range.
		for i := range s.state.Objects {
			s.state.Objects[i].Plan = []byte(`{}`)
			s.state.Objects[i].SliceDone = []bool{false}
		}
	}
	for i := range s.proofs {
		if i >= len(s.state.Objects) {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("snapshot shard proof has an unknown object")
		}
	}
	// No snapshot writer runs while old shards are verified and repaired.
	for i := range s.state.Objects {
		state := &s.state.Objects[i]
		proof := s.proofs[i]
		plan := state.Plan
		if proof != nil {
			plan = proof.Plan
		}
		if plan == nil && !state.Done {
			continue
		}
		if plan == nil {
			// Older progress discarded completed plans. Reconcile that object as one
			// complete range rather than trusting an unverifiable completed bit.
			plan = []byte(`{}`)
		}
		var legacy objectPlan
		if err := json.Unmarshal(plan, &legacy); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode legacy snapshot shard plan")
		}
		if (proof == nil || len(proof.Slices) == 0) && legacy.Slices != nil && !legacy.Slices.Null {
			legacy.Slices.Null = true
			var err error
			plan, err = json.Marshal(legacy)
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "upgrade snapshot shard plan")
			}
			if proof != nil {
				proof.Plan = plan
			}
		}
		verifier, err := s.planner.shardVerifier(s.ctx, i, plan, nil)
		if err != nil {
			return err
		}
		if verifier == nil {
			continue
		}
		s.verifiers[i] = verifier
		var saved objectPlan
		if err := json.Unmarshal(plan, &saved); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode resumed snapshot shard plan")
		}
		n := 1
		if saved.Slices != nil {
			n = saved.Slices.Slices()
		}
		if proof == nil {
			proof = &objectShardProof{Plan: plan, Slices: map[int][]byte{}}
			s.proofs[i] = proof
		}
		for part := range proof.Slices {
			if part < 0 || part >= n {
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("snapshot shard proof has an unknown range")
			}
		}
		if proof.Slices == nil {
			proof.Slices = map[int][]byte{}
		}
		for part := 0; part < n; part++ {
			previous := proof.Slices[part]
			receipt, err := verifier.Resume(s.ctx, part, previous)
			if err != nil {
				return err
			}
			if len(previous) > 0 && bytes.Equal(previous, receipt) && (state.Done || part < len(state.SliceDone) && state.SliceDone[part]) {
				continue
			}
			proof.Slices[part] = receipt
			// Publish each repaired shard independently, including a zero-row shard.
			state.Done = false
			state.Plan = plan
			if len(state.SliceDone) != n {
				state.SliceDone = make([]bool, n)
			}
			state.SliceDone[part] = true
			s.dirty = true
			if err := s.Batch(i, part, nil); err != nil {
				return err
			}
			if err := s.pruneShards(); err != nil {
				return err
			}
		}
		state.Done = true
		state.Plan = nil
		state.SliceDone = nil
		state.Cursors = nil
		s.dirty = true
	}
	return nil
}

func (s *objectsSink) closeShards() {
	for _, v := range s.verifiers {
		_ = v.Close()
	}
}

func (s *objectsSink) completeShard(i, part int) error {
	verifier := s.verifiers[i]
	if verifier == nil {
		return nil
	}
	// Apply only queues work. The progress watermark is the target ACK, and
	// may lag even when the source reader reached EOF.
	seq, err := CommitSeq(s.scn, s.base+s.batch)
	if err != nil {
		return err
	}
	for s.batch > 0 && s.sink.Watermark().CommitSeq < seq {
		if err := externalsource.Wait(s.ctx, 10*time.Millisecond); err != nil {
			return err
		}
	}
	receipt, err := verifier.Complete(s.ctx, part)
	if err != nil {
		return err
	}
	s.proofs[i].Slices[part] = receipt
	s.dirty = true
	// The empty batch orders the new immutable record behind all its writes.
	// This also makes the last slice durable before another object emits rows.
	if err := s.Batch(i, part, nil); err != nil {
		return err
	}
	return s.pruneShards()
}

func snapshotProofs(raw []byte) (map[int]*objectShardProof, error) {
	var saved struct {
		Shards map[int]*objectShardProof `json:"shards"`
	}
	if len(raw) == 0 {
		return nil, nil
	}
	if err := json.Unmarshal(raw, &saved); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode snapshot shard proofs")
	}
	for i, p := range saved.Shards {
		if i < 0 || p == nil || len(p.Plan) == 0 {
			return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid snapshot shard proof " + strconv.Itoa(i))
		}
	}
	return saved.Shards, nil
}

func (s *objectsSink) pruneShards() error {
	if len(s.proofs) == 0 {
		return nil
	}
	pruner, ok := s.store.(externalsource.SnapshotProgressPruner)
	if !ok {
		return nil
	}
	persisted, ok := s.sink.(interface {
		Persisted() externalsource.Checkpoint
	})
	if !ok {
		return nil
	}
	cp := persisted.Persisted()
	if cp.Position.Offset != s.scn || !strings.HasPrefix(cp.Position.File, s.file) {
		return nil
	}
	id, err := strconv.ParseUint(strings.TrimPrefix(cp.Position.File, s.file), 10, 64)
	if err != nil || id == 0 || id > s.record || id <= s.pruned {
		return nil
	}
	if err := pruner.PruneBefore(s.ctx, id); err != nil {
		return err
	}
	s.pruned = id
	return nil
}
