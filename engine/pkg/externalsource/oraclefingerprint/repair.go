// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclefingerprint

import (
	"context"
	"encoding/json"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"go.etcd.io/bbolt"
	"go.uber.org/zap"
)

type RepairConfig struct {
	// AllowSnapshot is set only by the owner of a durable, explicitly
	// admitted incomplete-snapshot recovery. Ordinary self heal cannot
	// reinterpret a partial snapshot as a complete CDC baseline.
	AllowSnapshot bool
	// ScanTarget emits values in source column order, using the same text/hex
	// transport as RowReader. No target writer may run until repair completes.
	ScanTarget func(context.Context, string, []oracleschema.Column, func([]externalsource.Column) error) error
	// RowHash uses the same target conversion and content hash as incremental
	// capture. Content-key target reads append the actual _cdc_row_key.
	RowHash func(string, []externalsource.Column) (string, error)
	// Reads pins expanded clock Views to the same SCN as their base tables.
	Reads *ContentReads
}

// RecoverableSnapshot recognizes fixed-SCN snapshot checkpoints with a known
// redo floor and an ordinal inside that same snapshot, including empty copies.
func RecoverableSnapshot(cp externalsource.Checkpoint) bool {
	if !oraclelogminer.IsSnapshotPosition(cp.Position) || oraclelogminer.CurrentSnapshot(cp.Position) {
		return false
	}
	end, err := oraclelogminer.SnapshotHandoff(cp)
	return err == nil && cp.CommitSeq != 0 && oraclelogminer.CommitSCN(cp.CommitSeq) == cp.Position.Offset &&
		cp.CommitSeq < end.CommitSeq
}

type ContentScan func(context.Context, []oracleschema.Column, uint64, func([]externalsource.Column) error) error

type ContentReads struct {
	Identity string
	Scans    map[string]ContentScan
	Validate func(context.Context) error
}

func (e *Engine) Columns() map[string][]oracleschema.Column {
	out := make(map[string][]oracleschema.Column, len(e.objects))
	for _, o := range e.objects {
		out[o.Source] = append([]oracleschema.Column(nil), o.Columns...)
	}
	return out
}

func (e *Engine) repair(ctx context.Context, sink externalsource.TxnSink) error {
	if e.cfg.Repair.Reads != nil && e.cfg.Repair.Reads.Validate != nil {
		if err := e.cfg.Repair.Reads.Validate(ctx); err != nil {
			return err
		}
	}
	if e.state.pending != nil {
		return e.state.deliver(ctx, sink)
	}
	if e.state.repaired {
		return nil // Crash after local promotion, before the owner's done marker.
	}
	started := time.Now()
	scan, err := connect(ctx, e.cfg.DB, e.cfg.PDB)
	if err != nil {
		return err
	}
	defer scan.Close()
	fetch, err := connect(ctx, e.cfg.DB, e.cfg.PDB)
	if err != nil {
		return err
	}
	defer fetch.Close()
	// Discard only an uncommitted scan. No target writes exist without pending.
	if err := e.state.db.Update(func(tx *bbolt.Tx) error {
		if tx.Bucket(contentIndexBucket) != nil {
			if err := tx.DeleteBucket(contentIndexBucket); err != nil {
				return err
			}
		}
		if _, err := tx.CreateBucket(contentIndexBucket); err != nil {
			return err
		}
		if err := tx.DeleteBucket([]byte(e.state.active)); err != nil {
			return err
		}
		_, err := tx.CreateBucket([]byte(e.state.active))
		return err
	}); err != nil {
		return stateError(err)
	}
	var targetRows, sourceRows, rereadRows int64
	var names []string
	for _, o := range e.objects {
		names = append(names, o.Owner+"."+o.Name)
		var records []record
		flush := func() error {
			err := e.state.db.Update(func(tx *bbolt.Tx) error {
				b := tx.Bucket([]byte(e.state.active))
				for _, r := range records {
					key := recordKey(r)
					if b.Get(key) != nil {
						return invalid("fingerprint repair target has duplicate normalized keys: " + o.Source)
					}
					if err := putJSON(b, key, r); err != nil {
						return err
					}
					if o.ContentKey && validContentKey(r.Key[0].Value, r.Hash) {
						if err := tx.Bucket(contentIndexBucket).Put(contentIndexKey(r), key); err != nil {
							return err
						}
					}
				}
				return nil
			})
			records = nil
			return stateError(err)
		}
		columns := append([]oracleschema.Column(nil), o.Columns...)
		if o.ContentKey {
			columns = append(columns, oracleschema.Column{Name: externalsource.RowKeyColumn, DataType: "VARCHAR2", CharLength: 64})
		}
		err := e.cfg.Repair.ScanTarget(ctx, o.Source, columns, func(values []externalsource.Column) error {
			if len(values) != len(columns) {
				return invalid("fingerprint repair target column count changed")
			}
			var hash string
			var err error
			if o.ContentKey {
				hash, err = e.cfg.Repair.RowHash(o.Source, values[:len(o.Columns)])
			} else {
				hash, err = portableHash(o.Columns, values, e.algorithm)
			}
			if err != nil {
				return err
			}
			r := record{Source: o.Source, Hash: hash}
			if o.ContentKey {
				key := values[len(o.Columns)]
				if key.Null {
					return invalid("fingerprint repair target row identity is NULL: " + o.Source)
				}
				r.Key = []externalsource.Column{contentKey(key.Value)}
			}
			for _, k := range o.Keys {
				c := externalsource.Column{Name: o.Columns[k].Name, Value: values[k].Value, Key: true}
				if values[k].Null {
					return invalid("fingerprint repair target key is NULL: " + o.Source)
				}
				c.Value, err = portableValue(c.Value, o.Columns[k])
				if err != nil {
					return err
				}
				markText(&c, o.Columns[k].DataType)
				r.Key = append(r.Key, c)
			}
			targetRows++
			records = append(records, r)
			if len(records) >= e.cfg.BatchRows {
				return flush()
			}
			return ctx.Err()
		})
		if err != nil {
			return err
		}
		if err := flush(); err != nil {
			return err
		}
	}
	boundary, err := oraclelogminer.PrepareSnapshot(ctx, e.cfg.DB, e.cfg.PDB, names, oraclelogminer.DefaultSnapshotLookback, oraclelogminer.FlashbackOn)
	if err != nil {
		return err
	}
	end, err := oraclelogminer.SnapshotHandoff(boundary)
	if err != nil {
		return err
	}
	if end.CommitSeq <= e.state.base.CommitSeq {
		return invalid("fingerprint repair boundary does not advance the LogMiner checkpoint")
	}
	g, err := e.state.begin(boundary.Position.Offset)
	if err != nil {
		return err
	}
	g.End, g.Repair = end, true
	for _, o := range e.objects {
		if o.ContentKey {
			n, err := e.repairContent(ctx, scan, o, g, boundary.Position.Offset)
			if err != nil {
				return err
			}
			sourceRows += n
			rereadRows += n
			continue
		}
		if err := o.scan(ctx, scan, boundary.Position.Offset, e.cfg.BatchRows, func(records []record) error {
			sourceRows += int64(len(records))
			changed, err := e.state.stage(g, records)
			if err != nil {
				return err
			}
			rows, err := o.fetch(ctx, fetch, boundary.Position.Offset, changed)
			if err != nil {
				return err
			}
			rereadRows += int64(len(rows))
			return e.state.appendRows(g, rows)
		}); err != nil {
			return err
		}
	}
	objects, err := describe(ctx, fetch, e.cfg.Mapping, e.algorithm)
	if err != nil {
		return err
	}
	if layoutIdentity(objects, e.identity) != layoutIdentity(e.objects, e.identity) {
		return invalid("fingerprint repair source layout changed during the scan")
	}
	if e.cfg.Repair.Reads != nil && e.cfg.Repair.Reads.Validate != nil {
		if err := e.cfg.Repair.Reads.Validate(ctx); err != nil {
			return err
		}
	}
	if err := e.state.deletions(ctx, g, e.cfg.BatchRows); err != nil {
		return err
	}
	if err := e.state.ready(g); err != nil {
		return err
	}
	if err := e.state.deliver(ctx, sink); err != nil {
		return err
	}
	log.Info("oracle fingerprint repair completed", zap.Uint64("scn", boundary.Position.Offset), zap.Uint64("restartSCN", end.Position.Offset),
		zap.Int64("targetRows", targetRows), zap.Int64("fingerprintRows", sourceRows), zap.Int64("rereadRows", rereadRows), zap.Duration("elapsed", time.Since(started)))
	return nil
}

func (s *state) deliverRepair(ctx context.Context, sink externalsource.TxnSink) error {
	target, ok := sink.(interface {
		externalsource.TxnSink
		ApplyDerived(context.Context, *externalsource.Txn) (uint64, error)
		Persisted() externalsource.Checkpoint
	})
	if !ok {
		return invalid("fingerprint repair requires a durable derived batch sink")
	}
	g := s.pending
	if target.Persisted() == g.End {
		return s.promote()
	}
	if target.Persisted() != g.Base {
		return invalid("fingerprint repair journal disagrees with the target checkpoint")
	}
	for i := uint64(1); i <= g.Batches; i++ {
		var rows []externalsource.RowChange
		if err := s.db.View(func(tx *bbolt.Tx) error { return json.Unmarshal(tx.Bucket(journalBucket).Get(seqKey(i)), &rows) }); err != nil {
			return stateError(err)
		}
		if _, err := target.ApplyDerived(ctx, &externalsource.Txn{CommitSeq: g.Base.CommitSeq, Position: g.Base.Position, Rows: rows, Checkpoint: &g.Base}); err != nil {
			return err
		}
	}
	if _, err := target.Apply(ctx, &externalsource.Txn{CommitSeq: g.End.CommitSeq, Position: g.End.Position, Checkpoint: &g.End}); err != nil {
		return err
	}
	for target.Persisted() != g.End {
		if err := externalsource.Wait(ctx, 20*time.Millisecond); err != nil {
			return err
		}
	}
	return s.promote()
}
