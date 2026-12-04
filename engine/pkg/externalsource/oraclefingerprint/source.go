// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package oraclefingerprint

import (
	"context"
	"database/sql"
	"encoding/json"
	"strconv"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"go.etcd.io/bbolt"
	"go.uber.org/zap"
)

// Config describes an exclusive fingerprint synchronizer. Identity must bind
// the source, mapping, target and task; it must not contain credentials.
type Config struct {
	DB        *sql.DB
	PDB       string
	Mapping   *externalsource.MappingConfig
	StatePath string
	Identity  string
	Interval  time.Duration
	BatchRows int
	Once      bool
	// Repair reads the actual, quiesced target as its baseline and publishes
	// a LogMiner checkpoint only after every journal batch is durable.
	Repair *RepairConfig
}

// Engine owns its state file lock until Close. The mapped targets must have
// no other writer. It copies state, not the history of intermediate changes.
type Engine struct {
	cfg       Config
	algorithm hashAlgorithm
	objects   []*object
	identity  string
	state     *state
}

func Open(ctx context.Context, cfg Config, start externalsource.Checkpoint) (*Engine, error) {
	if cfg.StatePath == "" || cfg.Identity == "" || cfg.DB == nil || cfg.Mapping == nil || cfg.Interval <= 0 || cfg.BatchRows < 1 || cfg.BatchRows > 256 {
		return nil, invalid("fingerprint sync needs a database, mapping, persistent state, identity, positive interval and batch rows in [1,256]")
	}
	if cfg.Repair != nil {
		if (start.Position.File != "scn" && !(cfg.Repair.AllowSnapshot && RecoverableSnapshot(start))) ||
			start.CommitSeq == 0 || cfg.Repair.ScanTarget == nil {
			return nil, invalid("fingerprint repair requires an incremental LogMiner checkpoint " +
				"(or an explicitly admitted fixed SCN snapshot) and an exclusive target reader")
		}
		if cfg.Repair.AllowSnapshot && (cfg.Repair.Reads == nil || cfg.Repair.Reads.Validate == nil || cfg.Repair.Reads.Identity == "") {
			return nil, invalid("snapshot recovery requires compiled and validated fixed SCN View reads")
		}
	}
	c, err := connect(ctx, cfg.DB, cfg.PDB)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	// Snapshot recovery admits only content-key Views below. Their complete
	// rows are hashed by the target builder, never by an Oracle SQL package.
	// Keep ordinary fingerprint and existing repair formats unchanged.
	algorithm := repairSHA256
	if cfg.Repair == nil || !cfg.Repair.AllowSnapshot {
		algorithm, err = detectHash(ctx, c)
		if err != nil {
			return nil, err
		}
		if cfg.Repair != nil {
			if algorithm == cryptoSHA1 {
				algorithm = repairSHA1
			} else {
				algorithm = repairSHA256
			}
		}
	}
	var dbid, incarnation string
	if err := c.QueryRowContext(ctx, "SELECT TO_CHAR(DBID), TO_CHAR(RESETLOGS_CHANGE#) FROM V$DATABASE").Scan(&dbid, &incarnation); err != nil {
		return nil, sourceError(err)
	}
	objects, err := describe(ctx, c, cfg.Mapping, algorithm)
	if err != nil {
		return nil, err
	}
	for _, o := range objects {
		if cfg.Repair != nil && cfg.Repair.AllowSnapshot && (!o.ContentKey || cfg.Repair.Reads.Scans[o.Source] == nil) {
			return nil, invalid("snapshot recovery requires a content-key View reader for every mapped object")
		}
		if o.ContentKey && (cfg.Repair == nil || cfg.Repair.RowHash == nil) {
			return nil, invalid("content row repair requires the target builder's row hash")
		}
	}
	e := &Engine{cfg: cfg, algorithm: algorithm, objects: objects, identity: cfg.Identity + "\x00" + dbid + "\x00" + incarnation}
	if cfg.Repair != nil && cfg.Repair.Reads != nil {
		e.identity += "\x00" + cfg.Repair.Reads.Identity
	}
	if cfg.Repair != nil && cfg.Repair.AllowSnapshot {
		e.identity += "\x00snapshot-recovery-v1"
	}
	e.state, err = openStateMode(cfg.StatePath, layoutIdentity(objects, e.identity), start, cfg.Repair != nil)
	if err != nil {
		return nil, err
	}
	return e, nil
}

func (e *Engine) Close() error { return stateError(e.state.db.Close()) }

// Fresh is true only before any output has been made replayable. Targets
// must be empty at this point; losing state must never silently bless rows.
func (e *Engine) Fresh() bool { return e.state.base.CommitSeq == 0 && e.state.pending == nil }

func (e *Engine) Keys() map[string][]oracleschema.Column {
	out := make(map[string][]oracleschema.Column, len(e.objects))
	for _, o := range e.objects {
		if o.ContentKey {
			out[o.Source] = []oracleschema.Column{{Name: externalsource.RowKeyColumn, DataType: "VARCHAR2", CharLength: 64}}
			continue
		}
		for _, k := range o.Keys {
			out[o.Source] = append(out[o.Source], o.Columns[k])
		}
	}
	return out
}

func (e *Engine) Run(ctx context.Context, sink externalsource.TxnSink) error {
	if e.cfg.Repair != nil {
		return e.repair(ctx, sink)
	}
	for {
		if e.state.pending != nil {
			if err := e.state.deliver(ctx, sink); err != nil {
				return err
			}
		}
		if err := e.round(ctx, sink); err != nil {
			return err
		}
		if e.cfg.Once {
			return nil
		}
		if err := externalsource.Wait(ctx, e.cfg.Interval); err != nil {
			return err
		}
	}
}

func (e *Engine) round(ctx context.Context, sink externalsource.TxnSink) error {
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
	checkLayout := func() error {
		objects, err := describe(ctx, fetch, e.cfg.Mapping, e.algorithm)
		if err != nil {
			return err
		}
		if layoutIdentity(objects, e.identity) != layoutIdentity(e.objects, e.identity) {
			return invalid("fingerprint source layout changed; keep the checkpoint and reconcile the mapping")
		}
		return nil
	}
	if err := checkLayout(); err != nil {
		return err
	}
	var names []string
	for _, o := range e.objects {
		names = append(names, o.Owner+"."+o.Name)
	}
	boundary, err := oraclelogminer.PrepareSnapshot(ctx, e.cfg.DB, e.cfg.PDB, names, 0, oraclelogminer.FlashbackOn)
	if err != nil {
		return err
	}
	scn := boundary.Position.Offset
	if scn < e.state.base.Position.Offset {
		return invalid("fingerprint source SCN moved behind the durable target SCN")
	}
	if scn == e.state.base.Position.Offset {
		return nil
	}
	g, err := e.state.begin(scn)
	if err != nil {
		return err
	}
	g.End.SourceCommitID = strconv.FormatUint(scn, 10)
	// This is the source time associated with the boundary, not scan completion.
	if err := fetch.QueryRowContext(ctx, "SELECT TO_CHAR(SCN_TO_TIMESTAMP(:1), 'YYYY-MM-DD HH24:MI:SS') FROM DUAL", scn).Scan(&g.End.CommitTime); err != nil {
		return sourceError(err)
	}
	var scanned, fetched int64
	for _, o := range e.objects {
		if err := o.scan(ctx, scan, scn, e.cfg.BatchRows, func(records []record) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			scanned += int64(len(records))
			changed, err := e.state.stage(g, records)
			if err != nil {
				return err
			}
			rows, err := o.fetch(ctx, fetch, scn, changed)
			if err != nil {
				return err
			}
			fetched += int64(len(rows))
			return e.state.appendRows(g, rows)
		}); err != nil {
			return err
		}
	}
	if err := checkLayout(); err != nil {
		return err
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
	log.Info("oracle fingerprint round completed", zap.String("hashAlgorithm", string(e.algorithm)), zap.Uint64("previousSCN", g.Base.Position.Offset),
		zap.Uint64("scn", scn), zap.Uint64("scnAdvance", scn-g.Base.Position.Offset), zap.String("sourceTime", g.End.CommitTime), zap.Int64("fingerprintRows", scanned),
		zap.Int64("rereadRows", fetched), zap.Uint64("batches", g.Batches), zap.Duration("elapsed", time.Since(started)))
	return nil
}

// deliver never publishes the new SCN on intermediate batches. Only the last
// marker advances it, after all earlier batches have flushed. Local promotion
// waits for the target checkpoint to be durable, not merely accepted.
func (s *state) deliver(ctx context.Context, sink externalsource.TxnSink) error {
	if s.pending.Repair {
		return s.deliverRepair(ctx, sink)
	}
	persisted, ok := sink.(interface {
		Persisted() externalsource.Checkpoint
	})
	if !ok {
		return invalid("fingerprint sync needs a sink with a durable checkpoint")
	}
	g := s.pending
	if persisted.Persisted() == g.End {
		return s.promote()
	}
	if persisted.Persisted() != g.Base {
		return invalid("fingerprint pending generation does not match target checkpoint")
	}
	for i := uint64(1); i <= g.Batches; i++ {
		var rows []externalsource.RowChange
		err := s.db.View(func(tx *bbolt.Tx) error { return json.Unmarshal(tx.Bucket(journalBucket).Get(seqKey(i)), &rows) })
		if err != nil {
			return stateError(err)
		}
		txn := &externalsource.Txn{
			CommitSeq: g.Base.CommitSeq + i, Position: g.End.Position,
			SourceCommitID: g.End.SourceCommitID, Rows: rows, Checkpoint: &g.Base, Snapshot: g.Base.CommitSeq == 0,
		}
		if _, err := sink.Apply(ctx, txn); err != nil {
			return err
		}
	}
	if _, err := sink.Apply(ctx, &externalsource.Txn{
		CommitSeq: g.End.CommitSeq, Position: g.End.Position,
		SourceCommitID: g.End.SourceCommitID, CommitTime: g.End.CommitTime,
	}); err != nil {
		return err
	}
	for persisted.Persisted() != g.End {
		if err := externalsource.Wait(ctx, 20*time.Millisecond); err != nil {
			return err
		}
	}
	return s.promote()
}
