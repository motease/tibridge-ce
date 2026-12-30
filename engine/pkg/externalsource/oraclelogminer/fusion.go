// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package oraclelogminer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// runFusion serializes target writes while mining into a durable bounded
// buffer throughout the fixed-SCN snapshot. Only the target checkpoint frees
// buffered records. The collector has its own journal and acknowledgement.
func runFusion(ctx context.Context, cfg Config, start externalsource.Checkpoint, sink externalsource.TxnSink) (err error) {
	defer func() { err = ClassifyError(err) }()
	if cfg.LOBMaxBytes <= 0 {
		cfg.LOBMaxBytes = DefaultLOBMaxBytes
	}
	if cfg.LOBTxnMaxBytes <= 0 {
		cfg.LOBTxnMaxBytes = DefaultLOBTxnMaxBytes
	}
	if err := ValidateCheckpointPosition(start.Position); err != nil {
		return err
	}
	persisted, ok := sink.(interface {
		Persisted() externalsource.Checkpoint
	})
	if !ok || cfg.FusionID == "" || cfg.TxnStateDir == "" || cfg.Flashback != FlashbackOn || cfg.Dameng ||
		cfg.Resnapshot != nil || cfg.Replay != nil || cfg.Datafile != nil || cfg.SkipUndecoded || cfg.Stream != nil || start.Position.IsZero() {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fixed SCN fusion requires a persistent journal, exact reads, a durable target checkpoint and complete LogMiner transactions")
	}
	scn, restart, snapshot, err := parseSnapshotPosition(start.Position)
	if err != nil {
		return err
	}
	if CurrentSnapshot(start.Position) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fusion cannot resume a current read snapshot")
	}
	initial := start
	if snapshot {
		initial.CommitSeq, err = CommitSeq(scn, heartbeatOrder)
		if err != nil {
			return errUnsupported(err.Error())
		}
		initial.Position = restartPosition(restart)
	}
	key := fusionBufferKey(cfg)
	digest := sha256.Sum256([]byte(key))
	identity := hex.EncodeToString(digest[:])
	dir := filepath.Join(cfg.TxnStateDir, "fusion", identity)
	repaired := cfg.Repaired != nil && *cfg.Repaired == start && !snapshot
	imported := cfg.ImportedCheckpoint != nil && *cfg.ImportedCheckpoint == start
	q, err := cfg.openFusionBuffer(dir, identity, initial, snapshot || repaired || imported)
	if err != nil {
		return err
	}
	defer q.db.Close()
	observePersisted := func() externalsource.Checkpoint {
		cp := persisted.Persisted()
		q.progress.persisted.Store(cp.CommitSeq)
		return cp
	}
	if err := q.reclaim(observePersisted().CommitSeq); err != nil {
		return err
	}
	collector := cfg
	collector.TxnStateDir = filepath.Join(dir, "collector")
	if err := q.prepareCollector(collector.TxnStateDir); err != nil {
		return err
	}
	stopProgress := q.startProgress(ctx)
	defer stopProgress()
	log.Info("oracle fusion starts fixed SCN capture without watermark polling",
		zap.String("source", "logminer"), zap.Bool("snapshot", snapshot), zap.Uint64("snapshotSCN", scn), zap.Uint64("captureSCN", q.Watermark().Position.Offset))
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		if err := run(gctx, collector, q.Watermark(), q); err != nil {
			return err
		}
		return gctx.Err()
	})
	g.Go(func() error {
		if snapshot {
			db := cfg.SnapshotDB
			if db == nil {
				db = cfg.DB
			}
			copy := &miner{cfg: cfg, snapshotFile: start.Position.File, snapshotSeq: start.CommitSeq, asOf: &asOf{mode: FlashbackOn}}
			if err := copy.snapshot(gctx, db, scn, false, sink); err != nil {
				return err
			}
			if _, err := sink.Apply(gctx, &externalsource.Txn{CommitSeq: initial.CommitSeq, Position: initial.Position}); err != nil {
				return err
			}
			if err := waitFusionSnapshot(gctx, observePersisted, initial.CommitSeq); err != nil {
				return err
			}
			log.Info("oracle fusion snapshot is durable and buffered log replay begins", zap.String("source", "logminer"), zap.Uint64("snapshotSCN", scn))
		}
		var worker *miningJoin
		if cfg.LiveJoin.Worker() && !cfg.NoDictionary {
			worker = &miningJoin{j: cfg.LiveJoin, lastWrite: initial.CommitSeq}
		}
		return drainFusion(gctx, q, sink, observePersisted, worker, &miner{cfg: cfg})
	})
	return g.Wait()
}

// The journal generation belongs to the initial mapping. Replayed routes
// expand the mining predicate, never the identity of the existing outbox.
func fusionBufferKey(cfg Config) string {
	joined := map[string]bool{}
	if cfg.LiveJoin != nil {
		for _, r := range cfg.LiveJoin.Replay {
			if name, err := oracleJoinName(r.Rule.Source); err == nil {
				joined[name] = true
			}
		}
	}
	parts := []string{cfg.WindowStateKey, cfg.FusionID, cfg.PDB}
	for _, name := range cfg.Tables {
		if !joined[strings.ToUpper(name)] {
			parts = append(parts, name)
		}
	}
	return strings.Join(append(parts, cfg.Views...), "\x00")
}

func waitFusionSnapshot(ctx context.Context, persisted func() externalsource.Checkpoint, seq uint64) error {
	for persisted().CommitSeq < seq {
		if err := sleep(ctx, 50*time.Millisecond); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func drainFusion(ctx context.Context, q *fusionBuffer, sink externalsource.TxnSink, persisted func() externalsource.Checkpoint, worker *miningJoin, m *miner) error {
	after := persisted().CommitSeq
	q.progress.delivered.Store(after)
	var reclaimed uint64
	var nextReclaim time.Time
	reported := false
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Reclamation only releases already durable target records. Coalesce
		// it independently of delivery so every transaction does not require
		// a second buffer fsync. A crash may retain extra acknowledged rows;
		// the persisted target checkpoint still decides where replay resumes.
		if ack := persisted().CommitSeq; ack > reclaimed && !time.Now().Before(nextReclaim) {
			if err := q.reclaim(ack); err != nil {
				return err
			}
			reclaimed = ack
			nextReclaim = time.Now().Add(time.Second)
		}
		txn, err := q.next(after)
		if err != nil {
			return err
		}
		if txn == nil {
			// The collector may have mined ahead. Only the consumer owns the
			// target and may advertise an already persisted window heartbeat.
			if err := worker.tick(m, 0); err != nil {
				return err
			}
			if !reported && persisted().CommitSeq >= q.Watermark().CommitSeq {
				log.Info("oracle fusion buffered replay reached its durable capture position", zap.String("source", "logminer"))
				reported = true
			}
			if err := sleep(ctx, 100*time.Millisecond); err != nil {
				return err
			}
			continue
		}
		// Withdraw before submitting even a single later record.
		if err := worker.beforeApply(txn); err != nil {
			return err
		}
		applied := q.progress.consumerApply.start()
		_, err = sink.Apply(ctx, txn)
		applied()
		if err != nil {
			return err
		}
		after = txn.CommitSeq
		q.progress.delivered.Store(after)
	}
}
