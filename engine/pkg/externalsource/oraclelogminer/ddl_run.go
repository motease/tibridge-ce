// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"path/filepath"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
)

// DDLCaptureConfig scopes native schema capture to complete business schemas.
// Binding and SourceID must identify the same pipeline and physical source as
// publisher. Control objects are installed as Owner on the primary database.
type DDLCaptureConfig struct {
	Owner, Binding, SourceID, StreamID string
	Schemas                            []string
	MaxBytes, MaxRows                  int
	// BusinessMaxBytes separately bounds serialized open/outbox state and mined redo.
	// Zero retains the legacy catalog-sized bound, capped by MaxDDLBusinessBytes.
	BusinessMaxBytes int
	SnapshotMaxBytes int64
	SnapshotLookback time.Duration
}

func (c DDLCaptureConfig) producer(cfg Config) (ddlCatalogProducer, error) {
	p := ddlCatalogProducer{Owner: c.Owner, Binding: c.Binding, Schemas: append([]string(nil), c.Schemas...), MaxBytes: c.MaxBytes, MaxRows: c.MaxRows}
	if _, err := txnfile.NewCodec(txnfile.Stream{SourceID: c.SourceID, ID: c.StreamID, Binding: c.Binding, SchemaEvolution: true}, 0); err != nil {
		return p, err
	}
	if _, err := p.statements(); err != nil {
		return p, err
	}
	if c.BusinessMaxBytes < 0 || c.BusinessMaxBytes > MaxDDLBusinessBytes || c.BusinessMaxBytes > 0 && c.BusinessMaxBytes < 4096 || cfg.DB == nil || !filepath.IsAbs(cfg.TxnStateDir) || c.SourceID == "" || c.SnapshotMaxBytes < 4096 || c.SnapshotMaxBytes > 1<<30 || c.SnapshotLookback < 0 || cfg.Lag < 0 || cfg.PollInterval < 0 || cfg.MaxTxnRows < 0 || cfg.MaxWindow > (1<<48)-1 || cfg.PDB != "" || !cfg.NoDictionary || cfg.Flashback != FlashbackOn {
		return p, errUnsupported("Oracle ordered DDL capture requires a primary native decoder, absolute state directory and bounded frozen snapshot")
	}
	if len(cfg.Tables) != 0 || len(cfg.Views) != 0 || len(cfg.Snapshot) != 0 || cfg.OriginTable != "" || cfg.OriginSite != "" || len(cfg.OriginSites) != 0 || cfg.StartSCN != 0 || cfg.Resnapshot != nil || cfg.Datafile != nil || cfg.SkipUndecoded || cfg.IgnoreTableDDL != nil || len(cfg.IgnoreColumns) != 0 || cfg.OriginBinding != "" || cfg.ReadLOB || cfg.LOBDB != nil || cfg.Stream != nil || cfg.Dameng || len(cfg.IgnoreLOB) != 0 || len(cfg.IgnoreNumbers) != 0 || cfg.SnapshotDB != nil {
		return p, errUnsupported("Oracle ordered schema capture cannot mix fixed-table, origin, handoff, resnapshot or alternate snapshot decoder modes")
	}
	return p, nil
}

// RunOrderedDDL captures frozen full-copy rows and native ordered DDL/DML into
// an existing version-two common publisher. The caller owns its writer lock.
// It never replaces control objects or adopts an unpinned existing producer.
func RunOrderedDDL(ctx context.Context, cfg Config, ddl DDLCaptureConfig, publisher *txnfile.LocalPublisher) (err error) {
	defer func() { err = classifyOrderedDDLError(ctx, err) }()
	p, err := ddl.producer(cfg)
	if err != nil {
		return err
	}
	if publisher == nil {
		return errUnsupported("Oracle ordered DDL capture requires its common publisher")
	}
	codec, err := txnfile.NewCodec(txnfile.Stream{SourceID: ddl.SourceID, ID: ddl.StreamID, Binding: ddl.Binding, SchemaEvolution: true}, 0)
	if err != nil {
		return err
	}
	if publisher.Fingerprint() != codec.Fingerprint() {
		return errSchema("Oracle ordered publisher belongs to another source, stream or configuration")
	}

	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.MaxWindow == 0 {
		cfg.MaxWindow = 200000
	}
	if cfg.MaxTxnRows <= 0 {
		cfg.MaxTxnRows = 20000
	}
	j, err := openJournal(cfg.TxnStateDir)
	if err != nil {
		return err
	}
	defer j.close()
	j.ddlBusinessMaxBytes = ddl.BusinessMaxBytes
	if err := j.bindOrigin(codec.Fingerprint()); err != nil {
		return err
	}
	conn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	id, pinned, err := j.loadDDLProducerIdentity(p, ddl.SourceID)
	if err != nil {
		return err
	}
	if !pinned {
		// Fresh names only: a crash before pinning leaves an explicit installation
		// conflict instead of reconstructing an original identity from today's DB.
		if err := p.install(ctx, conn); err != nil {
			return err
		}
		id, err = p.captureIdentity(ctx, conn)
		if err != nil {
			return err
		}
		if err := j.saveDDLProducerIdentity(p, ddl.SourceID, id); err != nil {
			return err
		}
	} else if err := p.verifyIdentity(ctx, conn, id); err != nil {
		return err
	}
	table, _, _ := p.names()
	cfg.Tables = []string{table}
	m := &miner{conn: conn, cfg: cfg, journal: j}
	if err := m.prepare(ctx); err != nil {
		return err
	}
	defer func() {
		if m.dictConn != nil {
			m.dictConn.Close()
		}
	}()
	control := m.nodict.objects[id.Objects[1].ID]
	if control == nil {
		return errSchema("Oracle ordered capture cannot resolve its original control table")
	}
	binding, err := ddlProducerIdentityDigest(id)
	if err != nil {
		return err
	}
	bootstrap, err := openDDLBootstrap(filepath.Join(cfg.TxnStateDir, "ddl-bootstrap"), binding, ddl.SourceID, ddl.SnapshotMaxBytes)
	if err != nil {
		return err
	}
	defer bootstrap.close()
	baseline, err := m.materializeDDLBootstrap(ctx, p, m.dictConn, bootstrap, ddl.SourceID, ddl.SnapshotLookback)
	if err != nil {
		return err
	}
	event, err := baseline.event(baseline.Epochs[0])
	if err != nil {
		return err
	}
	schema, err := commonOracleDDLSchema(event, ddl.SourceID, p.Schemas, id.Charset, id.NCharset)
	if err != nil {
		return err
	}
	encoded, err := txnfile.EncodeSchema(schema)
	if err != nil {
		return err
	}
	ref, err := publisher.PublishSchema(ctx, encoded)
	if err != nil {
		return err
	}
	if err := publisher.InitializeCapture(ctx, txnfile.CaptureStart{Schema: ref, SnapshotID: bootstrap.header.Generation, Checkpoint: bootstrap.header.Start}); err != nil {
		return err
	}
	sink, _, err := txnfile.NewCaptureSink(ctx, publisher)
	if err != nil {
		return err
	}
	if err := bootstrap.publish(ctx, p, id, sink); err != nil {
		return err
	}
	if err := j.publishDDLJournal(ctx, p, ddl.SourceID, p.MaxBytes, sink); err != nil {
		return err
	}
	open, _, _, _, _, mined, hasMined, err := j.loadWithDDL()
	if err != nil {
		return err
	}
	for _, txn := range open {
		txn.rows.close()
	}
	next := baseline.ThroughSCN
	if hasMined {
		next = mined + 1
	}
	clock := &scnClock{lag: cfg.Lag}
	for ctx.Err() == nil {
		current, err := m.currentSCN(ctx)
		if err != nil {
			return err
		}
		if current == 0 {
			clock.samples = nil
		} else {
			clock.observe(time.Now(), current-1)
		}
		safe := clock.safe(time.Now())
		if current != 0 && safe >= next {
			_, _, state, err := j.loadDDLProducerProgress(p, ddl.SourceID, p.MaxBytes)
			if err != nil {
				return err
			}
			if state.ThroughSCN < next {
				tail, err := p.tail(ctx, m.dictConn)
				if err != nil {
					return err
				}
				if tail.SCN > state.ThroughSCN {
					prepared, err := m.prepareDDLWindow(ctx, p, state, tail, control)
					if err != nil {
						return err
					}
					if err := j.saveVerifiedDDLPreparation(p, prepared); err != nil {
						return err
					}
					state = prepared.State
				}
			}
			hi := min(safe, state.ThroughSCN, next+cfg.MaxWindow-1)
			if hi >= next {
				if err := m.stageDDLWindow(ctx, p, ddl.SourceID, control, bootstrap, hi, sink); err != nil {
					return err
				}
				if err := j.publishDDLJournal(ctx, p, ddl.SourceID, p.MaxBytes, sink); err != nil {
					return err
				}
				next = hi + 1
				continue
			}
		}
		if err := sleep(ctx, cfg.PollInterval); err != nil {
			return nil
		}
	}
	return nil
}
