// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"database/sql"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// materializeDDLBootstrap copies one AS OF boundary without holding the DDL
// producer gate during data reads. Catalog fences before and after the copy
// detect concurrent structural changes before the private artifact becomes ready.
// A rejected partial artifact is never public; a new attempt starts separately.
func (m *miner) materializeDDLBootstrap(ctx context.Context, p ddlCatalogProducer, meta *sql.Conn, artifact *ddlBootstrapArtifact, sourceID string, lookback time.Duration) (*ddlSchemaState, error) {
	if m.journal == nil || meta == nil || artifact == nil || !m.cfg.NoDictionary || m.cfg.PDB != "" || lookback < 0 {
		return nil, errUnsupported("Oracle DDL bootstrap requires its native journal, primary connection and bounded private artifact")
	}
	id, found, err := m.journal.loadDDLProducerIdentity(p, sourceID)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, errSchema("Oracle DDL bootstrap has no durable original producer identity")
	}
	if err := p.verifyIdentity(ctx, meta, id); err != nil {
		return nil, err
	}
	if ready, found, err := artifact.load(ctx, p, id); err != nil || found {
		if err != nil {
			return nil, err
		}
		if err := m.retainDDLBootstrap(p, id, ready); err != nil {
			return nil, err
		}
		return ready, nil
	}
	_, through, saved, err := m.journal.loadDDLProducerProgress(p, sourceID, p.MaxBytes)
	if err != nil {
		return nil, err
	}
	if saved != nil || through != id.StartSCN {
		return nil, errSchema("Oracle cannot rebuild a private bootstrap after native preparation was committed")
	}
	tail, err := p.tail(ctx, meta)
	if err != nil {
		return nil, err
	}
	tables := make([]string, 0, len(tail.Event.Tables))
	for _, table := range tail.Event.Tables {
		tables = append(tables, table.owner+"."+table.name)
	}
	// The data snapshot follows the observed catalog boundary. No producer
	// gate is held here: a later catalog check rejects any intervening DDL.
	var start externalsource.Checkpoint
	for attempt := 0; attempt < 30; attempt++ {
		start, err = PrepareSnapshot(ctx, m.cfg.DB, "", tables, lookback, FlashbackOn)
		if err != nil {
			return nil, err
		}
		if start.Position.Offset >= tail.SCN {
			break
		}
		if attempt == 29 {
			return nil, errSchema("Oracle full-copy snapshot did not reach its observed catalog boundary")
		}
		if err := sleep(ctx, 20*time.Millisecond); err != nil {
			return nil, err
		}
	}
	start.Position.File += snapshotUncounted
	tail.SCN = start.Position.Offset
	state, err := newDDLBootstrapState(p, sourceID, id.Charset, id.NCharset, tail, p.MaxBytes)
	if err != nil {
		return nil, err
	}
	if err := artifact.begin(state, start); err != nil {
		return nil, err
	}
	cfg := m.cfg
	cfg.Tables = tables
	cfg.Views = nil
	cfg.Snapshot = nil
	cfg.OriginTable = ""
	cfg.SnapshotParallel.Workers = 1
	if cfg.LOBMaxBytes <= 0 {
		cfg.LOBMaxBytes = DefaultLOBMaxBytes
	}
	copyMiner := &miner{cfg: cfg, snapshotFile: start.Position.File, snapshotSeq: start.CommitSeq}
	if len(tables) > 0 {
		if err := copyMiner.snapshot(ctx, cfg.DB, start.Position.Offset, false, artifact); err != nil {
			return nil, err
		}
	}
	_, restart, _, err := parseSnapshotPosition(start.Position)
	if err != nil {
		return nil, err
	}
	seq, err := CommitSeq(start.Position.Offset, heartbeatOrder)
	if err != nil {
		return nil, errUnsupported(err.Error())
	}
	if _, err := artifact.Apply(ctx, &externalsource.Txn{CommitSeq: seq, Position: restartPosition(restart), SourceCommitID: strconv.FormatUint(start.Position.Offset, 10)}); err != nil {
		return nil, err
	}
	proof, err := m.verifyDDLProducerWindow(ctx, p, id, id.StartSCN, state.ThroughSCN)
	if err != nil {
		return nil, err
	}
	observed, err := p.tail(ctx, meta)
	if err != nil {
		return nil, err
	}
	if err := validateDDLBootstrapTail(tail, observed); err != nil {
		return nil, err
	}
	if err := artifact.complete(ctx, p, id); err != nil {
		return nil, err
	}
	if err := m.journal.saveVerifiedDDLPreparation(p, &ddlPreparedWindow{State: state, Verification: proof}); err != nil {
		return nil, err
	}
	return state, nil
}

func (m *miner) retainDDLBootstrap(p ddlCatalogProducer, id ddlProducerIdentity, state *ddlSchemaState) error {
	_, through, saved, err := m.journal.loadDDLProducerProgress(p, state.SourceID, p.MaxBytes)
	if err != nil {
		return err
	}
	if saved != nil {
		if !saved.extends(state) {
			return errSchema("Oracle ready bootstrap differs from its retained native history")
		}
		return nil
	}
	if through != id.StartSCN {
		return errSchema("Oracle ready bootstrap lost its original verification prefix")
	}
	digest, err := ddlProducerIdentityDigest(id)
	if err != nil {
		return err
	}
	return m.journal.saveVerifiedDDLPreparation(p, &ddlPreparedWindow{State: state, Verification: &ddlProducerVerifiedRange{identityDigest: digest, fromSCN: id.StartSCN, throughSCN: state.ThroughSCN}})
}

// Event identities detect drop/recreate and alter/revert even when the final
// catalog text is equal. Compare the frozen catalog too, before sealing rows.
func validateDDLBootstrapTail(before, after ddlCatalogTail) error {
	if after.SCN < before.SCN || after.Head != before.Head || !slices.Equal(before.EventIDs, after.EventIDs) ||
		!maps.Equal(before.Event.Sections, after.Event.Sections) {
		return errSchema("Oracle schema changed during the unlocked fixed SCN copy; private rows were not published; retry initialization or use an immutable snapshot replica")
	}
	return nil
}
