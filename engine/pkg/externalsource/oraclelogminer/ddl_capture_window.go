// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// stageDDLWindow mines against the already durable producer verification and
// frozen schemas. No transaction from this window is published until the full
// redo interval, continuation boundaries and paired outbox have been saved.
// On failure the assembler is discarded; the prior journal remains resumable.
func (m *miner) stageDDLWindow(ctx context.Context, p ddlCatalogProducer, sourceID string, control *nodictTable, bootstrap *ddlBootstrapArtifact, hi uint64, sink ddlOutboxPublisher) error {
	if m.journal == nil || m.conn == nil || !m.cfg.NoDictionary || sink == nil {
		return errSchema("Oracle ordered window requires its native journal and durable publisher")
	}
	id, verified, state, groups, found, err := m.journal.loadDDLProducerPreparation(p, sourceID, p.MaxBytes)
	if err != nil {
		return err
	}
	if state == nil || hi == 0 || hi > verified || hi > state.ThroughSCN {
		return errSchema("Oracle business window exceeds its durable verified catalog")
	}
	if !found {
		return errSchema("Oracle business window lacks its paired preparation")
	}
	window, err := m.restoreDDLWindow(p, state, nil, control)
	if err != nil {
		return err
	}
	dictionary, err := window.bootstrapDecoder(ctx, p, id, bootstrap)
	if err != nil {
		return err
	}
	baseline := dictionary.history.Epochs[0].SCN
	ack := sink.Persisted()
	if ack.Position.File != positionFile || ack.Position.Offset == 0 || ack.CommitSeq < baseline<<ordinalBits|heartbeatOrder || ack.CommitSeq>>ordinalBits > hi {
		return errSchema("Oracle business window requires its durably completed original snapshot")
	}
	// Recover a previously staged window before collecting another one.
	if err := m.journal.publishDDLJournal(ctx, p, sourceID, p.MaxBytes, sink); err != nil {
		return err
	}
	open, starts, locks, pending, _, mined, hasMined, err := m.journal.loadWithDDL()
	if err != nil {
		return err
	}
	maxRows := m.cfg.MaxTxnRows
	if maxRows <= 0 {
		maxRows = p.MaxRows
	}
	a := newAssembler(window.Tables, nil, "", maxRows)
	defer a.close()
	if hasMined {
		a.open, a.starts, a.locks = open, starts, locks
	}
	if len(pending) != 0 {
		return errSchema("Oracle business window still has an unacknowledged outbox")
	}
	lo := dictionary.bootstrapFrom
	if hasMined {
		if hi < mined {
			return errSchema("Oracle business window cannot regress its mining boundary")
		}
		if hi == mined {
			return nil
		}
		lo = mined + 1
	}
	a.covered = sink.Persisted().CommitSeq
	a.nodict = dictionary
	a.ddlProducer, a.ddlMaxBytes = &p, p.MaxBytes
	a.ddlSchemas = map[string]bool{}
	for _, schema := range p.Schemas {
		a.ddlSchemas[schema] = true
	}
	if lo == 0 || lo > hi {
		return errSchema("Oracle business window has no original restart interval")
	}
	window.Rewrites, err = state.prepareDDLRewritesFrom(p, groups, lo)
	if err != nil {
		return err
	}
	a.ddlRewrites = window.Rewrites
	a.fromSCN = lo
	businessMaxBytes := m.journal.ddlBusinessByteLimit(p.MaxBytes)
	var committed []*externalsource.Txn
	bytes := 0
	collect := func(txns []*externalsource.Txn) error {
		for _, txn := range txns {
			if txn.CommitSeq <= a.covered {
				continue
			}
			data, err := marshalCommitted(txn, undecodedTxn{})
			if err != nil {
				return err
			}
			if len(committed) >= p.MaxRows || len(data) > businessMaxBytes-bytes {
				return errUnsupported("Oracle ordered window exceeds its aggregate transaction budget")
			}
			bytes += len(data)
			committed = append(committed, txn)
		}
		return nil
	}
	redoBytes := 0
	if err := m.mine(ctx, m.conn, lo, hi, window.Query, window.Args, nil, func(row minedRow) error {
		size := len(row.Redo) + len(row.XID) + len(row.RowID) + 128
		if size > businessMaxBytes-redoBytes {
			return errUnsupported("Oracle ordered window exceeds its aggregate redo budget")
		}
		redoBytes += size
		return a.addOrdered(row, collect)
	}); err != nil {
		return err
	}
	if a.csf != nil {
		return errSchema("Oracle ordered window ends inside a redo continuation")
	}
	final, err := a.flush()
	if err != nil {
		return err
	}
	if err := collect(final); err != nil {
		return err
	}
	for _, txn := range a.open {
		data, err := marshalTxn(txn)
		if err != nil {
			return err
		}
		if len(data) > businessMaxBytes-bytes {
			return errUnsupported("Oracle ordered window exceeds its aggregate open transaction budget")
		}
		bytes += len(data)
	}
	return m.journal.savePreparedOutbox(p, sourceID, p.MaxBytes, a, committed, hi, sink.Persisted().CommitSeq)
}
