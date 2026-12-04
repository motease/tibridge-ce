// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"reflect"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

type ddlOutboxPublisher interface {
	ddlPublisher
	Apply(context.Context, *externalsource.Txn) (bool, error)
}

// publishDDLJournal recovers only durable native preparation and outbox. Each
// schema barrier uses its original envelope; ordinary Apply must never consume
// it. Partial publication leaves the whole source outbox recoverable, while
// publisher checkpoints suppress the already durable prefix on restart.
func (j *journal) publishDDLJournal(ctx context.Context, p ddlCatalogProducer, sourceID string, maxBytes int, sink ddlOutboxPublisher) error {
	if sink == nil {
		return errSchema("Oracle ordered outbox requires its durable schema publisher")
	}
	if err := j.checkDDLBusinessByteLimit(maxBytes); err != nil {
		return err
	}
	open, starts, locks, pending, native, mined, found, err := j.loadWithDDL()
	if err != nil {
		return err
	}
	for _, txn := range open {
		defer txn.rows.close()
	}
	if !found {
		state, groups, prepared, err := j.loadDDLPreparation(p, sourceID, maxBytes)
		if err != nil {
			return err
		}
		if !prepared {
			return errSchema("Oracle ordered outbox has no durable native preparation")
		}
		return validateDDLPublisherCheckpoint(p, state, groups, sink)
	}
	var state *ddlSchemaState
	var groups map[uint64]committedDDL
	a := &assembler{open: open, starts: starts, locks: locks, committedDDL: native}
	// Validate coverage against the whole original preparation before publishing
	// any record, so a missing schema barrier cannot be discovered after DML.
	if err := j.savePreparedOutboxValidated(p, sourceID, maxBytes, a, pending, mined, sink.Persisted().CommitSeq, func(current *ddlSchemaState, originals map[uint64]committedDDL) error {
		if err := validateDDLPublisherCheckpoint(p, current, originals, sink); err != nil {
			return err
		}
		if mined > current.ThroughSCN || sink.Persisted().CommitSeq>>ordinalBits > mined {
			return errSchema("Oracle ordered publisher is beyond the durable mining boundary")
		}
		state, groups = current, originals
		return nil
	}); err != nil {
		return err
	}
	if len(pending) == 0 {
		// Coverage and durable ack were already validated above. No publication
		// occurred, so a second identical preparation read/save adds no boundary.
		return nil
	}
	window := &ddlPreparedWindow{State: state, Groups: groups}
	for _, txn := range pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		if group, ok := native[txn.CommitSeq]; ok {
			if err := window.publishDDL(ctx, p, txn, group, sink); err != nil {
				return err
			}
			continue
		}
		expected := externalsource.Checkpoint{Position: txn.Position, CommitSeq: txn.CommitSeq, SourceCommitID: txn.SourceCommitID, CommitTime: txn.CommitTime}
		if txn.Snapshot || txn.Checkpoint != nil || txn.Position.File != positionFile || txn.Position.Offset == 0 {
			return errSchema("Oracle ordered outbox contains an invalid native DML envelope")
		}
		persisted := sink.Persisted()
		if persisted.CommitSeq > txn.CommitSeq {
			continue
		}
		if persisted.CommitSeq < txn.CommitSeq {
			copy := *txn
			accepted, err := sink.Apply(ctx, &copy)
			if err != nil {
				return err
			}
			if !accepted {
				return errSchema("Oracle ordered publisher refused an unacknowledged native transaction")
			}
		}
		if !reflect.DeepEqual(sink.Persisted(), expected) {
			return errSchema("Oracle ordered publisher did not persist the exact original DML checkpoint")
		}
	}
	ack := sink.Persisted().CommitSeq
	retained := pending[:0]
	for _, txn := range pending {
		if txn.CommitSeq > ack {
			retained = append(retained, txn)
		}
	}
	return j.savePreparedOutbox(p, sourceID, maxBytes, a, retained, mined, ack)
}

// The publisher must retain exactly the schema at its own durable native
// checkpoint, including recovery where it is ahead of the source outbox ack.
func validateDDLPublisherCheckpoint(p ddlCatalogProducer, state *ddlSchemaState, groups map[uint64]committedDDL, sink ddlPublisher) error {
	event, err := state.event(state.Epochs[0])
	if err != nil {
		return err
	}
	expected, err := commonOracleDDLSchema(event, state.SourceID, p.Schemas, state.Charset, state.NCharset)
	if err != nil {
		return err
	}
	ack := sink.Persisted().CommitSeq
	var latest uint64
	for seq := range groups {
		if seq <= ack && seq > latest {
			latest = seq
		}
	}
	if latest != 0 {
		_, expected, _, err = state.replayPlan(p, latest, groups[latest])
		if err != nil {
			return err
		}
	}
	same, err := samePublishedDDLSchema(expected, sink.ActiveSchema())
	if err != nil {
		return err
	}
	if !same {
		return errSchema("Oracle ordered publisher schema differs from its durable native checkpoint")
	}
	return nil
}
