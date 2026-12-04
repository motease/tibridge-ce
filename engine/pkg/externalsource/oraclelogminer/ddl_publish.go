// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"bytes"
	"context"
	"reflect"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
)

// CaptureSink implements this publication contract: ApplySchema synchronously
// persists the ordered barrier, its source checkpoint and the active schema.
type ddlPublisher interface {
	ApplySchema(context.Context, *externalsource.Txn, txnfile.Schema, []txnfile.SchemaOperation) (bool, error)
	Persisted() externalsource.Checkpoint
	ActiveSchema() txnfile.Schema
}

func samePublishedDDLSchema(a, b txnfile.Schema) (bool, error) {
	left, err := txnfile.EncodeSchema(a)
	if err != nil {
		return false, err
	}
	right, err := txnfile.EncodeSchema(b)
	if err != nil {
		return false, err
	}
	return bytes.Equal(left, right), nil
}

// publishDDL uses the durable native preparation, never the current catalog.
// The ordinary Apply path must not publish its empty original envelope: that
// would advance the checkpoint without writing a common schema barrier.
func (w *ddlPreparedWindow) publishDDL(ctx context.Context, p ddlCatalogProducer, txn *externalsource.Txn, group committedDDL, publisher ddlPublisher) error {
	if w == nil || w.State == nil || txn == nil || publisher == nil || txn.Snapshot || txn.Checkpoint != nil || len(txn.Undecoded) != 0 || txn.Position.File != positionFile || txn.Position.Offset == 0 || txn.Position.Offset > group.SCN {
		return errSchema("Oracle DDL publication requires its original stream transaction and durable schema publisher")
	}
	if original, ok := w.Groups[txn.CommitSeq]; !ok || !reflect.DeepEqual(original, group) {
		return errSchema("Oracle DDL publication differs from its durable native preparation")
	}
	if err := validateCommittedDDL(txn.CommitSeq, group, txn, w.State.ThroughSCN); err != nil {
		return err
	}
	before, after, operations, err := w.State.replayPlan(p, txn.CommitSeq, group)
	if err != nil {
		return err
	}
	expected := externalsource.Checkpoint{Position: txn.Position, CommitSeq: txn.CommitSeq, SourceCommitID: txn.SourceCommitID, CommitTime: txn.CommitTime}
	active := publisher.ActiveSchema()
	if active.SourceID != w.State.SourceID || active.SourceKind != "oracle" || active.Version != 2 {
		return errSchema("Oracle DDL publisher is bound to another source or stream version")
	}
	persisted := publisher.Persisted()
	if persisted.CommitSeq > txn.CommitSeq {
		return nil
	}
	if persisted.CommitSeq == txn.CommitSeq {
		same, err := samePublishedDDLSchema(publisher.ActiveSchema(), after)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(persisted, expected) || !same {
			return errSchema("Oracle replayed DDL does not match the durable schema/checkpoint")
		}
		return nil
	}
	same, err := samePublishedDDLSchema(publisher.ActiveSchema(), before)
	if err != nil {
		return err
	}
	if !same {
		return errSchema("Oracle DDL publisher is not at the frozen before schema")
	}
	// Protect the assembler's native envelope from publisher-side normalization.
	copy := *txn
	accepted, err := publisher.ApplySchema(ctx, &copy, after, operations)
	if err != nil {
		return err
	}
	if !accepted || !reflect.DeepEqual(publisher.Persisted(), expected) {
		return errSchema("Oracle DDL publisher did not persist the exact original checkpoint")
	}
	same, err = samePublishedDDLSchema(publisher.ActiveSchema(), after)
	if err != nil {
		return err
	}
	if !same {
		return errSchema("Oracle DDL publisher did not retain the frozen after schema")
	}
	return nil
}
