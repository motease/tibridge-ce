// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"bytes"
	"reflect"

	"github.com/pingcap/ticdc/pkg/errors"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.etcd.io/bbolt"
)

var journalKeyDDLCommitAck = []byte("ddl-commit-ack-v1")

// Internal rollback signal, consumed below; no durable state changed.
var errPreparedOutboxUnchanged = errors.ErrExternalSourceCheckpoint.FastGenByArgs("Oracle prepared outbox is unchanged")

// savePreparedOutbox persists a business mining window against its already
// durable native preparation. ack must come from the downstream's durable
// checkpoint, not its accepted/enqueued watermark. Preparation is not an ack.
func (j *journal) savePreparedOutbox(p ddlCatalogProducer, sourceID string, maxBytes int, a *assembler, committed []*externalsource.Txn, minedSCN, ack uint64) error {
	return j.savePreparedOutboxValidated(p, sourceID, maxBytes, a, committed, minedSCN, ack, nil)
}

// The optional inspection sees the same independently validated, private history
// as the coverage checks below, before any journal state changes. Publication
// can retain this snapshot without opening another full-history read.
func (j *journal) savePreparedOutboxValidated(p ddlCatalogProducer, sourceID string, maxBytes int, a *assembler, committed []*externalsource.Txn, minedSCN, ack uint64, inspect func(*ddlSchemaState, map[uint64]committedDDL) error) error {
	if a == nil {
		return errSchema("Oracle prepared outbox requires its transaction assembler")
	}
	ddl := map[uint64]committedDDL{}
	for _, txn := range committed {
		if txn == nil {
			return errSchema("Oracle prepared outbox has an empty transaction")
		}
		if group, ok := a.committedDDL[txn.CommitSeq]; ok {
			ddl[txn.CommitSeq] = group
		}
	}
	err := j.saveState(a.open, a.starts, a.locks, committed, ddl, minedSCN, true, func(tx *bbolt.Tx) error {
		state, groups, found, err := j.readDDLPreparation(tx, p, sourceID, maxBytes)
		if err != nil {
			return err
		}
		if !found {
			return errSchema("Oracle prepared outbox has no durable native preparation")
		}
		if inspect != nil {
			if err := inspect(state, groups); err != nil {
				return err
			}
		}
		mined, err := readJournalPosition(tx, journalKeyMined)
		if err != nil {
			return err
		}
		previousAck, err := readJournalPosition(tx, journalKeyDDLCommitAck)
		if err != nil {
			return err
		}
		previousMined := decodeUint64(mined)
		through := max(previousMined, minedSCN)
		if through > state.ThroughSCN || ack>>ordinalBits > through || ack < decodeUint64(previousAck) {
			return errSchema("Oracle prepared outbox exceeds its catalog/mining boundary or regresses durable acknowledgement")
		}
		var previousSeq uint64
		for _, txn := range committed {
			if txn.CommitSeq <= previousSeq || txn.CommitSeq>>ordinalBits > through {
				return errSchema("Oracle prepared outbox transactions are unordered or beyond the mining boundary")
			}
			previousSeq = txn.CommitSeq
		}
		for seq, group := range ddl {
			if original, ok := groups[seq]; !ok || !reflect.DeepEqual(original, group) {
				return errSchema("Oracle outbox DDL differs from its prepared original transaction")
			}
		}
		for seq, group := range groups {
			if group.SCN <= through && seq > ack {
				if _, ok := ddl[seq]; !ok {
					return errSchema("Oracle mining checkpoint would skip an unacknowledged prepared DDL")
				}
			}
		}
		// Run every preparation/coverage/ack check even when already drained.
		// Rolling back this empty write transaction avoids another fsync; any
		// changed position or existing/incoming state still uses the full save.
		if len(a.open) == 0 && len(a.starts) == 0 && len(a.locks) == 0 && len(committed) == 0 &&
			bytes.Equal(mined, encodeUint64(minedSCN)) &&
			bytes.Equal(previousAck, encodeUint64(ack)) {
			empty := true
			for _, name := range [][]byte{journalBucketTxns, journalBucketStart, journalBucketLocks, journalBucketCommitted, journalBucketDDL} {
				bucket := tx.Bucket(name)
				if bucket == nil {
					empty = false
					break
				}
				if key, _ := bucket.Cursor().First(); key != nil {
					empty = false
					break
				}
			}
			if empty {
				return errPreparedOutboxUnchanged
			}
		}
		return writeJournalPosition(tx, journalKeyDDLCommitAck, encodeUint64(ack))
	}, j.ddlBusinessByteLimit(maxBytes))
	if err == errPreparedOutboxUnchanged {
		return nil
	}
	return err
}
