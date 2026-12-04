// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"

	"github.com/pingcap/ticdc/pkg/errors"
	"go.etcd.io/bbolt"
)

var (
	journalBucketDDLPreparationProgress = []byte("ddl-preparation-progress-v1")
	journalKeyDDLPreparationProgress    = []byte("progress")
)

// Keeping this value out of the metadata leaf is essential: bbolt would
// otherwise rewrite the large immutable values sharing that leaf on each SCN.
func readDDLPreparationProgress(tx *bbolt.Tx) ([]byte, error) {
	progress, _, err := readDDLPreparationRecords(tx)
	return progress, err
}

func writeDDLPreparationProgress(tx *bbolt.Tx, data []byte) error {
	if len(data) != ddlPreparationProgressBytes {
		return errSchema("Oracle DDL progress requires its fixed encoded size")
	}
	var positions ddlJournalPositions
	if tx.Bucket(journalBucketDDLPreparationProgress) != nil {
		_, old, err := readDDLPreparationRecords(tx)
		if err != nil {
			return err
		}
		positions = old
	} else {
		meta := tx.Bucket(journalBucketMeta)
		for _, key := range [][]byte{journalKeyMined, journalKeyDDLCommitAck} {
			value := meta.Get(key)
			if value == nil {
				continue
			}
			if len(value) != 8 {
				return errSchema("Oracle legacy journal position encoding changed")
			}
			if bytes.Equal(key, journalKeyMined) {
				positions.mined, positions.hasMined = decodeUint64(value), true
			} else {
				positions.ack, positions.hasAck = decodeUint64(value), true
			}
		}
	}
	bucket, err := tx.CreateBucketIfNotExists(journalBucketDDLPreparationProgress)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create Oracle DDL preparation progress bucket")
	}
	for _, item := range []struct{ key, data []byte }{{journalKeyDDLPreparationProgress, data}, {journalKeyDDLPreparationPositions, encodeDDLJournalPositions(positions, data)}} {
		if err := bucket.Put(item.key, item.data); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "write Oracle DDL preparation progress")
		}
	}
	// Delete only during legacy migration. A repeated Delete of a present hot
	// key would defeat the isolation by dirtying the immutable metadata leaf.
	meta := tx.Bucket(journalBucketMeta)
	for _, key := range [][]byte{journalKeyMined, journalKeyDDLCommitAck} {
		if meta.Get(key) != nil {
			if err := meta.Delete(key); err != nil {
				return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "migrate Oracle journal position")
			}
		}
	}
	return nil
}

// Version, verified SCN, full-history root, and checksum. Both fixed records
// are charged to each history budget; growth never increases their size.
const ddlPreparationProgressBytes = 16 + 2*sha256.Size

func encodeDDLPreparationProgress(history [sha256.Size]byte, through uint64) []byte {
	data := make([]byte, ddlPreparationProgressBytes)
	binary.BigEndian.PutUint64(data[:8], 1)
	binary.BigEndian.PutUint64(data[8:16], through)
	copy(data[16:48], history[:])
	sum := sha256.Sum256(data[:48])
	copy(data[48:], sum[:])
	return data
}

func applyDDLPreparationProgress(tx *bbolt.Tx, state *ddlSchemaState, prepared ddlPreparation) error {
	meta := tx.Bucket(journalBucketMeta)
	data, err := readDDLPreparationProgress(tx)
	if err != nil {
		return err
	}
	if prepared.Version == 2 {
		if data != nil {
			return errSchema("Oracle legacy DDL preparation has unexpected progress metadata")
		}
		return nil
	}
	if len(data) != ddlPreparationProgressBytes || binary.BigEndian.Uint64(data[:8]) != 1 || prepared.Producer == nil {
		return errSchema("Oracle DDL preparation lacks its complete verified progress record")
	}
	if len(meta.Get(journalKeyDDLSchemaState))+ddlPreparationAuxBytes > ddlHistoryMaxBytes || len(meta.Get(journalKeyDDLPreparation))+ddlPreparationAuxBytes > ddlHistoryMaxBytes {
		return errSchema("Oracle DDL preparation and progress exceed their history budget")
	}
	history := ddlPreparationHistoryDigest(meta)
	sum := sha256.Sum256(data[:48])
	if !bytes.Equal(data[16:48], history[:]) || !bytes.Equal(data[48:], sum[:]) {
		return errSchema("Oracle DDL progress checksum or full-history root changed")
	}
	through := binary.BigEndian.Uint64(data[8:16])
	if through < state.ThroughSCN {
		return errSchema("Oracle verified DDL progress precedes its complete history")
	}
	state.ThroughSCN = through
	return nil
}
