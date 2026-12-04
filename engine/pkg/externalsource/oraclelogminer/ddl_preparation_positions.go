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

var journalKeyDDLPreparationPositions = []byte("positions")

const ddlPreparationPositionBytes = 64
const ddlPreparationAuxBytes = ddlPreparationProgressBytes + ddlPreparationPositionBytes

type ddlJournalPositions struct {
	mined, ack       uint64
	hasMined, hasAck bool
}

func encodeDDLJournalPositions(p ddlJournalPositions, progress []byte) []byte {
	data := make([]byte, ddlPreparationPositionBytes)
	binary.BigEndian.PutUint64(data[:8], 1)
	var flags uint64
	if p.hasMined {
		flags |= 1
	}
	if p.hasAck {
		flags |= 2
	}
	binary.BigEndian.PutUint64(data[8:16], flags)
	binary.BigEndian.PutUint64(data[16:24], p.mined)
	binary.BigEndian.PutUint64(data[24:32], p.ack)
	h := sha256.New()
	h.Write(data[:32])
	h.Write(progress[16:48])
	copy(data[32:], h.Sum(nil))
	return data
}

// Both fixed records occupy a separate small leaf. Mining and acknowledgement
// changes cannot dirty the leaf containing either complete original history.
func readDDLPreparationRecords(tx *bbolt.Tx) ([]byte, ddlJournalPositions, error) {
	var p ddlJournalPositions
	bucket := tx.Bucket(journalBucketDDLPreparationProgress)
	if bucket == nil {
		return nil, p, nil
	}
	cursor := bucket.Cursor()
	key, positions := cursor.First()
	if !bytes.Equal(key, journalKeyDDLPreparationPositions) || len(positions) != ddlPreparationPositionBytes {
		return nil, p, errSchema("Oracle DDL progress lacks its bounded position record")
	}
	key, progress := cursor.Next()
	next, _ := cursor.Next()
	if !bytes.Equal(key, journalKeyDDLPreparationProgress) || len(progress) != ddlPreparationProgressBytes || next != nil || bucket.Sequence() != 0 {
		return nil, p, errSchema("Oracle DDL progress bucket requires its two fixed records")
	}
	if binary.BigEndian.Uint64(progress[:8]) != 1 || binary.BigEndian.Uint64(positions[:8]) != 1 {
		return nil, p, errSchema("Oracle DDL progress record version changed")
	}
	sum := sha256.Sum256(progress[:48])
	h := sha256.New()
	h.Write(positions[:32])
	h.Write(progress[16:48])
	if !bytes.Equal(progress[48:], sum[:]) || !bytes.Equal(positions[32:], h.Sum(nil)) {
		return nil, p, errSchema("Oracle DDL progress or position checksum changed")
	}
	flags := binary.BigEndian.Uint64(positions[8:16])
	p = ddlJournalPositions{mined: binary.BigEndian.Uint64(positions[16:24]), ack: binary.BigEndian.Uint64(positions[24:32]), hasMined: flags&1 != 0, hasAck: flags&2 != 0}
	through := binary.BigEndian.Uint64(progress[8:16])
	meta := tx.Bucket(journalBucketMeta)
	if flags > 3 || p.hasAck && !p.hasMined || !p.hasMined && p.mined != 0 || !p.hasAck && p.ack != 0 || p.mined > through || p.ack>>ordinalBits > through || meta.Get(journalKeyMined) != nil || meta.Get(journalKeyDDLCommitAck) != nil {
		return nil, p, errSchema("Oracle DDL journal positions are inconsistent with their verified prefix")
	}
	return progress, p, nil
}

func readJournalPosition(tx *bbolt.Tx, key []byte) ([]byte, error) {
	if tx.Bucket(journalBucketDDLPreparationProgress) == nil {
		return tx.Bucket(journalBucketMeta).Get(key), nil
	}
	_, p, err := readDDLPreparationRecords(tx)
	if err != nil {
		return nil, err
	}
	if bytes.Equal(key, journalKeyMined) && p.hasMined {
		return encodeUint64(p.mined), nil
	}
	if bytes.Equal(key, journalKeyDDLCommitAck) && p.hasAck {
		return encodeUint64(p.ack), nil
	}
	return nil, nil
}

func writeJournalPosition(tx *bbolt.Tx, key, value []byte) error {
	if len(value) != 8 || !bytes.Equal(key, journalKeyMined) && !bytes.Equal(key, journalKeyDDLCommitAck) {
		return errSchema("Oracle journal position requires its known key and fixed encoding")
	}
	bucket := tx.Bucket(journalBucketDDLPreparationProgress)
	if bucket == nil {
		return tx.Bucket(journalBucketMeta).Put(key, value)
	}
	progress, p, err := readDDLPreparationRecords(tx)
	if err != nil {
		return err
	}
	if bytes.Equal(key, journalKeyMined) {
		p.mined, p.hasMined = decodeUint64(value), true
	} else {
		p.ack, p.hasAck, p.hasMined = decodeUint64(value), true, true
	}
	if err := bucket.Put(journalKeyDDLPreparationPositions, encodeDDLJournalPositions(p, progress)); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "write Oracle isolated journal positions")
	}
	return nil
}
