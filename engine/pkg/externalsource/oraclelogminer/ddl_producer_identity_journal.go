// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"bytes"
	"encoding/json"

	"github.com/pingcap/ticdc/pkg/errors"
	"go.etcd.io/bbolt"
)

var (
	journalKeyDDLProducerIdentity         = []byte("ddl-producer-identity-v1")
	journalKeyDDLProducerIdentityRequired = []byte("ddl-producer-identity-required-v1")
)

type ddlProducerIdentityRecord struct {
	Version                   int
	Binding, SourceID, Digest string
	Identity                  ddlProducerIdentity
}

func decodeDDLProducerIdentity(data []byte, p ddlCatalogProducer, sourceID string) (ddlProducerIdentity, error) {
	var record ddlProducerIdentityRecord
	if len(data) == 0 || len(data) > p.MaxBytes {
		return record.Identity, errSchema("Oracle DDL producer identity exceeds its journal budget")
	}
	if err := json.Unmarshal(data, &record); err != nil {
		return record.Identity, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode Oracle DDL producer identity")
	}
	identity, err := json.Marshal(record.Identity)
	if err != nil {
		return record.Identity, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle DDL producer identity")
	}
	if record.Version != 1 || record.Binding != p.Binding || record.SourceID != sourceID || sourceID == "" || record.Digest != ddlIdentityDigest(identity) {
		return record.Identity, errSchema("Oracle DDL producer journal binding or digest changed")
	}
	return record.Identity, record.Identity.validate(p)
}

// The pin and required marker are atomic and survive clear/remining. Neither
// an existing capture nor an incomplete pin can be adopted by reading current
// metadata, because that would erase the original physical identity.
func (j *journal) saveDDLProducerIdentity(p ddlCatalogProducer, sourceID string, id ddlProducerIdentity) error {
	if err := id.validate(p); err != nil {
		return err
	}
	identity, err := json.Marshal(id)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle DDL producer identity")
	}
	record := ddlProducerIdentityRecord{Version: 1, Binding: p.Binding, SourceID: sourceID, Digest: ddlIdentityDigest(identity), Identity: id}
	data, err := json.Marshal(record)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle DDL producer journal")
	}
	if _, err := decodeDDLProducerIdentity(data, p, sourceID); err != nil {
		return err
	}
	return j.db.Update(func(tx *bbolt.Tx) error {
		meta := tx.Bucket(journalBucketMeta)
		old, required := meta.Get(journalKeyDDLProducerIdentity), meta.Get(journalKeyDDLProducerIdentityRequired)
		if old != nil || required != nil {
			if old == nil || !bytes.Equal(required, []byte{1}) {
				return errSchema("Oracle DDL producer journal pin is incomplete")
			}
			previous, err := decodeDDLProducerIdentity(old, p, sourceID)
			if err != nil {
				return err
			}
			previousData, err := json.Marshal(previous)
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode original Oracle DDL identity")
			}
			if !bytes.Equal(previousData, identity) {
				return errSchema("Oracle DDL producer journal cannot replace its original identity")
			}
			return nil
		}
		if tx.Bucket(journalBucketDDLPreparationProgress) != nil {
			return errSchema("Oracle DDL producer cannot adopt existing preparation progress")
		}
		for _, name := range [][]byte{journalBucketTxns, journalBucketStart, journalBucketLocks, journalBucketCommitted, journalBucketDDL} {
			key, _ := tx.Bucket(name).Cursor().First()
			if key != nil {
				return errSchema("Oracle DDL producer cannot adopt an existing capture journal")
			}
		}
		if err := meta.ForEach(func(key, value []byte) error {
			if bytes.Equal(key, []byte("originBinding")) {
				return nil
			}
			if bytes.Equal(key, journalKeyMined) && bytes.Equal(value, encodeUint64(0)) {
				return nil
			}
			return errSchema("Oracle DDL producer cannot adopt existing capture metadata")
		}); err != nil {
			return err
		}
		if err := meta.Put(journalKeyDDLProducerIdentity, data); err != nil {
			return err
		}
		return meta.Put(journalKeyDDLProducerIdentityRequired, []byte{1})
	})
}

func readDDLProducerIdentity(tx *bbolt.Tx, p ddlCatalogProducer, sourceID string) (ddlProducerIdentity, bool, error) {
	meta := tx.Bucket(journalBucketMeta)
	data, required := meta.Get(journalKeyDDLProducerIdentity), meta.Get(journalKeyDDLProducerIdentityRequired)
	if data == nil && required == nil {
		return ddlProducerIdentity{}, false, nil
	}
	if data == nil || !bytes.Equal(required, []byte{1}) {
		return ddlProducerIdentity{}, false, errSchema("Oracle DDL producer journal pin is incomplete")
	}
	id, err := decodeDDLProducerIdentity(data, p, sourceID)
	return id, err == nil, err
}

func (j *journal) loadDDLProducerIdentity(p ddlCatalogProducer, sourceID string) (id ddlProducerIdentity, found bool, err error) {
	err = j.db.View(func(tx *bbolt.Tx) error { id, found, err = readDDLProducerIdentity(tx, p, sourceID); return err })
	return
}
