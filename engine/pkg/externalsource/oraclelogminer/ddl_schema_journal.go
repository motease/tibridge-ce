// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"encoding/json"

	"github.com/pingcap/ticdc/pkg/errors"
	"go.etcd.io/bbolt"
)

var journalKeyDDLSchemaState = []byte("ddl-schema-state-v1")

// Save the complete closed catalog before saving any outbox that references
// it. A crash between those writes leaves a reusable catalog suffix; this
// boundary does not acknowledge or discard any source transaction.
func (j *journal) saveDDLSchemaState(p ddlCatalogProducer, s *ddlSchemaState) error {
	if s == nil {
		return errSchema("Oracle full DDL state is missing")
	}
	data, err := json.Marshal(s)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle full DDL journal")
	}
	next, err := restoreDDLSchemaState(data, p, s.SourceID, s.maxBytes)
	if err != nil {
		return err
	}
	return j.db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(journalBucketMeta)
		if bucket.Get(journalKeyDDLProducerIdentity) != nil || bucket.Get(journalKeyDDLProducerIdentityRequired) != nil {
			return errSchema("Oracle pinned catalog requires atomically verified DDL preparation")
		}

		if bucket.Get(journalKeyDDLPreparation) != nil || tx.Bucket(journalBucketDDLPreparationProgress) != nil {
			return errSchema("Oracle prepared DDL catalog must be saved with its original transactions")
		}
		if previous := bucket.Get(journalKeyDDLSchemaState); previous != nil {
			old, err := restoreDDLSchemaState(previous, p, s.SourceID, s.maxBytes)
			if err != nil {
				return err
			}
			if !next.extends(old) {
				return errSchema("Oracle full DDL journal cannot rewrite its frozen prefix")
			}
		}
		return bucket.Put(journalKeyDDLSchemaState, data)
	})
}

func (j *journal) loadDDLSchemaState(p ddlCatalogProducer, sourceID string, maxBytes int) (state *ddlSchemaState, found bool, err error) {
	err = j.db.View(func(tx *bbolt.Tx) error {
		meta := tx.Bucket(journalBucketMeta)
		if meta.Get(journalKeyDDLPreparation) != nil || tx.Bucket(journalBucketDDLPreparationProgress) != nil {
			state, _, found, err = j.readDDLPreparation(tx, p, sourceID, maxBytes)
			return err
		}
		data := meta.Get(journalKeyDDLSchemaState)
		if data == nil {
			return nil
		}
		state, err = restoreDDLSchemaState(data, p, sourceID, maxBytes)
		found = err == nil
		return err
	})
	return
}
