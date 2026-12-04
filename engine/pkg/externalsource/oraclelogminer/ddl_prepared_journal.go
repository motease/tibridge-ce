// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"encoding/json"
	"maps"
	"reflect"

	"github.com/pingcap/ticdc/pkg/errors"
	"go.etcd.io/bbolt"
)

var journalKeyDDLPreparation = []byte("ddl-preparation-v1")

type ddlPreparation struct {
	Version           int
	CommitOrder       string
	Binding, SourceID string
	ThroughSCN        uint64
	Groups            map[uint64]committedDDL
	Producer          *ddlProducerProgress
}

func validateDDLPreparation(p ddlCatalogProducer, state *ddlSchemaState, prepared ddlPreparation) error {
	if (prepared.Version != 2 && prepared.Version != 3) || prepared.CommitOrder != "global-commit-v1" || prepared.Binding != state.Binding || prepared.SourceID != state.SourceID || prepared.ThroughSCN != state.ThroughSCN || len(prepared.Groups) != len(state.Epochs)-1 {
		return errSchema("Oracle prepared DDL does not cover its complete closed catalog")
	}
	seen := map[uint64]bool{}
	cache := newDDLXMLCache()
	for seq, group := range prepared.Groups {
		if seen[group.SCN] {
			return errSchema("Oracle prepared DDL repeats a native commit")
		}
		seen[group.SCN] = true
		if _, _, _, err := state.replayPlanWithCache(p, seq, group, cache); err != nil {
			return err
		}
	}
	return nil
}

func decodeDDLPreparation(data []byte, p ddlCatalogProducer, state *ddlSchemaState) (ddlPreparation, error) {
	var prepared ddlPreparation
	if len(data) == 0 || len(data) > ddlHistoryMaxBytes {
		return prepared, errSchema("Oracle prepared DDL journal is missing or exceeds its budget")
	}
	if err := json.Unmarshal(data, &prepared); err != nil {
		return prepared, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode Oracle prepared DDL journal")
	}
	return prepared, validateDDLPreparation(p, state, prepared)
}

// saveDDLPreparation commits the complete catalog and its original native
// transactions together, before business decoding. It does not touch mining,
// outbox, or downstream acknowledgement positions. Later preparations retain
// every prior original transaction; a catalog suffix alone is not recoverable.
func (j *journal) saveDDLPreparation(p ddlCatalogProducer, state *ddlSchemaState, groups map[uint64]committedDDL) error {
	return j.saveDDLPreparationState(p, state, groups, nil)
}

func (j *journal) saveVerifiedDDLPreparation(p ddlCatalogProducer, window *ddlPreparedWindow) error {
	if window == nil || window.Verification == nil {
		return errSchema("Oracle DDL preparation lacks a verified producer range")
	}
	return j.saveDDLPreparationState(p, window.State, window.Groups, window.Verification)
}

func (j *journal) saveDDLPreparationState(p ddlCatalogProducer, state *ddlSchemaState, groups map[uint64]committedDDL, verification *ddlProducerVerifiedRange) error {
	if state == nil {
		return errSchema("Oracle DDL preparation has no closed catalog")
	}
	return j.db.Update(func(tx *bbolt.Tx) error {
		if handled, err := j.saveDDLPreparationProgress(tx, p, state, groups, verification); handled || err != nil {
			return err
		}
		catalog, err := json.Marshal(state)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle prepared DDL catalog")
		}
		next, err := restoreDDLSchemaState(catalog, p, state.SourceID, state.maxBytes)
		if err != nil {
			return err
		}
		bucket := tx.Bucket(journalBucketMeta)
		id, pinned, err := readDDLProducerIdentity(tx, p, state.SourceID)
		if err != nil {
			return err
		}
		if pinned != (verification != nil) {
			return errSchema("Oracle pinned DDL preparation requires its native verified producer range")
		}
		from := id.StartSCN
		var oldState *ddlSchemaState
		merged := map[uint64]committedDDL{}
		old, originals, found, err := j.readDDLPreparation(tx, p, state.SourceID, state.maxBytes)
		// A catalog-only legacy bootstrap may precede its first preparation.
		if err != nil && !pinned && bucket.Get(journalKeyDDLPreparation) == nil && tx.Bucket(journalBucketDDLPreparationProgress) == nil {
			if previous := bucket.Get(journalKeyDDLSchemaState); previous != nil {
				old, err = restoreDDLSchemaState(previous, p, state.SourceID, state.maxBytes)
				found = err == nil
				if err == nil && len(old.Epochs) != 1 {
					return errSchema("Oracle closed DDL catalog lacks its original prepared transactions")
				}
			}
		}
		if err != nil {
			return err
		}
		if found {
			if !next.extends(old) {
				return errSchema("Oracle prepared DDL cannot rewrite its frozen catalog prefix")
			}
			oldState = old
			merged = maps.Clone(originals)
			if merged == nil {
				merged = map[uint64]committedDDL{}
			}
			if pinned {
				from = old.ThroughSCN
			}
		}
		for seq, group := range groups {
			if old, ok := merged[seq]; ok && !reflect.DeepEqual(old, group) {
				return errSchema("Oracle prepared DDL cannot rewrite an original native transaction")
			}
			merged[seq] = group
		}
		prepared := ddlPreparation{Version: 2, CommitOrder: "global-commit-v1", Binding: next.Binding, SourceID: next.SourceID, ThroughSCN: next.ThroughSCN, Groups: merged}
		if pinned {
			prepared.Version = 3 // Older readers fail closed instead of resuming at the base SCN.
			prepared.Producer, err = verifiedDDLProducerProgress(id, verification, from, next.ThroughSCN, oldState != nil && reflect.DeepEqual(oldState, next))
			if err != nil {
				return err
			}
		}
		if err := validateDDLPreparation(p, next, prepared); err != nil {
			return err
		}
		data, err := json.Marshal(prepared)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle prepared DDL journal")
		}
		progressBytes := 0
		if pinned {
			progressBytes = ddlPreparationAuxBytes
		}
		if len(catalog)+progressBytes > ddlHistoryMaxBytes {
			return errSchema("Oracle full DDL state exceeds its budget")
		}
		if len(data)+progressBytes > ddlHistoryMaxBytes {
			return errSchema("Oracle prepared DDL journal exceeds its budget")
		}
		if err := bucket.Put(journalKeyDDLSchemaState, catalog); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "write Oracle prepared DDL catalog")
		}
		if err := bucket.Put(journalKeyDDLPreparation, data); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "write Oracle prepared DDL journal")
		}
		if pinned {
			data := encodeDDLPreparationProgress(ddlPreparationHistoryDigest(bucket), next.ThroughSCN)
			if err := writeDDLPreparationProgress(tx, data); err != nil {
				return err
			}
		}
		return j.rememberValidatedDDLPreparation(tx, p, next, merged)
	})
}

func readDDLPreparation(tx *bbolt.Tx, p ddlCatalogProducer, sourceID string, maxBytes int) (*ddlSchemaState, map[uint64]committedDDL, bool, error) {
	bucket := tx.Bucket(journalBucketMeta)
	catalog, data := bucket.Get(journalKeyDDLSchemaState), bucket.Get(journalKeyDDLPreparation)
	if catalog == nil && data == nil && tx.Bucket(journalBucketDDLPreparationProgress) == nil {
		return nil, nil, false, nil
	}
	if catalog == nil || data == nil {
		return nil, nil, false, errSchema("Oracle DDL preparation requires its atomically paired catalog and original transactions")
	}
	state, err := restoreDDLSchemaState(catalog, p, sourceID, maxBytes)
	if err != nil {
		return nil, nil, false, err
	}
	prepared, err := decodeDDLPreparation(data, p, state)
	if err != nil {
		return nil, nil, false, err
	}
	if err := validateDDLProducerProgress(tx, p, state, prepared.Producer); err != nil {
		return nil, nil, false, err
	}
	if err := applyDDLPreparationProgress(tx, state, prepared); err != nil {
		return nil, nil, false, err
	}
	return state, prepared.Groups, true, nil
}

func (j *journal) loadDDLPreparation(p ddlCatalogProducer, sourceID string, maxBytes int) (state *ddlSchemaState, groups map[uint64]committedDDL, found bool, err error) {
	err = j.db.View(func(tx *bbolt.Tx) error {
		var err error
		state, groups, found, err = j.readDDLPreparation(tx, p, sourceID, maxBytes)
		return err
	})
	if err != nil {
		return nil, nil, false, err
	}
	return
}
