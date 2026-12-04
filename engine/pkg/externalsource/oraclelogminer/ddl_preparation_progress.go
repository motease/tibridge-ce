// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"crypto/sha256"
	"reflect"

	"go.etcd.io/bbolt"
)

func verifiedDDLProducerProgress(id ddlProducerIdentity, verification *ddlProducerVerifiedRange, from, through uint64, sameCatalog bool) (*ddlProducerProgress, error) {
	digest, err := ddlProducerIdentityDigest(id)
	if err != nil {
		return nil, err
	}
	if verification == nil || verification.identityDigest != digest || verification.throughSCN != through || verification.fromSCN < id.StartSCN || verification.fromSCN > verification.throughSCN || verification.fromSCN != from && !(verification.throughSCN == from && sameCatalog) {
		return nil, errSchema("Oracle producer verification cannot skip or rewrite its durable prefix")
	}
	return &ddlProducerProgress{Version: 1, IdentityDigest: digest, StartSCN: id.StartSCN, ThroughSCN: through}, nil
}

func ddlPreparationProgressOnly(next, old *ddlSchemaState, incoming, originals map[uint64]committedDDL) bool {
	if next.ThroughSCN < old.ThroughSCN {
		return false
	}
	unchanged := *next
	unchanged.ThroughSCN = old.ThroughSCN
	if !reflect.DeepEqual(&unchanged, old) {
		return false
	}
	for seq, group := range incoming {
		if saved, ok := originals[seq]; !ok || !reflect.DeepEqual(saved, group) {
			return false
		}
	}
	return true
}

// Only an unchanged, fully validated original history can advance through the
// small progress record. Every original byte is still checked on every read;
// the history is rewritten only when a new original DDL transaction is added.
func (j *journal) saveDDLPreparationProgress(tx *bbolt.Tx, p ddlCatalogProducer, next *ddlSchemaState, groups map[uint64]committedDDL, verification *ddlProducerVerifiedRange) (bool, error) {
	cached := j.ddlPreparationProof.Load()
	if verification == nil || cached == nil || tx.Bucket(journalBucketDDLPreparationProgress) == nil || !ddlPreparationProgressOnly(next, cached.state, groups, cached.groups) {
		return false, nil
	}
	proof, found, err := j.validatedDDLPreparation(tx, p, next.SourceID, next.maxBytes)
	if err != nil {
		return true, err
	}
	if !found || !ddlPreparationProgressOnly(next, proof.state, groups, proof.groups) {
		return false, nil
	}
	id, pinned, err := readDDLProducerIdentity(tx, p, next.SourceID)
	if err != nil {
		return true, err
	}
	if !pinned {
		return true, errSchema("Oracle DDL progress requires its original producer identity")
	}
	// Exact equality of the logical catalog is already proven above, except for
	// ThroughSCN. Only an identical boundary permits an idempotent verified range.
	_, err = verifiedDDLProducerProgress(id, verification, proof.state.ThroughSCN, next.ThroughSCN, next.ThroughSCN == proof.state.ThroughSCN)
	if err != nil {
		return true, err
	}
	data := encodeDDLPreparationProgress(proof.historyDigest, next.ThroughSCN)
	if err := writeDDLPreparationProgress(tx, data); err != nil {
		return true, err
	}
	// Every original byte was checked in this same write transaction. Only
	// progress changes, so the encoded history and its root remain valid.
	return true, j.rememberDDLPreparation(p, next, proof.groups, proof.historyDigest, proof.historyBytes, data)
}

func (j *journal) rememberDDLPreparation(p ddlCatalogProducer, state *ddlSchemaState, groups map[uint64]committedDDL, history [sha256.Size]byte, historyBytes [4][]byte, progress []byte) error {
	digest, err := ddlPreparationValidationDigest(p, state.SourceID, state.maxBytes, history, progress)
	if err != nil {
		return err
	}
	cached, originals := cloneDDLPreparation(state, groups)
	j.ddlPreparationProof.Store(&ddlPreparationProof{digest: digest, historyDigest: history, historyBytes: historyBytes, state: cached, groups: originals})
	return nil
}

// A rolled-back candidate cannot authorize a later read: every read compares
// every durable history/pin byte and validates the small progress record again.
func (j *journal) rememberValidatedDDLPreparation(tx *bbolt.Tx, p ddlCatalogProducer, state *ddlSchemaState, groups map[uint64]committedDDL) error {
	meta := tx.Bucket(journalBucketMeta)
	progress, err := readDDLPreparationProgress(tx)
	if err != nil {
		return err
	}
	return j.rememberDDLPreparation(p, state, groups, ddlPreparationHistoryDigest(meta), ddlPreparationHistoryBytes(meta), progress)
}
