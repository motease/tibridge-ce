// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"hash"
	"maps"
	"slices"

	"github.com/pingcap/ticdc/pkg/errors"
	"go.etcd.io/bbolt"
)

// One bounded private snapshot retains the exact encoded history and its
// validation parameters. Every read compares every original history/pin byte;
// only identical bytes may reuse the validated digest. Changed bytes, budgets,
// identities and restarts require full validation. The private encoded slices
// never alias bbolt's mmap or escape to callers. No on-disk format changes.
type ddlPreparationProof struct {
	digest        [sha256.Size]byte
	historyDigest [sha256.Size]byte
	historyBytes  [4][]byte
	state         *ddlSchemaState
	groups        map[uint64]committedDDL
}

func cloneDDLPreparation(state *ddlSchemaState, groups map[uint64]committedDDL) (*ddlSchemaState, map[uint64]committedDDL) {
	copy := *state
	copy.Namespaces = slices.Clone(state.Namespaces)
	copy.Epochs = slices.Clone(state.Epochs)
	for i := range copy.Epochs {
		copy.Epochs[i].EventIDs = slices.Clone(copy.Epochs[i].EventIDs)
		copy.Epochs[i].Sections = maps.Clone(copy.Epochs[i].Sections)
	}
	cloned := maps.Clone(groups)
	for seq, group := range cloned {
		group.CatalogRows = slices.Clone(group.CatalogRows)
		group.Records = slices.Clone(group.Records)
		cloned[seq] = group
	}
	return &copy, cloned
}

// These copies are bounded by the two retained-history budgets and the producer
// identity budget. Progress-only updates share these immutable private bytes.
func ddlPreparationHistoryBytes(meta *bbolt.Bucket) (parts [4][]byte) {
	for i, key := range [][]byte{journalKeyDDLSchemaState, journalKeyDDLPreparation, journalKeyDDLProducerIdentity, journalKeyDDLProducerIdentityRequired} {
		parts[i] = slices.Clone(meta.Get(key))
	}
	return
}

func (proof *ddlPreparationProof) matchesHistory(meta *bbolt.Bucket) bool {
	for i, key := range [][]byte{journalKeyDDLSchemaState, journalKeyDDLPreparation, journalKeyDDLProducerIdentity, journalKeyDDLProducerIdentityRequired} {
		current, original := meta.Get(key), proof.historyBytes[i]
		if (current == nil) != (original == nil) || !bytes.Equal(current, original) {
			return false
		}
	}
	return true
}

// The root covers every original history byte and the native producer pin.
// A warm proof may reuse it only after exact equality of every encoded byte.
func ddlPreparationHistoryDigest(meta *bbolt.Bucket) (digest [sha256.Size]byte) {
	h := sha256.New()
	for _, key := range [][]byte{journalKeyDDLSchemaState, journalKeyDDLPreparation, journalKeyDDLProducerIdentity, journalKeyDDLProducerIdentityRequired} {
		hashDDLPreparationPart(h, meta.Get(key))
	}
	copy(digest[:], h.Sum(nil))
	return
}

func hashDDLPreparationPart(h hash.Hash, part []byte) {
	// Missing and present-but-empty metadata have different recovery meanings.
	// Length alone cannot distinguish them, including on a warm cache hit.
	var present [1]byte
	if part != nil {
		present[0] = 1
	}
	h.Write(present[:])
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(part)))
	h.Write(size[:])
	h.Write(part)
}

func ddlPreparationValidationDigest(p ddlCatalogProducer, sourceID string, maxBytes int, history [sha256.Size]byte, progress []byte) (digest [sha256.Size]byte, err error) {
	params, err := json.Marshal(struct {
		Producer ddlCatalogProducer
		SourceID string
		MaxBytes int
	}{p, sourceID, maxBytes})
	if err != nil {
		return digest, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle DDL preparation validation parameters")
	}
	h := sha256.New()
	for _, part := range [][]byte{params, history[:], progress} {
		hashDDLPreparationPart(h, part)
	}
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

// The returned proof belongs to this exact transaction snapshot. Callers must
// clone its decoded containers before exposing them or making any changes.
func (j *journal) validatedDDLPreparation(tx *bbolt.Tx, p ddlCatalogProducer, sourceID string, maxBytes int) (*ddlPreparationProof, bool, error) {
	meta := tx.Bucket(journalBucketMeta)
	catalog, data := meta.Get(journalKeyDDLSchemaState), meta.Get(journalKeyDDLPreparation)
	progress, err := readDDLPreparationProgress(tx)
	if err != nil {
		return nil, false, err
	}
	overhead := 0
	if progress != nil {
		overhead = ddlPreparationAuxBytes
	}
	if maxBytes <= 0 || len(catalog) == 0 || len(data) == 0 || len(catalog)+overhead > ddlHistoryMaxBytes || len(data)+overhead > ddlHistoryMaxBytes {
		state, groups, found, err := readDDLPreparation(tx, p, sourceID, maxBytes)
		if err != nil || !found {
			return nil, found, err
		}
		return &ddlPreparationProof{state: state, groups: groups}, true, nil
	}
	if proof := j.ddlPreparationProof.Load(); proof != nil && proof.matchesHistory(meta) {
		digest, err := ddlPreparationValidationDigest(p, sourceID, maxBytes, proof.historyDigest, progress)
		if err != nil {
			return nil, false, err
		}
		if proof.digest == digest {
			return proof, true, nil
		}
	}
	history := ddlPreparationHistoryDigest(meta)
	digest, err := ddlPreparationValidationDigest(p, sourceID, maxBytes, history, progress)
	if err != nil {
		return nil, false, err
	}
	state, groups, found, err := readDDLPreparation(tx, p, sourceID, maxBytes)
	if err != nil || !found {
		return nil, found, err
	}
	proof := &ddlPreparationProof{digest: digest, historyDigest: history, historyBytes: ddlPreparationHistoryBytes(meta), state: state, groups: groups}
	j.ddlPreparationProof.Store(proof)
	return proof, true, nil
}

func (j *journal) readDDLPreparation(tx *bbolt.Tx, p ddlCatalogProducer, sourceID string, maxBytes int) (*ddlSchemaState, map[uint64]committedDDL, bool, error) {
	proof, found, err := j.validatedDDLPreparation(tx, p, sourceID, maxBytes)
	if err != nil || !found {
		return nil, nil, found, err
	}
	state, groups := cloneDDLPreparation(proof.state, proof.groups)
	return state, groups, true, nil
}
