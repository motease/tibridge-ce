// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"encoding/json"

	"github.com/pingcap/ticdc/pkg/errors"
	"go.etcd.io/bbolt"
)

// Only the native verification pass creates this runtime result. Saving it
// requires the exact prior durable boundary; it is never a downstream ack.
type ddlProducerVerifiedRange struct {
	identityDigest      string
	fromSCN, throughSCN uint64
}

type ddlProducerProgress struct {
	Version              int
	IdentityDigest       string
	StartSCN, ThroughSCN uint64
}

func ddlProducerIdentityDigest(id ddlProducerIdentity) (string, error) {
	data, err := json.Marshal(id)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle producer verification identity")
	}
	return ddlIdentityDigest(data), nil
}

func validateDDLProducerProgress(tx *bbolt.Tx, p ddlCatalogProducer, state *ddlSchemaState, progress *ddlProducerProgress) error {
	id, pinned, err := readDDLProducerIdentity(tx, p, state.SourceID)
	if err != nil {
		return err
	}
	if !pinned {
		if progress != nil {
			return errSchema("Oracle producer verification lost its original identity")
		}
		return nil
	}
	digest, err := ddlProducerIdentityDigest(id)
	if err != nil {
		return err
	}
	if progress == nil || progress.Version != 1 || progress.IdentityDigest != digest || progress.StartSCN != id.StartSCN || progress.ThroughSCN != state.ThroughSCN || progress.ThroughSCN < id.StartSCN {
		return errSchema("Oracle prepared catalog lacks its exact verified producer prefix")
	}
	return nil
}

// A fresh/cleared journal resumes at its original pin, never at current SCN.
func (j *journal) loadDDLProducerProgress(p ddlCatalogProducer, sourceID string, maxBytes int) (id ddlProducerIdentity, through uint64, state *ddlSchemaState, err error) {
	id, through, state, _, _, err = j.loadDDLProducerPreparation(p, sourceID, maxBytes)
	return
}

// Read pin, closed catalog, original transactions and verification together.
// The returned preparation belongs to this one validated journal snapshot.
func (j *journal) loadDDLProducerPreparation(p ddlCatalogProducer, sourceID string, maxBytes int) (id ddlProducerIdentity, through uint64, state *ddlSchemaState, groups map[uint64]committedDDL, found bool, err error) {
	err = j.db.View(func(tx *bbolt.Tx) error {
		var pinned bool
		id, pinned, err = readDDLProducerIdentity(tx, p, sourceID)
		if err != nil {
			return err
		}
		if !pinned {
			return errSchema("Oracle producer verification has no durable original identity")
		}
		through = id.StartSCN
		state, groups, found, err = j.readDDLPreparation(tx, p, sourceID, maxBytes)
		if err != nil {
			return err
		}
		if found {
			through = state.ThroughSCN
		}
		return nil
	})
	if err != nil {
		return ddlProducerIdentity{}, 0, nil, nil, false, err
	}
	return
}
