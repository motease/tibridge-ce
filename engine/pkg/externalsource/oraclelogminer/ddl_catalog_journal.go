// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"encoding/json"

	"go.etcd.io/bbolt"
)

var journalKeyDDLCatalog = []byte("ddl-catalog-v1")

type persistedDDLCatalog struct {
	Version int
	Binding string
	Catalog json.RawMessage
}

// saveDDLCatalog persists an immutable prefix before a schema barrier can be
// published. A later outbox save may reference it; a crash between the writes
// only leaves an unused catalog suffix. Public replay is not enabled yet.
func (j *journal) saveDDLCatalog(binding string, h *ddlCatalogHistory) error {
	if binding == "" || len(binding) > 4096 || h == nil {
		return errUnsupported("Oracle DDL catalog requires source binding")
	}
	data, err := json.Marshal(h)
	if err != nil {
		return err
	}
	next, err := restoreDDLCatalogHistory(data, h.maxBytes)
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(persistedDDLCatalog{Version: 1, Binding: binding, Catalog: data})
	if err != nil {
		return err
	}
	return j.db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(journalBucketMeta)
		if previous := bucket.Get(journalKeyDDLCatalog); previous != nil {
			old, err := decodeDDLCatalog(previous, binding, h.maxBytes)
			if err != nil {
				return err
			}
			if !next.extends(old) {
				return errUnsupported("Oracle DDL catalog cannot replace frozen history")
			}
		}
		return bucket.Put(journalKeyDDLCatalog, encoded)
	})
}

func decodeDDLCatalog(data []byte, binding string, maxBytes int) (*ddlCatalogHistory, error) {
	if maxBytes <= 0 || len(data) > maxBytes+8192 {
		return nil, errUnsupported("Oracle DDL catalog history exceeds state budget")
	}
	var state persistedDDLCatalog
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, err
	}
	if binding == "" || state.Version != 1 || state.Binding != binding {
		return nil, errUnsupported("Oracle DDL catalog source binding differs")
	}
	return restoreDDLCatalogHistory(state.Catalog, maxBytes)
}

func (j *journal) loadDDLCatalog(binding string, maxBytes int) (history *ddlCatalogHistory, ok bool, err error) {
	err = j.db.View(func(tx *bbolt.Tx) error {
		data := tx.Bucket(journalBucketMeta).Get(journalKeyDDLCatalog)
		if data == nil {
			return nil
		}
		var err error
		history, err = decodeDDLCatalog(data, binding, maxBytes)
		ok = err == nil
		return err
	})
	return history, ok, err
}
