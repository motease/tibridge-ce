// Copyright 2026 TenSafe, Inc.
// Licensed under Apache License, Version 2.0.

package postgreslogical

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.etcd.io/bbolt"
)

// DDLState pins the native decoder to a public schema at one committed WAL
// boundary. Sequence is the source EndLSN (or initial slot consistent point),
// not a public record number or full-copy chunk number.
type DDLState struct {
	Sequence   uint64
	SchemaHash string
	Tables     []Table
	Relations  map[uint32][]Column
	// Catalog retains attribute/index identities and defaults for planning the
	// next DDL after restart. Nil is permitted for legacy wire-only consumers;
	// schema evolution callers must always save and require this frozen catalog.
	Catalog *DDLCatalog
}

// DDLStateStore retains immutable native layouts. Save MUST complete before
// publishing its public DDL barrier. Restore selects only layouts at or below
// the public durable checkpoint; an interrupted publication may leave a future
// layout, which must never become the decoder's starting state.
// History is bounded and retained; exceeding the budget stops capture.
type DDLStateStore struct {
	db       *bbolt.DB
	maxBytes int64
}

var ddlStates = []byte("layouts")

func OpenDDLStateStore(dir, binding string, maxBytes int64) (*DDLStateStore, error) {
	if !filepath.IsAbs(dir) || len(binding) != 64 || maxBytes < 65536 {
		return nil, errUnsupported("PostgreSQL DDL state requires an absolute directory, SHA256 binding and at least 64KiB budget")
	}
	if _, err := hex.DecodeString(binding); err != nil {
		return nil, errUnsupported("invalid PostgreSQL DDL state binding")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "create PostgreSQL DDL state directory")
	}
	db, err := bbolt.Open(filepath.Join(dir, "ddl-layouts.db"), 0600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "lock PostgreSQL DDL state")
	}
	store := &DDLStateStore{db: db, maxBytes: maxBytes}
	err = db.Update(func(tx *bbolt.Tx) error {
		meta, err := tx.CreateBucketIfNotExists(commonMeta)
		if err != nil {
			return err
		}
		old := meta.Get([]byte("binding"))
		if old == nil && tx.Bucket(ddlStates) != nil {
			return errUnsupported("PostgreSQL DDL state binding is missing from existing history")
		}
		if old != nil && string(old) != binding {
			return errUnsupported("PostgreSQL DDL state binding changed")
		}
		if err := meta.Put([]byte("binding"), []byte(binding)); err != nil {
			return err
		}
		_, err = tx.CreateBucketIfNotExists(ddlStates)
		return err
	})
	if err == nil {
		err = store.checkSize()
	}
	if err != nil {
		db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "open PostgreSQL DDL state")
	}
	// Persist the directory entry before callers can publish a public barrier.
	parent, err := os.Open(dir)
	if err == nil {
		err = parent.Sync()
		closeErr := parent.Close()
		if err == nil {
			err = closeErr
		}
	}
	if err != nil {
		db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "sync PostgreSQL DDL state directory")
	}
	return store, nil
}

func (s *DDLStateStore) Close() error { return s.db.Close() }

func (s *DDLStateStore) checkSize() error {
	info, err := os.Stat(s.db.Path())
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "stat PostgreSQL DDL state")
	}
	if info.Size() > s.maxBytes {
		return errUnsupported("PostgreSQL DDL layout history exceeds physical byte budget")
	}
	return nil
}

func validateDDLState(state DDLState) error {
	if state.Sequence == 0 || len(state.SchemaHash) != 64 {
		return errUnsupported("PostgreSQL DDL state requires a committed LSN and public schema hash")
	}
	if _, err := hex.DecodeString(state.SchemaHash); err != nil {
		return errUnsupported("invalid PostgreSQL DDL public schema hash")
	}
	_, _, err := copyDDLRelations(&DDLPlan{Tables: state.Tables, Relations: state.Relations, Apply: func(_ context.Context) error { return nil }})
	if err != nil || state.Catalog == nil {
		return err
	}
	if len(state.Catalog.Namespaces) == 0 {
		return errUnsupported("PostgreSQL DDL frozen catalog has no bound namespaces")
	}
	namespaces := map[string]bool{}
	identities := map[uint32]bool{}
	for _, ns := range state.Catalog.Namespaces {
		if ns.OID == 0 || ns.Name == "" || namespaces[ns.Name] || identities[ns.OID] {
			return errUnsupported("invalid PostgreSQL DDL frozen namespace identities")
		}
		namespaces[ns.Name] = true
		identities[ns.OID] = true
	}
	tables := map[uint32]Table{}
	for _, table := range state.Tables {
		tables[table.OID] = table
	}
	seen := map[uint32]bool{}
	for _, table := range state.Catalog.Tables {
		if !namespaces[table.Schema] || table.Table != tables[table.OID] || seen[table.OID] || len(table.Columns) != len(state.Relations[table.OID]) {
			return errUnsupported("PostgreSQL DDL frozen catalog differs from decoder tables")
		}
		seen[table.OID] = true
		previous := int16(0)
		for i, column := range table.Columns {
			if column.Number <= previous || column.Column != state.Relations[table.OID][i] {
				return errUnsupported("PostgreSQL DDL frozen attribute identities differ from decoder columns")
			}
			previous = column.Number
		}
	}
	for _, table := range state.Tables {
		if namespaces[table.Schema] && !seen[table.OID] {
			return errUnsupported("PostgreSQL DDL frozen catalog omitted a managed decoder table")
		}
	}
	return nil
}

// Save is idempotent only for byte-identical revisions. It never overwrites a
// previously journaled interpretation of the same WAL position.
func (s *DDLStateStore) Save(state DDLState) error {
	if err := validateDDLState(state); err != nil {
		return err
	}
	if err := s.checkSize(); err != nil {
		return err
	}
	data, err := json.Marshal(state)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "encode PostgreSQL DDL state")
	}
	hash := sha256.Sum256(data)
	encoded := append(hash[:], data...)
	if int64(len(encoded)) > s.maxBytes/2 {
		return errUnsupported("PostgreSQL DDL layout exceeds byte budget")
	}
	err = s.db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(ddlStates)
		key := commonKey(state.Sequence)
		if old := bucket.Get(key); old != nil {
			if !bytes.Equal(old, encoded) {
				return errUnsupported("PostgreSQL DDL layout changed at the same WAL position")
			}
			return nil
		}
		if last, _ := bucket.Cursor().Last(); last != nil && bytes.Compare(last, key) >= 0 {
			return errUnsupported("PostgreSQL DDL layout history moved backwards")
		}
		// Bound retained payload before allocating new database pages.
		total := int64(len(encoded))
		c := bucket.Cursor()
		for _, v := c.First(); v != nil; _, v = c.Next() {
			total += int64(len(v))
			if total > s.maxBytes/2 {
				return errUnsupported("PostgreSQL DDL layout history exceeds retained byte budget")
			}
		}
		return bucket.Put(key, encoded)
	})
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "persist PostgreSQL DDL layout")
	}
	return s.checkSize()
}

func (s *DDLStateStore) Restore(checkpoint externalsource.Checkpoint, schemaHash string) (DDLState, error) {
	var state DDLState
	boundary := checkpoint.CommitSeq
	if checkpoint.Position.File == snapshotPositionFile {
		// Full-copy sequence numbers count durable chunks. The slot's fixed
		// consistent point remains in Position.Offset until streaming begins.
		boundary = checkpoint.Position.Offset
		if boundary == 0 {
			return state, errUnsupported("PostgreSQL DDL snapshot restore requires the fixed slot boundary")
		}
	} else if boundary == 0 || checkpoint.Position != lsnPosition(pglogrepl.LSN(boundary)) {
		return state, errUnsupported("PostgreSQL DDL restore requires the exact durable WAL checkpoint")
	}
	if err := s.checkSize(); err != nil {
		return state, err
	}
	err := s.db.View(func(tx *bbolt.Tx) error {
		c := tx.Bucket(ddlStates).Cursor()
		key := commonKey(boundary)
		k, v := c.Seek(key)
		if k == nil {
			k, v = c.Last()
		} else if bytes.Compare(k, key) > 0 {
			k, v = c.Prev()
		}
		if k == nil || len(v) <= sha256.Size {
			return errUnsupported("PostgreSQL DDL layout missing at durable checkpoint")
		}
		hash := sha256.Sum256(v[sha256.Size:])
		if !bytes.Equal(hash[:], v[:sha256.Size]) {
			return errUnsupported("PostgreSQL DDL layout checksum mismatch")
		}
		if err := json.Unmarshal(v[sha256.Size:], &state); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "decode PostgreSQL DDL layout")
		}
		if !bytes.Equal(k, commonKey(state.Sequence)) || state.SchemaHash != schemaHash {
			return errUnsupported("PostgreSQL DDL layout differs from public durable schema")
		}
		return validateDDLState(state)
	})
	if err != nil {
		return DDLState{}, errors.WrapError(errors.ErrExternalSourceFeed, err, "restore PostgreSQL DDL layout")
	}
	return state, nil
}
