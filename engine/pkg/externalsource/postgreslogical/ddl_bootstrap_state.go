// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgreslogical

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
	"go.etcd.io/bbolt"
)

// DDLCaptureBootstrap is written before public capture initialization, while
// WithBootstrap still fences source DDL. Restarts recover this original slot
// boundary and catalog even if all live business objects have since changed.
// Producer must retain the original installed identity; it is never adopted.
type DDLCaptureBootstrap struct {
	Version                     int
	SourceID, Slot, Publication string
	BinaryLimit                 int64
	Producer                    DDLProducer
	Identity                    DDLProducerIdentity
	Origin                      Table
	Start                       externalsource.Checkpoint
	Initial                     DDLState
}

func (b DDLCaptureBootstrap) validate(binding string) error {
	if b.Version != 1 || b.SourceID == "" || !ValidName(b.Slot) || b.Publication == "" || b.BinaryLimit <= 0 || b.Producer.Binding != binding {
		return errUnsupported("invalid PostgreSQL DDL capture bootstrap binding")
	}
	if err := b.Producer.validate(); err != nil {
		return err
	}
	id := b.Identity
	if id.Namespace == 0 || id.Owner == 0 || id.State == 0 || id.Catalog == 0 || id.Lock == 0 || id.Emit == 0 || id.StartTrigger == 0 || id.EndTrigger == 0 || id.Rewrite == 0 || id.RewriteTrigger == 0 {
		return errUnsupported("PostgreSQL DDL bootstrap lacks original producer identities")
	}
	if err := validateDDLState(b.Initial); err != nil {
		return err
	}
	if b.Initial.Catalog == nil || b.Initial.Sequence != b.Start.Position.Offset || b.Start.Position.Offset == 0 || b.Start.Position.File != positionFile && b.Start.Position.File != snapshotPositionFile || b.Start.Position.File == positionFile && b.Start.CommitSeq != b.Initial.Sequence || b.Start.Position.File == snapshotPositionFile && b.Start.CommitSeq != 0 {
		return errUnsupported("PostgreSQL DDL bootstrap must bind the initial slot boundary")
	}
	namespaces := map[string]bool{}
	for _, ns := range b.Initial.Catalog.Namespaces {
		namespaces[ns.Name] = true
	}
	if len(namespaces) != len(b.Producer.Namespaces) {
		return errUnsupported("PostgreSQL DDL bootstrap namespace selection differs")
	}
	for _, ns := range b.Producer.Namespaces {
		if !namespaces[ns] {
			return errUnsupported("PostgreSQL DDL bootstrap namespace selection differs")
		}
	}
	if b.Origin.OID == 0 || namespaces[b.Origin.Schema] {
		return errUnsupported("PostgreSQL DDL bootstrap origin must be outside business schemas")
	}
	originFound := false
	for _, table := range b.Initial.Tables {
		if table == b.Origin {
			originFound = true
		} else if !namespaces[table.Schema] {
			return errUnsupported("PostgreSQL DDL bootstrap contains an extra unmanaged relation")
		}
	}
	if !originFound {
		return errUnsupported("PostgreSQL DDL bootstrap lacks origin wire layout")
	}
	schema, err := CommonDDLSchema(*b.Initial.Catalog, b.SourceID, b.BinaryLimit)
	if err != nil {
		return err
	}
	encoded, err := txnfile.EncodeSchema(schema)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(encoded)
	if hex.EncodeToString(hash[:]) != b.Initial.SchemaHash {
		return errUnsupported("PostgreSQL DDL bootstrap public schema hash differs")
	}
	return nil
}

// SaveBootstrap is immutable and idempotent. The initial journal revision is
// synced first, so a crash cannot expose a bootstrap without its decoder state.
func (s *DDLStateStore) SaveBootstrap(bootstrap DDLCaptureBootstrap) error {
	var binding string
	if err := s.db.View(func(tx *bbolt.Tx) error { binding = string(tx.Bucket(commonMeta).Get([]byte("binding"))); return nil }); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "read PostgreSQL DDL bootstrap binding")
	}
	if err := bootstrap.validate(binding); err != nil {
		return err
	}
	data, err := json.Marshal(bootstrap)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "encode PostgreSQL DDL bootstrap")
	}
	if int64(len(data)) > s.maxBytes/4 {
		return errUnsupported("PostgreSQL DDL bootstrap exceeds byte budget")
	}
	if err := s.Save(bootstrap.Initial); err != nil {
		return err
	}
	hash := sha256.Sum256(data)
	encoded := append(hash[:], data...)
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		meta := tx.Bucket(commonMeta)
		if old := meta.Get([]byte("bootstrap")); old != nil {
			if !bytes.Equal(old, encoded) {
				return errUnsupported("PostgreSQL DDL bootstrap changed")
			}
			return nil
		}
		return meta.Put([]byte("bootstrap"), encoded)
	}); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "persist PostgreSQL DDL bootstrap")
	}
	return s.checkSize()
}

func (s *DDLStateStore) Bootstrap() (DDLCaptureBootstrap, bool, error) {
	var bootstrap DDLCaptureBootstrap
	if err := s.checkSize(); err != nil {
		return bootstrap, false, err
	}
	found := false
	err := s.db.View(func(tx *bbolt.Tx) error {
		meta := tx.Bucket(commonMeta)
		data := meta.Get([]byte("bootstrap"))
		if data == nil {
			if key, _ := tx.Bucket(ddlStates).Cursor().First(); key != nil {
				return errUnsupported("PostgreSQL DDL bootstrap missing from existing layout history")
			}
			return nil
		}
		found = true
		if len(data) < sha256.Size || int64(len(data)) > s.maxBytes/4+sha256.Size {
			return errUnsupported("invalid PostgreSQL DDL bootstrap size")
		}
		hash := sha256.Sum256(data[sha256.Size:])
		if !bytes.Equal(hash[:], data[:sha256.Size]) {
			return errUnsupported("PostgreSQL DDL bootstrap checksum mismatch")
		}
		if err := json.Unmarshal(data[sha256.Size:], &bootstrap); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "decode PostgreSQL DDL bootstrap")
		}
		if err := bootstrap.validate(string(meta.Get([]byte("binding")))); err != nil {
			return err
		}
		// The bootstrap and its initial immutable decoder revision must agree even
		// when the journal now contains newer, publicly committed layouts.
		initial, err := json.Marshal(bootstrap.Initial)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "encode PostgreSQL bootstrap layout")
		}
		saved := tx.Bucket(ddlStates).Get(commonKey(bootstrap.Initial.Sequence))
		sum := sha256.Sum256(initial)
		if !bytes.Equal(saved, append(sum[:], initial...)) {
			return errUnsupported("PostgreSQL DDL bootstrap initial layout is missing or changed")
		}
		return nil
	})
	if err != nil {
		return DDLCaptureBootstrap{}, false, errors.WrapError(errors.ErrExternalSourceFeed, err, "restore PostgreSQL DDL bootstrap")
	}
	return bootstrap, found, nil
}
