// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package oraclelogminer

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.etcd.io/bbolt"
)

// FaultKind names the category of a failure, so the durable fault record can
// tell a position-lost failure from an undecodable one even though both unwrap
// to ErrExternalSourceFeed.
type FaultKind string

const (
	FaultPositionLost    FaultKind = "position_lost"
	FaultUndecodable     FaultKind = "undecodable"
	FaultMaxTxnRows      FaultKind = "max_txn_rows"
	FaultSnapshotTooOld  FaultKind = "snapshot_too_old"
	FaultRedoUnavailable FaultKind = "redo_unavailable"
	FaultLogOverwritten  FaultKind = "log_overwritten"
	FaultSchemaDrift     FaultKind = "schema_drift"
	FaultObjectMissing   FaultKind = "object_missing"
	FaultIncarnation     FaultKind = "incarnation"
	FaultTargetRow       FaultKind = "target_row"
	FaultTargetTable     FaultKind = "target_table"
	FaultInvalidConfig   FaultKind = "invalid_config"
	FaultUnmappedTable   FaultKind = "unmapped_table"
	FaultConvertValue    FaultKind = "convert_value"
	FaultFeed            FaultKind = "feed"
	FaultUnknown         FaultKind = "unknown"
)

// FaultKindOf returns the category of err. The typed errors are checked before
// the sentinel they wrap, so the feed sub-kinds stay distinct.
func FaultKindOf(err error) FaultKind {
	var pl *PositionLost
	if errors.As(err, &pl) {
		return FaultPositionLost
	}
	var ud *Undecodable
	if errors.As(err, &ud) {
		return FaultUndecodable
	}
	var mr *MaxTxnRowsExceeded
	if errors.As(err, &mr) {
		return FaultMaxTxnRows
	}
	var st *SnapshotTooOld
	if errors.As(err, &st) {
		return FaultSnapshotTooOld
	}
	var ru *RedoUnavailable
	if errors.As(err, &ru) {
		return FaultRedoUnavailable
	}
	var lo *LogOverwritten
	if errors.As(err, &lo) {
		return FaultLogOverwritten
	}
	switch {
	case errors.Is(err, errors.ErrExternalSourceSchemaDrift):
		return FaultSchemaDrift
	case errors.Is(err, errors.ErrExternalSourceObjectMissing):
		return FaultObjectMissing
	case errors.Is(err, errors.ErrExternalSourceIncarnation):
		return FaultIncarnation
	case errors.Is(err, errors.ErrExternalSourceTargetTable):
		return FaultTargetTable
	case errors.Is(err, errors.ErrExternalSourceInvalidConfig):
		return FaultInvalidConfig
	case errors.Is(err, errors.ErrExternalSourceUnmappedTable):
		return FaultUnmappedTable
	case errors.Is(err, errors.ErrExternalSourceConvertValue):
		return FaultConvertValue
	case errors.Is(err, errors.ErrExternalSourceFeed):
		return FaultFeed
	}
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return FaultTargetRow
	}
	return FaultUnknown
}

// FaultRecord is one persisted fault, upserted by fingerprint so the first
// time it was seen survives a process restart.
type FaultRecord struct {
	SourceID    string `json:"source_id"`
	Kind        string `json:"kind"`
	Disposition string `json:"disposition"`
	Fingerprint string `json:"fingerprint"`
	Message     string `json:"message"`
	FirstSeen   int64  `json:"first_seen"`
	LastSeen    int64  `json:"last_seen"`
	Count       uint64 `json:"count"`
}

var faultBucket = []byte("faults")

// FaultStore durably keeps the faults a pipeline has met, in a bbolt DB
// separate from the transaction journal: the journal is opened per miner run,
// while a fault store is owned by the supervisor and outlives one run.
type FaultStore struct{ db *bbolt.DB }

// OpenFaultStore opens the fault store in dir. An empty dir disables it and
// returns a nil store.
func OpenFaultStore(dir string) (*FaultStore, error) {
	if dir == "" {
		return nil, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create fault state dir")
	}
	db, err := bbolt.Open(filepath.Join(dir, "faults.db"), 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "open fault state db")
	}
	s := &FaultStore{db: db}
	if err := db.Update(func(tx *bbolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(faultBucket)
		return err
	}); err != nil {
		_ = db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "init fault state db")
	}
	return s, nil
}

// Close closes the store.
func (s *FaultStore) Close() error { return s.db.Close() }

// Record upserts a fault by fingerprint: a new fault sets FirstSeen and Count
// to one; a repeat advances LastSeen and Count.
func (s *FaultStore) Record(sourceID, kind, disposition string, err error) error {
	fp := fingerprint(sourceID, kind, err)
	now := time.Now().Unix()
	return s.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket(faultBucket)
		var rec FaultRecord
		if v := b.Get([]byte(fp)); v != nil {
			if err := json.Unmarshal(v, &rec); err != nil {
				return err
			}
			rec.LastSeen = now
			rec.Count++
		} else {
			rec = FaultRecord{
				SourceID: sourceID, Kind: kind, Disposition: disposition,
				Fingerprint: fp, Message: externalsource.RedactSecrets(err.Error()),
				FirstSeen: now, LastSeen: now, Count: 1,
			}
		}
		data, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		return b.Put([]byte(fp), data)
	})
}

// FirstSeen returns when the fault of err was first recorded, and whether it
// is known.
func (s *FaultStore) FirstSeen(sourceID, kind string, err error) (time.Time, bool, error) {
	fp := fingerprint(sourceID, kind, err)
	var t time.Time
	err = s.db.View(func(tx *bbolt.Tx) error {
		v := tx.Bucket(faultBucket).Get([]byte(fp))
		if v == nil {
			return nil
		}
		var rec FaultRecord
		if err := json.Unmarshal(v, &rec); err != nil {
			return err
		}
		t = time.Unix(rec.FirstSeen, 0)
		return nil
	})
	return t, !t.IsZero(), err
}

// Clear forgets every recorded fault.
func (s *FaultStore) Clear() error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		if err := tx.DeleteBucket(faultBucket); err != nil && err != bbolt.ErrBucketNotFound {
			return err
		}
		_, err := tx.CreateBucket(faultBucket)
		return err
	})
}

func fingerprint(sourceID, kind string, err error) string {
	sum := sha256.Sum256([]byte(sourceID + "\x00" + kind + "\x00" + externalsource.RedactSecrets(err.Error())))
	return hex.EncodeToString(sum[:])
}
