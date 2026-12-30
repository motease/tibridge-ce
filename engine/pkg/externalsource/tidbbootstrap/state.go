// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// TiBridge CE contributions by TenSafe.

package tidbbootstrap

import (
	"bytes"
	"encoding/json"
	"sync"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"go.etcd.io/bbolt"
)

// Route is the explicit binding that must be used by snapshot and changefeed.
type Route struct {
	IgnoreTargetColumns []string `json:"ignore_target_columns,omitempty"`
	Source              string   `json:"source"`
	TargetSchema        string   `json:"target_schema"`
	TargetTable         string   `json:"target_table"`
}

func targetColumns(routes []Route) map[string][]string {
	var result map[string][]string
	for _, route := range routes {
		if len(route.IgnoreTargetColumns) > 0 {
			if result == nil {
				result = make(map[string][]string)
			}
			result[route.Source] = route.IgnoreTargetColumns
		}
	}
	return result
}

// Handoff identifies the exact native changefeed that owns future writes.
// Load returns it only after all tables have a durable committed snapshot.
// It contains no connection credentials.
type Handoff struct {
	IncrementalOnly bool    `json:"incremental_only,omitempty"`
	SourceClusterID uint64  `json:"source_cluster_id"`
	Keyspace        string  `json:"keyspace"`
	StartTS         uint64  `json:"start_ts"`
	Changefeed      string  `json:"changefeed"`
	FeedDigest      string  `json:"feed_digest"`
	TargetDigest    string  `json:"target_digest"`
	Routes          []Route `json:"routes"`
}

type tableProgress struct {
	Key  string `json:"key"`
	Done bool   `json:"done"`
}

type state struct {
	// Workers commit separate tables concurrently. Serialize changes to the shared state record.
	progressMu      sync.Mutex
	Version         int             `json:"version"`
	Handoff         Handoff         `json:"handoff"`
	Shape           string          `json:"shape"`
	Progress        []tableProgress `json:"progress"`
	Ready           bool            `json:"ready"`
	CreateAttempted bool            `json:"create_attempted,omitempty"`
	NativeGID       string          `json:"native_gid,omitempty"`
}

var bootstrapBucket = []byte("tidb-bootstrap")
var bootstrapRecord = []byte("state")

func stateError(err error, what string) error {
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "TiDB bootstrap: "+what)
}

func openState(path string) (*bbolt.DB, error) {
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, stateError(err, "lock state file")
	}
	return db, nil
}

func loadState(db *bbolt.DB, binding Handoff) (*state, error) {
	var s *state
	if err := db.View(func(tx *bbolt.Tx) error {
		if b := tx.Bucket(bootstrapBucket); b != nil {
			if err := json.Unmarshal(b.Get(bootstrapRecord), &s); err != nil {
				return stateError(err, "decode state")
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if s == nil {
		return nil, nil
	}
	want, err := json.Marshal(binding)
	if err != nil {
		return nil, stateError(err, "encode requested binding")
	}
	have, err := json.Marshal(s.Handoff)
	if err != nil {
		return nil, stateError(err, "encode saved binding")
	}
	expected := len(binding.Routes)
	if binding.IncrementalOnly {
		if !s.Ready {
			return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("incremental admission was not confirmed")
		}
		expected = 0
	}
	if s.Version != 1 || !bytes.Equal(have, want) || s.Shape == "" || len(s.Progress) != expected {
		return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("TiDB bootstrap state is inconsistent with the requested boundary or binding")
	}
	if s.Ready && !s.allTablesDone() {
		return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("TiDB bootstrap handoff contains an incomplete table")
	}
	if s.CreateAttempted && !s.Ready || s.NativeGID != "" && !s.CreateAttempted {
		return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("TiDB native feed state precedes its completed snapshot")
	}
	return s, nil
}

func (s *state) save(db *bbolt.DB) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return stateError(err, "encode state")
	}
	if err := db.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(bootstrapBucket)
		if err != nil {
			return err
		}
		return b.Put(bootstrapRecord, raw)
	}); err != nil {
		return stateError(err, "persist state")
	}
	return nil
}

func (s *state) recordPage(db *bbolt.DB, table int, key string, write func() error) error {
	if err := write(); err != nil {
		return err
	}
	s.progressMu.Lock()
	defer s.progressMu.Unlock()
	s.Progress[table].Key = key
	return s.save(db)
}

func (s *state) completeTable(db *bbolt.DB, table int) error {
	s.progressMu.Lock()
	defer s.progressMu.Unlock()
	s.Progress[table].Done = true
	return s.save(db)
}

func (s *state) allTablesDone() bool {
	for _, progress := range s.Progress {
		if !progress.Done {
			return false
		}
	}
	return true
}

func (s *state) finish(db *bbolt.DB) error {
	if !s.allTablesDone() {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("TiDB bootstrap handoff requires all tables to be complete")
	}
	s.Ready = true
	return s.save(db)
}
