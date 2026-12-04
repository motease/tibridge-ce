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

package greenplum

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
)

// SplitID names a split of the snapshot: a source table, and the content of
// the segment it is read on, -1 for the coordinator.
type SplitID struct {
	Source  string
	Segment int
}

// SplitState is how far the snapshot copied a split: up to the row of the
// chunk key After, of the chunk key columns Columns, or all of it (Done).
type SplitState struct {
	Columns []string `json:"columns,omitempty"`
	After   []string `json:"after,omitempty"`
	Done    bool     `json:"done,omitempty"`
}

// SnapshotProgress keeps the progress of the splits of a snapshot, so that
// a restarted snapshot resumes after it.
type SnapshotProgress interface {
	Load(ctx context.Context) (map[SplitID]SplitState, error)
	Save(ctx context.Context, states map[SplitID]SplitState) error
}

// SnapshotStore keeps the progress of the snapshot in a table of the
// target, next to the checkpoint. A state is saved once the checkpoint
// covers the rows copied up to it.
type SnapshotStore struct {
	db      *sql.DB
	table   string
	applier string
}

// NewSnapshotStore creates the table of the progress when it is missing.
func NewSnapshotStore(ctx context.Context, db *sql.DB, schema, applier string) (*SnapshotStore, error) {
	s := &SnapshotStore{db: db, table: common.QuoteSchema(schema, "external_source_gp_snapshot"), applier: applier}
	if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+s.table+` (
  applier_name VARCHAR(128) NOT NULL,
  source_table VARCHAR(255) NOT NULL,
  segment INT NOT NULL,
  progress TEXT NOT NULL,
  PRIMARY KEY (applier_name, source_table, segment))`); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create the Greenplum snapshot table")
	}
	return s, nil
}

// Load returns the progress of the splits.
func (s *SnapshotStore) Load(ctx context.Context) (map[SplitID]SplitState, error) {
	wrap := func(err error) error {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load the Greenplum snapshot progress")
	}
	rows, err := s.db.QueryContext(ctx, "SELECT source_table, segment, progress FROM "+s.table+" WHERE applier_name = ?", s.applier)
	if err != nil {
		return nil, wrap(err)
	}
	defer rows.Close()
	states := make(map[SplitID]SplitState)
	for rows.Next() {
		var (
			id       SplitID
			progress string
			state    SplitState
		)
		if err := rows.Scan(&id.Source, &id.Segment, &progress); err != nil {
			return nil, wrap(err)
		}
		if err := json.Unmarshal([]byte(progress), &state); err != nil {
			return nil, wrap(err)
		}
		states[id] = state
	}
	if err := rows.Err(); err != nil {
		return nil, wrap(err)
	}
	return states, nil
}

// Save stores the progress of splits.
func (s *SnapshotStore) Save(ctx context.Context, states map[SplitID]SplitState) error {
	wrap := func(err error) error {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save the Greenplum snapshot progress")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return wrap(err)
	}
	defer func() { _ = tx.Rollback() }()
	for id, state := range states {
		progress, err := json.Marshal(state)
		if err != nil {
			return wrap(err)
		}
		if _, err := tx.ExecContext(ctx, "REPLACE INTO "+s.table+" (applier_name, source_table, segment, progress) VALUES (?, ?, ?, ?)",
			s.applier, id.Source, id.Segment, string(progress)); err != nil {
			return wrap(err)
		}
	}
	return wrap(tx.Commit())
}

// Reset removes the progress of a previous capture.
func (s *SnapshotStore) Reset(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM "+s.table+" WHERE applier_name = ?", s.applier)
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "reset the Greenplum snapshot progress")
}
