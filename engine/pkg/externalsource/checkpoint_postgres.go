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

package externalsource

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/runtimeguard"
)

// PostgresCheckpointStore keeps the checkpoint in a table of a PostgreSQL
// target, as SQLCheckpointStore does in a MySQL compatible one. Positions
// and sequences are unsigned 64-bit numbers, kept as numeric(20).
type PostgresCheckpointStore struct {
	db         *sql.DB
	name       string
	table      string
	source     string
	guardKind  string
	guardTable string
}

var _ TransactionalCheckpointStore = (*PostgresCheckpointStore)(nil)

func pgIdent(name string) string {
	return `"` + name + `"`
}

// NewPostgresCheckpointStore creates the checkpoint schema and table if
// needed; see NewSQLCheckpointStore.
func NewPostgresCheckpointStore(ctx context.Context, db *sql.DB, schema, table, applierName, sourceID string,
) (*PostgresCheckpointStore, error) {
	if !identRE.MatchString(schema) || !identRE.MatchString(table) {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("invalid checkpoint schema/table %q.%q", schema, table))
	}
	if applierName == "" || sourceID == "" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("applier name and source id are required")
	}
	s := &PostgresCheckpointStore{
		db:         db,
		name:       applierName,
		table:      pgIdent(schema) + "." + pgIdent(table),
		source:     sourceID,
		guardTable: schema + "." + table,
	}
	if _, err := db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgIdent(schema)); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create checkpoint schema")
	}
	ddl := "CREATE TABLE IF NOT EXISTS " + s.table + ` (
  applier_name VARCHAR(128) NOT NULL PRIMARY KEY,
  source_id VARCHAR(255) NOT NULL,
  position_file VARCHAR(255) NOT NULL,
  position_offset NUMERIC(20) NOT NULL,
  commit_seq NUMERIC(20) NOT NULL,
  source_commit_id VARCHAR(64) NOT NULL DEFAULT '',
  source_commit_time VARCHAR(64) NOT NULL DEFAULT '',
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
)`
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create checkpoint table")
	}
	return s, nil
}

// EnableRuntimeGuard protects state writes against runtime DDL. Configure before use.
func (s *PostgresCheckpointStore) EnableRuntimeGuard() { s.guardKind = "postgres" }

// Load implements CheckpointStore.
func (s *PostgresCheckpointStore) Load(ctx context.Context) (Checkpoint, bool, error) {
	return s.load(ctx, s.db)
}

// LoadTx reads the checkpoint in tx without acquiring an additional row lock.
func (s *PostgresCheckpointStore) LoadTx(ctx context.Context, tx *sql.Tx) (Checkpoint, bool, error) {
	return s.load(ctx, tx)
}

func (s *PostgresCheckpointStore) load(ctx context.Context, conn checkpointSQL) (Checkpoint, bool, error) {
	var (
		ckpt           Checkpoint
		source         string
		offset, seqStr string
	)
	err := conn.QueryRowContext(ctx,
		"SELECT source_id, position_file, position_offset::text, commit_seq::text, source_commit_id, source_commit_time FROM "+
			s.table+" WHERE applier_name = $1", s.name).
		Scan(&source, &ckpt.Position.File, &offset, &seqStr, &ckpt.SourceCommitID, &ckpt.CommitTime)
	if err == sql.ErrNoRows {
		return Checkpoint{}, false, nil
	}
	if err != nil {
		return Checkpoint{}, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load checkpoint")
	}
	if ckpt.Position.Offset, err = strconv.ParseUint(offset, 10, 64); err != nil {
		return Checkpoint{}, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load checkpoint offset")
	}
	if ckpt.CommitSeq, err = strconv.ParseUint(seqStr, 10, 64); err != nil {
		return Checkpoint{}, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load checkpoint sequence")
	}
	if source != s.source {
		return Checkpoint{}, false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("checkpoint of applier %s belongs to source %q, not %q", s.name, source, s.source))
	}
	return ckpt, true, nil
}

// Save implements CheckpointStore; like SQLCheckpointStore.Save it never
// moves the checkpoint backwards.
func (s *PostgresCheckpointStore) Save(ctx context.Context, ckpt Checkpoint) error {
	query, args := s.upsert(ckpt)
	err := runtimeguard.Exec(ctx, s.db, s.guardKind, s.guardTable, query, args...)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save checkpoint")
	}
	return nil
}

// SaveTx saves a checkpoint in the caller's transaction without committing it.
func (s *PostgresCheckpointStore) SaveTx(ctx context.Context, tx *sql.Tx, ckpt Checkpoint) error {
	query, args := s.upsert(ckpt)
	if err := execCheckpoint(ctx, tx, s.guardKind, s.guardTable, query, args...); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save checkpoint")
	}
	return nil
}

// SaveInTransaction shares the caller's protected, synchronous target commit.
// The caller must lock/validate this checkpoint table with the business and
// origin tables before mutations, and must roll back on any returned error.
func (s *PostgresCheckpointStore) SaveInTransaction(ctx context.Context, tx *sql.Tx, ckpt Checkpoint) error {
	query, args := s.upsert(ckpt)
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save transactional checkpoint")
	}
	return nil
}

func (s *PostgresCheckpointStore) upsert(ckpt Checkpoint) (string, []any) {
	const newer = "EXCLUDED.commit_seq >= t.commit_seq"
	return "INSERT INTO " + s.table + " AS t" +
			" (applier_name, source_id, position_file, position_offset, commit_seq, source_commit_id, source_commit_time)" +
			" VALUES ($1, $2, $3, $4::numeric, $5::numeric, $6, $7) ON CONFLICT (applier_name) DO UPDATE SET" +
			" position_file = CASE WHEN " + newer + " THEN EXCLUDED.position_file ELSE t.position_file END," +
			" position_offset = CASE WHEN " + newer + " THEN EXCLUDED.position_offset ELSE t.position_offset END," +
			" source_commit_id = CASE WHEN " + newer + " THEN EXCLUDED.source_commit_id ELSE t.source_commit_id END," +
			" source_commit_time = CASE WHEN " + newer + " THEN EXCLUDED.source_commit_time ELSE t.source_commit_time END," +
			" commit_seq = GREATEST(t.commit_seq, EXCLUDED.commit_seq), updated_at = now()",
		[]any{s.name, s.source, ckpt.Position.File, strconv.FormatUint(ckpt.Position.Offset, 10),
			strconv.FormatUint(ckpt.CommitSeq, 10), ckpt.SourceCommitID, ckpt.CommitTime}
}

// Delete removes the checkpoint; see SQLCheckpointStore.Delete.
func (s *PostgresCheckpointStore) Delete(ctx context.Context) error {
	err := runtimeguard.Exec(ctx, s.db, s.guardKind, s.guardTable, "DELETE FROM "+s.table+" WHERE applier_name = $1 AND source_id = $2", s.name, s.source)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "delete checkpoint for schema recovery")
	}
	return nil
}
