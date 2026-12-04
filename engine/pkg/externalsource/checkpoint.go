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
	"regexp"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/runtimeguard"
)

// CheckpointStore persists the applier checkpoint.
type CheckpointStore interface {
	// Load returns the stored checkpoint; ok is false when none exists.
	Load(ctx context.Context) (ckpt Checkpoint, ok bool, err error)
	// Save replaces the stored checkpoint. It must never move backwards.
	Save(ctx context.Context, ckpt Checkpoint) error
}

// TargetCheckpointStore is a CheckpointStore in the target database, which
// a schema recovery can also clear.
type TargetCheckpointStore interface {
	CheckpointStore
	// Delete removes the checkpoint of the applier.
	Delete(ctx context.Context) error
}

// TransactionalCheckpointStore can read and publish a checkpoint in the
// transaction that commits the corresponding target state. The caller owns it.
type TransactionalCheckpointStore interface {
	TargetCheckpointStore
	LoadTx(ctx context.Context, tx *sql.Tx) (Checkpoint, bool, error)
	SaveTx(ctx context.Context, tx *sql.Tx, ckpt Checkpoint) error
}

type checkpointSQL interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

var _ TransactionalCheckpointStore = (*SQLCheckpointStore)(nil)

var identRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$]{0,63}$`)

// SQLCheckpointStore keeps the checkpoint in a table of the target database,
// next to the replicated data.
type SQLCheckpointStore struct {
	db         *sql.DB
	name       string
	table      string
	source     string
	guardKind  string
	guardTable string
}

// BindSQLCheckpointStore binds a precreated MySQL-compatible checkpoint table.
// It validates identifiers but performs no DDL; Load reports a missing or
// incompatible table. Shared tasks use it to avoid schema metadata lock bursts
// when many independent consumers reconnect together.
func BindSQLCheckpointStore(db *sql.DB, schema, table, applierName, sourceID string) (*SQLCheckpointStore, error) {
	if !identRE.MatchString(schema) || !identRE.MatchString(table) {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("invalid checkpoint schema/table %q.%q", schema, table))
	}
	if applierName == "" || sourceID == "" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("applier name and source id are required")
	}
	return &SQLCheckpointStore{
		db:         db,
		name:       applierName,
		table:      quoteIdent(schema) + "." + quoteIdent(table),
		source:     sourceID,
		guardTable: schema + "." + table,
	}, nil
}

// NewSQLCheckpointStore creates the checkpoint schema/table if needed.
// applierName identifies one applier; sourceID binds the checkpoint to its
// source so that a reconfigured applier cannot resume from another source.
func NewSQLCheckpointStore(ctx context.Context, db *sql.DB, schema, table, applierName, sourceID string) (*SQLCheckpointStore, error) {
	s, err := BindSQLCheckpointStore(db, schema, table, applierName, sourceID)
	if err != nil {
		return nil, err
	}
	if _, err := db.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS "+quoteIdent(schema)); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create checkpoint schema")
	}
	ddl := "CREATE TABLE IF NOT EXISTS " + s.table + ` (
  applier_name VARCHAR(128) NOT NULL PRIMARY KEY,
  source_id VARCHAR(255) NOT NULL,
  position_file VARCHAR(255) NOT NULL,
  position_offset BIGINT UNSIGNED NOT NULL,
  commit_seq BIGINT UNSIGNED NOT NULL,
  source_commit_id VARCHAR(64) NOT NULL DEFAULT '',
  source_commit_time VARCHAR(64) NOT NULL DEFAULT '',
  updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
)`
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create checkpoint table")
	}
	return s, nil
}

// EnableRuntimeGuard protects state writes against runtime DDL. Configure before use.
func (s *SQLCheckpointStore) EnableRuntimeGuard() { s.guardKind = "mysql" }

// EnableOceanBaseRuntimeGuard protects independent cursor updates while the
// operator-maintained OceanBase DDL freeze is active.
func (s *SQLCheckpointStore) EnableOceanBaseRuntimeGuard() { s.guardKind = "oceanbase-frozen" }

// Load implements CheckpointStore.
func (s *SQLCheckpointStore) Load(ctx context.Context) (Checkpoint, bool, error) {
	return s.load(ctx, s.db)
}

// LoadTx reads the checkpoint in tx without acquiring an additional row lock.
func (s *SQLCheckpointStore) LoadTx(ctx context.Context, tx *sql.Tx) (Checkpoint, bool, error) {
	return s.load(ctx, tx)
}

func (s *SQLCheckpointStore) load(ctx context.Context, conn checkpointSQL) (Checkpoint, bool, error) {
	var (
		ckpt   Checkpoint
		source string
	)
	err := conn.QueryRowContext(ctx,
		"SELECT source_id, position_file, position_offset, commit_seq, source_commit_id, source_commit_time FROM "+
			s.table+" WHERE applier_name = ?", s.name).
		Scan(&source, &ckpt.Position.File, &ckpt.Position.Offset, &ckpt.CommitSeq, &ckpt.SourceCommitID, &ckpt.CommitTime)
	if err == sql.ErrNoRows {
		return Checkpoint{}, false, nil
	}
	if err != nil {
		return Checkpoint{}, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load checkpoint")
	}
	if source != s.source {
		return Checkpoint{}, false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("checkpoint of applier %s belongs to source %q, not %q", s.name, source, s.source))
	}
	return ckpt, true, nil
}

// Save implements CheckpointStore. The update is conditional on commit_seq so
// a stale writer can never move the checkpoint backwards.
func (s *SQLCheckpointStore) Save(ctx context.Context, ckpt Checkpoint) error {
	return s.save(ctx, s.db, ckpt)
}

// SaveTx saves a checkpoint without committing or rolling back tx.
func (s *SQLCheckpointStore) SaveTx(ctx context.Context, tx *sql.Tx, ckpt Checkpoint) error {
	return s.save(ctx, tx, ckpt)
}

func (s *SQLCheckpointStore) save(ctx context.Context, exec checkpointSQL, ckpt Checkpoint) error {
	err := execCheckpoint(ctx, exec, s.guardKind, s.guardTable,
		"INSERT INTO "+s.table+
			" (applier_name, source_id, position_file, position_offset, commit_seq, source_commit_id, source_commit_time)"+
			" VALUES (?, ?, ?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE"+
			" position_file = IF(VALUES(commit_seq) >= commit_seq, VALUES(position_file), position_file),"+
			" position_offset = IF(VALUES(commit_seq) >= commit_seq, VALUES(position_offset), position_offset),"+
			" source_commit_id = IF(VALUES(commit_seq) >= commit_seq, VALUES(source_commit_id), source_commit_id),"+
			" source_commit_time = IF(VALUES(commit_seq) >= commit_seq, VALUES(source_commit_time), source_commit_time),"+
			" commit_seq = GREATEST(commit_seq, VALUES(commit_seq))",
		s.name, s.source, ckpt.Position.File, ckpt.Position.Offset, ckpt.CommitSeq, ckpt.SourceCommitID, ckpt.CommitTime)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save checkpoint")
	}
	return nil
}

// Delete removes a checkpoint when a schema recovery has durably recorded its
// intent to take a new snapshot. Normal checkpoint writes remain monotonic.
func (s *SQLCheckpointStore) Delete(ctx context.Context) error {
	err := runtimeguard.Exec(ctx, s.db, s.guardKind, s.guardTable, "DELETE FROM "+s.table+" WHERE applier_name = ? AND source_id = ?", s.name, s.source)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "delete checkpoint for schema recovery")
	}
	return nil
}

// Replace atomically changes checkpoint namespaces after a drained handoff.
// Normal Save stays monotonic. Comparing the entire old checkpoint prevents a
// concurrent/stale handoff from replacing progress made by another writer.
// Unlike Delete followed by Save, interruption can never leave no checkpoint.
func (s *SQLCheckpointStore) Replace(ctx context.Context, previous, next Checkpoint) error {
	result, err := s.db.ExecContext(ctx, "UPDATE "+s.table+
		" SET position_file = ?, position_offset = ?, commit_seq = ?, source_commit_id = ?, source_commit_time = ?"+
		" WHERE applier_name = ? AND source_id = ? AND position_file = ? AND position_offset = ?"+
		" AND commit_seq = ? AND source_commit_id = ? AND source_commit_time = ?",
		next.Position.File, next.Position.Offset, next.CommitSeq, next.SourceCommitID, next.CommitTime,
		s.name, s.source, previous.Position.File, previous.Position.Offset, previous.CommitSeq, previous.SourceCommitID, previous.CommitTime)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "replace drained handoff checkpoint")
	}
	n, err := result.RowsAffected()
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read handoff checkpoint result")
	}
	if n == 1 {
		return nil
	}
	current, found, err := s.Load(ctx)
	if err != nil {
		return err
	}
	if found && current == next {
		return nil
	}
	return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("handoff checkpoint changed before replacement")
}

// execCheckpoint keeps ownership/layout guards in the transaction that writes
// progress, whether that transaction belongs to the caller or the store.
func execCheckpoint(ctx context.Context, exec checkpointSQL, kind, table, query string, args ...any) error {
	if db, ok := exec.(*sql.DB); ok {
		return runtimeguard.Exec(ctx, db, kind, table, query, args...)
	}
	if tx, ok := exec.(*sql.Tx); ok && (kind != "" || runtimeguard.HasTransactionFence(ctx)) {
		if err := runtimeguard.Protect(ctx, tx, kind, []string{table}); err != nil {
			return err
		}
	}
	_, err := exec.ExecContext(ctx, query, args...)
	return err
}
