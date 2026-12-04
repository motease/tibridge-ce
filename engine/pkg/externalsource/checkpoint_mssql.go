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
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

// MSSQLCheckpointStore keeps the checkpoint in a table of a SQL Server
// target, as SQLCheckpointStore does in a MySQL compatible one. Positions
// and sequences are unsigned 64-bit numbers, kept as decimal(20,0).
type MSSQLCheckpointStore struct {
	db     *sql.DB
	name   string
	table  string
	source string
}

var _ TransactionalCheckpointStore = (*MSSQLCheckpointStore)(nil)

func tsqlIdent(name string) string {
	return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
}

func tsqlString(s string) string {
	return "N'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// NewMSSQLCheckpointStore creates the checkpoint schema and table if
// needed; see NewSQLCheckpointStore.
func NewMSSQLCheckpointStore(ctx context.Context, db *sql.DB, schema, table, applierName, sourceID string,
) (*MSSQLCheckpointStore, error) {
	if !identRE.MatchString(schema) || !identRE.MatchString(table) {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("invalid checkpoint schema/table %q.%q", schema, table))
	}
	if applierName == "" || sourceID == "" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("applier name and source id are required")
	}
	s := &MSSQLCheckpointStore{
		db:     db,
		name:   applierName,
		table:  tsqlIdent(schema) + "." + tsqlIdent(table),
		source: sourceID,
	}
	if _, err := db.ExecContext(ctx, "IF SCHEMA_ID("+tsqlString(schema)+") IS NULL EXEC("+
		tsqlString("CREATE SCHEMA "+tsqlIdent(schema))+")"); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create checkpoint schema")
	}
	ddl := "IF OBJECT_ID(" + tsqlString(s.table) + ", N'U') IS NULL CREATE TABLE " + s.table + ` (
  applier_name NVARCHAR(128) NOT NULL PRIMARY KEY,
  source_id NVARCHAR(255) NOT NULL,
  position_file NVARCHAR(255) NOT NULL,
  position_offset DECIMAL(20,0) NOT NULL,
  commit_seq DECIMAL(20,0) NOT NULL,
  source_commit_id NVARCHAR(64) NOT NULL DEFAULT '',
  source_commit_time NVARCHAR(64) NOT NULL DEFAULT '',
  updated_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME()
)`
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create checkpoint table")
	}
	return s, nil
}

// Load implements CheckpointStore.
func (s *MSSQLCheckpointStore) Load(ctx context.Context) (Checkpoint, bool, error) {
	return s.load(ctx, s.db)
}

// LoadTx reads the checkpoint in tx without acquiring an additional row lock.
func (s *MSSQLCheckpointStore) LoadTx(ctx context.Context, tx *sql.Tx) (Checkpoint, bool, error) {
	return s.load(ctx, tx)
}

func (s *MSSQLCheckpointStore) load(ctx context.Context, conn checkpointSQL) (Checkpoint, bool, error) {
	var (
		ckpt           Checkpoint
		source         string
		offset, seqStr string
	)
	err := conn.QueryRowContext(ctx,
		"SELECT source_id, position_file, CAST(position_offset AS NVARCHAR(30)), CAST(commit_seq AS NVARCHAR(30)), "+
			"source_commit_id, source_commit_time FROM "+s.table+" WHERE applier_name = @p1", s.name).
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

// Save implements CheckpointStore; it never moves the checkpoint backwards.
func (s *MSSQLCheckpointStore) Save(ctx context.Context, ckpt Checkpoint) error {
	return s.save(ctx, s.db, ckpt)
}

// SaveTx saves a checkpoint without committing or rolling back tx.
func (s *MSSQLCheckpointStore) SaveTx(ctx context.Context, tx *sql.Tx, ckpt Checkpoint) error {
	return s.save(ctx, tx, ckpt)
}

func (s *MSSQLCheckpointStore) save(ctx context.Context, exec checkpointSQL, ckpt Checkpoint) error {
	const newer = "S.commit_seq >= T.commit_seq"
	_, err := exec.ExecContext(ctx,
		"MERGE INTO "+s.table+" WITH (HOLDLOCK) AS T USING (SELECT @p1 AS applier_name, @p2 AS source_id, "+
			"@p3 AS position_file, CAST(@p4 AS DECIMAL(20,0)) AS position_offset, "+
			"CAST(@p5 AS DECIMAL(20,0)) AS commit_seq, @p6 AS source_commit_id, @p7 AS source_commit_time) AS S "+
			"ON T.applier_name = S.applier_name "+
			"WHEN MATCHED THEN UPDATE SET "+
			"position_file = CASE WHEN "+newer+" THEN S.position_file ELSE T.position_file END, "+
			"position_offset = CASE WHEN "+newer+" THEN S.position_offset ELSE T.position_offset END, "+
			"source_commit_id = CASE WHEN "+newer+" THEN S.source_commit_id ELSE T.source_commit_id END, "+
			"source_commit_time = CASE WHEN "+newer+" THEN S.source_commit_time ELSE T.source_commit_time END, "+
			"commit_seq = CASE WHEN "+newer+" THEN S.commit_seq ELSE T.commit_seq END, updated_at = SYSUTCDATETIME() "+
			"WHEN NOT MATCHED THEN INSERT (applier_name, source_id, position_file, position_offset, commit_seq, "+
			"source_commit_id, source_commit_time) VALUES (S.applier_name, S.source_id, S.position_file, "+
			"S.position_offset, S.commit_seq, S.source_commit_id, S.source_commit_time);",
		s.name, s.source, ckpt.Position.File, strconv.FormatUint(ckpt.Position.Offset, 10),
		strconv.FormatUint(ckpt.CommitSeq, 10), ckpt.SourceCommitID, ckpt.CommitTime)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save checkpoint")
	}
	return nil
}

// Delete removes the checkpoint; see SQLCheckpointStore.Delete.
func (s *MSSQLCheckpointStore) Delete(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM "+s.table+" WHERE applier_name = @p1 AND source_id = @p2", s.name, s.source)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "delete checkpoint for schema recovery")
	}
	return nil
}
