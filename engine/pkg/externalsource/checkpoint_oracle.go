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
	"github.com/pingcap/ticdc/pkg/externalsource/runtimeguard"
)

// OracleCheckpointStore keeps the checkpoint in a table of an Oracle,
// Dameng or YashanDB target, as SQLCheckpointStore does in a MySQL
// compatible one. An Oracle schema is a user, which the operator creates.
// They store an empty string as NULL, so the text columns other than the
// keys are nullable.
type OracleCheckpointStore struct {
	db                *sql.DB
	name              string
	table             string
	source            string
	transactionalSave bool
	// bind spells the n-th bind marker: :n, or ? on YashanDB.
	bind func(n int) string
}

var _ TransactionalCheckpointStore = (*OracleCheckpointStore)(nil)

func oracleIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// NewOracleCheckpointStore creates the checkpoint table if needed; see
// NewSQLCheckpointStore. schemaSQL creates the schema, or checks that the
// Oracle user exists; bind spells the bind markers of the target.
func NewOracleCheckpointStore(ctx context.Context, db *sql.DB, schemaSQL, schema, table, applierName, sourceID string,
	bind func(n int) string,
) (*OracleCheckpointStore, error) {
	if !identRE.MatchString(schema) || !identRE.MatchString(table) {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("invalid checkpoint schema/table %q.%q", schema, table))
	}
	if applierName == "" || sourceID == "" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("applier name and source id are required")
	}
	if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
		// YashanDB numbers the errors of a block from 50000.
		if strings.Contains(err.Error(), "ORA-20001") || strings.Contains(err.Error(), "YAS-50001") {
			// the Oracle user of the schema does not exist: no retry
			// creates it
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"checkpoint schema %s is not an Oracle user; create the user or give --checkpoint-schema", schema))
		}
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create checkpoint schema "+schema)
	}
	s := &OracleCheckpointStore{
		db:     db,
		name:   applierName,
		table:  oracleIdent(schema) + "." + oracleIdent(table),
		source: sourceID,
		bind:   bind,
	}
	ddl := "CREATE TABLE " + s.table + ` (
  applier_name VARCHAR2(128) NOT NULL PRIMARY KEY,
  source_id VARCHAR2(255) NOT NULL,
  position_file VARCHAR2(255),
  position_offset NUMBER(20) NOT NULL,
  commit_seq NUMBER(20) NOT NULL,
  source_commit_id VARCHAR2(64),
  source_commit_time VARCHAR2(64),
  updated_at TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL
)`
	// ORA-00955, Dameng -2124 or YashanDB 2013: the name is used.
	if _, err := db.ExecContext(ctx, "BEGIN EXECUTE IMMEDIATE '"+strings.ReplaceAll(ddl, "'", "''")+
		"'; EXCEPTION WHEN OTHERS THEN IF SQLCODE NOT IN (-955, -2124, 2013) THEN RAISE; END IF; END;"); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create checkpoint table")
	}
	return s, nil
}

// Load implements CheckpointStore.
func (s *OracleCheckpointStore) Load(ctx context.Context) (Checkpoint, bool, error) {
	return s.load(ctx, s.db)
}

// LoadTx reads the checkpoint in tx without acquiring an additional row lock.
func (s *OracleCheckpointStore) LoadTx(ctx context.Context, tx *sql.Tx) (Checkpoint, bool, error) {
	return s.load(ctx, tx)
}

func (s *OracleCheckpointStore) load(ctx context.Context, conn checkpointSQL) (Checkpoint, bool, error) {
	var (
		ckpt                     Checkpoint
		source, offset, seqStr   string
		file, commitID, commitAt sql.NullString
	)
	err := conn.QueryRowContext(ctx,
		"SELECT source_id, position_file, TO_CHAR(position_offset), TO_CHAR(commit_seq), "+
			"source_commit_id, source_commit_time FROM "+s.table+" WHERE applier_name = "+s.bind(1), s.name).
		Scan(&source, &file, &offset, &seqStr, &commitID, &commitAt)
	if err == sql.ErrNoRows {
		return Checkpoint{}, false, nil
	}
	if err != nil {
		return Checkpoint{}, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load checkpoint")
	}
	ckpt.Position.File, ckpt.SourceCommitID, ckpt.CommitTime = file.String, commitID.String, commitAt.String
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

// EnableTransactionalSave separates a relay checkpoint statement failure from
// an uncertain COMMIT. Configure it before starting the replay worker.
func (s *OracleCheckpointStore) EnableTransactionalSave() { s.transactionalSave = true }

// Save implements CheckpointStore; it never moves the checkpoint backwards.
func (s *OracleCheckpointStore) Save(ctx context.Context, ckpt Checkpoint) error {
	kind := ""
	if s.transactionalSave {
		kind = "oracle"
	}
	return s.save(ctx, s.db, kind, ckpt)
}

// SaveTx saves a checkpoint without committing or rolling back tx.
func (s *OracleCheckpointStore) SaveTx(ctx context.Context, tx *sql.Tx, ckpt Checkpoint) error {
	return s.save(ctx, tx, "", ckpt)
}

func (s *OracleCheckpointStore) save(ctx context.Context, exec checkpointSQL, kind string, ckpt Checkpoint) error {
	const newer = "S.commit_seq >= T.commit_seq"
	err := execCheckpoint(ctx, exec, kind, s.table,
		"MERGE INTO "+s.table+" T USING (SELECT CAST("+s.bind(1)+" AS VARCHAR2(128)) AS applier_name, "+
			"CAST("+s.bind(2)+" AS VARCHAR2(255)) AS source_id, CAST("+s.bind(3)+" AS VARCHAR2(255)) AS position_file, "+
			"TO_NUMBER("+s.bind(4)+") AS position_offset, TO_NUMBER("+s.bind(5)+") AS commit_seq, "+
			"CAST("+s.bind(6)+" AS VARCHAR2(64)) AS source_commit_id, CAST("+s.bind(7)+" AS VARCHAR2(64)) AS source_commit_time FROM DUAL) S "+
			"ON (T.applier_name = S.applier_name) "+
			"WHEN MATCHED THEN UPDATE SET "+
			"position_file = CASE WHEN "+newer+" THEN S.position_file ELSE T.position_file END, "+
			"position_offset = CASE WHEN "+newer+" THEN S.position_offset ELSE T.position_offset END, "+
			"source_commit_id = CASE WHEN "+newer+" THEN S.source_commit_id ELSE T.source_commit_id END, "+
			"source_commit_time = CASE WHEN "+newer+" THEN S.source_commit_time ELSE T.source_commit_time END, "+
			"commit_seq = CASE WHEN "+newer+" THEN S.commit_seq ELSE T.commit_seq END, updated_at = SYSTIMESTAMP "+
			"WHEN NOT MATCHED THEN INSERT (applier_name, source_id, position_file, position_offset, commit_seq, "+
			"source_commit_id, source_commit_time) VALUES (S.applier_name, S.source_id, S.position_file, "+
			"S.position_offset, S.commit_seq, S.source_commit_id, S.source_commit_time)",
		s.name, s.source, ckpt.Position.File, strconv.FormatUint(ckpt.Position.Offset, 10),
		strconv.FormatUint(ckpt.CommitSeq, 10), ckpt.SourceCommitID, ckpt.CommitTime)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save checkpoint")
	}
	return nil
}

// Delete removes the checkpoint; see SQLCheckpointStore.Delete.
func (s *OracleCheckpointStore) Delete(ctx context.Context) error {
	err := runtimeguard.Exec(ctx, s.db, "", s.table, "DELETE FROM "+s.table+" WHERE applier_name = "+s.bind(1)+" AND source_id = "+s.bind(2), s.name, s.source)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "delete checkpoint for schema recovery")
	}
	return nil
}
