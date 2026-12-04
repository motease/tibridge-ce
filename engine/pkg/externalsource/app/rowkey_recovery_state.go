// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/gob"
	"encoding/hex"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

const rowKeyRecoveryReadBatch = 200

type rowKeyRecoveryState struct {
	ID, Holder, Signature, Phase                       string
	Old, SnapshotStart, SnapshotEnd, Captured, Applied externalsource.Checkpoint
	SamePoint                                          bool
	UpdatedUnix                                        int64
	Revision                                           uint64
	Cursor                                             string // durable position within a content-key migration phase
	OldRows, NewRows, LogRows, Planned, Completed      uint64
}

type rowKeyRecoveryRecord struct {
	ContentToken string // original token, only for a content-key migration plan
	Source       string
	Identity     externalsource.RowKeyIdentity
	Image        externalsource.RowKeyRecoveryImage
	Op           externalsource.OpType
	Eligible     bool
	Txn          *externalsource.Txn
}

type rowKeyRecoveryEntry struct {
	ID     string
	Done   bool
	Record rowKeyRecoveryRecord
}

type rowKeyRecoveryStore struct {
	db          *sql.DB
	o           *Options
	table, rows string
	id, holder  string
}

func newRowKeyRecoveryStore(ctx context.Context, db *sql.DB, o *Options) (*rowKeyRecoveryStore, error) {
	sql := o.TargetSQL()
	s := &rowKeyRecoveryStore{
		db: db, o: o,
		table: sql.Quote(o.CheckpointSchema, "external_source_row_key_recovery"),
		rows:  sql.Quote(o.CheckpointSchema, "external_source_row_key_recovery_rows"),
	}
	if _, err := db.ExecContext(ctx, sql.CreateSchema(o.CheckpointSchema)); err != nil {
		return nil, s.wrap(err, "create recovery schema")
	}
	definition := " (" + s.names("applier_name") + " VARCHAR(128) NOT NULL PRIMARY KEY, " +
		s.names("job_id") + " VARCHAR(64) NOT NULL, " +
		s.names("holder") + " VARCHAR(64) NOT NULL, " +
		s.names("phase") + " VARCHAR(16) NOT NULL, " +
		s.names("payload") + " " + o.target().longTextType() + " NOT NULL)"
	if _, err := db.ExecContext(ctx, sql.CreateTableIfMissing(s.table, definition)); err != nil {
		return nil, s.wrap(err, "create recovery state table")
	}
	definition = " (" + s.names("job_id") + " VARCHAR(64) NOT NULL, " +
		s.names("row_kind") + " VARCHAR(8) NOT NULL, " +
		s.names("object_id") + " VARCHAR(64) NOT NULL, " +
		s.names("row_id") + " VARCHAR(64) NOT NULL, " +
		s.names("content_hash") + " VARCHAR(32) NOT NULL, " +
		s.names("canonical_hash") + " VARCHAR(64) NOT NULL, " +
		s.names("is_done") + " INTEGER NOT NULL, " +
		s.names("payload") + " " + o.target().longTextType() + " NOT NULL, " +
		"PRIMARY KEY (" + s.names("job_id", "row_kind", "object_id", "row_id") + "), " +
		"UNIQUE (" + s.names("job_id", "row_kind", "object_id", "content_hash", "canonical_hash", "is_done", "row_id") + "))"
	if _, err := db.ExecContext(ctx, sql.CreateTableIfMissing(s.rows, definition)); err != nil {
		return nil, s.wrap(err, "create recovery staging table")
	}
	return s, nil
}

func (s *rowKeyRecoveryStore) wrap(err error, operation string) error {
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, operation+" for row identity recovery")
}

func (s *rowKeyRecoveryStore) fail(reason string) error {
	return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery: " + reason)
}

func (s *rowKeyRecoveryStore) names(names ...string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = s.o.TargetSQL().QuoteName(name)
	}
	return strings.Join(quoted, ", ")
}

func (s *rowKeyRecoveryStore) load(ctx context.Context) (rowKeyRecoveryState, bool, error) {
	return s.readState(s.db.QueryRowContext(ctx, s.o.TargetSQL().Rebind(s.stateQuery(false)), s.o.ApplierName))
}

func (s *rowKeyRecoveryStore) loadTx(ctx context.Context, tx *sql.Tx, lock bool) (rowKeyRecoveryState, bool, error) {
	return s.readState(tx.QueryRowContext(ctx, s.o.TargetSQL().Rebind(s.stateQuery(lock)), s.o.ApplierName))
}

func (s *rowKeyRecoveryStore) stateQuery(lock bool) string {
	query := "SELECT " + s.names("job_id", "holder", "phase", "payload") + " FROM " + s.table
	target, isSQL := s.o.target().(sqlTarget)
	if lock && isSQL && target.kind == targetTSQL {
		query += " WITH (UPDLOCK,HOLDLOCK)"
	}
	query += " WHERE " + s.names("applier_name") + " = ?"
	if lock && !(isSQL && target.kind == targetTSQL) {
		query += " FOR UPDATE"
	}
	return query
}

func (s *rowKeyRecoveryStore) readState(row *sql.Row) (rowKeyRecoveryState, bool, error) {
	var state rowKeyRecoveryState
	var id, holder, phase, payload string
	if err := row.Scan(&id, &holder, &phase, &payload); err != nil {
		if err == sql.ErrNoRows {
			return state, false, nil
		}
		return state, false, s.wrap(err, "load recovery state")
	}
	if err := decodeRowKeyRecovery(payload, &state); err != nil {
		return state, false, err
	}
	if state.ID != id || state.Holder != holder || state.Phase != phase || id == "" || holder == "" {
		return state, false, s.fail("state payload does not match its owner")
	}
	if s.id != "" && s.id != id || s.holder != "" && s.holder != holder {
		return state, false, s.fail("worker ownership changed")
	}
	return state, true, nil
}

// State and row mutations share the transaction holding the recovery row lock.
// A resumed worker changes the holder under that lock before it writes batches.
func (s *rowKeyRecoveryStore) putState(ctx context.Context, tx *sql.Tx, state rowKeyRecoveryState, insert bool) error {
	if state.ID == "" || state.Holder == "" || state.Phase == "" || len(state.ID) > 64 || len(state.Holder) > 64 || len(state.Phase) > 16 {
		return s.fail("invalid state owner or phase")
	}
	if state.Revision == ^uint64(0) {
		return s.fail("state revision exhausted")
	}
	state.Revision++
	state.UpdatedUnix = time.Now().Unix()
	payload, err := encodeRowKeyRecovery(state)
	if err != nil {
		return err
	}
	var query string
	var args []any
	if insert {
		query = "INSERT INTO " + s.table + " (" + s.names("applier_name", "job_id", "holder", "phase", "payload") + ") VALUES (?, ?, ?, ?, ?)"
		args = []any{s.o.ApplierName, state.ID, state.Holder, state.Phase, payload}
	} else {
		id, holder := s.id, s.holder
		if id == "" {
			id = state.ID
		}
		if holder == "" {
			holder = state.Holder
		}
		if state.ID != id {
			return s.fail("cannot replace the recovery job")
		}
		query = "UPDATE " + s.table + " SET " + s.names("holder") + " = ?, " + s.names("phase") + " = ?, " + s.names("payload") + " = ? WHERE " +
			s.names("applier_name") + " = ? AND " + s.names("job_id") + " = ? AND " + s.names("holder") + " = ?"
		args = []any{state.Holder, state.Phase, payload, s.o.ApplierName, id, holder}
	}
	result, err := tx.ExecContext(ctx, s.o.TargetSQL().Rebind(query), args...)
	if err != nil {
		return s.wrap(err, "save recovery state")
	}
	return s.changedOne(result, "state owner changed while saving")
}

func (s *rowKeyRecoveryStore) withState(ctx context.Context, change func(*sql.Tx, *rowKeyRecoveryState) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return s.wrap(err, "begin recovery state transaction")
	}
	defer tx.Rollback()
	state, found, err := s.loadTx(ctx, tx, true)
	if err != nil {
		return err
	}
	if !found {
		return s.fail("state is missing")
	}
	if err := change(tx, &state); err != nil {
		return err
	}
	if state.ID != s.id || state.Holder != s.holder {
		return s.fail("worker ownership changed while updating progress")
	}
	if err := s.putState(ctx, tx, state, false); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return s.wrap(err, "commit recovery state transaction")
	}
	return nil
}

func (s *rowKeyRecoveryStore) changedOne(result sql.Result, reason string) error {
	changed, err := result.RowsAffected()
	if err != nil {
		return s.wrap(err, "check recovery state mutation")
	}
	if changed != 1 {
		return s.fail(reason)
	}
	return nil
}

func rowKeyRecoveryCanonical(image externalsource.RowKeyRecoveryImage) (string, error) {
	payload, err := encodeRowKeyRecovery(image.Columns)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:]), nil
}

// Oracle stores the empty string as NULL. These index values are hex IDs or
// hashes when present; the sentinel cannot collide with a nonempty value.
func rowKeyRecoveryIndex(value string) string {
	if value == "" {
		return "-"
	}
	return value
}

func (s *rowKeyRecoveryStore) putRow(ctx context.Context, tx *sql.Tx, kind, object, rowID string, record rowKeyRecoveryRecord) error {
	if s.id == "" || kind == "" || len(kind) > 8 || len(object) > 64 || rowID == "" || len(rowID) > 64 || len(record.Image.Hash) > 32 {
		return s.fail("invalid staging row identity")
	}
	payload, err := encodeRowKeyRecovery(record)
	if err != nil {
		return err
	}
	canonical, err := rowKeyRecoveryCanonical(record.Image)
	if err != nil {
		return err
	}
	query := "INSERT INTO " + s.rows + " (" + s.names("job_id", "row_kind", "object_id", "row_id", "content_hash", "canonical_hash", "is_done", "payload") +
		") VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
	if _, err := tx.ExecContext(ctx, s.o.TargetSQL().Rebind(query), s.id, kind, rowKeyRecoveryIndex(object), rowID, rowKeyRecoveryIndex(record.Image.Hash), canonical, 0, payload); err != nil {
		return s.wrap(err, "insert recovery staging row")
	}
	return nil
}

func (s *rowKeyRecoveryStore) readRows(ctx context.Context, kind, object, cursor string, n int) ([]rowKeyRecoveryEntry, error) {
	return s.readRowBatch(ctx, kind, object, cursor, n, false, "", "")
}

func (s *rowKeyRecoveryStore) pendingRows(ctx context.Context, kind, object, cursor string, n int) ([]rowKeyRecoveryEntry, error) {
	return s.readRowBatch(ctx, kind, object, cursor, n, true, "", "")
}

func (s *rowKeyRecoveryStore) readRowBatch(ctx context.Context, kind, object, cursor string, n int, pending bool, hash, canonical string) ([]rowKeyRecoveryEntry, error) {
	if n <= 0 {
		return nil, s.fail("staging read batch must be positive")
	}
	query := "SELECT " + s.names("row_id", "is_done", "payload") + " FROM " + s.rows + " WHERE " + s.names("job_id") + " = ? AND " +
		s.names("row_kind") + " = ? AND " + s.names("object_id") + " = ?"
	args := []any{s.id, kind, rowKeyRecoveryIndex(object)}
	if cursor != "" {
		query += " AND " + s.names("row_id") + " > ?"
		args = append(args, cursor)
	}
	if pending {
		query += " AND " + s.names("is_done") + " = 0"
	}
	if canonical != "" {
		query += " AND " + s.names("content_hash") + " = ? AND " + s.names("canonical_hash") + " = ?"
		args = append(args, hash, canonical)
	}
	query += " ORDER BY " + s.names("row_id")
	query = s.o.TargetSQL().Rebind(s.o.TargetSQL().FirstRows(query, n))
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, s.wrap(err, "read recovery staging rows")
	}
	defer rows.Close()
	var entries []rowKeyRecoveryEntry
	for rows.Next() {
		var entry rowKeyRecoveryEntry
		var payload string
		if err := rows.Scan(&entry.ID, &entry.Done, &payload); err != nil {
			return nil, s.wrap(err, "scan recovery staging row")
		}
		if err := decodeRowKeyRecovery(payload, &entry.Record); err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, s.wrap(err, "read recovery staging rows")
	}
	return entries, nil
}

func (s *rowKeyRecoveryStore) row(ctx context.Context, kind, object, rowID string) (rowKeyRecoveryRecord, bool, error) {
	var record rowKeyRecoveryRecord
	query := "SELECT " + s.names("payload") + " FROM " + s.rows + " WHERE " + s.names("job_id") + " = ? AND " +
		s.names("row_kind") + " = ? AND " + s.names("object_id") + " = ? AND " + s.names("row_id") + " = ?"
	var payload string
	if err := s.db.QueryRowContext(ctx, s.o.TargetSQL().Rebind(query), s.id, kind, rowKeyRecoveryIndex(object), rowID).Scan(&payload); err != nil {
		if err == sql.ErrNoRows {
			return record, false, nil
		}
		return record, false, s.wrap(err, "read recovery staging row")
	}
	if err := decodeRowKeyRecovery(payload, &record); err != nil {
		return record, false, err
	}
	return record, true, nil
}

func (s *rowKeyRecoveryStore) match(ctx context.Context, object string, image externalsource.RowKeyRecoveryImage) (rowKeyRecoveryEntry, bool, error) {
	canonical, err := rowKeyRecoveryCanonical(image)
	if err != nil {
		return rowKeyRecoveryEntry{}, false, err
	}
	cursor := ""
	for {
		entries, err := s.readRowBatch(ctx, "old", object, cursor, rowKeyRecoveryReadBatch, true, image.Hash, canonical)
		if err != nil {
			return rowKeyRecoveryEntry{}, false, err
		}
		for _, entry := range entries {
			if entry.Record.Eligible && !entry.Record.Identity.Deleted && entry.Record.Image.Hash == image.Hash && slices.Equal(entry.Record.Image.Columns, image.Columns) {
				return entry, true, nil
			}
			cursor = entry.ID
		}
		if len(entries) < rowKeyRecoveryReadBatch {
			return rowKeyRecoveryEntry{}, false, nil
		}
	}
}

func (s *rowKeyRecoveryStore) markRow(ctx context.Context, tx *sql.Tx, kind, object, rowID string) error {
	query := "UPDATE " + s.rows + " SET " + s.names("is_done") + " = 1 WHERE " + s.names("job_id") + " = ? AND " +
		s.names("row_kind") + " = ? AND " + s.names("object_id") + " = ? AND " + s.names("row_id") + " = ? AND " + s.names("is_done") + " = 0"
	result, err := tx.ExecContext(ctx, s.o.TargetSQL().Rebind(query), s.id, kind, rowKeyRecoveryIndex(object), rowID)
	if err != nil {
		return s.wrap(err, "mark recovery staging row")
	}
	return s.changedOne(result, "staging row is missing or already consumed")
}

func (s *rowKeyRecoveryStore) clearRows(ctx context.Context, tx *sql.Tx, kind string) error {
	query := "DELETE FROM " + s.rows + " WHERE " + s.names("job_id") + " = ?"
	args := []any{s.id}
	if kind != "" {
		query += " AND " + s.names("row_kind") + " = ?"
		args = append(args, kind)
	}
	if _, err := tx.ExecContext(ctx, s.o.TargetSQL().Rebind(query), args...); err != nil {
		return s.wrap(err, "clear recovery staging rows")
	}
	return nil
}

func encodeRowKeyRecovery(value any) (string, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(value); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode row identity recovery payload")
	}
	return "rki1:" + base64.StdEncoding.EncodeToString(buf.Bytes()), nil
}

func decodeRowKeyRecovery(payload string, value any) error {
	encoded, ok := strings.CutPrefix(payload, "rki1:")
	if !ok {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("unsupported row identity recovery payload version")
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode row identity recovery payload encoding")
	}
	decoder := gob.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(value); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode row identity recovery payload")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read end of row identity recovery payload")
		}
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery payload contains trailing values")
	}
	return nil
}

// Only a running recovery job installs this callback. Normal writes and
// checkpoints never lock recovery progress or any object metadata.
func (s *rowKeyRecoveryStore) guardWrites(ctx context.Context, tx *sql.Tx) error {
	state, found, err := s.loadTx(ctx, tx, true)
	if err != nil {
		return err
	}
	if !found || state.Phase == "done" {
		return s.fail("recovery writer is no longer active")
	}
	return nil
}
