// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package app

import (
	"context"
	"database/sql"
	"regexp"
	"strings"
	"unicode/utf8"

	dmysql "github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	tidbmysql "github.com/pingcap/tidb/pkg/parser/mysql"
)

const (
	oracleDictionaryMode   = "online"
	oracleDictionaryTable  = "external_source_oracle_dictionary"
	oracleDictionaryDBRead = "SELECT DBID, RESETLOGS_CHANGE#, DATABASE_ROLE, OPEN_MODE, LOG_MODE, CDB," +
		" TO_NUMBER(SYS_CONTEXT('USERENV','CON_ID')) FROM V$DATABASE"
	oracleDictionaryPDBRead = "SELECT NAME, CON_ID, RAWTOHEX(GUID), OPEN_MODE FROM V$PDBS WHERE NAME = :1 AND CON_ID > 2" +
		" AND NAME = SYS_CONTEXT('USERENV','CON_NAME') AND CON_ID = TO_NUMBER(SYS_CONTEXT('USERENV','CON_ID'))"
)

var (
	oracleDictionaryPDBName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_$#]{0,127}$`)
	oracleDictionaryPDBGUID = regexp.MustCompile(`^[A-F0-9]{32}$`)
)

type oracleDictionaryIdentity struct {
	dbid      uint64
	resetlogs uint64
	pdbName   string
	pdbID     uint64
	pdbGUID   string
}

func (i oracleDictionaryIdentity) valid() bool {
	if i.dbid == 0 || i.resetlogs == 0 {
		return false
	}
	if i.pdbName == "" {
		return i.pdbID == 0 && i.pdbGUID == ""
	}
	return i.pdbID > 2 && oracleDictionaryPDBName.MatchString(i.pdbName) && i.pdbName == strings.ToUpper(i.pdbName) &&
		oracleDictionaryPDBGUID.MatchString(i.pdbGUID) && i.pdbGUID != "00000000000000000000000000000000"
}

// readOracleDictionaryIdentity reads real source properties instead of trusting
// the configured service or database names. Callers provide a short-lived
// source pool because the PDB check deliberately changes session state.
func readOracleDictionaryIdentity(ctx context.Context, db *sql.DB, pdb string) (oracleDictionaryIdentity, error) {
	var id oracleDictionaryIdentity
	if pdb != "" && !oracleDictionaryPDBName.MatchString(pdb) {
		return id, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid managed Oracle PDB identifier")
	}
	pdb = strings.ToUpper(pdb)
	if pdb == "CDB$ROOT" || pdb == "PDB$SEED" {
		return id, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("managed Oracle capture requires an ordinary user PDB")
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return id, classifyOracleIdentityError(err, "open session for managed Oracle identity")
	}
	defer conn.Close()
	var role, openMode, logMode, cdb string
	var container uint64
	if err := conn.QueryRowContext(ctx, oracleDictionaryDBRead).Scan(
		&id.dbid, &id.resetlogs, &role, &openMode, &logMode, &cdb, &container,
	); err != nil {
		return id, classifyOracleIdentityError(err, "read managed Oracle database identity")
	}
	if !id.valid() || role != "PRIMARY" || openMode != "READ WRITE" || logMode != "ARCHIVELOG" {
		return id, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"managed Oracle online dictionary requires an identified ARCHIVELOG primary open READ WRITE")
	}
	if pdb == "" && cdb == "NO" && container == 0 {
		return id, nil
	}
	if pdb == "" || cdb != "YES" || container != 1 {
		return id, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"managed Oracle capture from a CDB requires its root service and an explicit PDB")
	}
	// The allowlist above excludes quoting characters and SQL separators.
	if _, err := conn.ExecContext(ctx, `ALTER SESSION SET CONTAINER = "`+pdb+`"`); err != nil {
		return id, classifyOracleIdentityError(err, "switch to managed Oracle PDB")
	}
	if err := conn.QueryRowContext(ctx, oracleDictionaryPDBRead, pdb).Scan(&id.pdbName, &id.pdbID, &id.pdbGUID, &openMode); err != nil {
		if err == sql.ErrNoRows {
			return id, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("managed Oracle PDB is not visible in its own session")
		}
		return id, classifyOracleIdentityError(err, "read managed Oracle PDB identity")
	}
	if id.pdbName != pdb || openMode != "READ WRITE" || !id.valid() {
		return id, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("managed Oracle PDB identity is incomplete or the PDB is not open READ WRITE")
	}
	return id, nil
}

type oracleDictionaryStore struct {
	db         *sql.DB
	checkpoint *externalsource.SQLCheckpointStore
	schema     string
	table      string
	progress   string
	applier    string
	source     string
}

func newOracleDictionaryStore(o *Options, db *sql.DB) (*oracleDictionaryStore, error) {
	if !o.target().mysql() {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("managed Oracle dictionary state requires a MySQL-compatible checkpoint target")
	}
	checkpoint, err := externalsource.BindSQLCheckpointStore(db, o.CheckpointSchema, o.CheckpointTable, o.ApplierName, o.SourceID)
	if err != nil {
		return nil, err
	}
	t := mysqlTarget{}
	progress := newTargetSnapshotProgress(db, t, o.CheckpointSchema, o.ApplierName)
	return &oracleDictionaryStore{
		db: db, checkpoint: checkpoint, schema: o.CheckpointSchema,
		table: t.quote(o.CheckpointSchema, oracleDictionaryTable), progress: progress.table,
		applier: o.ApplierName, source: o.SourceID,
	}, nil
}

func oracleDictionaryMySQLError(err error, code uint16) bool {
	var mysqlErr *dmysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == code
}

func oracleDictionaryTableMissing(err error) bool {
	return oracleDictionaryMySQLError(err, tidbmysql.ErrNoSuchTable) || oracleDictionaryMySQLError(err, tidbmysql.ErrBadDB)
}

// hasMarker checks whether another mode owns this applier. Ordinary tasks
// need read access only to the marker key.
func (s *oracleDictionaryStore) hasMarker(ctx context.Context) (bool, error) {
	var applier string
	err := s.db.QueryRowContext(ctx, "SELECT applier_name FROM "+s.table+" WHERE applier_name = ?", s.applier).Scan(&applier)
	if err == sql.ErrNoRows || oracleDictionaryTableMissing(err) {
		return false, nil
	}
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read managed Oracle dictionary marker")
	}
	return true, nil
}

// load reads without creating any target tables. Only a missing database,
// table, or row is treated as absence.
func (s *oracleDictionaryStore) load(ctx context.Context) (oracleDictionaryIdentity, bool, error) {
	var id oracleDictionaryIdentity
	var applier, source, mode string
	err := s.db.QueryRowContext(ctx, "SELECT applier_name, source_id, oracle_dbid, resetlogs_change, pdb_name, pdb_con_id, pdb_guid, dictionary_mode FROM "+
		s.table+" WHERE applier_name = ?", s.applier).Scan(
		&applier, &source, &id.dbid, &id.resetlogs, &id.pdbName, &id.pdbID, &id.pdbGUID, &mode)
	if err == sql.ErrNoRows || oracleDictionaryTableMissing(err) {
		return oracleDictionaryIdentity{}, false, nil
	}
	if err != nil {
		return oracleDictionaryIdentity{}, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read managed Oracle dictionary state")
	}
	if applier != s.applier || source != s.source || mode != oracleDictionaryMode || !id.valid() {
		return oracleDictionaryIdentity{}, false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"managed Oracle dictionary state has a different task, source, mode, or incomplete identity")
	}
	return id, true, nil
}

func (s *oracleDictionaryStore) checkpointExists(ctx context.Context) (bool, error) {
	_, found, err := s.checkpoint.Load(ctx)
	if oracleDictionaryTableMissing(err) {
		return false, nil
	}
	return found, err
}

// legacyProgress detects state that predates registration. Snapshot or
// handoff intent can outlive an interrupted launch without a checkpoint.
func (s *oracleDictionaryStore) legacyProgress(ctx context.Context) (bool, error) {
	if found, err := s.checkpointExists(ctx); found || err != nil {
		return found, err
	}
	t := mysqlTarget{}
	for _, table := range []string{s.progress, t.quote(s.schema, "external_source_watermarks")} {
		var exists int
		err := s.db.QueryRowContext(ctx, "SELECT 1 FROM "+table+" WHERE applier_name = ? LIMIT 1", s.applier).Scan(&exists)
		if err == sql.ErrNoRows || oracleDictionaryTableMissing(err) {
			continue
		}
		if err != nil {
			return false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read pre-existing Oracle snapshot or handoff state")
		}
		return true, nil
	}
	return false, nil
}

func checkOracleDictionaryIdentity(actual, requested oracleDictionaryIdentity) error {
	if actual != requested {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"managed Oracle dictionary source DBID, RESETLOGS or PDB identity changed; restore the original source or start a new task")
	}
	return nil
}

// bind records a new generation once. Existing state is validated rather than
// rewritten, and a concurrent insert must read back the same identity.
func (s *oracleDictionaryStore) bind(ctx context.Context, requested oracleDictionaryIdentity) error {
	if !requested.valid() {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("managed Oracle dictionary requires a complete source identity")
	}
	if !utf8.ValidString(s.applier) || utf8.RuneCountInString(s.applier) > 128 || strings.TrimSpace(s.applier) != s.applier ||
		!utf8.ValidString(s.source) || utf8.RuneCountInString(s.source) > 255 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("managed Oracle dictionary requires an applier name and source id that fit the checkpoint schema")
	}
	if stored, found, err := s.load(ctx); found || err != nil {
		if err != nil {
			return err
		}
		if _, err := s.checkpointExists(ctx); err != nil {
			return err
		}
		return checkOracleDictionaryIdentity(stored, requested)
	}
	legacy, err := s.legacyProgress(ctx)
	if err != nil {
		return err
	}
	if legacy {
		// A concurrent managed registration may already have begun making
		// progress. Adopt only the same immutable marker, never bare progress.
		stored, found, err := s.load(ctx)
		if err != nil {
			return err
		}
		if !found {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"existing Oracle checkpoint, snapshot progress or handoff cannot adopt managed dictionary state; start a new task")
		}
		return checkOracleDictionaryIdentity(stored, requested)
	}
	t := mysqlTarget{}
	if _, err := s.db.ExecContext(ctx, t.createSchema(s.schema)); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create managed Oracle dictionary schema")
	}
	if _, err := s.db.ExecContext(ctx, t.createTableIfMissing(s.table, ` (
  applier_name VARCHAR(128) NOT NULL PRIMARY KEY,
  source_id VARCHAR(255) NOT NULL,
  oracle_dbid BIGINT UNSIGNED NOT NULL,
  resetlogs_change BIGINT UNSIGNED NOT NULL,
  pdb_name VARCHAR(128) NOT NULL,
  pdb_con_id BIGINT UNSIGNED NOT NULL,
  pdb_guid VARCHAR(32) NOT NULL,
  dictionary_mode VARCHAR(16) NOT NULL
) ENGINE=InnoDB`)); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create managed Oracle dictionary table")
	}
	// Plain INSERT only. INSERT IGNORE would also suppress invalid inputs,
	// and an upsert would let a changed identity overwrite the initial pin.
	_, err = s.db.ExecContext(ctx, "INSERT INTO "+s.table+
		" (applier_name, source_id, oracle_dbid, resetlogs_change, pdb_name, pdb_con_id, pdb_guid, dictionary_mode) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
		s.applier, s.source, requested.dbid, requested.resetlogs, requested.pdbName, requested.pdbID, requested.pdbGUID, oracleDictionaryMode)
	if err != nil && !oracleDictionaryMySQLError(err, tidbmysql.ErrDupEntry) {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "insert managed Oracle dictionary state")
	}
	stored, found, err := s.load(ctx)
	if err != nil {
		return err
	}
	if !found {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("managed Oracle dictionary state is missing after insert")
	}
	if _, err := s.checkpointExists(ctx); err != nil {
		return err
	}
	return checkOracleDictionaryIdentity(stored, requested)
}
