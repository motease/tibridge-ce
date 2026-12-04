// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package app

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	dmysql "github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	tidbmysql "github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/require"
)

const (
	dictionaryTestMarker = "SELECT applier_name, source_id, oracle_dbid, resetlogs_change, pdb_name, pdb_con_id, pdb_guid, dictionary_mode" +
		" FROM `ce`.`external_source_oracle_dictionary` WHERE applier_name = ?"
	dictionaryTestPresence   = "SELECT applier_name FROM `ce`.`external_source_oracle_dictionary` WHERE applier_name = ?"
	dictionaryTestCheckpoint = "SELECT source_id, position_file, position_offset, commit_seq, source_commit_id, source_commit_time" +
		" FROM `ce`.`external_source_checkpoint` WHERE applier_name = ?"
	dictionaryTestProgress = "SELECT 1 FROM `ce`.`external_source_snapshot_progress` WHERE applier_name = ? LIMIT 1"
	dictionaryTestHandoff  = "SELECT 1 FROM `ce`.`external_source_watermarks` WHERE applier_name = ? LIMIT 1"
	dictionaryTestInsert   = "INSERT INTO `ce`.`external_source_oracle_dictionary`" +
		" (applier_name, source_id, oracle_dbid, resetlogs_change, pdb_name, pdb_con_id, pdb_guid, dictionary_mode) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
)

var dictionaryTestIdentity = oracleDictionaryIdentity{
	dbid: 42, resetlogs: 900, pdbName: "FREEPDB1", pdbID: 3, pdbGUID: "0102030405060708090A0B0C0D0E0F10",
}

func dictionaryTestSQL(t *testing.T) (*sql.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return db, mock
}

func dictionaryTestStore(t *testing.T) (*oracleDictionaryStore, sqlmock.Sqlmock) {
	t.Helper()
	db, mock := dictionaryTestSQL(t)
	store, err := newOracleDictionaryStore(&Options{
		SinkURI: "tidb://example.invalid:4000", ApplierName: "task", SourceID: "source",
		CheckpointSchema: "ce", CheckpointTable: "external_source_checkpoint",
	}, db)
	require.NoError(t, err)
	return store, mock
}

func dictionaryRows(id oracleDictionaryIdentity, source, mode string) *sqlmock.Rows {
	return sqlmock.NewRows([]string{
		"applier_name", "source_id", "oracle_dbid", "resetlogs_change", "pdb_name", "pdb_con_id", "pdb_guid", "dictionary_mode",
	}).AddRow("task", source, id.dbid, id.resetlogs, id.pdbName, id.pdbID, id.pdbGUID, mode)
}

func dictionaryCheckpointRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"source_id", "position_file", "position_offset", "commit_seq", "source_commit_id", "source_commit_time"})
}

func dictionaryRead(mock sqlmock.Sqlmock, sql string) *sqlmock.ExpectedQuery {
	return mock.ExpectQuery("^" + regexp.QuoteMeta(sql) + "$").WithArgs("task")
}

func TestReadManagedOracleDictionaryIdentity(t *testing.T) {
	root := []driver.Value{42, 900, "PRIMARY", "READ WRITE", "ARCHIVELOG", "YES", 1}
	standalone := []driver.Value{42, 900, "PRIMARY", "READ WRITE", "ARCHIVELOG", "NO", 0}
	pdb := []driver.Value{"FREEPDB1", 3, dictionaryTestIdentity.pdbGUID, "READ WRITE"}
	for _, test := range []struct {
		name    string
		wantPDB string
		root    []driver.Value
		pdb     []driver.Value
		want    oracleDictionaryIdentity
		err     string
	}{
		{name: "writable PDB", wantPDB: "freepdb1", root: root, pdb: pdb, want: dictionaryTestIdentity},
		{name: "writable standalone", root: standalone, want: oracleDictionaryIdentity{dbid: 42, resetlogs: 900}},
		{name: "standby", wantPDB: "FREEPDB1", root: []driver.Value{42, 900, "PHYSICAL STANDBY", "READ ONLY", "ARCHIVELOG", "YES", 1}, err: "ARCHIVELOG primary"},
		{name: "non archived", root: []driver.Value{42, 900, "PRIMARY", "READ WRITE", "NOARCHIVELOG", "NO", 0}, err: "ARCHIVELOG primary"},
		{name: "unbound incarnation", root: []driver.Value{42, 0, "PRIMARY", "READ WRITE", "ARCHIVELOG", "NO", 0}, err: "identified ARCHIVELOG primary"},
		{name: "root requires explicit PDB", root: root, err: "explicit PDB"},
		{name: "direct PDB is not root", wantPDB: "FREEPDB1", root: []driver.Value{42, 900, "PRIMARY", "READ WRITE", "ARCHIVELOG", "YES", 3}, err: "root service"},
		{name: "wrong live PDB", wantPDB: "FREEPDB1", root: root, pdb: []driver.Value{"OTHER", 3, dictionaryTestIdentity.pdbGUID, "READ WRITE"}, err: "PDB identity is incomplete"},
		{name: "read only PDB", wantPDB: "FREEPDB1", root: root, pdb: []driver.Value{"FREEPDB1", 3, dictionaryTestIdentity.pdbGUID, "READ ONLY"}, err: "PDB is not open READ WRITE"},
		{name: "zero GUID", wantPDB: "FREEPDB1", root: root, pdb: []driver.Value{"FREEPDB1", 3, "00000000000000000000000000000000", "READ WRITE"}, err: "PDB identity is incomplete"},
		{name: "invalid identifier", wantPDB: `FREE";--`, err: "invalid managed Oracle PDB identifier"},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, mock := dictionaryTestSQL(t)
			if test.root != nil {
				mock.ExpectQuery("^" + regexp.QuoteMeta(oracleDictionaryDBRead) + "$").
					WillReturnRows(sqlmock.NewRows([]string{"DBID", "RESETLOGS_CHANGE#", "DATABASE_ROLE", "OPEN_MODE", "LOG_MODE", "CDB", "CON_ID"}).AddRow(test.root...))
			}
			if test.pdb != nil {
				mock.ExpectExec(`^ALTER SESSION SET CONTAINER = "FREEPDB1"$`).WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectQuery("^" + regexp.QuoteMeta(oracleDictionaryPDBRead) + "$").WithArgs("FREEPDB1").
					WillReturnRows(sqlmock.NewRows([]string{"NAME", "CON_ID", "GUID", "OPEN_MODE"}).AddRow(test.pdb...))
			}
			got, err := readOracleDictionaryIdentity(context.Background(), db, test.wantPDB)
			if test.err != "" {
				require.ErrorIs(t, err, errors.ErrExternalSourceInvalidConfig)
				require.ErrorContains(t, err, test.err)
			} else {
				require.NoError(t, err)
				require.Equal(t, test.want, got)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

type disconnectedDictionaryConnector struct{}

func (disconnectedDictionaryConnector) Connect(context.Context) (driver.Conn, error) {
	return nil, io.EOF
}
func (disconnectedDictionaryConnector) Driver() driver.Driver { return nil }

func TestManagedOracleDictionaryIdentityRetriesTransport(t *testing.T) {
	disconnected := sql.OpenDB(disconnectedDictionaryConnector{})
	t.Cleanup(func() { disconnected.Close() })
	db, mock := dictionaryTestSQL(t)
	rootQuery := "^" + regexp.QuoteMeta(oracleDictionaryDBRead) + "$"
	pdbQuery := "^" + regexp.QuoteMeta(oracleDictionaryPDBRead) + "$"
	const switchPDB = `^ALTER SESSION SET CONTAINER = "FREEPDB1"$`
	rootRows := func() *sqlmock.Rows {
		return sqlmock.NewRows([]string{"DBID", "RESETLOGS_CHANGE#", "DATABASE_ROLE", "OPEN_MODE", "LOG_MODE", "CDB", "CON_ID"}).
			AddRow(42, 900, "PRIMARY", "READ WRITE", "ARCHIVELOG", "YES", 1)
	}
	mock.ExpectQuery(rootQuery).WillReturnError(io.ErrUnexpectedEOF)
	mock.ExpectQuery(rootQuery).WillReturnRows(rootRows())
	mock.ExpectExec(switchPDB).WillReturnError(network.NewOracleError(3113))
	mock.ExpectQuery(rootQuery).WillReturnRows(rootRows())
	mock.ExpectExec(switchPDB).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(pdbQuery).WithArgs("FREEPDB1").WillReturnError(io.EOF)
	mock.ExpectQuery(rootQuery).WillReturnRows(rootRows())
	mock.ExpectExec(switchPDB).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(pdbQuery).WithArgs("FREEPDB1").WillReturnRows(sqlmock.NewRows([]string{"NAME", "CON_ID", "GUID", "OPEN_MODE"}).
		AddRow("FREEPDB1", 3, dictionaryTestIdentity.pdbGUID, "READ WRITE"))

	actions := []string{
		"open session for managed Oracle identity", "read managed Oracle database identity",
		"switch to managed Oracle PDB", "read managed Oracle PDB identity",
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	attempts := 0
	err := externalsource.Supervise(ctx, externalsource.SupervisorConfig{
		Name: "managed-oracle-identity-test", MinBackoff: time.Millisecond, MaxBackoff: time.Millisecond,
	}, func(ctx context.Context) (bool, error) {
		attempt := attempts
		attempts++
		source := db
		if attempt == 0 {
			source = disconnected
		}
		got, err := readOracleDictionaryIdentity(ctx, source, "FREEPDB1")
		if attempt < len(actions) {
			require.ErrorIs(t, err, errors.ErrExternalSourceCapture)
			require.ErrorContains(t, err, actions[attempt])
		} else {
			require.NoError(t, err)
			require.Equal(t, dictionaryTestIdentity, got)
			cancel()
		}
		return false, err
	})
	require.NoError(t, err)
	require.Equal(t, len(actions)+1, attempts)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestManagedOracleDictionaryIdentityStopsOnPermissionError(t *testing.T) {
	db, mock := dictionaryTestSQL(t)
	mock.ExpectQuery("^" + regexp.QuoteMeta(oracleDictionaryDBRead) + "$").WillReturnError(network.NewOracleError(1031))
	_, err := readOracleDictionaryIdentity(context.Background(), db, "FREEPDB1")
	require.ErrorIs(t, err, errors.ErrExternalSourceInvalidConfig)
	require.Equal(t, externalsource.Fatal, externalsource.Classify(err))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestOracleDictionaryLoadDoesNotCreateTargetState(t *testing.T) {
	for _, test := range []struct {
		name  string
		rows  *sqlmock.Rows
		cause error
		found bool
		err   string
	}{
		{name: "missing table", cause: &dmysql.MySQLError{Number: tidbmysql.ErrNoSuchTable}},
		{name: "missing schema", cause: &dmysql.MySQLError{Number: tidbmysql.ErrBadDB}},
		{name: "missing row", rows: sqlmock.NewRows([]string{"applier_name"})},
		{name: "verified marker", rows: dictionaryRows(dictionaryTestIdentity, "source", "online"), found: true},
		{name: "different source", rows: dictionaryRows(dictionaryTestIdentity, "another", "online"), err: "different task, source, mode"},
		{name: "different mode", rows: dictionaryRows(dictionaryTestIdentity, "source", "none"), err: "different task, source, mode"},
		{name: "permission denied", cause: &dmysql.MySQLError{Number: tidbmysql.ErrTableaccessDenied}, err: "read managed Oracle dictionary state"},
	} {
		t.Run(test.name, func(t *testing.T) {
			store, mock := dictionaryTestStore(t)
			query := dictionaryRead(mock, dictionaryTestMarker)
			if test.cause != nil {
				query.WillReturnError(test.cause)
			} else {
				query.WillReturnRows(test.rows)
			}
			id, found, err := store.load(context.Background())
			require.Equal(t, test.found, found)
			if test.err != "" {
				require.ErrorContains(t, err, test.err)
			} else {
				require.NoError(t, err)
			}
			if found {
				require.Equal(t, dictionaryTestIdentity, id)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestOracleDictionaryOrdinaryAdmission(t *testing.T) {
	for _, test := range []struct {
		name       string
		sink       string
		rows       *sqlmock.Rows
		cause      error
		wantError  string
		wantRepair bool
	}{
		{name: "unbound TiDB task", sink: "tidb", rows: sqlmock.NewRows([]string{"applier_name"})},
		{name: "first MySQL task without a schema", sink: "mysql", cause: &dmysql.MySQLError{Number: tidbmysql.ErrBadDB}},
		{name: "legacy MySQL task without the table", sink: "mysql", cause: &dmysql.MySQLError{Number: tidbmysql.ErrNoSuchTable}},
		{name: "same applier marker", sink: "tidb", rows: sqlmock.NewRows([]string{"applier_name"}).AddRow("task"),
			wantError: "this applier owns a managed Oracle dictionary generation", wantRepair: true},
		{name: "collated applier marker", sink: "mysql", rows: sqlmock.NewRows([]string{"applier_name"}).AddRow("Task"),
			wantError: "this applier owns a managed Oracle dictionary generation", wantRepair: true},
		{name: "table privilege denied", sink: "mysql", cause: &dmysql.MySQLError{Number: tidbmysql.ErrTableaccessDenied},
			wantError: "read managed Oracle dictionary marker"},
		{name: "column privilege denied", sink: "tidb", cause: &dmysql.MySQLError{Number: tidbmysql.ErrColumnaccessDenied},
			wantError: "read managed Oracle dictionary marker"},
		{name: "incompatible marker schema", sink: "tidb", cause: &dmysql.MySQLError{Number: tidbmysql.ErrBadField},
			wantError: "read managed Oracle dictionary marker"},
		{name: "PostgreSQL target", sink: "postgresql"},
		{name: "SQL Server target", sink: "sqlserver"},
		{name: "Oracle target", sink: "oracle"},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, mock := dictionaryTestSQL(t)
			if test.rows != nil || test.cause != nil {
				query := dictionaryRead(mock, dictionaryTestPresence)
				if test.cause != nil {
					query.WillReturnError(test.cause)
				} else {
					query.WillReturnRows(test.rows)
				}
			}
			options := &Options{
				SinkURI: test.sink + "://example.invalid:4000", ApplierName: "task", SourceID: "source",
				CheckpointSchema: "ce", CheckpointTable: "external_source_checkpoint",
			}
			err := refuseOracleDictionaryTransition(context.Background(), options, db)
			if test.wantError == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, test.wantError)
				require.ErrorIs(t, err, errors.ErrExternalSourceCheckpoint)
				require.Equal(t, test.wantRepair, externalsource.Classify(err) == externalsource.RepairRequired)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestOracleDictionaryBindRefusesBareLegacyProgress(t *testing.T) {
	for _, name := range []string{"fixed SCN checkpoint row", "orphaned snapshot progress", "orphaned handoff intent"} {
		t.Run(name, func(t *testing.T) {
			store, mock := dictionaryTestStore(t)
			dictionaryRead(mock, dictionaryTestMarker).WillReturnError(&dmysql.MySQLError{Number: tidbmysql.ErrNoSuchTable})
			checkpoint := dictionaryRead(mock, dictionaryTestCheckpoint)
			if name == "orphaned snapshot progress" {
				checkpoint.WillReturnError(&dmysql.MySQLError{Number: tidbmysql.ErrNoSuchTable})
				dictionaryRead(mock, dictionaryTestProgress).WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
			} else if name == "orphaned handoff intent" {
				checkpoint.WillReturnRows(dictionaryCheckpointRows())
				dictionaryRead(mock, dictionaryTestProgress).WillReturnRows(sqlmock.NewRows([]string{"1"}))
				dictionaryRead(mock, dictionaryTestHandoff).WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
			} else {
				checkpoint.WillReturnRows(dictionaryCheckpointRows().AddRow("source", "fixed-scn/snapshot", 901, 0, "", ""))
			}
			dictionaryRead(mock, dictionaryTestMarker).WillReturnRows(sqlmock.NewRows([]string{"applier_name"}))
			err := store.bind(context.Background(), dictionaryTestIdentity)
			require.ErrorIs(t, err, errors.ErrExternalSourceInvalidConfig)
			require.ErrorContains(t, err, "cannot adopt managed dictionary state")
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestOracleDictionaryBindReadsBackImmutableRegistration(t *testing.T) {
	changedPDB := dictionaryTestIdentity
	changedPDB.pdbGUID = "1102030405060708090A0B0C0D0E0F10"
	for _, test := range []struct {
		name     string
		insert   error
		recorded oracleDictionaryIdentity
		err      string
	}{
		{name: "insert and verify", recorded: dictionaryTestIdentity},
		{name: "same concurrent winner", insert: &dmysql.MySQLError{Number: tidbmysql.ErrDupEntry}, recorded: dictionaryTestIdentity},
		{name: "different concurrent winner", insert: &dmysql.MySQLError{Number: tidbmysql.ErrDupEntry}, recorded: changedPDB, err: "source DBID, RESETLOGS or PDB identity changed"},
		{name: "insert error stays visible", insert: &dmysql.MySQLError{Number: tidbmysql.ErrTableaccessDenied}, err: "insert managed Oracle dictionary state"},
		{name: "missing readback", err: "state is missing after insert"},
	} {
		t.Run(test.name, func(t *testing.T) {
			store, mock := dictionaryTestStore(t)
			dictionaryRead(mock, dictionaryTestMarker).WillReturnError(&dmysql.MySQLError{Number: tidbmysql.ErrBadDB})
			dictionaryRead(mock, dictionaryTestCheckpoint).WillReturnError(&dmysql.MySQLError{Number: tidbmysql.ErrBadDB})
			dictionaryRead(mock, dictionaryTestProgress).WillReturnError(&dmysql.MySQLError{Number: tidbmysql.ErrNoSuchTable})
			dictionaryRead(mock, dictionaryTestHandoff).WillReturnError(&dmysql.MySQLError{Number: tidbmysql.ErrNoSuchTable})
			mock.ExpectExec("^CREATE DATABASE IF NOT EXISTS `ce`$").WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectExec("^CREATE TABLE IF NOT EXISTS `ce`[.]`external_source_oracle_dictionary` ").WillReturnResult(sqlmock.NewResult(0, 0))
			i := dictionaryTestIdentity
			insert := mock.ExpectExec("^"+regexp.QuoteMeta(dictionaryTestInsert)+"$").
				WithArgs("task", "source", i.dbid, i.resetlogs, i.pdbName, i.pdbID, i.pdbGUID, "online")
			if test.insert != nil {
				insert.WillReturnError(test.insert)
			} else {
				insert.WillReturnResult(sqlmock.NewResult(0, 1))
			}
			switch {
			case test.recorded.valid():
				dictionaryRead(mock, dictionaryTestMarker).WillReturnRows(dictionaryRows(test.recorded, "source", "online"))
				dictionaryRead(mock, dictionaryTestCheckpoint).WillReturnRows(dictionaryCheckpointRows())
			case test.insert == nil:
				dictionaryRead(mock, dictionaryTestMarker).WillReturnRows(sqlmock.NewRows([]string{"applier_name"}))
			}
			err := store.bind(context.Background(), i)
			if test.err != "" {
				require.ErrorContains(t, err, test.err)
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestOracleDictionaryBindValidatesExistingCheckpointOwner(t *testing.T) {
	for _, source := range []string{"source", "another"} {
		t.Run(source, func(t *testing.T) {
			store, mock := dictionaryTestStore(t)
			dictionaryRead(mock, dictionaryTestMarker).WillReturnRows(dictionaryRows(dictionaryTestIdentity, "source", "online"))
			dictionaryRead(mock, dictionaryTestCheckpoint).WillReturnRows(dictionaryCheckpointRows().AddRow(source, "position", 901, 901, "", ""))
			err := store.bind(context.Background(), dictionaryTestIdentity)
			if source == "source" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errors.ErrExternalSourceInvalidConfig)
				require.ErrorContains(t, err, "checkpoint of applier")
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestValidateManagedOracleDictionary(t *testing.T) {
	const dsn = "app:fixture@tcp(target.test:4000)/"
	for _, test := range []struct {
		name   string
		change func(*Options)
		err    string
	}{
		{name: "primary PDB bootstrap"},
		{name: "dictionary bypass", change: func(o *Options) { o.LogMinerDictionary = "none" }, err: "an online dictionary"},
		{name: "schema reset", change: func(o *Options) { o.SchemaRecovery = schemaRecoveryFollow }, err: "independent ordinary table"},
		{name: "isolation", change: func(o *Options) { o.ObjectFailurePolicy = "isolate" }, err: "independent ordinary table"},
		{name: "foreign state target", change: func(o *Options) { o.TargetDSN = "app:fixture@tcp(other.test:4000)/" }, err: "same TiDB endpoint"},
		{name: "TLS downgrade", change: func(o *Options) { o.SinkURI += "?ssl-ca=/ca.pem" }, err: "verifying TLS connection"},
		{name: "TLS with verification", change: func(o *Options) {
			o.SinkURI += "?ssl-ca=/ca.pem"
			o.TargetDSN = dsn + "?tls=true"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			options := &Options{Source: SourceLogMiner, Oracle: OracleOptions{PDB: "FREEPDB1"},
				SnapshotMode: SnapshotAuto, LogMinerDictionary: "online", SinkURI: "tidb://app@target.test:4000/", TargetDSN: dsn}
			if test.change != nil {
				test.change(options)
			}
			err := validateManagedOracleDictionary(options, nil)
			if test.err != "" {
				require.ErrorContains(t, err, test.err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
