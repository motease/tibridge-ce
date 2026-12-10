// Copyright 2026 TenSafe, Inc.

package oraclelogminer

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/require"
)

func TestIgnoredLongIsExcludedFromSnapshotProjection(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()
	mock.ExpectQuery("SELECT COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLS").WithArgs("APP", "DOCS").
		WillReturnRows(sqlmock.NewRows([]string{"COLUMN_NAME", "DATA_TYPE"}).AddRow("ID", "NUMBER").AddRow("Payload", "LONG"))
	st := snapshotTable{owner: "APP", table: "DOCS"}
	require.NoError(t, st.describe(t.Context(), conn, 4, false, []string{"PAYLOAD"}))
	require.Equal(t, `TO_CHAR("ID", 'TM9')`, st.reader.SelectList())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestNativeLongRejectsOversizeBeforeQuery(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	r, err := NewRowReader([]string{"PAYLOAD"}, []string{"LONG"}, 4)
	require.NoError(t, err)
	mock.ExpectBegin()
	mock.ExpectExec("SET TRANSACTION READ ONLY").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("DBMS_SQL.COLUMN_VALUE_LONG").WithArgs(
		sql.Named("max_bytes", int64(4)), sql.Named("query_text", `SELECT "PAYLOAD" FROM "APP"."DOCS"`)).
		WillReturnError(&network.OracleError{ErrCode: 20086})
	mock.ExpectRollback()
	rows, _, err := r.QueryRows(t.Context(), db, `SELECT "PAYLOAD" FROM "APP"."DOCS"`, `"APP"."DOCS"`, false)
	require.Nil(t, rows)
	require.ErrorContains(t, err, "LONG column PAYLOAD exceeds 4 source bytes")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSnapshotProjectionRejectsLegacyBatchResume(t *testing.T) {
	m := miner{snapshotFile: "snapshot:100", snapshotSeq: 1, cfg: Config{IgnoreColumns: map[string][]string{"APP.DOCS": {"PAYLOAD"}}}}
	require.ErrorContains(t, m.checkSnapshotProjection(nil), "restart the full snapshot")
	m.snapshotSeq = 0
	require.NoError(t, m.checkSnapshotProjection(nil))
	require.Equal(t, "snapshot:100"+snapshotMappedColumns, m.snapshotFile)
	m.snapshotSeq++
	require.NoError(t, m.checkSnapshotProjection(nil))
}

func TestNativeLongReaderUsesOneSelectItemAndChecksBytes(t *testing.T) {
	r, err := NewRowReader([]string{"PAYLOAD", "ID"}, []string{"LONG", "NUMBER"}, 4)
	require.NoError(t, err)
	require.True(t, r.HasLOB())
	require.Equal(t, `"PAYLOAD", TO_CHAR("ID", 'TM9')`, r.SelectList())
	r = r.Clone()
	r.vals[0], r.vals[1] = sql.NullString{String: "字A", Valid: true}, sql.NullString{String: "5", Valid: true}
	cols, err := r.columns()
	require.NoError(t, err)
	require.Equal(t, "字A", cols[0].Value)
	require.Equal(t, "5", cols[1].Value)
	r.vals[0] = sql.NullString{String: "字AB", Valid: true}
	_, err = r.columns()
	require.ErrorContains(t, err, "5 bytes")
	cols, err = r.columns()
	require.NoError(t, err)
	require.True(t, cols[0].Null)
}

func TestNativeLongRedoPreservesKeyForCommitRead(t *testing.T) {
	const table = "TEST.DOCUMENTS"
	r, err := NewRowReader([]string{"ID", "PAYLOAD"}, []string{"NUMBER", "LONG"}, 1<<20)
	require.NoError(t, err)
	lt := &lobTable{name: table, mode: lobRead, lobs: map[string]bool{"PAYLOAD": true}, hasLong: true, reader: r, key: []int{0}, keyTypes: []string{"NUMBER"}}
	a := newAssembler([]string{table}, nil, "", 10)
	a.lobs = map[string]*lobTable{table: lt}
	row := minedRow{XID: "1", Owner: "TEST", Table: "DOCUMENTS", SCN: 42, Op: opUpdate,
		Redo: `update "TEST"."DOCUMENTS" set "ID" = '3', "PAYLOAD" = 'LONG DATA' where "ID" = '3'`}
	require.NoError(t, a.change(row))
	staged, err := a.open[row.XID].rows.snapshot()
	require.NoError(t, err)
	require.Len(t, staged, 1)
	require.Len(t, staged[0].Row.After, 1)
	require.Equal(t, "ID", staged[0].Row.After[0].Name)
	require.Equal(t, "3", staged[0].Row.After[0].Value)
	require.Equal(t, []string{"PAYLOAD"}, staged[0].Row.LOBs)
	read, err := lt.readsAtCommit(nil, table)
	require.NoError(t, err)
	require.True(t, read)
	err = a.undecoded(row, table)
	require.ErrorContains(t, err, "did not decode the key")
	require.False(t, strings.Contains(err.Error(), "LONG DATA"))
}
