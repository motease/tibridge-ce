// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// TiBridge CE contributions by TenSafe.

package mysqlbinlog

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

func TestTiDBTableSnapshotResumeAtLastCommittedKey(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	table := &Table{Schema: "demo", Name: "t", Key: []int{0}, Columns: []Column{
		{Name: "id", DataType: "bigint", PrimaryKey: true},
		{Name: "payload", DataType: "varbinary"},
	}}
	snapshot := &TiDBSnapshot{db: db, tso: 123, tables: []*Table{table}}
	cloned := snapshot.Tables()
	cloned[0].Key[0] = 1
	cloned[0].Columns[0].DataType = "float"
	const first = "SELECT `id`, `payload` FROM `demo`.`t` ORDER BY `id` LIMIT 1"
	const next = "SELECT `id`, `payload` FROM `demo`.`t` WHERE `id` > ? ORDER BY `id` LIMIT 1"
	firstStatement := mock.ExpectPrepare(regexp.QuoteMeta(first))
	mock.ExpectPrepare(regexp.QuoteMeta(next))
	firstStatement.ExpectQuery().WillReturnRows(sqlmock.NewRows([]string{"id", "payload"}).
		AddRow(int64(9007199254740993), []byte{0xff, 0}))
	interrupted := errors.New("test target committed first page before interruption")
	var saved TiDBSnapshotCursor
	err = snapshot.ScanTable(context.Background(), "demo.t", TiDBSnapshotCursor{}, 1, func(_ context.Context, rows []externalsource.RowChange, cursor TiDBSnapshotCursor) error {
		require.Equal(t, []externalsource.RowChange{{SourceTable: "demo.t", Op: externalsource.OpInsert, After: []externalsource.Column{
			{Name: "id", Value: "9007199254740993", Key: true}, {Name: "payload", Value: string([]byte{0xff, 0}), Raw: true},
		}}}, rows)
		saved = cursor
		return interrupted
	})
	require.ErrorIs(t, err, interrupted)
	require.Equal(t, TiDBSnapshotCursor{TSO: 123, Table: "demo.t", Key: `["9007199254740993"]`}, saved)

	mock.ExpectPrepare(regexp.QuoteMeta(first))
	statement := mock.ExpectPrepare(regexp.QuoteMeta(next))
	statement.ExpectQuery().WithArgs(int64(9007199254740993)).WillReturnRows(sqlmock.NewRows([]string{"id", "payload"}).
		AddRow(int64(9007199254740994), nil))
	statement.ExpectQuery().WithArgs(int64(9007199254740994)).WillReturnRows(sqlmock.NewRows([]string{"id", "payload"}))
	count := 0
	apply := func(_ context.Context, rows []externalsource.RowChange, cursor TiDBSnapshotCursor) error {
		count++
		require.Len(t, rows, 1)
		require.True(t, rows[0].After[1].Null)
		require.Equal(t, `["9007199254740994"]`, cursor.Key)
		return nil
	}
	require.NoError(t, snapshot.ScanTable(context.Background(), "demo.t", saved, 1, apply))
	require.Equal(t, 1, count)
	saved.TSO++
	require.ErrorContains(t, snapshot.ScanTable(context.Background(), "demo.t", saved, 1, apply), "does not match the fixed TSO and table")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestTiDBTableSnapshotRequiresExplicitPrimaryKey(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	table := &Table{Schema: "demo", Name: "t", Key: []int{0}, Columns: []Column{{Name: "id", DataType: "bigint"}}}
	mock.ExpectQuery(regexp.QuoteMeta(tiDBSnapshotPrimaryKeySQL)).WithArgs("demo", "t").
		WillReturnRows(sqlmock.NewRows([]string{"column_name"}))
	require.ErrorContains(t, verifyTiDBSnapshotKey(context.Background(), db, table), "requires a pageable primary key")
	mock.ExpectQuery(regexp.QuoteMeta(tiDBSnapshotPrimaryKeySQL)).WithArgs("demo", "t").
		WillReturnRows(sqlmock.NewRows([]string{"column_name"}).AddRow("other"))
	require.ErrorContains(t, verifyTiDBSnapshotKey(context.Background(), db, table), "requires a pageable primary key")
	mock.ExpectQuery(regexp.QuoteMeta(tiDBSnapshotPrimaryKeySQL)).WithArgs("demo", "t").
		WillReturnRows(sqlmock.NewRows([]string{"column_name"}).AddRow("id"))
	require.NoError(t, verifyTiDBSnapshotKey(context.Background(), db, table))
	require.NoError(t, mock.ExpectationsWereMet())
}
