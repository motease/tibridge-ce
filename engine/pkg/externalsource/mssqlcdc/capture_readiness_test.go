// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mssqlcdc

import (
	"context"
	"database/sql"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	mssql "github.com/microsoft/go-mssqldb"
	"github.com/stretchr/testify/require"
)

func TestCaptureValidityWaitsPastThirtySeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		table := &Table{CaptureInstance: "wait_test"}
		checkpoint := LSN{9: 5}
		columns := []string{"start_lsn", "minimum"}
		before := time.Now()
		for second := 0; second < 32; second++ {
			var catalog, minimum []byte
			switch {
			case second < 5:
				// The instance exists while SQL Server is assigning its start LSN.
			case second < 18:
				// SQL Server has written the catalog LSN but the function returns NULL.
				catalog = checkpoint.Bytes()
			default:
				catalog, minimum = checkpoint.Bytes(), (LSN{}).Bytes()
			}
			mock.ExpectQuery("SELECT start_lsn, sys.fn_cdc_get_min_lsn").
				WithArgs(table.CaptureInstance).WillReturnRows(sqlmock.NewRows(columns).AddRow(catalog, minimum))
			if second%10 == 0 {
				mock.ExpectQuery("FROM msdb.dbo.cdc_jobs").WillReturnError(sql.ErrNoRows)
			}
		}
		mock.ExpectQuery("SELECT start_lsn, sys.fn_cdc_get_min_lsn").
			WithArgs(table.CaptureInstance).WillReturnRows(sqlmock.NewRows(columns).AddRow(checkpoint.Bytes(), checkpoint.Bytes()))

		require.NoError(t, checkValidity(context.Background(), db, []*Table{table}, checkpoint))
		require.GreaterOrEqual(t, time.Since(before), 32*time.Second)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestCaptureValidityDoesNotSkipAnExpiredCheckpoint(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	table := &Table{CaptureInstance: "retained_test"}
	minimum := LSN{9: 8}
	mock.ExpectQuery("SELECT start_lsn, sys.fn_cdc_get_min_lsn").
		WithArgs(table.CaptureInstance).
		WillReturnRows(sqlmock.NewRows([]string{"start_lsn", "minimum"}).AddRow(minimum.Bytes(), minimum.Bytes()))
	require.ErrorContains(t, checkValidity(context.Background(), db, []*Table{table}, LSN{9: 5}), "after the checkpoint")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCaptureValidityReportsSQLPermissionError(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	table := &Table{CaptureInstance: "denied_test"}
	mock.ExpectQuery("SELECT start_lsn, sys.fn_cdc_get_min_lsn").
		WithArgs(table.CaptureInstance).WillReturnError(mssql.Error{Number: 229, Message: "CDC access denied"})

	require.ErrorContains(t, checkValidity(context.Background(), db, []*Table{table}, LSN{}), "CDC access denied")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCaptureValidityWaitStopsOnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		table := &Table{CaptureInstance: "cancel_test"}
		mock.ExpectQuery("SELECT start_lsn, sys.fn_cdc_get_min_lsn").
			WithArgs(table.CaptureInstance).WillReturnRows(sqlmock.NewRows([]string{"start_lsn", "minimum"}).AddRow(nil, nil))
		mock.ExpectQuery("FROM msdb.dbo.cdc_jobs").WillReturnError(sql.ErrNoRows)
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, checkValidity(ctx, db, []*Table{table}, LSN{}), context.DeadlineExceeded)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestCaptureJobFailureSurfacesRetryUntilScanRecovers(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	columns := []string{"name", "run_status", "error_number", "message", "active", "step_finished"}
	finished := time.Date(2026, 12, 8, 11, 33, 8, 0, time.UTC)
	report := func(recovered bool) string {
		mock.ExpectQuery(captureJobHistorySQL).
			WillReturnRows(sqlmock.NewRows(columns).AddRow("cdc.test_capture", 2, 217, "nesting level exceeded", true, finished))
		mock.ExpectQuery(captureJobRecoveredSQL).WithArgs(finished).
			WillReturnRows(sqlmock.NewRows([]string{"recovered"}).AddRow(recovered))
		detail, err := captureJobFailure(context.Background(), db)
		require.NoError(t, err)
		return detail
	}
	require.Equal(t, "SQL Server CDC job cdc.test_capture (error 217): nesting level exceeded", report(false))
	require.Empty(t, report(true))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestFirstCDCHarvestWaitsPastSnapshotTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		columns := []string{"max_lsn"}
		before := time.Now()
		for second := 0; second < 65; second++ {
			mock.ExpectQuery("SELECT sys.fn_cdc_get_max_lsn").WillReturnRows(sqlmock.NewRows(columns).AddRow(nil))
			if second%10 == 0 {
				mock.ExpectQuery("FROM msdb.dbo.cdc_jobs").WillReturnError(sql.ErrNoRows)
			}
		}
		expected := LSN{9: 5}
		mock.ExpectQuery("SELECT sys.fn_cdc_get_max_lsn").WillReturnRows(sqlmock.NewRows(columns).AddRow(expected.Bytes()))
		lsn, err := WaitMaxLSN(context.Background(), db)
		require.NoError(t, err)
		require.Equal(t, expected, lsn)
		require.GreaterOrEqual(t, time.Since(before), 65*time.Second)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestStartupBindsInstanceWhileCatalogLSNIsPending(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	table := &Table{ObjectID: 7, Columns: []Column{{Name: "id"}}}
	mock.ExpectQuery("SELECT ct.capture_instance, ct.start_lsn, cc.column_name").
		WithArgs(table.ObjectID).
		WillReturnRows(sqlmock.NewRows([]string{"capture_instance", "start_lsn", "column_name"}).AddRow("pending_test", nil, "id"))
	created, err := EnsureCaptureNamed(context.Background(), db, []*Table{table}, false, "applier", "", false, false)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, "pending_test", table.CaptureInstance)
	require.NoError(t, mock.ExpectationsWereMet())
}
