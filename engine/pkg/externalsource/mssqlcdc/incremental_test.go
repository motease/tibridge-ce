// Copyright 2026 TenSafe, Inc.

package mssqlcdc

import (
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestValidateIncrementalStart(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	high, low := LSN{9: 123}, LSN{9: 42}
	tables := []*Table{{CaptureInstance: "dbo_orders"}}
	for _, v := range []byte{0, 40, 41, 42, 123, 124} {
		mock.ExpectQuery("SELECT sys.fn_cdc_get_max_lsn").WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(high.Bytes()))
		if v > 0 && v <= 123 {
			mock.ExpectQuery("SELECT start_lsn").WithArgs("dbo_orders").WillReturnRows(sqlmock.NewRows([]string{"start", "min"}).AddRow(low.Bytes(), low.Bytes()))
		}
		err := ValidateIncrementalStart(t.Context(), db, tables, LSN{9: v})
		require.Equal(t, v >= 41 && v <= 123, err == nil, "lsn=%d, err=%v", v, err)
	}
	require.NoError(t, mock.ExpectationsWereMet())
}
