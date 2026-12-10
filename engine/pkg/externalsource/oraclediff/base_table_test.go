// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclediff

import (
	"database/sql"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

func TestOracleNativeComparisonIncludesVisibleXMLType(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()
	mock.ExpectQuery(regexp.QuoteMeta(`HIDDEN_COLUMN = 'NO' AND (VIRTUAL_COLUMN = 'NO' OR DATA_TYPE IN ('XMLTYPE', 'SYS.XMLTYPE'))`)).
		WithArgs("APP", "DOCS").
		WillReturnRows(sqlmock.NewRows([]string{"COLUMN_NAME", "DATA_TYPE"}).AddRow("ID", "NUMBER").AddRow("PAYLOAD", "XMLTYPE"))
	cols, err := describeOracle(t.Context(), conn, "APP", "DOCS")
	require.NoError(t, err)
	require.Equal(t, []oracleColumn{{"ID", "NUMBER"}, {"PAYLOAD", "XMLTYPE"}}, cols)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestOracleCompareSourceAdmission(t *testing.T) {
	const source = "APP.ORDERS_VIEW"
	for _, tc := range []struct {
		name     string
		describe func(*testing.T, *sql.Conn) error
	}{
		{"native TiDB comparison", func(t *testing.T, conn *sql.Conn) error {
			mapping := &externalsource.MappingConfig{Tables: []externalsource.TableRule{
				{Source: source, TargetSchema: "demo", TargetTable: "orders"},
			}}
			router, err := externalsource.NewRouter(mapping)
			require.NoError(t, err)
			r := runner{o: &Options{BaseTablesOnly: true, Fix: true}, router: router}
			_, err = r.newTable(t.Context(), &session{borrowed: true, conn: conn}, source)
			return err
		}},
		{"generic target comparison", func(t *testing.T, conn *sql.Conn) error {
			s := targetSession{conn: conn, baseTablesOnly: true}
			_, err := s.Describe(t.Context(), source)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			conn, err := db.Conn(t.Context())
			require.NoError(t, err)
			defer conn.Close()
			mock.ExpectQuery(`SELECT COUNT\(\*\) FROM ALL_TABLES.*ALL_MVIEWS.*CONTAINER_NAME.*ALL_EXTERNAL_TABLES`).
				WithArgs("APP", "ORDERS_VIEW").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
			require.ErrorContains(t, tc.describe(t, conn), "Oracle source APP.ORDERS_VIEW must be an accessible ordinary base table")
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
