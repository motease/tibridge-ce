// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package mysqldiff

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestCompareSourceObjectAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, objectType string
		baseTablesOnly   bool
		reject           bool
	}{
		{name: "CE base table", objectType: "BASE TABLE", baseTablesOnly: true},
		{name: "CE view", objectType: "VIEW", baseTablesOnly: true, reject: true},
		{name: "default view", objectType: "VIEW"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectQuery(`FROM information_schema\.TABLES`).WithArgs("demo", "orders").
				WillReturnRows(sqlmock.NewRows([]string{"schema", "name", "type", "rows", "charset"}).
					AddRow("demo", "orders", tc.objectType, 0, ""))
			mock.ExpectQuery(`FROM information_schema\.COLUMNS`).WithArgs("demo", "orders").
				WillReturnRows(sqlmock.NewRows([]string{
					"name", "type", "column_type", "nullable", "charset", "collation", "precision", "scale", "key", "generation",
				}).AddRow("id", "int", "int", "NO", "", "", 10, 0, "", ""))
			mock.ExpectQuery(`FROM information_schema\.STATISTICS`).WithArgs("demo", "orders").
				WillReturnRows(sqlmock.NewRows([]string{"index", "column", "prefix"}))

			s := session{src: &source{db: db, baseTablesOnly: tc.baseTablesOnly}}
			table, err := s.Describe(t.Context(), "demo.orders")
			if tc.reject {
				require.ErrorContains(t, err, "comparison requires a base table")
				require.Nil(t, table)
			} else {
				require.NoError(t, err)
				require.NotNil(t, table)
				require.Equal(t, "demo.orders", table.Source)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
