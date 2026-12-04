// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package mssqldiff

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestCompareSourceObjectAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, objectType string
		baseTablesOnly   bool
		foldedTable      bool
		reject           bool
	}{
		{name: "CE base table", objectType: "USER_TABLE", baseTablesOnly: true},
		{name: "CE view", objectType: "VIEW", baseTablesOnly: true, reject: true},
		{name: "CE exact synonym", objectType: "SYNONYM", baseTablesOnly: true, foldedTable: true, reject: true},
		{name: "default view", objectType: "VIEW"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const objectID = 42
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			query := `WHERE o\.type IN \('U', 'V'\) AND LOWER\(s\.name\)`
			if tc.baseTablesOnly {
				query = `WHERE LOWER\(s\.name\)`
			}
			objects := sqlmock.NewRows([]string{"schema", "name", "id", "type", "rows"})
			if tc.foldedTable {
				objects.AddRow("dbo", "Orders", objectID+1, "USER_TABLE", 0)
			}
			objects.AddRow("dbo", "orders", objectID, tc.objectType, 0)
			mock.ExpectQuery(query).WithArgs("dbo", "orders").WillReturnRows(objects)
			if !tc.reject {
				mock.ExpectQuery(`FROM sys\.columns`).WithArgs(objectID).
					WillReturnRows(sqlmock.NewRows([]string{
						"name", "type", "max_length", "precision", "scale", "nullable", "computed", "collation",
					}).AddRow("id", "int", 4, 10, 0, false, false, ""))
			}
			if tc.objectType == "USER_TABLE" {
				mock.ExpectQuery(`FROM sys\.indexes`).WithArgs(objectID).
					WillReturnRows(sqlmock.NewRows([]string{"index_id", "primary", "column"}))
				mock.ExpectQuery(`FROM sys\.indexes`).WithArgs(objectID).
					WillReturnRows(sqlmock.NewRows([]string{"index_id", "name", "primary", "filtered", "column"}))
			}

			s := session{src: &source{db: db, baseTablesOnly: tc.baseTablesOnly}}
			table, err := s.Describe(t.Context(), "dbo.orders")
			if tc.reject {
				require.ErrorContains(t, err, "TiBridge CE requires a base table")
				require.Nil(t, table)
			} else {
				require.NoError(t, err)
				require.NotNil(t, table)
				require.Equal(t, "dbo.orders", table.Source)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
