// Copyright 2026 TenSafe, Inc.

// TiBridge CE, 2026-11-23.
// TiBridge CE contributions by TenSafe.

package oracle

import (
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/require"
)

func TestTargetTableCase(t *testing.T) {
	names := [][2]string{{"APP", "ORDERS"}, {"APP", "Orders"}}
	got, err := pick(names[:1], "app", "orders")
	require.NoError(t, err)
	require.Equal(t, &names[0], got)
	got, err = pick(names, "APP", "Orders")
	require.NoError(t, err)
	require.Equal(t, &names[1], got)
	_, err = pick(names, "APP", "orders")
	require.ErrorContains(t, err, "several tables")
}

func TestStrictCatalogIdentity(t *testing.T) {
	for _, tc := range []struct {
		name         string
		dialect      *Dialect
		hasIdentity  bool
		catalogError error
		checkVersion bool
		is11g        bool
		wantError    string
	}{
		{name: "ordinary strict Oracle", dialect: NewStrict()},
		{name: "strict Oracle 11g with no identity catalog", dialect: NewStrict(), catalogError: &network.OracleError{ErrCode: 942}, checkVersion: true, is11g: true},
		{name: "missing identity catalog on newer Oracle", dialect: NewStrict(), catalogError: &network.OracleError{ErrCode: 942}, checkVersion: true, wantError: "read identity columns"},
		{name: "strict Oracle with identity", dialect: NewStrict(), hasIdentity: true, wantError: "Oracle identity column ID is unsupported"},
		{name: "strict Oracle with unreadable metadata", dialect: NewStrict(), catalogError: errors.New("identity metadata unavailable"), wantError: "read identity columns of app.orders"},
		{name: "legacy Oracle", dialect: New()},
		{name: "legacy Dameng", dialect: NewDameng()},
		{name: "legacy YashanDB", dialect: NewYashan()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()

			d := tc.dialect
			resolved := []driver.Value{"APP", "ORDERS"}
			mock.ExpectQuery(d.bindMarkers(findTableQuery)).WithArgs("app", "orders").
				WillReturnRows(sqlmock.NewRows([]string{"OWNER", "TABLE_NAME"}).AddRow(resolved...))
			if d.strict {
				lookup := mock.ExpectQuery(identityColumnQuery).WithArgs(resolved...)
				if tc.catalogError != nil {
					lookup.WillReturnError(tc.catalogError)
				} else {
					rows := sqlmock.NewRows([]string{"COLUMN_NAME"})
					if tc.hasIdentity {
						rows.AddRow("ID")
					}
					lookup.WillReturnRows(rows)
				}
			}
			if tc.checkVersion {
				rows := sqlmock.NewRows([]string{"legacy"})
				if tc.is11g {
					rows.AddRow(1)
				}
				mock.ExpectQuery(Version11gQuery).WillReturnRows(rows)
			}
			if tc.wantError == "" {
				query := columnsQuery
				if d.yas {
					query = yashanColumnsQuery
				}
				mock.ExpectQuery(d.bindMarkers(query)).WithArgs(resolved...).WillReturnRows(
					sqlmock.NewRows([]string{"name", "type", "length", "precision", "scale", "char", "nullable", "default", "virtual"}).
						AddRow("ID", "NUMBER", 22, 18, 0, 0, "N", 0, "NO"))
				if d.yas {
					mock.ExpectQuery(d.bindMarkers(yashanHexColumnsQuery)).WithArgs(resolved...).
						WillReturnRows(sqlmock.NewRows([]string{"COLUMN_NAME"}))
				}
				mock.ExpectQuery(d.bindMarkers(indexesQuery)).WithArgs(resolved...).
					WillReturnRows(sqlmock.NewRows([]string{"name", "uniqueness", "type", "constraint", "function"}).
						AddRow("ORDERS_PK", "UNIQUE", "P", "ORDERS_PK", 0))
				mock.ExpectQuery(d.bindMarkers(indexColumnsQuery)).WithArgs(resolved...).
					WillReturnRows(sqlmock.NewRows([]string{"INDEX_NAME", "COLUMN_NAME"}).AddRow("ORDERS_PK", "ID"))
			}

			table, err := d.LoadTable(t.Context(), db, "app", "orders")
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Nil(t, table)
			} else {
				require.NoError(t, err)
				require.NotNil(t, table)
				require.Equal(t, "APP", table.Schema)
				require.Equal(t, "ORDERS", table.Name)
				require.Len(t, table.Columns, 1)
				require.Equal(t, "ID", table.Columns[0].Name)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestInitialDDLUTCIndexReadback(t *testing.T) {
	db, m, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	args := []driver.Value{"APP", "SHARES"}
	m.ExpectQuery(findTableQuery).WithArgs(args...).WillReturnRows(sqlmock.NewRows([]string{"owner", "table"}).AddRow(args...))
	m.ExpectQuery(columnsQuery).WithArgs(args...).WillReturnRows(sqlmock.NewRows([]string{"name", "type", "len", "precision", "scale", "char", "nullable", "default", "virtual"}).
		AddRow("ID", "NUMBER", 22, 18, 0, 0, "N", 0, "NO").
		AddRow("DELETED_AT", "TIMESTAMP(6) WITH TIME ZONE", 13, -1, 6, 0, "Y", 0, "NO"))
	m.ExpectQuery(indexesQuery).WithArgs(args...).WillReturnRows(sqlmock.NewRows([]string{"name", "uniqueness", "type", "constraint", "function"}).
		AddRow("PLAIN", "NONUNIQUE", " ", " ", 1).AddRow("MIXED", "UNIQUE", " ", " ", 1))
	m.ExpectQuery(indexExpressionsQuery).WithArgs(args...).WillReturnRows(sqlmock.NewRows([]string{"index", "column", "expression"}).
		AddRow("PLAIN", "SYS_NC_1", `SYS_EXTRACT_UTC("DELETED_AT")`).
		AddRow("MIXED", "SYS_NC_1", `SYS_EXTRACT_UTC("DELETED_AT")`).
		AddRow("MIXED", "SYS_NC_2", `ABS("ID")`))
	m.ExpectQuery(indexColumnsQuery).WithArgs(args...).WillReturnRows(sqlmock.NewRows([]string{"index", "column"}).
		AddRow("PLAIN", "ID").AddRow("PLAIN", "SYS_NC_1").
		AddRow("MIXED", "SYS_NC_1").AddRow("MIXED", "SYS_NC_2"))
	tbl, err := New().LoadTable(t.Context(), db, "APP", "SHARES")
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, tbl.Indexes[0].Columns)
	require.Empty(t, tbl.Indexes[1].Columns)
	require.Empty(t, tbl.UniqueKeys)
	require.NoError(t, m.ExpectationsWereMet())
}
