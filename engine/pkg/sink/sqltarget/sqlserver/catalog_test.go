// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqlserver

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestTargetTableCase(t *testing.T) {
	names := []relation{{schema: "dbo", name: "Orders"}, {schema: "dbo", name: "ORDERS"}}
	got, err := pickRelation(names[:1], "DBO", "orders")
	require.NoError(t, err)
	require.Equal(t, &names[0], got)
	got, err = pickRelation(names, "dbo", "ORDERS")
	require.NoError(t, err)
	require.Equal(t, &names[1], got)
	_, err = pickRelation(names, "dbo", "orders")
	require.ErrorContains(t, err, "several tables")
}

func TestSQLServerLoadTableUsesOnlyEnforcedUniqueKeys(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()

	mock.ExpectQuery(findTableQuery).WithArgs("dbo", "dst").
		WillReturnRows(sqlmock.NewRows([]string{"id", "schema", "table"}).AddRow(31, "dbo", "dst"))
	mock.ExpectQuery(columnsQuery).WithArgs(31).
		WillReturnRows(sqlmock.NewRows([]string{"id", "name", "type", "length", "precision", "scale", "nullable", "default", "computed", "identity", "collation", "code_page", "collation_version"}).
			AddRow(1, "id", "bigint", 8, 19, 0, false, false, false, false, "", 0, 0).
			AddRow(2, "legacy", "bigint", 8, 19, 0, false, false, false, false, "", 0, 0).
			AddRow(3, "title", "varchar", 12, 0, 0, true, false, false, false, "Latin1_General_100_CI_AS_SC_UTF8", 65001, 2).
			AddRow(4, "token", "binary", 4, 0, 0, true, false, false, false, "", 0, 0))
	mock.ExpectQuery(`SELECT i.index_id, i.name, i.is_unique, i.is_primary_key, i.has_filter, i.is_disabled,
	CASE WHEN i.is_primary_key = 1 OR i.is_unique_constraint = 1 THEN i.name ELSE '' END
FROM sys.indexes i WHERE i.object_id = @p1 AND i.type IN (1, 2) AND i.is_hypothetical = 0 ORDER BY i.is_primary_key DESC, i.index_id`).
		WithArgs(31).
		WillReturnRows(sqlmock.NewRows([]string{"id", "name", "unique", "primary", "filtered", "disabled", "constraint"}).
			AddRow(1, "pk_dst", true, true, false, false, "pk_dst").
			AddRow(2, "uk_disabled", true, false, false, true, "").
			AddRow(3, "uk_filtered", true, false, true, false, ""))
	mock.ExpectQuery(indexColumnsQuery).WithArgs(31).
		WillReturnRows(sqlmock.NewRows([]string{"index_id", "column_id"}).AddRow(1, 1).AddRow(2, 2).AddRow(3, 2))

	table, err := New().LoadTable(context.Background(), db, "dbo", "dst")
	require.NoError(t, err)
	require.Equal(t, [][]int{{0}}, table.UniqueKeys)
	require.Len(t, table.Indexes, 3)
	require.Equal(t, "Latin1_General_100_CI_AS_SC_UTF8", table.Columns[2].Collation)
	require.Equal(t, 65001, table.Columns[2].CodePage)
	require.Equal(t, 2, table.Columns[2].CollationVersion)
	require.Equal(t, 12, table.Columns[2].Type.Length)
	require.True(t, table.Columns[3].Type.Fixed)
	require.True(t, table.Indexes[1].Disabled)
	require.False(t, table.Indexes[2].Disabled)
	require.NoError(t, mock.ExpectationsWereMet())
}
