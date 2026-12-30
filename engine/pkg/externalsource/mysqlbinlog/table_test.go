// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestTargetTableCase(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	for _, test := range []struct {
		name string
		both bool
		want string
	}{
		{"orders", false, "Orders"},
		{"ORDERS", true, "ORDERS"},
		{"orders", true, ""},
	} {
		rows := sqlmock.NewRows([]string{"schema", "table", "type", "rows", "charset"}).
			AddRow("app", "Orders", "BASE TABLE", 1, "utf8mb4")
		if test.both {
			rows.AddRow("app", "ORDERS", "BASE TABLE", 1, "utf8mb4")
		}
		mock.ExpectQuery("SELECT t.TABLE_SCHEMA").WithArgs("app", test.name).WillReturnRows(rows)
		got, _, err := resolveTable(t.Context(), db, "app", test.name)
		if test.want == "" {
			require.ErrorContains(t, err, "name one exactly")
			continue
		}
		require.NoError(t, err)
		require.Equal(t, test.want, got.Name)
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMySQL57StorageType(t *testing.T) {
	for typ, want := range map[string]string{
		"int(11)":                      "int",
		"bigint(20) unsigned":          "bigint unsigned",
		"bigint(20) unsigned zerofill": "bigint(20) unsigned zerofill",
		"decimal(16,5)":                "decimal(16,5)",
		"varbinary(8)":                 "varbinary(8)",
	} {
		if got := (Column{ColumnType: typ}).StorageType(); got != want {
			t.Errorf("%s: got %s, want %s", typ, got, want)
		}
	}
}
