// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbbootstrap

import (
	"context"
	"database/sql/driver"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestWritableTiDBClusterID(t *testing.T) {
	for _, test := range []struct {
		name   string
		values []driver.Value
		want   uint64
		fail   string
	}{
		{"writable", []driver.Value{"7711975477585187280", "OFF", "OFF", "ON"}, 7711975477585187280, ""},
		{"numeric flags", []driver.Value{"18446744073709551615", 0, 0, 1}, ^uint64(0), ""},
		{"no ID row", nil, 0, "read TiDB target cluster identity"},
		{"zero ID", []driver.Value{"0", 0, 0, 1}, 0, "valid cluster ID"},
		{"malformed ID", []driver.Value{"771a", 0, 0, 1}, 0, "valid cluster ID"},
		{"super read only", []driver.Value{"1", "ON", "OFF", "ON"}, 0, "requires tidb_super_read_only"},
		{"restricted read only", []driver.Value{"1", "OFF", "ON", "ON"}, 0, "requires tidb_super_read_only"},
		{"ambiguous writable flag", []driver.Value{"1", "unknown", "OFF", "ON"}, 0, "requires tidb_super_read_only"},
		{"MDL disabled", []driver.Value{"1", "OFF", "OFF", "OFF"}, 0, "requires tidb_enable_metadata_lock ON"},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			rows := sqlmock.NewRows([]string{"cluster_id", "super_read_only", "restricted_read_only", "mdl"})
			if test.values != nil {
				rows.AddRow(test.values...)
			}
			mock.ExpectBegin()
			mock.ExpectQuery(tiDBTargetIdentity).WillReturnRows(rows)
			mock.ExpectRollback()
			ctx := context.Background()
			tx, err := db.BeginTx(ctx, nil)
			require.NoError(t, err)
			id, err := writableTiDBClusterID(ctx, tx)
			if test.fail == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, test.fail)
			}
			require.Equal(t, test.want, id)
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestProtectTiDBSnapshotTableChecksLayoutAfterOpeningTable(t *testing.T) {
	for _, test := range []struct {
		name, actualTable, kind, sharding string
		triggers, foreignKeys, allocated  int
		ddl, fail                         string
	}{
		{"empty ordinary table", "orders", "BASE TABLE", "NOT_SHARDED(PK_IS_HANDLE)", 0, 0, 0,
			"CREATE TABLE `orders` (`id` BIGINT PRIMARY KEY)", ""},
		{"global temporary", "orders", "BASE TABLE", "NOT_SHARDED", 0, 0, 0,
			"CREATE GLOBAL TEMPORARY TABLE `orders` (`id` BIGINT PRIMARY KEY) ON COMMIT DELETE ROWS", "requires a persistent ordinary table"},
		{"TTL deletes rows", "orders", "BASE TABLE", "NOT_SHARDED", 0, 0, 0,
			"CREATE TABLE `orders` (`id` BIGINT PRIMARY KEY, `ts` TIMESTAMP) /*T![ttl] TTL=`ts` + INTERVAL 1 DAY */", "requires a persistent ordinary table"},
		{"view", "orders", "VIEW", "", 0, 0, 0, "", "requires an exact ordinary table"},
		{"case mismatch", "Orders", "BASE TABLE", "NOT_SHARDED", 0, 0, 0, "", "requires an exact ordinary table"},
		{"inbound foreign key", "orders", "BASE TABLE", "NOT_SHARDED", 0, 1, 0, "", "requires an exact ordinary table"},
		{"trigger", "orders", "BASE TABLE", "NOT_SHARDED", 1, 0, 0, "", "requires an exact ordinary table"},
		{"auto increment", "orders", "BASE TABLE", "NOT_SHARDED", 0, 0, 1, "", "requires an exact ordinary table"},
		{"auto random", "orders", "BASE TABLE", "PK_AUTO_RANDOM_BITS=5", 0, 0, 0, "", "requires an exact ordinary table"},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT 1 FROM `dst`.`orders` LIMIT 1 FOR UPDATE").WillReturnRows(sqlmock.NewRows([]string{"1"}))
			mock.ExpectQuery("SELECT CURRENT_USER()").WillReturnRows(sqlmock.NewRows([]string{"CURRENT_USER()"}).AddRow("app@ops@%"))
			mock.ExpectQuery(tiDBGlobalSelect).WithArgs("'app@ops'@'%'").WillReturnRows(sqlmock.NewRows([]string{"visible"}).AddRow(1))
			mock.ExpectQuery("SHOW GRANTS FOR CURRENT_USER").WillReturnRows(sqlmock.NewRows([]string{"grant"}).AddRow("GRANT SELECT ON *.* TO 'app@ops'@'%'").AddRow("GRANT INSERT ON `dst`.`orders` TO 'app@ops'@'%'"))
			mock.ExpectQuery(tiDBTargetLayout).WithArgs("dst", "orders", "dst", "orders", "dst", "orders", "dst", "orders", "dst", "orders").
				WillReturnRows(sqlmock.NewRows([]string{"schema", "name", "engine", "type", "sharding", "triggers", "foreign_keys", "allocated"}).
					AddRow("dst", test.actualTable, "InnoDB", test.kind, test.sharding, test.triggers, test.foreignKeys, test.allocated))
			if test.ddl != "" {
				mock.ExpectQuery("SHOW CREATE TABLE `dst`.`orders`").WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("orders", test.ddl))
			}
			mock.ExpectRollback()
			ctx := context.Background()
			tx, err := db.BeginTx(ctx, nil)
			require.NoError(t, err)
			err = protectTiDBSnapshotTable(ctx, tx, "dst", "orders")
			if test.fail == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, test.fail)
			}
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestProtectTiDBSnapshotTableRejectsIncompleteCatalogVisibility(t *testing.T) {
	for _, test := range []struct {
		name    string
		visible bool
		grants  []string
	}{
		{"table-only grant", false, nil},
		{"restricted grant", true, []string{"GRANT SELECT ON *.* TO 'app'@'%'", "REVOKE SELECT ON `parent`.* FROM 'app'@'%'"}},
		{"empty grants", true, []string{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT 1 FROM `dst`.`orders` LIMIT 1 FOR UPDATE").WillReturnRows(sqlmock.NewRows([]string{"1"}))
			mock.ExpectQuery("SELECT CURRENT_USER()").WillReturnRows(sqlmock.NewRows([]string{"CURRENT_USER()"}).AddRow("app@%"))
			mock.ExpectQuery(tiDBGlobalSelect).WithArgs("'app'@'%'").WillReturnRows(sqlmock.NewRows([]string{"visible"}).AddRow(test.visible))
			if test.visible {
				grants := sqlmock.NewRows([]string{"grant"})
				for _, grant := range test.grants {
					grants.AddRow(grant)
				}
				mock.ExpectQuery("SHOW GRANTS FOR CURRENT_USER").WillReturnRows(grants)
			}
			mock.ExpectRollback()
			ctx := context.Background()
			tx, err := db.BeginTx(ctx, nil)
			require.NoError(t, err)
			require.ErrorContains(t, protectTiDBSnapshotTable(ctx, tx, "dst", "orders"), "requires direct global SELECT")
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
