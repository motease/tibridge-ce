// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestMySQLFamilyCatalogDatabaseScope(t *testing.T) {
	for _, engine := range []string{"mysql", "tidb"} {
		for _, database := range []string{"", "sales"} {
			t.Run(engine+"/"+database, func(t *testing.T) {
				db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				query := "SELECT TABLE_SCHEMA,TABLE_NAME,TABLE_TYPE FROM information_schema.TABLES WHERE LOWER(TABLE_SCHEMA) NOT IN ('mysql','information_schema','performance_schema','metrics_schema','sys') AND TABLE_TYPE='BASE TABLE'"
				rows := sqlmock.NewRows([]string{"TABLE_SCHEMA", "TABLE_NAME", "TABLE_TYPE"})
				if database == "" {
					rows.AddRow("another", "orders", "BASE TABLE")
				} else {
					query += " AND TABLE_SCHEMA = DATABASE() AND (@@lower_case_table_names <> 0 OR BINARY TABLE_SCHEMA = BINARY DATABASE())"
				}
				rows.AddRow("sales", "orders", "BASE TABLE")
				mock.ExpectQuery(query + " ORDER BY TABLE_SCHEMA,TABLE_NAME LIMIT 5000").WillReturnRows(rows)
				objects, err := readCatalog(context.Background(), db, engine, Endpoint{Database: database})
				if err != nil {
					t.Fatal(err)
				}
				if database != "" && (len(objects) != 1 || objects[0].Name != "sales.orders") {
					t.Fatalf("scoped objects: %+v", objects)
				}
				if database == "" && (len(objects) != 2 || objects[0].Name != "another.orders") {
					t.Fatalf("all objects: %+v", objects)
				}
				if err := mock.ExpectationsWereMet(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
