// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestCountHyphenatedMySQLRelations(t *testing.T) {
	for _, engine := range []string{"tidb", "mysql"} {
		t.Run(engine, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx := context.Background()
			task := Task{Engine: "mysql", TargetEngine: engine}
			object := Object{Source: "body-cam.market_info", TargetSchema: "reporting-db", TargetTable: "market-info"}

			mock.ExpectQuery("SELECT COUNT(*) FROM `body-cam`.`market_info`").
				WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(11))
			if count, err := countSourceObject(ctx, db, task, object); err != nil || count != 11 {
				t.Fatalf("source count = %d, err = %v", count, err)
			}
			mock.ExpectQuery("SELECT COUNT(*) FROM `reporting-db`.`market-info`").
				WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(10))
			if count, err := countTargetObject(ctx, db, task, object); err != nil || count != 10 {
				t.Fatalf("target count = %d, err = %v", count, err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
