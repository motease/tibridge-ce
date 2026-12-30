// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package runtimeguard

import (
	"errors"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestMySQLReplayRejectsTriggers(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT * FROM `dst`.`orders` WHERE 1=0 FOR UPDATE").
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectQuery("SELECT CURRENT_USER()").WillReturnRows(sqlmock.NewRows([]string{"account"}).AddRow("sync@%"))
	mock.ExpectQuery("SHOW GRANTS FOR CURRENT_USER").WillReturnRows(sqlmock.NewRows([]string{"grant"}).AddRow("GRANT SELECT, TRIGGER ON *.* TO 'sync'@'%'"))
	mock.ExpectQuery(mysqlVisibility).WillReturnRows(sqlmock.NewRows([]string{"visible"}).AddRow(true))
	mock.ExpectQuery(mysqlLayout).WillReturnRows(sqlmock.NewRows([]string{"engine", "kind", "triggers", "fk", "auto"}).
		AddRow("InnoDB", "BASE TABLE", 1, 0, 0))
	mock.ExpectRollback()
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	err = Protect(t.Context(), tx, "mysql", []string{"dst.orders"})
	var violation *Violation
	if !errors.As(err, &violation) || violation.Table != "dst.orders" || !strings.Contains(err.Error(), "MySQL triggers") {
		t.Fatalf("expected trigger replay violation, got %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
