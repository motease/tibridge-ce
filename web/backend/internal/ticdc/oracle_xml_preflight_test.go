// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestOracleXMLPreflightStorage(t *testing.T) {
	for _, tc := range []struct {
		storage string
		schema  driver.Value
		ok      bool
	}{
		{storage: "CLOB", ok: true},
		{storage: "BINARY"},
		{storage: "OBJECT-RELATIONAL", schema: "urn:registered"},
		{storage: "CLOB", schema: "urn:registered"},
	} {
		t.Run(tc.storage, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx := context.Background()
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			mock.ExpectQuery("SELECT STORAGE_TYPE, XMLSCHEMA FROM ALL_XML_TAB_COLS").
				WithArgs("APP", "DOCUMENTS", "PAYLOAD").
				WillReturnRows(sqlmock.NewRows([]string{"STORAGE_TYPE", "XMLSCHEMA"}).AddRow(tc.storage, tc.schema))
			check := oracleXMLStorage(ctx, conn, oracleRelation{"APP", "DOCUMENTS"}, "PAYLOAD", "")
			if check.OK != tc.ok {
				t.Fatalf("unexpected result: %+v", check)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOracleXMLPreflightRequiresKeyedMapping(t *testing.T) {
	columns := []oracleColumn{{name: "PAYLOAD", typ: "XMLTYPE"}}
	if issues := oracleColumnIssues(columns, nil); len(issues) != 0 {
		t.Fatalf("XMLTYPE column should proceed to storage preflight: %v", issues)
	}
	mapping := Object{Key: []string{rowKeyColumn}}
	if issues := oracleColumnIssues(columns, &mapping); len(issues) != 1 || !strings.Contains(issues[0], "非空唯一键") {
		t.Fatalf("content row key should reject XMLTYPE: %v", issues)
	}
	mapping.IgnoreColumns = []string{"PAYLOAD"}
	if issues := oracleColumnIssues(columns, &mapping); len(issues) != 0 {
		t.Fatalf("ignored XMLTYPE column should not require a source key: %v", issues)
	}
}
