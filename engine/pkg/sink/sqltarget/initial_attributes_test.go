// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqltarget

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/ir"
)

type initialTestDialect struct {
	Dialect
	target string
}

func (d initialTestDialect) Name() string                  { return d.target }
func (d initialTestDialect) QuoteIdent(name string) string { return "\"" + name + "\"" }
func (d initialTestDialect) FoldName(name string) string   { return name }
func (d initialTestDialect) MaxIdentLen() int              { return 63 }

func TestInitialCommentsResumeWithMappedNames(t *testing.T) {
	db, m, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	target := &TargetTable{Schema: "Archive", Name: "OrderCopy", Columns: []TargetColumn{{Name: "OrderID"}}}
	d := initialTestDialect{target: "PostgreSQL"}
	attrs := initialddl.Attributes{Comment: "orders", Columns: map[string]initialddl.ColumnAttributes{"OrderID": {Comment: "id"}}, IndexComments: map[string]string{"ix": "index"}}
	result := func(v any) *sqlmock.Rows { return sqlmock.NewRows([]string{"comment"}).AddRow(v) }
	m.ExpectQuery("SELECT obj_description").WithArgs("Archive", "OrderCopy").WillReturnRows(result("orders"))
	m.ExpectQuery("SELECT col_description").WithArgs("Archive", "OrderCopy", "OrderID").WillReturnRows(result(nil))
	m.ExpectExec(`COMMENT ON COLUMN "Archive"."OrderCopy"."OrderID" IS E'id'`).WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectQuery("SELECT col_description").WithArgs("Archive", "OrderCopy", "OrderID").WillReturnRows(result("id"))
	m.ExpectQuery("SELECT obj_description").WithArgs("Archive", "OrderCopy_ix").WillReturnRows(result("index"))
	if err := PrepareInitialComments(context.Background(), d, db, target, []ir.Index{{Name: "ix"}}, attrs); err != nil {
		t.Fatal(err)
	}
	if err := m.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
func TestInitialAllocatorBounds(t *testing.T) {
	for _, tc := range []struct{ seed, step, existing, want string }{
		{"100", "5", "99", "100"}, {"100", "5", "100", "105"}, {"100", "5", "109", "110"},
		{"-1", "-5", "-18", "-21"}, {"9223372036854775808", "7", "", "9223372036854775808"},
	} {
		got, err := allocationFloor(tc.seed, tc.step, sql.NullString{String: tc.existing, Valid: tc.existing != ""})
		if err != nil || got != tc.want {
			t.Errorf("%+v: %s %v", tc, got, err)
		}
	}
}

func TestInitialOracleResumesSequenceBeforeTrigger(t *testing.T) {
	db, m, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	target := &TargetTable{Schema: "Archive", Name: "OrderCopy", Columns: []TargetColumn{{Name: "OrderID"}}}
	attrs := initialddl.Attributes{Columns: map[string]initialddl.ColumnAttributes{"OrderID": {Generator: &initialddl.Generator{Source: "identity", Start: "5", Increment: "5", Next: "25"}}}}
	d := initialTestDialect{target: "Oracle"}
	seq, trig := oracleAllocatorNames(target, "OrderID")
	body := "BEGIN IF :NEW.\"OrderID\" IS NULL THEN SELECT \"Archive\".\"" + seq + "\".NEXTVAL INTO :NEW.\"OrderID\" FROM SYS.DUAL; END IF; END;"
	m.ExpectQuery("SELECT MAX").WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(30))
	m.ExpectQuery("SELECT INCREMENT_BY").WithArgs("Archive", seq).WillReturnRows(sqlmock.NewRows(strings.Fields("step min max cycle cache")).AddRow(5, 1, 10000, "N", 0))
	m.ExpectQuery("SELECT COUNT").WithArgs("Archive", "OrderCopy", "Archive", trig).WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
	fields := strings.Fields("owner table kind event status valid body")
	m.ExpectQuery("SELECT g.TABLE_OWNER").WithArgs("Archive", trig).WillReturnRows(sqlmock.NewRows(fields))
	m.ExpectExec("CREATE TRIGGER").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectQuery("SELECT g.TABLE_OWNER").WithArgs("Archive", trig).WillReturnRows(sqlmock.NewRows(fields).AddRow("Archive", "OrderCopy", "BEFORE EACH ROW", "INSERT", "ENABLED", "VALID", body))
	m.ExpectQuery("SELECT LAST_NUMBER").WithArgs("Archive", seq).WillReturnRows(sqlmock.NewRows([]string{"next"}).AddRow(25))
	m.ExpectExec("DECLARE n NUMBER").WithArgs(2).WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectQuery("SELECT LAST_NUMBER").WithArgs("Archive", seq).WillReturnRows(sqlmock.NewRows([]string{"next"}).AddRow(35))
	if err := PrepareInitialGenerators(context.Background(), d, db, target, attrs); err != nil {
		t.Fatal(err)
	}
	if err := m.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
