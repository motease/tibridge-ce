// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"context"
	"database/sql/driver"
	"github.com/DATA-DOG/go-sqlmock"
	"strconv"
	"strings"
	"testing"
)

func TestInitialOracleCatalogVersions(t *testing.T) {
	for _, version := range []int{11, 12} {
		t.Run(strconv.Itoa(version), func(t *testing.T) {
			ctx := context.Background()
			db, m, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			fields := []string{"name", "table_comment", "comment"}
			values := []driver.Value{"OrderID", "orders", "order number"}
			def := driver.Value(nil)
			if version == 12 {
				fields = append(fields, "default_on_null")
				values = append(values, "YES")
				def = `"Sales"."ISEQ$$_22".nextval`
			}
			prefix := "k.comments,c.data_default"
			if version >= 12 {
				prefix = "k.comments,c.default_on_null,c.data_default"
			}
			m.ExpectQuery(prefix).WithArgs("Sales", "Orders").WillReturnRows(sqlmock.NewRows(append(fields, "def")).AddRow(append(values, def)...))
			if version == 12 {
				m.ExpectQuery("FROM ALL_TAB_IDENTITY_COLS").WithArgs("Sales", "Orders").WillReturnRows(sqlmock.NewRows([]string{"column", "options"}).AddRow("OrderID", "START WITH: 1, INCREMENT BY: 1, CYCLE_FLAG: N, MIN_VALUE: 1, MAX_VALUE: 9999999999999999999999999999"))
				m.ExpectQuery("SELECT LAST_NUMBER FROM ALL_SEQUENCES").WithArgs("Sales", "ISEQ$$_22").WillReturnRows(sqlmock.NewRows([]string{"last"}).AddRow(101))
			}
			trigs := sqlmock.NewRows(strings.Fields("owner trig type event guard body seq_owner seq inc cycle next min max others"))
			if version == 11 {
				trigs.AddRow("Sales", "orders_bi", "BEFORE EACH ROW", "INSERT", nil, `BEGIN IF :NEW."OrderID" IS NULL THEN :NEW."OrderID" := "Sales"."Ids".NEXTVAL; END IF; END;`, "Sales", "Ids", 1, "N", 101, "1", "9999999999999999999999999999", 0)
			}
			m.ExpectQuery("FROM all_triggers g").WithArgs("Sales", "Orders").WillReturnRows(trigs)
			a, err := ReadOracleAttributes(ctx, conn, "Sales", "Orders", version, func(string) bool { return true })
			if err != nil {
				t.Fatal(err)
			}
			c := a.Columns["OrderID"]
			if c.Generator == nil || c.Generator.Next != "101" || c.Generator.Max != "" || c.Generator.Min != "" || c.Default.Kind != NoDefault || c.DefaultOnNull || c.Comment != "order number" {
				t.Fatalf("%+v", c)
			}
			if err := m.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestInitialSQLServerCatalogDefaults(t *testing.T) {
	db, m, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cols := sqlmock.NewRows(strings.Fields("col table comment def defid identity seed increment last")).
		AddRow("ID", "orders", "id", nil, 0, true, "100", "5", "130").
		AddRow("code", "orders", "code", "((N'001'))", 42, false, nil, nil, nil).
		AddRow("hidden", "orders", "", nil, 43, false, nil, nil, nil)
	m.ExpectQuery("FROM sys.columns").WithArgs(17).WillReturnRows(cols)
	m.ExpectQuery("FROM sys.indexes").WithArgs(17).WillReturnRows(sqlmock.NewRows(strings.Fields("name comment primary")).AddRow("pk", "identity index", true))
	a, err := ReadSQLServerAttributes(context.Background(), db, 17)
	if err != nil {
		t.Fatal(err)
	}
	if g := a.Columns["ID"].Generator; g == nil || g.Start != "100" || g.Next != "135" || g.Increment != "5" {
		t.Fatal(g)
	}
	if a.Columns["code"].Default != (Default{TextDefault, "001"}) || a.PrimaryComment != "identity index" || a.Columns["hidden"].Default.Kind != NativeExpression {
		t.Fatalf("%+v", a)
	}
	if err := m.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestInitialMySQLReadsFreshAllocator(t *testing.T) {
	db, m, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	m.ExpectQuery("SELECT t.TABLE_COMMENT").WithArgs("s", "Orders").WillReturnRows(sqlmock.NewRows(strings.Fields("table col comment type default extra step offset")).
		AddRow("orders", "ID", "order id", "bigint", nil, "auto_increment", 1, 1).
		AddRow("orders", "Code", "", "varchar", "001", "", 1, 1))
	m.ExpectQuery("SHOW SESSION VARIABLES").WillReturnRows(sqlmock.NewRows([]string{"variable", "value"}).AddRow("information_schema_stats_expiry", 86400))
	m.ExpectExec("SET SESSION information_schema_stats_expiry=0").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectQuery("SELECT AUTO_INCREMENT").WithArgs("s", "Orders").WillReturnRows(sqlmock.NewRows([]string{"next"}).AddRow(125))
	m.ExpectExec("SET SESSION information_schema_stats_expiry=86400").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectQuery("SELECT DISTINCT INDEX_NAME").WithArgs("s", "Orders").WillReturnRows(sqlmock.NewRows([]string{"idx", "comment"}).AddRow("ix", "order index"))
	a, err := ReadMySQLAttributes(context.Background(), db, "s", "Orders", func(string) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	if g := a.Columns["ID"].Generator; g == nil || g.Next != "125" || g.Increment != "1" || a.Columns["Code"].Default != (Default{TextDefault, "001"}) || a.IndexComments["ix"] != "order index" {
		t.Fatal(a)
	}
	if err := m.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
