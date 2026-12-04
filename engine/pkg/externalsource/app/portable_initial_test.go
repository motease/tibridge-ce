// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/oracle"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/postgres"
)

type initialCatalogDialect struct {
	postgres.Dialect
	table *sqltarget.TargetTable
}

func (d initialCatalogDialect) LoadTable(_ context.Context, _ sqltarget.Querier, _, _ string) (*sqltarget.TargetTable, error) {
	return d.table, nil
}

type initialOracleCatalog struct {
	*oracle.Dialect
	table *sqltarget.TargetTable
}

func (d initialOracleCatalog) LoadTable(context.Context, sqltarget.Querier, string, string) (*sqltarget.TargetTable, error) {
	return d.table, nil
}

func TestInitialDDLPostgresOracleEmptyDefault(t *testing.T) {
	r := externalsource.TableRule{Source: "public.shares", TargetSchema: "APP", TargetTable: "SHARES"}
	router, err := externalsource.NewRouter(&externalsource.MappingConfig{Tables: []externalsource.TableRule{r}})
	if err != nil {
		t.Fatal(err)
	}
	rule, _, err := router.Resolve(r.Source)
	if err != nil {
		t.Fatal(err)
	}
	typ := ir.Type{Kind: ir.KindString, Length: 36}
	for _, tc := range []struct {
		name, source, catalog, wantError string
		nullable, keyDefault             bool
	}{
		{"null", "PostgreSQL", "NULL", "", true, false},
		{"empty literal", "PostgreSQL", "''", "", true, false},
		{"space is a value", "PostgreSQL", "' '", "default differs", true, false},
		{"lob is a value", "PostgreSQL", "EMPTY_CLOB()", "default differs", true, false},
		{"required target", "PostgreSQL", "", "rejects source NULL", false, false},
		{"row key", "PostgreSQL", "", "row key ID", true, true},
		{"strict Oracle", "PostgreSQL", "", "cannot preserve an empty non-NULL value", true, false},
		{"other source", "MySQL", "", "Oracle treats an empty string default as NULL", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := ir.Table{Schema: "APP", Name: "SHARES", Columns: []ir.Column{{Name: "ID", Type: typ}, {Name: "SUBJECT", Type: typ}}, HandleKey: []int{0}}
			actual := &sqltarget.TargetTable{Schema: "APP", Name: "SHARES", Columns: []sqltarget.TargetColumn{{Name: "ID", Type: typ}, {Name: "SUBJECT", Type: typ, Nullable: tc.nullable}}, UniqueKeys: [][]int{{0}}}
			d := oracle.New()
			if tc.name == "strict Oracle" {
				d = oracle.NewStrict()
			}
			sink := sqlTarget{kind: targetOracle, dialect: initialOracleCatalog{d, actual}}
			col := "subject"
			if tc.keyDefault {
				col = "id"
			}
			attrs := initialddl.Attributes{Columns: map[string]initialddl.ColumnAttributes{col: {Default: initialddl.PostgresDefault("''::character varying")}}}
			db, m, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if tc.catalog != "" {
				m.ExpectQuery("SELECT COLUMN_NAME,DATA_DEFAULT").WithArgs("APP", "SHARES").WillReturnRows(sqlmock.NewRows([]string{"column_name", "data_default"}).AddRow("SUBJECT", tc.catalog))
			}
			err = prepareInitialPortable(context.Background(), sink, db, rule, tc.source, table, nil, attrs, true)
			if tc.wantError == "" && err != nil || tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
				t.Fatalf("got %v, want %q", err, tc.wantError)
			}
			if err := m.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestInitialPortableBindsAttributesToPhysicalNames(t *testing.T) {
	r := externalsource.TableRule{Source: "sales.orders", TargetSchema: "Archive", TargetTable: "OrderCopy", Columns: map[string]string{"id": "OrderID"}, IgnoreColumns: []string{"ignored"}}
	router, err := externalsource.NewRouter(&externalsource.MappingConfig{Tables: []externalsource.TableRule{r}})
	if err != nil {
		t.Fatal(err)
	}
	rule, _, err := router.Resolve(r.Source)
	if err != nil {
		t.Fatal(err)
	}
	typ := ir.Type{Kind: ir.KindInt, Bits: 32}
	table := ir.Table{Schema: "Archive", Name: "OrderCopy", Columns: []ir.Column{{Name: "OrderID", Type: typ}}, HandleKey: []int{0}}
	existing := &sqltarget.TargetTable{Schema: "Archive", Name: "OrderCopy", Columns: []sqltarget.TargetColumn{{Name: "orderID", Type: typ, HasDefault: true}}, UniqueKeys: [][]int{{0}}, Indexes: []sqltarget.TargetIndex{{Name: "pk", Columns: []int{0}, Unique: true, Primary: true}}}
	sink := sqlTarget{kind: targetPostgres, dialect: initialCatalogDialect{table: existing}}
	attrs := initialddl.Attributes{Columns: map[string]initialddl.ColumnAttributes{
		"id":      {Default: initialddl.Default{Kind: initialddl.NumberDefault, Value: "17"}, Comment: "id"},
		"ignored": {Default: initialddl.Default{Kind: initialddl.NativeExpression, Value: "custom()"}},
	}}
	db, m, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	m.ExpectQuery("SELECT a.attname,pg_get_expr").WithArgs("Archive", "OrderCopy").WillReturnRows(sqlmock.NewRows([]string{"name", "default"}).AddRow("orderID", "17"))
	m.ExpectQuery("SELECT col_description").WithArgs("Archive", "OrderCopy", "orderID").WillReturnRows(sqlmock.NewRows([]string{"comment"}).AddRow("id"))
	if err := prepareInitialPortable(context.Background(), sink, db, rule, "MySQL", table, nil, attrs, true); err != nil {
		t.Fatal(err)
	}
	if err := m.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
