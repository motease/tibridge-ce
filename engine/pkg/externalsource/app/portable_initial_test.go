// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"regexp"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/oracle"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/postgres"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/sqlserver"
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

type initialSQLServerCatalog struct {
	*sqlserver.Dialect
	table *sqltarget.TargetTable
	loads int
}

func (d *initialSQLServerCatalog) LoadTable(context.Context, sqltarget.Querier, string, string) (*sqltarget.TargetTable, error) {
	d.loads++
	if d.loads < 3 {
		return nil, nil
	}
	return d.table, nil
}

func (d initialOracleCatalog) LoadTable(context.Context, sqltarget.Querier, string, string) (*sqltarget.TargetTable, error) {
	return d.table, nil
}

func TestInitialOracleSQLServerDecimalMapping(t *testing.T) {
	ruleConfig := externalsource.TableRule{Source: "APP.SOURCE_TABLE", TargetSchema: "replica", TargetTable: "target_table"}
	router, err := externalsource.NewRouter(&externalsource.MappingConfig{Tables: []externalsource.TableRule{ruleConfig}})
	if err != nil {
		t.Fatal(err)
	}
	rule, _, err := router.Resolve(ruleConfig.Source)
	if err != nil {
		t.Fatal(err)
	}
	dialect := &sqlserver.Dialect{}
	target := sqlTarget{kind: targetTSQL, dialect: dialect}
	columns := oracleColumns([]oracleschema.Column{
		{Name: "ID", DataType: "NUMBER", Precision: 9, Scale: 0},
		{Name: "AMOUNT", DataType: "NUMBER", Precision: 20, Scale: 4},
		{Name: "VAL", DataType: "NUMBER", Precision: -1, Scale: -1},
		{Name: "FREE_NUMBER", DataType: "NUMBER", Precision: -1, Scale: -1},
		{Name: "ORACLE_FLOAT", DataType: "FLOAT", Precision: 126, Scale: -1},
	}, "", "")
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectQuery("SELECT t.object_id").WithArgs("replica", "target_table").
		WillReturnRows(sqlmock.NewRows([]string{"id", "schema", "table"}))
	err = preparePortableColumns(nil, t.Context(), target, db, rule, ruleConfig, "Oracle", columns, []string{"ID"}, nil, initialddl.Attributes{}, true)
	for _, want := range []string{"APP.SOURCE_TABLE", "val (NUMBER)", "free_number (NUMBER)", "oracle_float (FLOAT(126))", "column_types"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("expected %q in the error, got %v", want, err)
		}
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}

	ruleConfig.ColumnTypes = map[string]string{"VAL": "DECIMAL(38,0)", "FREE_NUMBER": "DOUBLE", "ORACLE_FLOAT": "DOUBLE"}
	table, err := targetIRTable(dialect.FoldName, rule, ruleConfig, "Oracle", columns, []string{"ID"})
	if err != nil {
		t.Fatal(err)
	}
	if err := checkOracleSQLServerNumericDDL(target, "Oracle", rule.Source, table); err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"int", "decimal(20,4)", "decimal(38,0)", "float", "float"} {
		if got := dialect.ColumnType(table.Columns[i].Type); got != want {
			t.Errorf("column %s: got %s, want %s", table.Columns[i].Name, got, want)
		}
	}
}

func TestInitialOracleSQLServerUnicodeCollation(t *testing.T) {
	config := externalsource.TableRule{Source: "APP.LANG", TargetSchema: "replica", TargetTable: "lang"}
	router, err := externalsource.NewRouter(&externalsource.MappingConfig{Tables: []externalsource.TableRule{config}})
	if err != nil {
		t.Fatal(err)
	}
	rule, _, err := router.Resolve(config.Source)
	if err != nil {
		t.Fatal(err)
	}
	const supported = "Latin1_General_100_CI_AS_SC"
	for _, tc := range []struct {
		name, database, override string
		version                  int
	}{
		{"legacy", "Chinese_PRC_CI_AS", supported, 0},
		{"capable_default", supported, "", 2},
		{"no_candidate", "Chinese_PRC_CI_AS", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			number := ir.Type{Kind: ir.KindInt, Bits: 32}
			shortText := ir.Type{Kind: ir.KindString, Length: 40}
			longText := ir.Type{Kind: ir.KindString}
			table := ir.Table{Schema: "replica", Name: "lang", Columns: []ir.Column{
				{Name: "id", Type: number},
				{Name: "national_variable", Type: shortText, Nullable: true},
				{Name: "national_long_text", Type: longText, Nullable: true},
			}, HandleKey: []int{0}}
			d := &initialSQLServerCatalog{Dialect: sqlserver.New(), table: &sqltarget.TargetTable{
				Schema: "replica", Name: "lang", UniqueKeys: [][]int{{0}}, Columns: []sqltarget.TargetColumn{
					{Name: "id", Type: number},
					{Name: "national_variable", Type: ir.Type{Kind: ir.KindString, Length: 80}, Nullable: true},
					{Name: "national_long_text", Type: longText, Nullable: true},
				},
			}}
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.ExpectQuery("FROM sys.databases").WillReturnRows(
				sqlmock.NewRows([]string{"name", "version"}).AddRow(tc.database, tc.version))
			collate := ""
			if tc.version == 0 {
				rows := sqlmock.NewRows([]string{"name"})
				if tc.override != "" {
					rows.AddRow(tc.override)
					collate = " COLLATE " + tc.override
				}
				mock.ExpectQuery("FROM sys.fn_helpcollations").WithArgs(
					"Chinese_PRC_CI_AS_SC", "Chinese_PRC_100_CI_AS_SC", supported).WillReturnRows(rows)
			}
			mock.ExpectQuery("FROM sys.schemas").WithArgs("replica").WillReturnRows(sqlmock.NewRows([]string{"name"}).AddRow("replica"))
			mock.ExpectBegin()
			mock.ExpectExec(regexp.QuoteMeta("[id] int NOT NULL, [national_variable] nvarchar(80)" + collate +
				" NULL, [national_long_text] nvarchar(max)" + collate + " NULL")).WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectCommit()
			target := sqlTarget{kind: targetTSQL, dialect: d}
			source := oracleColumns([]oracleschema.Column{{Name: "NATIONAL_VARIABLE", DataType: "VARCHAR2", CharLength: 40, DataLength: 160}}, "AL32UTF8", "AL16UTF16")
			widths := oracleSQLServerTextWidths(target, "Oracle", rule, config, source)
			err = prepareInitialPortable(nil, t.Context(), target, db, rule, "Oracle", table, nil, initialddl.Attributes{}, true, widths)
			if err != nil {
				t.Fatal(err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOracleSQLServerWidenedPrimaryKeyFitsOrFailsBeforeDDL(t *testing.T) {
	table := ir.Table{Schema: "replica", Name: "lang", HandleKey: []int{0, 1}, Columns: []ir.Column{
		{Name: "text", Type: ir.Type{Kind: ir.KindString, Length: 250}},
		{Name: "id", Type: ir.Type{Kind: ir.KindInt, Bits: 32}},
	}}
	d := sqlserver.New()
	if _, err := widenOracleSQLServerText(t.Context(), nil, table, map[string]int{"text": 449}, d, nil); err == nil || !strings.Contains(err.Error(), "902 bytes") {
		t.Fatalf("expected compound key overflow, got %v", err)
	}
	if got, err := widenOracleSQLServerText(t.Context(), nil, table, map[string]int{"text": 448}, d, nil); err != nil ||
		got.Columns[0].Type.Length != 448 || table.Columns[0].Type.Length != 250 {
		t.Fatalf("incorrect width for key at 900 bytes: %+v, %v", got, err)
	}
}

func TestOracleSQLServerWidthUsesTheColumnCharacterSet(t *testing.T) {
	input := []oracleschema.Column{
		{Name: "NVAR", DataType: "NVARCHAR2", CharLength: 300, DataLength: 600},
		{Name: "VAR", DataType: "VARCHAR2", CharLength: 40, DataLength: 160},
	}
	cols := oracleColumns(input, "AL32UTF8", "AL16UTF16")
	if cols[0].sqlServerTextWidth != 300 || cols[1].sqlServerTextWidth != 80 {
		t.Fatalf("got national width %d and database width %d", cols[0].sqlServerTextWidth, cols[1].sqlServerTextWidth)
	}
	cols = oracleColumns(input, "ZHS16GBK", "UTF8")
	if cols[0].sqlServerTextWidth != 600 || cols[1].sqlServerTextWidth != 40 {
		t.Fatalf("got national width %d and database width %d", cols[0].sqlServerTextWidth, cols[1].sqlServerTextWidth)
	}
}

func TestOracleSQLServerNonclusteredKeyUsesConnectedServer(t *testing.T) {
	table := ir.Table{Schema: "replica", Name: "lang", HandleKey: []int{0}, Columns: []ir.Column{
		{Name: "id", Type: ir.Type{Kind: ir.KindInt, Bits: 32}},
		{Name: "text", Type: ir.Type{Kind: ir.KindString, Length: 300}},
	}}
	for _, tc := range []struct {
		version string
		edition int
		ok      bool
	}{
		{"12.0.6024", 3, false},
		{"13.0.6300", 3, true},
		{"12.0.2000", 5, true},
	} {
		t.Run(tc.version, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.ExpectQuery("SELECT CAST").WillReturnRows(sqlmock.NewRows([]string{"version", "edition"}).AddRow(tc.version, tc.edition))
			got, err := widenOracleSQLServerText(t.Context(), db, table, map[string]int{"text": 600}, sqlserver.New(),
				[]ir.Index{{Name: "text_key", Columns: []string{"text"}}})
			if tc.ok && (err != nil || got.Columns[1].Type.Length != 600) ||
				!tc.ok && (err == nil || !strings.Contains(err.Error(), "SQL Server permits 900")) {
				t.Fatalf("unexpected result: %+v, %v", got, err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOracleSQLServerExistingTextWidthIsNotChanged(t *testing.T) {
	const source = "APP.LANG"
	config := externalsource.TableRule{Source: source, TargetSchema: "replica", TargetTable: "lang"}
	router, err := externalsource.NewRouter(&externalsource.MappingConfig{Tables: []externalsource.TableRule{config}})
	if err != nil {
		t.Fatal(err)
	}
	rule, _, err := router.Resolve(source)
	if err != nil {
		t.Fatal(err)
	}
	id := ir.Type{Kind: ir.KindInt, Bits: 32}
	text := ir.Type{Kind: ir.KindString, Length: 40}
	table := ir.Table{Schema: "replica", Name: "lang", HandleKey: []int{0},
		Columns: []ir.Column{{Name: "id", Type: id}, {Name: "text", Type: text, Nullable: true}}}
	d := &initialSQLServerCatalog{Dialect: sqlserver.New(), loads: 2, table: &sqltarget.TargetTable{
		Schema: table.Schema, Name: table.Name, UniqueKeys: [][]int{{0}},
		Columns: []sqltarget.TargetColumn{{Name: "id", Type: id}, {Name: "text", Type: text, Nullable: true}},
	}}
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	err = prepareInitialPortable(nil, t.Context(), sqlTarget{kind: targetTSQL, dialect: d}, db, rule, "Oracle",
		table, nil, initialddl.Attributes{}, true, map[string]int{"text": 80})
	if err != nil {
		t.Fatal(err)
	}
	if d.loads != 3 {
		t.Fatalf("unexpected reload of existing target: %d", d.loads)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestInitialDDLOracleEmptyDefault(t *testing.T) {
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
		{"default protection", "PostgreSQL", "", "无法保留空字符串默认值", true, false},
		{"null", "PostgreSQL", "NULL", "", true, false},
		{"empty literal", "PostgreSQL", "''", "", true, false},
		{"space is a value", "PostgreSQL", "' '", "default differs", true, false},
		{"lob is a value", "PostgreSQL", "EMPTY_CLOB()", "default differs", true, false},
		{"required target", "PostgreSQL", "", "rejects source NULL", false, false},
		{"row key", "PostgreSQL", "", "row key ID", true, true},
		{"strict Oracle", "PostgreSQL", "", "cannot preserve an empty non-NULL value", true, false},
		{"default protection", "MySQL", "", "无法保留空字符串默认值", true, false},
		{"default protection", "SQL Server", "", "无法保留空字符串默认值", true, false},
		{"converted", "MySQL", "NULL", "", true, false},
		{"converted", "SQL Server", "NULL", "", true, false},
	} {
		t.Run(tc.source+"/"+tc.name, func(t *testing.T) {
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
			attrs := initialddl.Attributes{AllowDefaultLoss: tc.name != "default protection", Columns: map[string]initialddl.ColumnAttributes{col: {Default: initialddl.Default{Kind: initialddl.TextDefault}}}}
			db, m, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if tc.catalog != "" {
				m.ExpectQuery("SELECT COLUMN_NAME,DATA_DEFAULT").WithArgs("APP", "SHARES").WillReturnRows(sqlmock.NewRows([]string{"column_name", "data_default"}).AddRow("SUBJECT", tc.catalog))
			}
			err = prepareInitialPortable(nil, context.Background(), sink, db, rule, tc.source, table, nil, attrs, true, nil)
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
	if err := prepareInitialPortable(nil, context.Background(), sink, db, rule, "MySQL", table, nil, attrs, true, nil); err != nil {
		t.Fatal(err)
	}
	if err := m.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
