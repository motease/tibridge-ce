// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type resumedXMLTableSource struct {
	externalsource.TableSource
	target *externalsource.TargetTable
}

func TestInitialDDLOracleNumberRangeMessage(t *testing.T) {
	r := externalsource.TableRule{Source: "APP.ORDERS", TargetSchema: "dst", TargetTable: "orders",
		Columns: map[string]string{"ID": "OrderID"}, ColumnTypes: map[string]string{"OTHER": "BIGINT"}}
	router, err := externalsource.NewRouter(&externalsource.MappingConfig{Tables: []externalsource.TableRule{r}})
	require.NoError(t, err)
	rule, _, err := router.Resolve(r.Source)
	require.NoError(t, err)
	want, err := mysqlInitialShape("CREATE TABLE orders(OrderID BIGINT NOT NULL PRIMARY KEY)", 0, false)
	require.NoError(t, err)
	want.oracleIntegerDigits = oracleIntegerDigits(rule, r, []oracleschema.Column{
		{Name: "ID", DataType: "NUMBER", Precision: 10, Scale: 0},
		{Name: "OTHER", DataType: "NUMBER", Precision: 10, Scale: 0},
	})
	require.Equal(t, map[string]int{"orderid": 10}, want.oracleIntegerDigits)
	got, err := mysqlInitialShape("CREATE TABLE orders(OrderID INT NOT NULL PRIMARY KEY)", 0, false)
	require.NoError(t, err)
	err = validateInitialShape(want, got, false)
	require.ErrorContains(t, err, "Oracle NUMBER(10,0) allows -9999999999..9999999999")
	require.ErrorContains(t, err, "signed BIGINT")
	require.NotContains(t, err.Error(), "9223372036854775807")
	require.NoError(t, validateInitialShape(want, want, false))
}

func TestInitialDDLOracleExactDecimalToTiDB(t *testing.T) {
	r := externalsource.TableRule{Source: "APP.ORDERS", TargetSchema: "dst", TargetTable: "orders"}
	router, err := externalsource.NewRouter(&externalsource.MappingConfig{Tables: []externalsource.TableRule{r}})
	require.NoError(t, err)
	rule, _, err := router.Resolve(r.Source)
	require.NoError(t, err)
	ddl := func(typ string) string { return "CREATE TABLE orders(id " + typ + " NOT NULL PRIMARY KEY)" }
	for _, tc := range []struct {
		precision int64
		target    string
		tidb, ok  bool
	}{
		{9, "DECIMAL(9,0)", true, true},
		{10, "DECIMAL(10,0)", true, true},
		{18, "DECIMAL(18,0)", true, true},
		{10, "DECIMAL(10,0) UNSIGNED", true, false},
		{10, "DECIMAL(9,0)", true, false},
		{10, "DECIMAL(10,1)", true, false},
		{10, "DECIMAL(10,0)", false, false},
		{10, "INT", true, false},
		{10, "BIGINT", true, true},
	} {
		col := oracleschema.Column{Name: "ID", DataType: "NUMBER", Precision: tc.precision}
		mapped, supported := oracleschema.TiDBType(col)
		require.True(t, supported)
		opts := mysqlInitialOptions{oracleIntegerDigits: oracleIntegerDigits(rule, r, []oracleschema.Column{col}), oracleToTiDB: tc.tidb}
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		mock.ExpectQuery("SELECT COUNT").WithArgs("dst", "orders").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
		mock.ExpectQuery("SHOW CREATE TABLE").WillReturnRows(sqlmock.NewRows([]string{"name", "ddl"}).AddRow("orders", ddl(tc.target)))
		err = prepareInitialMySQL(t.Context(), mysqlTarget{}, db, rule, ddl(mapped), false, initialddl.Attributes{}, opts)
		require.NoError(t, mock.ExpectationsWereMet())
		_ = db.Close()
		if !tc.ok {
			require.ErrorContains(t, err, "incompatible column id", tc.target)
			continue
		}
		require.NoError(t, err, tc.target)
		if tc.target == "BIGINT" {
			continue
		}
		info, err := externalsource.TableInfoFromCreateSQL(ddl(tc.target), 1)
		require.NoError(t, err)
		converter := externalsource.NewConverter(externalsource.BinaryHex)
		converter.ExactNumbers = true
		maximum := strings.Repeat("9", int(tc.precision))
		for _, value := range []string{"-" + maximum, "0", maximum} {
			d, err := converter.Datum(info.Columns[0], externalsource.Column{Value: value})
			require.NoError(t, err)
			require.Equal(t, value, d.GetMysqlDecimal().String())
		}
		for _, value := range []string{"1" + maximum, "-" + maximum + "0", "1.5"} {
			_, err := converter.Datum(info.Columns[0], externalsource.Column{Value: value})
			require.Error(t, err, value)
		}
	}
}

func (s resumedXMLTableSource) Get(context.Context, string, string) (*externalsource.TargetTable, error) {
	return s.target, nil
}

func TestResumeOracleXMLRejectsMissingMappedColumn(t *testing.T) {
	mapping := &externalsource.MappingConfig{Tables: []externalsource.TableRule{
		{Source: "APP.DOCS", TargetSchema: "dst", TargetTable: "docs", Columns: map[string]string{"PAYLOAD": "document"}},
	}}
	router, err := externalsource.NewRouter(mapping)
	require.NoError(t, err)
	catalog := &sqltarget.TargetTable{Name: "docs", Columns: []sqltarget.TargetColumn{{Name: "id"}}, UniqueKeys: [][]int{{0}}}
	getTarget := func() resumedXMLTableSource {
		target, err := externalsource.NewTargetTable("dst", externalsource.CarrierTableInfo(catalog, 11))
		require.NoError(t, err)
		return resumedXMLTableSource{target: target}
	}
	objects := []*cutObject{{xmlColumns: []string{"PAYLOAD"}}}
	err = validateResumedOracleXML(t.Context(), mapping, router, getTarget(), objects)
	require.ErrorContains(t, err, "missing mapped XMLTYPE columns")
	require.ErrorContains(t, err, "rerun the full snapshot")
	catalog.Columns = append(catalog.Columns, sqltarget.TargetColumn{Name: "document", Nullable: true})
	require.NoError(t, validateResumedOracleXML(t.Context(), mapping, router, getTarget(), objects))
}

func TestPostgresMySQLInitialDefaults(t *testing.T) {
	for _, tc := range []struct {
		version  string
		wantText bool
	}{{"8.0.42", true}, {"8.0.11-TiDB-v7.1.8", false}} {
		t.Run(tc.version, func(t *testing.T) {
			core, logs := observer.New(zap.WarnLevel)
			t.Cleanup(log.ReplaceGlobals(zap.New(core), &log.ZapProperties{}))
			attrs := initialddl.Attributes{Source: "public.test", AllowDefaultLoss: true, MySQLDefaults: (mysqlDefinitionEnvironment{version: tc.version}).defaultSupport()}
			var columns []oracleschema.TargetColumn
			for _, c := range []struct{ name, typ, expr string }{
				{"id", "CHAR(36)", "uuid_generate_v4()"},
				{"txtid", "LONGTEXT", "(uuid_generate_v4())::text"},
				{"obj", "JSON", "'{}'::jsonb"}, {"arr", "JSON", "'[]'::jsonb"},
				{"nested", "JSON", `'{"x":[false,null,"中",2]}'::jsonb`},
				{"notes", "LONGTEXT", `'A''b\c'::text`}, {"label", "VARCHAR(100)", "''::text"},
			} {
				d := initialddl.PostgresCatalogDefault(c.expr, "uuid_generate_v4()")
				columns = append(columns, oracleschema.TargetColumn{Name: c.name, Type: c.typ, NotNull: true, Attributes: initialddl.ColumnAttributes{Default: d}})
			}
			ddl, err := oracleschema.CreateTableWithAttributes("dst", "t", columns, []string{"id"}, nil, attrs)
			if err != nil {
				t.Fatal(err)
			}
			shape, err := mysqlInitialShape(ddl, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			if shape.options["notes"].hasDefault != tc.wantText || !shape.options["label"].hasDefault ||
				!shape.options["txtid"].expression || !shape.options["nested"].expression ||
				shape.options["obj"].defaultValue != "json_object()" || shape.options["arr"].defaultValue != "json_array()" {
				t.Fatalf("unexpected defaults: %+v", shape.options)
			}
			// SHOW CREATE adds a connection-charset introducer on JSON paths.
			shown := strings.NewReplacer("JSON_EXTRACT(", "json_extract(", ", '$'", ",_utf8mb4'$'", "CONCAT(", "concat(").Replace(ddl)
			actual, err := mysqlInitialShape(shown, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			if err := compareMySQLOptions(shape, actual, false); err != nil {
				t.Fatal(err)
			}
			if tc.wantText {
				changed, err := mysqlInitialShape(strings.Replace(ddl, "A''b", "a''b", 1), 0, false)
				if err != nil || compareMySQLOptions(shape, changed, false) == nil {
					t.Fatalf("failed to detect a changed text default: %v", err)
				}
			} else {
				warnings := logs.FilterMessage("initial structure warning").All()
				if len(warnings) != 1 || warnings[0].ContextMap()["source"] != attrs.Source || !strings.Contains(fmt.Sprint(warnings[0].ContextMap()["reason"]), "notes") {
					t.Fatalf("unexpected warnings: %+v", warnings)
				}
			}
		})
	}
}

func TestInitialDDLPostgresTextDefaultAdmission(t *testing.T) {
	r := externalsource.TableRule{
		Source: "app.public.messages", TargetSchema: "dst", TargetTable: "messages",
		Columns: map[string]string{"body": "rendered_content"}, IgnoreColumns: []string{"ignored"},
	}
	router, err := externalsource.NewRouter(&externalsource.MappingConfig{Tables: []externalsource.TableRule{r}})
	require.NoError(t, err)
	rule, _, err := router.Resolve(r.Source)
	require.NoError(t, err)
	attrs := initialddl.Attributes{
		Source: r.Source, MySQLDefaults: initialddl.TiDBDefaults,
		Columns: map[string]initialddl.ColumnAttributes{
			"body":    {Default: initialddl.PostgresDefault("''::text")},
			"note":    {Default: initialddl.PostgresDefault("'A''中'::text")},
			"ignored": {Default: initialddl.PostgresDefault("'skipped'::text")},
		},
	}
	columns := []sourceColumn{{Name: "id", tidb: func(bool) (string, bool) { return "BIGINT", true }}}
	for _, name := range []string{"body", "note", "ignored"} {
		columns = append(columns, sourceColumn{Name: name, tidb: func(bool) (string, bool) { return "LONGTEXT", true }})
	}
	render := func() (string, error) {
		return createTableSQLWithIndexes(rule, r, "PostgreSQL", columns, []string{"id"}, nil, attrs)
	}
	ddl, err := render()
	require.Empty(t, ddl)
	require.ErrorContains(t, err, "dst.messages")
	require.ErrorContains(t, err, `rendered_content (LONGTEXT) 源默认值 ""`)
	require.ErrorContains(t, err, `note (LONGTEXT) 源默认值 "A'中"`)
	require.NotContains(t, err.Error(), "ignored")

	attrs.AllowDefaultLoss = true
	ddl, err = render()
	require.NoError(t, err)
	require.NotContains(t, ddl, "LONGTEXT NOT NULL DEFAULT")
	attrs.AllowDefaultLoss = false
	r.ColumnTypes = map[string]string{"body": "VARCHAR(512)", "note": "VARCHAR(80)"}
	ddl, err = render()
	require.NoError(t, err)
	require.Contains(t, ddl, "DEFAULT ''")
	require.Contains(t, ddl, "DEFAULT 'A''中'")
}

func TestInitialDDLMySQLMapping(t *testing.T) {
	r := externalsource.TableRule{Source: "s.t", TargetSchema: "dst", TargetTable: "OrderCopy", Columns: map[string]string{"b": "TenantID"}, IgnoreColumns: []string{"d"}}
	router, err := externalsource.NewRouter(&externalsource.MappingConfig{Tables: []externalsource.TableRule{r}})
	if err != nil {
		t.Fatal(err)
	}
	rule, _, err := router.Resolve(r.Source)
	if err != nil {
		t.Fatal(err)
	}
	table := &mysqlbinlog.Table{Key: []int{2}}
	for _, name := range []string{"a", "b", "c", "d"} {
		table.Columns = append(table.Columns, mysqlbinlog.Column{Name: name, DataType: "int", ColumnType: "int"})
	}
	indexes := []initialddl.Index{{Name: "ix", NonUnique: true, Columns: []string{"a", "b"}}, {Name: "uk", Columns: []string{"c", "b"}}, {Name: "ignored", Columns: []string{"c", "d"}}}
	render := func() string {
		ddl, err := mysqlTargetTableSQL(rule, r, table, nil, []string{"b", "a"}, indexes, initialddl.Attributes{
			Comment: "Tenant orders", Columns: map[string]initialddl.ColumnAttributes{
				"b": {Comment: "Tenant's key", Generator: &initialddl.Generator{Source: "IDENTITY", Start: "7", Increment: "1"}},
				"d": {Default: initialddl.Default{Kind: initialddl.NativeExpression, Value: "unsupported()"}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return ddl
	}
	core, captured := observer.New(zap.WarnLevel)
	t.Cleanup(log.ReplaceGlobals(zap.New(core), &log.ZapProperties{}))
	ddl := render()
	messages := captured.FilterMessage("initial structure warning").All()
	if len(messages) != 1 || messages[0].ContextMap()["source"] != "s.t" || messages[0].ContextMap()["reason"] != "跳过唯一索引 ignored：缺少目标映射列 d" {
		t.Fatalf("warnings: %+v", messages)
	}
	for _, part := range []string{"`dst`.`OrderCopy`", "AUTO_INCREMENT COMMENT 'Tenant''s key'", "COMMENT='Tenant orders'", "AUTO_INCREMENT=7", "PRIMARY KEY (`TenantID`, `a`)", "KEY `ix` (`a`, `TenantID`)", "UNIQUE KEY `uk` (`c`, `TenantID`)"} {
		if !strings.Contains(ddl, part) {
			t.Fatal(ddl)
		}
	}
	if strings.Contains(ddl, "ignored") {
		t.Fatal(ddl)
	}
	// Keep TenantID as the leading member of an ordinary key when the
	// configured row key changes.
	r.Key = []string{"c"}
	if ddl := render(); !strings.Contains(ddl, "KEY `tibridge_auto_increment` (`TenantID`)") || !strings.Contains(ddl, "PRIMARY KEY (`c`)") {
		t.Fatal("explicit key lost")
	}
}

func TestInitialDDLExistingTarget(t *testing.T) {
	const expected = "CREATE TABLE t(a int not null,b int not null,c varchar(12),primary key(b,a))"
	cases := []struct {
		ddl   string
		valid bool
	}{
		{"a bigint not null,b int not null,c varchar(20),d int default 0,primary key(b,a)", true},
		{"a int not null,b int not null,c varchar(12),unique key uk(b,a)", true},
		{"a int not null,b int not null,c varchar(12),primary key(a,b)", false},
		{"a int,b int,c varchar(12),unique key uk(b,a)", false},
		{"a int not null,b int not null,primary key(b,a)", false},
		{"a int not null,b int not null,c varchar(5),primary key(b,a)", false},
		{"a int not null,b int not null,c varchar(12) not null,primary key(b,a)", false},
		{"a int not null,b int not null,c varchar(12),d int not null,primary key(b,a)", false},
		{"a int not null,b int not null,c varchar(12),primary key(b,a),unique key uk(c(3))", false},
	}
	for _, tc := range cases {
		db, m, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		m.ExpectQuery("SELECT COUNT").WithArgs("s", "t").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
		m.ExpectQuery("SHOW CREATE TABLE").WillReturnRows(sqlmock.NewRows([]string{"name", "ddl"}).AddRow("t", "CREATE TABLE t("+tc.ddl+")"))
		err = prepareInitialMySQL(context.Background(), mysqlTarget{}, db, &externalsource.ResolvedRule{TargetSchema: "s", TargetTable: "t"}, expected, false, initialddl.Attributes{}, mysqlInitialOptions{})
		if (err == nil) != tc.valid {
			t.Fatalf("%s: %v", tc.ddl, err)
		}
		if err := m.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
		db.Close()
	}
}

func TestInitialDDLFillOracleTableComment(t *testing.T) {
	const base = "CREATE TABLE t(id INT NOT NULL PRIMARY KEY COMMENT 'Ledger entry identifier')"
	const comment = "Owner's ledger \\ 账户"
	const table = "`ledger`.`ac``counts`"
	rule := &externalsource.ResolvedRule{Source: "APP.ACCOUNTS", TargetSchema: "ledger", TargetTable: "ac`counts"}
	for _, tc := range []struct {
		name, existingComment, otherChange string
		auto, fill, expectAlter            bool
		readback, wantError                string
	}{
		{name: "fill and read back", auto: true, fill: true, expectAlter: true, readback: comment},
		{name: "second preparation", existingComment: comment, auto: true, fill: true},
		{name: "retain target comment", existingComment: "Local ledger", auto: true, fill: true, wantError: "table comment differs"},
		{name: "precreated table", fill: true},
		{name: "other automatic route", auto: true, wantError: "table comment differs"},
		{name: "other definition mismatch", auto: true, fill: true, otherChange: "Different column comment", wantError: "column id comment differs"},
		{name: "unsuccessful readback", auto: true, fill: true, expectAlter: true, wantError: "table comment differs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, sqlMode := range []string{"", "NO_BACKSLASH_ESCAPES"} {
				db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { db.Close() })
				attrs := initialddl.Attributes{Comment: comment, Columns: map[string]initialddl.ColumnAttributes{}, NoBackslashEscapes: sqlMode != ""}
				ddl := func(c string) string {
					return base + " COMMENT=" + initialddl.MySQLLiteral(c, attrs.NoBackslashEscapes)
				}
				show := func(def string) {
					mock.ExpectQuery("SHOW CREATE TABLE " + table).WillReturnRows(sqlmock.NewRows([]string{"name", "ddl"}).AddRow(rule.TargetTable, def))
				}
				mock.ExpectQuery("SELECT @@SESSION.sql_mode").WillReturnRows(sqlmock.NewRows([]string{"mode"}).AddRow(sqlMode))
				mock.ExpectQuery("SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?").
					WithArgs(rule.TargetSchema, rule.TargetTable).WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
				existingDDL := ddl(tc.existingComment)
				if tc.otherChange != "" {
					existingDDL = strings.Replace(existingDDL, "Ledger entry identifier", tc.otherChange, 1)
				}
				show(existingDDL)
				if tc.expectAlter {
					mock.ExpectExec("ALTER TABLE " + table + " COMMENT=" + initialddl.MySQLLiteral(comment, attrs.NoBackslashEscapes)).
						WillReturnResult(sqlmock.NewResult(0, 0))
					show(ddl(tc.readback))
				}
				opts := mysqlInitialOptions{fillMissingTableComment: tc.fill}
				err = prepareInitialMySQL(t.Context(), mysqlTarget{}, db, rule, ddl(comment), tc.auto, attrs, opts)
				if (err == nil) != (tc.wantError == "") || err != nil && !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("mode %q: got %v, want %q", sqlMode, err, tc.wantError)
				}
				if err := mock.ExpectationsWereMet(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestInitialDDLBatchRejectsPartialTargets(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rules := []externalsource.TableRule{{Source: "s.bad"}, {Source: "s.ok"}, {Source: "s.missing"}}
	for _, table := range []string{"bad", "ok", "missing"} {
		exists := 1
		if table == "missing" {
			exists = 0
		}
		mock.ExpectQuery("SELECT COUNT").WithArgs("dst", table).WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(exists))
		if exists == 1 {
			cols := "id int not null primary key"
			if table == "bad" {
				cols = "x int not null primary key"
			}
			mock.ExpectQuery("SHOW CREATE TABLE").WillReturnRows(sqlmock.NewRows([]string{"name", "ddl"}).AddRow(table, "CREATE TABLE t("+cols+")"))
		}
	}
	err = walkInitialStructures(context.Background(), rules, "prepare", func(i int, rule externalsource.TableRule) error {
		target := externalsource.ResolvedRule{Source: rule.Source, TargetSchema: "dst", TargetTable: strings.TrimPrefix(rule.Source, "s.")}
		return prepareInitialMySQL(context.Background(), mysqlTarget{}, db, &target, "CREATE TABLE t(id int not null primary key)", false, initialddl.Attributes{}, mysqlInitialOptions{})
	})
	if !externalsource.IsFatal(err) || !strings.Contains(err.Error(), "missing mapped column id") || !strings.Contains(err.Error(), "missing precreated target dst.missing") || strings.Contains(err.Error(), "s.ok") {
		t.Fatalf("unexpected classification or report: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestInitialDDLMSSQLDecimalToTiDBUnsigned(t *testing.T) {
	table := func(typ string) string {
		return "CREATE TABLE t (id INT PRIMARY KEY COMMENT 'Row identifier', n " + typ + " COMMENT 'Source position') COMMENT='Replication positions'"
	}
	for _, tc := range []struct {
		src, dst string
		tidb, ok bool
	}{
		{"DECIMAL(20,0)", "BIGINT UNSIGNED", true, true},
		{"DECIMAL(20,0)", "BIGINT UNSIGNED", false, false},
		{"DECIMAL(20,0)", "BIGINT", true, false},
		{"DECIMAL(20,0)", "INT UNSIGNED", true, false},
		{"DECIMAL(20,1)", "BIGINT UNSIGNED", true, false},
		{"DECIMAL(21,0)", "BIGINT UNSIGNED", true, false},
	} {
		want, err := mysqlInitialShape(table(tc.src), 0, false)
		if err != nil {
			t.Fatal(err)
		}
		got, err := mysqlInitialShape(table(tc.dst), 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := validateInitialShape(want, got, tc.tidb); (err == nil) != tc.ok {
			t.Errorf("%s -> %s (SQL Server to TiDB: %t): %v", tc.src, tc.dst, tc.tidb, err)
		}
	}
	info, err := externalsource.TableInfoFromCreateSQL(table("BIGINT UNSIGNED"), 1)
	if err != nil {
		t.Fatal(err)
	}
	converter := externalsource.NewConverter(externalsource.BinaryHex)
	for _, input := range []string{"0", "18446744073709551615", "-1", "18446744073709551616"} {
		d, err := converter.Datum(info.Columns[1], externalsource.Column{Value: input})
		expected := input == "0" || input == "18446744073709551615"
		if (err == nil) != expected || expected && fmt.Sprint(d.GetUint64()) != input {
			t.Errorf("converting %s: %v, %v", input, d, err)
		}
	}
}

func TestInitialDDLMSSQLToTiDBTargetOnUpdate(t *testing.T) {
	const clock = " DEFAULT CURRENT_TIMESTAMP(6)"
	const refresh = " ON UPDATE CURRENT_TIMESTAMP(6)"
	shape := func(typ, options string) initialShape {
		t.Helper()
		ddl := "CREATE TABLE t (modified " + typ + "(6) NOT NULL" + options + " COMMENT 'Last modification time') COMMENT='Modification history'"
		s, err := mysqlInitialShape(ddl, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	for _, tc := range []struct {
		name, typ, source, target string
		mssqlToTiDB               bool
		wantError                 string
	}{
		{"extra target clause", "TIMESTAMP", clock, clock + refresh, true, ""},
		{"datetime column", "DATETIME", clock, clock + refresh, true, ""},
		{"other route", "TIMESTAMP", clock, clock + refresh, false, "ON UPDATE differs"},
		{"missing target clause", "DATETIME", clock + refresh, clock, true, "ON UPDATE differs"},
		{"no source default", "DATETIME", "", refresh, true, "ON UPDATE differs"},
		{"different default", "TIMESTAMP", clock, " DEFAULT '2020-01-01 00:00:00'" + refresh, true, "default differs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := compareMySQLOptions(shape(tc.typ, tc.source), shape(tc.typ, tc.target), tc.mssqlToTiDB)
			if tc.wantError == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("expected %q, got %v", tc.wantError, err)
			}
		})
	}
}

func TestInitialDDLIndexAliases(t *testing.T) {
	shape := func(indexes string, ignoreDirection bool) initialShape {
		t.Helper()
		s, err := mysqlInitialShape("CREATE TABLE t (id INT PRIMARY KEY COMMENT 'Row identifier', a VARCHAR(40) COMMENT 'Account code', b INT COMMENT 'Revision', "+indexes+") COMMENT='Account revisions'", 0, ignoreDirection)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	const srcIndex = "UNIQUE KEY src (a(10), b DESC) COMMENT 'lookup'"
	want := shape(srcIndex, false)
	for _, tc := range []struct {
		ddl string
		ok  bool
	}{
		{"UNIQUE KEY dst (a(10), b DESC) COMMENT 'lookup'", true},
		{"UNIQUE KEY dst (a(10), b DESC) COMMENT 'other'", false},
		{"KEY dst (a(10), b DESC) COMMENT 'lookup'", false},
		{"UNIQUE KEY dst (a(12), b DESC) COMMENT 'lookup'", false},
		{"UNIQUE KEY dst (a(10), b ASC) COMMENT 'lookup'", false},
		{"UNIQUE KEY dst (b DESC, a(10)) COMMENT 'lookup'", false},
		{"KEY src (a), UNIQUE KEY dst (a(10), b DESC) COMMENT 'lookup'", false},
	} {
		if err := compareMySQLOptions(want, shape(tc.ddl, false), false); (err == nil) != tc.ok {
			t.Errorf("%s: %v", tc.ddl, err)
		}
	}
	var attrs initialddl.Attributes
	applyMySQLAttributes(mysqlDefinitionEnvironment{version: "8.0.11-TiDB-v7.1.8"}, &attrs, nil, nil)
	if err := compareMySQLOptions(shape(srcIndex, attrs.IgnoreIndexDirection), shape("UNIQUE KEY dst (a(10), b) COMMENT 'lookup'", attrs.IgnoreIndexDirection), false); err != nil {
		t.Fatal("TiDB ascending index readback:", err)
	}
}

func TestInitialDDLMySQLDecimalDefaultReadback(t *testing.T) {
	for _, tc := range []struct {
		name, typ, want, got string
		match                bool
	}{
		{"amount", "DECIMAL(12,2)", " DEFAULT 0", " DEFAULT '0.00'", true},
		{"quantity", "DECIMAL(10,2)", " DEFAULT 1", " DEFAULT '1.00'", true},
		{"unit price", "DECIMAL(12,4)", " DEFAULT 0", " DEFAULT '0.0000'", true},
		{"negative", "DECIMAL(12,4)", " DEFAULT -1.23", " DEFAULT '-1.2300'", true},
		{"wide exact", "DECIMAL(40,4)", " DEFAULT 9007199254740993.12", " DEFAULT '9007199254740993.1200'", true},
		{"wide different", "DECIMAL(40,4)", " DEFAULT 9007199254740993.12", " DEFAULT '9007199254740992.1200'", false},
		{"rounded", "DECIMAL(12,2)", " DEFAULT 1.234", " DEFAULT '1.23'", false},
		{"absent", "DECIMAL(12,2)", "", " DEFAULT '0.00'", false},
		{"text", "VARCHAR(10)", " DEFAULT '1'", " DEFAULT '1.00'", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := mysqlInitialShape("CREATE TABLE t (n "+tc.typ+tc.want+")", 0, false)
			require.NoError(t, err)
			got, err := mysqlInitialShape("CREATE TABLE t (n "+tc.typ+tc.got+")", 0, false)
			require.NoError(t, err)
			err = compareMySQLOptions(want, got, false)
			if tc.match {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "default differs")
			}
		})
	}
}

func TestInitialDDLMySQLBinaryUUIDReadback(t *testing.T) {
	expr := func(value string) mysqlColumnOptions {
		return mysqlColumnOptions{hasDefault: true, expression: true, defaultValue: value}
	}
	plain := expr("uuid_to_bin(uuid())")
	if !plain.sameDefault(expr("UUID_TO_BIN((uuid()),0)")) || plain.sameDefault(expr("uuid_to_bin(uuid(),1)")) {
		t.Fatal("wrong UUID swap flag on readback")
	}
	if !expr("uuid_to_bin('6ccd780c-baba-1026-9564-5b8c656024db',1)").sameDefault(expr("uuid_to_bin('1026BABA6CCD780C95645B8C656024DB')")) {
		t.Fatal("equivalent fixed UUID defaults differ on readback")
	}
}

func TestInitialSQLServerMySQLDefaultsAndIdentity(t *testing.T) {
	for _, tc := range []struct {
		version, seed, next, wantDefault string
		warnings                         int
	}{
		{"8.0.42", "105", "105", "(UTC_TIMESTAMP(6))", 1},
		{"8.0.11-TiDB-v7.1.8", "105", "115", "CURRENT_TIMESTAMP(6)", 2},
	} {
		t.Run(tc.version, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			core, logs := observer.New(zap.WarnLevel)
			t.Cleanup(log.ReplaceGlobals(zap.New(core), &log.ZapProperties{}))
			mock.ExpectQuery("SELECT VERSION").WillReturnRows(sqlmock.NewRows([]string{"version", "product", "mode"}).AddRow(tc.version, "", ""))
			gen := &initialddl.Generator{Source: "IDENTITY", Start: tc.seed, Increment: "5", Next: tc.next}
			attrs := initialddl.Attributes{Source: "s.t", AllowDefaultLoss: true, Columns: map[string]initialddl.ColumnAttributes{
				"id":         {Generator: gen},
				"updated_at": {Default: initialddl.SourceFunction("SQL Server", "(sysutcdatetime())")},
				"token":      {Default: initialddl.SourceFunction("SQL Server", "(CONVERT([varbinary](16),newid()))")},
				"ignored":    {Default: initialddl.SourceFunction("SQL Server", "(sysutcdatetime())")},
			}}
			if err := prepareMySQLAttributes(context.Background(), db, &attrs, nil, func(name string) bool { return name != "ignored" }); err != nil {
				t.Fatal(err)
			}
			if gen.Start != "105" || gen.Increment != "1" || gen.Next != tc.next {
				t.Fatal(gen)
			}
			cols := []oracleschema.TargetColumn{
				{Name: "id", Type: "INT", NotNull: true, Attributes: attrs.Columns["id"]},
				{Name: "updated_at", Type: "DATETIME(6)", NotNull: true, Attributes: attrs.Columns["updated_at"]},
				{Name: "token", Type: "VARBINARY(16)", Attributes: attrs.Columns["token"]},
			}
			ddl, err := oracleschema.CreateTableWithAttributes("dst", "t", cols, []string{"id"}, nil, attrs)
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{"DEFAULT " + tc.wantDefault, "DEFAULT (UUID_TO_BIN(UUID()))", "AUTO_INCREMENT=" + tc.next} {
				if !strings.Contains(ddl, want) {
					t.Fatalf("missing %s in %s", want, ddl)
				}
			}
			want, err := mysqlInitialShape(ddl, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			got, err := mysqlInitialShape(strings.ToLower(ddl), 0, false)
			if err != nil {
				t.Fatal(err)
			}
			if err := compareMySQLOptions(want, got, false); err != nil {
				t.Fatal(err)
			}
			msgs := logs.FilterMessage("initial structure warning").All()
			var reasons []string
			for _, m := range msgs {
				if m.ContextMap()["source"] != "s.t" {
					t.Fatal(m)
				}
				reasons = append(reasons, fmt.Sprint(m.ContextMap()["reason"]))
			}
			s := strings.Join(reasons, " ")
			if len(reasons) != tc.warnings || !strings.Contains(s, "步长 5") || strings.Contains(s, "ignored") || (tc.warnings == 2) != strings.Contains(s, "+00:00") {
				t.Fatal(s)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestInitialDDLUTCReadback(t *testing.T) {
	const ddl = "CREATE TABLE t (id INT PRIMARY KEY, c DATETIME(3) DEFAULT (UTC_TIMESTAMP(6)), s VARCHAR(100) DEFAULT 'DEFAULT (UTC_TIMESTAMP(3))' COMMENT 'utc_timestamp')"
	want, err := mysqlInitialShape(ddl, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if c := want.options["c"]; c.defaultValue != "utc_timestamp(6)" || !c.expression {
		t.Fatal(c)
	}
	if s := want.options["s"]; s.defaultValue != "DEFAULT (UTC_TIMESTAMP(3))" || s.expression {
		t.Fatal(s)
	}
	for _, change := range []string{"CURRENT_TIMESTAMP(3)", "(utc_timestamp(3))"} {
		got, err := mysqlInitialShape(strings.Replace(ddl, "(UTC_TIMESTAMP(6))", change, 1), 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := compareMySQLOptions(want, got, false); err == nil {
			t.Fatal("accepted mismatched default", change)
		}
	}
}

func TestInitialDDLIdentityNormalizationLimits(t *testing.T) {
	for _, tc := range []struct{ source, start, step string }{
		{"IDENTITY", "105", "-5"}, {"IDENTITY", "0", "5"}, {"IDENTITY", "1", "0"},
		{"Oracle identity", "105", "5"}, {"AUTO_INCREMENT", "105", "5"},
	} {
		g := initialddl.Generator{Source: tc.source, Start: tc.start, Increment: tc.step, Next: tc.start}
		want := g
		normalizeMySQLGenerator("s.t", "id", &g)
		if g != want {
			t.Errorf("unexpected normalization of %+v to %+v", want, g)
		}
	}
}

func TestInitialDDLPlanChecksEveryDefaultBeforeApplying(t *testing.T) {
	tables := []externalsource.TableRule{{Source: "app.valid"}, {Source: "app.first_error"}, {Source: "app.last_error"}}
	var applied []string
	run := func(checkOnly bool, support initialddl.MySQLDefaultSupport) error {
		var plan initialDDLPlan
		return plan.run(t.Context(), tables, checkOnly, func(i int, rule externalsource.TableRule) error {
			attrs := initialddl.Attributes{Source: rule.Source, MySQLDefaults: support}
			if i > 0 {
				if _, err := attrs.MySQLColumnDefault("body", "TEXT", initialddl.Default{Kind: initialddl.TextDefault, Value: "abc"}); err != nil {
					return err
				}
			}
			return plan.add(func() error { applied = append(applied, rule.Source); return nil })
		})
	}
	for _, checkOnly := range []bool{true, false} {
		err := run(checkOnly, initialddl.TiDBDefaults)
		require.ErrorContains(t, err, "app.first_error")
		require.ErrorContains(t, err, "app.last_error")
		require.Empty(t, applied)
	}
	require.NoError(t, run(true, initialddl.MySQL8Defaults))
	require.Empty(t, applied)
	require.NoError(t, run(false, initialddl.MySQL8Defaults))
	require.Equal(t, []string{"app.valid", "app.first_error", "app.last_error"}, applied)
}

func TestInitialDDLDefaultPolicyByTarget(t *testing.T) {
	utc := initialddl.SourceFunction("SQL Server", "(sysutcdatetime())")
	literal := initialddl.Default{Kind: initialddl.TextDefault, Value: "O'Brien"}
	for _, support := range []initialddl.MySQLDefaultSupport{initialddl.TiDBDefaults, initialddl.LegacyMySQLDefaults} {
		attrs := initialddl.Attributes{Source: "dbo.orders", MySQLDefaults: support}
		for _, typ := range []string{"TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT"} {
			_, err := attrs.MySQLColumnDefault("label", typ, literal)
			require.ErrorContains(t, err, "文本常量默认值")
		}
		_, err := attrs.MySQLColumnDefault("created", "DATETIME(6)", utc)
		require.ErrorContains(t, err, "UTC")
		value, err := attrs.MySQLColumnDefault("label", "VARCHAR(100)", literal)
		require.NoError(t, err)
		require.Equal(t, "'O''Brien'", value)
		attrs.AllowDefaultLoss = true
		value, err = attrs.MySQLColumnDefault("created", "DATETIME(6)", utc)
		require.NoError(t, err)
		require.Equal(t, "CURRENT_TIMESTAMP", value)
		_, err = attrs.MySQLColumnDefault("created", "DATETIME(6)", initialddl.Default{Kind: initialddl.NativeExpression, Value: "unknown()"})
		require.Error(t, err)
	}
	attrs := initialddl.Attributes{MySQLDefaults: initialddl.MySQL8Defaults}
	value, err := attrs.MySQLColumnDefault("created", "DATETIME(6)", utc)
	require.NoError(t, err)
	require.Equal(t, "(UTC_TIMESTAMP(6))", value)
	for _, tc := range []struct{ target, typ, want string }{
		{"Oracle", "CLOB", " DEFAULT EMPTY_CLOB()"},
		{"PostgreSQL", "text", " DEFAULT E''"},
		{"SQL Server", "nvarchar(max)", " DEFAULT N''"},
	} {
		clause, err := initialddl.PortableColumnClause(tc.target, tc.typ, initialddl.ColumnAttributes{Default: initialddl.Default{Kind: initialddl.TextDefault}})
		require.NoError(t, err)
		require.Equal(t, tc.want, clause)
	}
}
