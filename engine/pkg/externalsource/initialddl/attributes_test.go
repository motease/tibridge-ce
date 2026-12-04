// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"database/sql"
	"testing"
)

func TestCatalogDefaultsUseSemanticValues(t *testing.T) {
	mysql := func(typ, value string) Default {
		return mysqlCatalogDefault(typ, "", sql.NullString{String: value, Valid: true})
	}
	for _, tc := range []struct {
		name   string
		source Default
		kind   DefaultKind
		mysql  string
	}{
		{"missing", mysqlCatalogDefault("varchar", "", sql.NullString{}), NoDefault, ""},
		{"null", ParseScalar("((NULL))"), NullDefault, "NULL"},
		{"quoted null", mysql("varchar", "NULL"), TextDefault, "'NULL'"},
		{"numeric text", mysql("varchar", "001"), TextDefault, "'001'"},
		{"exact number", ParseScalar("((99999999999999999999.012300))"), NumberDefault, "99999999999999999999.012300"},
		{"SQL Server unicode", ParseScalar("((N'O''Brien中文'))"), TextDefault, "'O''Brien中文'"},
		{"timestamp function", mysql("timestamp", "CURRENT_TIMESTAMP(6)"), CurrentTimestamp, "CURRENT_TIMESTAMP(6)"},
		{"function as text", mysql("varchar", "CURRENT_TIMESTAMP(6)"), TextDefault, "'CURRENT_TIMESTAMP(6)'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.source.MySQLDefault(false)
			if err != nil || tc.source.Kind != tc.kind || got != tc.mysql {
				t.Fatalf("default %+v rendered as %q: %v", tc.source, got, err)
			}
		})
	}
	for _, expr := range []string{"(dbo.next_business_id())", "((1)+(2))", "'x' + 'y'"} {
		if _, err := ParseScalar(expr).MySQLDefault(false); err == nil {
			t.Errorf("accepted unevaluated expression %s", expr)
		}
	}
}

func TestMySQLLiteralUsesTargetSQLMode(t *testing.T) {
	input := `path\O'Brien`
	if got := MySQLLiteral(input, false); got != `'path\\O''Brien'` {
		t.Fatal(got)
	}
	if got := MySQLLiteral(input, true); got != `'path\O''Brien'` {
		t.Fatal(got)
	}
}

func TestInitialDDLMySQLUUIDToBin(t *testing.T) {
	catalog := func(expr string) Default {
		return mysqlCatalogDefault("binary", "DEFAULT_GENERATED", sql.NullString{String: expr, Valid: true})
	}
	const uuid = "6ccd780c-baba-1026-9564-5b8c656024db"
	for _, tc := range []struct {
		expr, want string
		kind       DefaultKind
	}{
		{"uuid_to_bin(uuid())", "(UUID_TO_BIN(UUID()))", BinaryUUID},
		{"((Uuid_To_Bin ( ((Uuid ( ))) , (0) )))", "(UUID_TO_BIN(UUID()))", BinaryUUID},
		{"UUID_TO_BIN(UUID(), 1)", "(UUID_TO_BIN(UUID(), 1))", SwappedBinaryUUID},
		{"uuid_to_bin('" + uuid + "')", "(UUID_TO_BIN('6CCD780CBABA102695645B8C656024DB'))", BinaryUUIDLiteral},
		{"uuid_to_bin(_utf8mb4'{" + uuid + "}', 1)", "(UUID_TO_BIN('1026BABA6CCD780C95645B8C656024DB'))", BinaryUUIDLiteral},
		{`uuid_to_bin(_utf8mb4\'` + uuid + `\',1)`, "(UUID_TO_BIN('1026BABA6CCD780C95645B8C656024DB'))", BinaryUUIDLiteral},
	} {
		d := catalog(tc.expr)
		for _, support := range []MySQLDefaultSupport{MySQL8Defaults, TiDBDefaults} {
			got, err := (Attributes{MySQLDefaults: support}).MySQLColumnDefault("token", "BINARY(16)", d)
			if err != nil || d.Kind != tc.kind || got != tc.want {
				t.Errorf("%s: got %+v, %q, %v; want %q", tc.expr, d, got, err, tc.want)
			}
		}
		if _, err := (Attributes{MySQLDefaults: LegacyMySQLDefaults}).MySQLColumnDefault("token", "BINARY(16)", d); err == nil {
			t.Errorf("legacy MySQL: %s: %v", tc.expr, err)
		}
	}
	for _, expr := range []string{"app.uuid_to_bin(uuid())", "uuid_to_bin(app.uuid())", "uuid_to_bin(uuid(),)", "uuid_to_bin(uuid(), 1, 0)", "uuid_to_bin(uuid(), on_swap)", "uuid_to_bin('not-a-uuid')", "uuid_to_bin(uuid()) + 1"} {
		if _, err := catalog(expr).MySQLDefault(false); err == nil {
			t.Errorf("unexpected mapping for %s", expr)
		}
	}
	for _, target := range []string{"PostgreSQL", "SQL Server", "Oracle"} {
		if catalog("uuid_to_bin(uuid())").portableFunction(target) != binaryUUIDDefault(target) {
			t.Errorf("missing binary UUID mapping for %s", target)
		}
		if got := catalog("uuid_to_bin(uuid(),1)").portableFunction(target); got != "" {
			t.Errorf("%s would change UUID byte order: %s", target, got)
		}
		fixed := catalog("uuid_to_bin('" + uuid + "',1)")
		sql, ok := fixed.literalSQL(target)
		if !ok || CatalogLiteral(target, fixed, sql) != fixed {
			t.Errorf("%s did not round-trip the fixed UUID %s", target, sql)
		}
	}
}
