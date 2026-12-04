// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"strings"
	"testing"
)

func TestMySQLHyphenatedRelationNames(t *testing.T) {
	for _, tc := range []struct{ targetEngine, schema, table string }{
		{"", "body-cam", "market_info"},
		{"tidb", "reporting-db", "market-info"},
		{"mysql", "reporting-db", "market-info"},
	} {
		t.Run(tc.targetEngine+"/"+tc.schema, func(t *testing.T) {
			task := newTestTask("mysql_names")
			task.TargetEngine = tc.targetEngine
			task.Source.Database, task.Target.Database = "body-cam", tc.schema
			task.Objects = []Object{{Kind: "table", Source: "body-cam.market_info", TargetSchema: tc.schema, TargetTable: tc.table}}
			store := newTestStore(t)
			if _, err := store.create(task); err != nil {
				t.Fatal(err)
			}
			saved, ok := store.get(task.ID)
			if !ok || len(saved.Objects) != 1 {
				t.Fatal("expected one mapped table")
			}
			obj := saved.Objects[0]
			if obj.Source != task.Objects[0].Source || obj.TargetSchema != tc.schema || obj.TargetTable != tc.table {
				t.Fatalf("unexpected saved mapping: %+v", obj)
			}
		})
	}

	t.Run("identifier boundaries", func(t *testing.T) {
		task := newTestTask("mysql_names")
		task.Objects = []Object{{Kind: "table", Source: "body-cam.market-info", TargetSchema: "body-cam", TargetTable: "market-info"}}
		if err := validateTask(&task); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"db.more.tables", "db.", "body cam.market_info", "body-cam/other.market_info", "db." + strings.Repeat("a", 65)} {
			task.Objects[0].Source = name
			if err := validateTask(&task); err == nil {
				t.Errorf("accepted invalid source %q", name)
			}
		}
		task.Objects[0].Source = "body-cam.market_info"
		task.Objects[0].TargetTable = "market.info"
		if err := validateTask(&task); err == nil {
			t.Error("accepted a qualified name in the target table field")
		}
		if ValidTaskID("body-cam") {
			t.Error("accepted a hyphenated task ID")
		}
		if validRelationName("postgres", "body-cam") {
			t.Error("accepted a hyphen under the PostgreSQL naming rules")
		}
	})
}
