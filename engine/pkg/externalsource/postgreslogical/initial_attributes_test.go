// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgreslogical

import (
	"strings"
	"testing"

	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
)

func TestInitialCatalogSequenceBinding(t *testing.T) {
	const expr = "nextval('sales.seq'::regclass)"
	calls := 0
	a, err := readInitialAttributes(Table{Schema: "sales", Name: "orders"}, func(c string) bool { return c != "omitted" }, func(q string, args ...string) ([][]string, error) {
		calls++
		switch {
		case q == initialAttributesSQL:
			return [][]string{
				{"OrderID", "orders", "id", expr, "", "42", "sales.seq", "0", "sales", "seq", ""},
				{"shared", "orders", "", expr, "", "42", "sales.seq", "1", "sales", "seq", ""},
				{"derived", "orders", "", expr + " + 1", "", "42", "sales.seq", "1", "sales", "seq", ""},
				{"omitted", "orders", "", expr, "", "43", "not_visible", "0", "sales", "not_visible", ""},
				{"uid", "orders", "", "(ext.uuid_generate_v4())::text", "", "", "", "0", "", "", "ext.uuid_generate_v4()"},
				{"business_id", "orders", "", "uuid_generate_v4()", "", "", "", "0", "", "", ""},
			}, nil
		case strings.Contains(q, "FROM pg_sequence"):
			if len(args) != 1 || args[0] != "42" {
				t.Fatalf("wrong sequence %v", args)
			}
			return [][]string{{"10", "5", "false", "", ""}}, nil
		case strings.Contains(q, `FROM "sales"."seq"`):
			return [][]string{{"20", "true"}}, nil
		case strings.Contains(q, "FROM pg_index"):
			return [][]string{{"pk", "primary", "t"}, {"ix", "index", "f"}}, nil
		default:
			t.Fatalf("unexpected catalog query %s", q)
			return nil, nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	id := a.Columns["OrderID"]
	if a.Columns["uid"].Default.Kind != initialddl.TextUUID || a.Columns["business_id"].Default.Kind != initialddl.NativeExpression {
		t.Fatal("UUID default did not respect its catalog dependency")
	}
	g := id.Generator
	if calls != 6 || g == nil || g.Next != "25" || g.Increment != "5" || g.Start != "10" || id.Comment != "id" || a.PrimaryComment != "primary" || a.IndexComments["ix"] != "index" {
		t.Fatalf("%+v / %+v", a, g)
	}
	if a.Columns["derived"].Generator != nil || !strings.Contains(a.Columns["derived"].Default.Value, "expression-dependent sequence") {
		t.Fatal(a.Columns["derived"])
	}
	if _, ok := a.Columns["omitted"]; ok || a.Columns["shared"].Generator == nil || !a.Columns["shared"].Generator.Shared || !a.Columns["shared"].Generator.SequenceDefault {
		t.Fatalf("incorrect dependency filtering: %+v", a)
	}
}
