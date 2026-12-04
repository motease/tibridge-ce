// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"strings"
	"testing"

	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
)

func TestInitialDDLPostgresPartialPredicate(t *testing.T) {
	cols := map[string]pgPredicateColumn{
		"status":   {name: "mapped_status", source: postgreslogical.Column{Category: 'S', OID: 1043}},
		"optional": {name: "optional", source: postgreslogical.Column{Category: 'S', OID: 25, Nullable: true}},
		"n":        {name: "num", source: postgreslogical.Column{Category: 'N'}},
		"active":   {name: "active", source: postgreslogical.Column{Category: 'B', Nullable: true}},
	}
	for _, tc := range []struct {
		target, predicate, contains string
		ok                          bool
	}{
		{"MySQL", `(("status")::text = 'O''Brien'::text) AND (n IS NOT NULL)`, "4F27427269656E", true},
		{"SQL Server", "status <> ''::text", "Latin1_General_100_BIN2", true},
		{"Oracle", "status = ''::text", "mapped_status IS NULL", true},
		{"Oracle", "optional <> ''::text", "", false},
		{"Oracle", "n >= 12", "num >= 12", true},
		{"SQL Server", "active IS NOT TRUE", "NOT (active IS NOT NULL AND active = 1)", true},
		{"MySQL", "lower(status) = 'ready'", "", false},
		{"MySQL", "pg_text(status) = 'ready'", "", false},
		{"MySQL", "missing IS NULL", "", false},
		{"MySQL", "n::text = '01'", "", false},
	} {
		result, err := pgIndexPredicate(tc.predicate, tc.target, cols)
		if (err == nil) != tc.ok || tc.ok && !strings.Contains(result, tc.contains) {
			t.Errorf("%s %s: %q, %v", tc.target, tc.predicate, result, err)
		}
	}
}

func TestInitialDDLPostgresPartialReadback(t *testing.T) {
	const want = "CASE WHEN (a = 1 AND (b = 2 OR c = 3)) THEN 1 ELSE NULL END"
	if !samePartialExpression("CASE WHEN a=1 AND (b=2 AND c=3) THEN 1 ELSE NULL END",
		"CASE WHEN (a=1 AND b=2 AND c=3) THEN 1 ELSE NULL END") {
		t.Fatal("Oracle flattened conjunction rejected")
	}
	if !samePartialExpression(want, "(case when ([a]=(1) AND ([b]=(2) OR [c]=(3))) then (1) else NULL end)") {
		t.Fatal("equivalent readback rejected")
	}
	for _, got := range []string{"CASE WHEN ((a = 1 AND b = 2) OR c = 3) THEN 1 ELSE NULL END",
		"CASE WHEN (a = 1 AND (b = 2 OR c = 3)) THEN 1 ELSE 0 END", ""} {
		if samePartialExpression(want, got) {
			t.Errorf("accepted a different generated expression %s", got)
		}
	}
}
