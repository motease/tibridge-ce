// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"strings"
	"testing"
)

func TestOracleZonedTimePreflight(t *testing.T) {
	columns := []oracleColumn{
		{name: "STAMP_ZONE", typ: "TIMESTAMP(9) WITH TIME ZONE"},
		{name: "STAMP_LOCAL", typ: "TIMESTAMP(6) WITH LOCAL TIME ZONE"},
	}
	if issues := oracleColumnIssues(columns, nil); len(issues) != 0 {
		t.Fatalf("zoned timestamp compatibility rejected: %v", issues)
	}
	mapping := Object{Key: []string{rowKeyColumn}}
	if issues := oracleColumnIssues(columns, &mapping); len(issues) != 2 || !strings.Contains(issues[0], "非空唯一键") {
		t.Fatalf("zoned time must require a key for commit-SCN reads: %v", issues)
	}
	if oracleSupportedType("TIMESTAMP(9) WITH LOCAL TIME ZONE") {
		t.Fatal("local-zone nanoseconds must not be mapped to a microsecond timestamp")
	}
	if !oracleSupportedType("TIMESTAMP(6) WITH TIME ZONE") {
		t.Fatal("microsecond zoned timestamps must be admitted")
	}
}
