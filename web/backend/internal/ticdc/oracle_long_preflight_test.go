// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"strings"
	"testing"
)

func TestOracleLongPreflightRequiresKeyedMapping(t *testing.T) {
	columns := []oracleColumn{{name: "PAYLOAD", typ: "LONG"}}
	if issues := oracleColumnIssues(columns, nil); len(issues) != 0 {
		t.Fatalf("LONG should pass column type admission: %v", issues)
	}
	if !replicatesOracleLong(columns, nil) || replicatesOracleLong(columns, []string{"payload"}) {
		t.Fatal("only a replicated LONG column requires the Flashback check")
	}
	if check := oracleCommitFlashback(context.Background(), nil, oracleRelation{"APP", "DOCUMENTS"}, "LONG", "off", "", ""); check.OK {
		t.Fatal("a log task replicating LONG must not disable Flashback")
	}
	mapping := Object{Key: []string{rowKeyColumn}}
	if issues := oracleColumnIssues(columns, &mapping); len(issues) != 1 || !strings.Contains(issues[0], "非空唯一键") {
		t.Fatalf("content row key should reject LONG: %v", issues)
	}
	mapping.IgnoreColumns = []string{"PAYLOAD"}
	if issues := oracleColumnIssues(columns, &mapping); len(issues) != 0 {
		t.Fatalf("an ignored LONG column should not affect admission: %v", issues)
	}
}
