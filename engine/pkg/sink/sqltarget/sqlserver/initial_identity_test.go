// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqlserver

import (
	"strings"
	"testing"

	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

func TestInitialIdentityUsesPhysicalColumnOnInsertAndReplay(t *testing.T) {
	d := &Dialect{}
	target := &sqltarget.TargetTable{Schema: "Archive", Name: "OrderCopy", Columns: []sqltarget.TargetColumn{
		{Name: "OrderID", Type: ir.Type{Kind: ir.KindInt, Bits: 32}, Identity: true},
		{Name: "BusinessKey", Type: ir.Type{Kind: ir.KindInt, Bits: 32}},
		{Name: "Amount", Type: ir.Type{Kind: ir.KindInt, Bits: 32}},
	}}
	query := d.UpsertSQL(target, []int{0, 1, 2}, []int{1}, 1)
	for _, fragment := range []string{"SET IDENTITY_INSERT [Archive].[OrderCopy] ON", "WHERE T.[OrderID] <> S.[OrderID]", "UPDATE T SET T.[Amount] = S.[Amount]", "INSERT INTO [Archive].[OrderCopy] ([OrderID], [BusinessKey], [Amount])", "BEGIN CATCH SET IDENTITY_INSERT [Archive].[OrderCopy] OFF; THROW;"} {
		if !strings.Contains(query, fragment) {
			t.Fatalf("missing %q in %s", fragment, query)
		}
	}
	if strings.Contains(query, "T.[OrderID] = S.[OrderID]") {
		t.Fatal("attempted to update identity")
	}
}
