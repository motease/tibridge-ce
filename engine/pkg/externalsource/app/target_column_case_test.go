// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/stretchr/testify/require"
)

func TestTargetColumnCaseValidation(t *testing.T) {
	decimal := ir.Type{Kind: ir.KindDecimal, Precision: 10, Scale: 2}
	target := &sqltarget.TargetTable{Schema: "app", Name: "Order", Columns: []sqltarget.TargetColumn{
		{Name: "VALUE", Type: ir.Type{Kind: ir.KindInt, Bits: 32}},
		{Name: "Value", Type: decimal},
		{Name: "UTC", Type: ir.Type{Kind: ir.KindTimestampTZ, FracDigits: 3}},
		{Name: "Utc", Type: ir.Type{Kind: ir.KindTimestampTZ, FracDigits: 6}},
	}}
	check := func(name string) error {
		contracts := &postgresNumericTargets{columns: map[[2]string]map[string]ir.Type{
			{"app", "Order"}: {name: decimal},
		}}
		return contracts.validate(target)
	}
	require.NoError(t, check("Value"))
	require.ErrorContains(t, check("value"), "ambiguous")
	table := &externalsource.TargetTable{Target: target}
	require.True(t, zonedTargetFits(table, "Utc", 6))
	require.False(t, zonedTargetFits(table, "UTC", 6))
	require.False(t, zonedTargetFits(table, "utc", 3))
}

func TestTargetColumnCaseCarrier(t *testing.T) {
	catalog := &sqltarget.TargetTable{Name: "Orders", UniqueKeys: [][]int{{0}}, Columns: []sqltarget.TargetColumn{
		{Name: "Id"}, {Name: "Amount"},
	}}
	table, err := externalsource.NewTargetTable("app", externalsource.CarrierTableInfo(catalog, 11))
	require.NoError(t, err)
	offset, ok := table.ColumnOffset("AMOUNT")
	require.True(t, ok)
	require.Equal(t, 1, offset)

	catalog.Columns = append(catalog.Columns, sqltarget.TargetColumn{Name: "AMOUNT"})
	_, err = externalsource.NewTargetTable("app", externalsource.CarrierTableInfo(catalog, 12))
	require.ErrorContains(t, err, "ambiguous target columns")
}
