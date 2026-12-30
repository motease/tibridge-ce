// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqltarget

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIncrementalTargetColumnCase(t *testing.T) {
	table := &TargetTable{Columns: []TargetColumn{
		{Name: "ORDERID"}, {Name: "OrderId"}, {Name: "orderid"}, {Name: "Total"},
	}}
	for name, want := range map[string]int{"ORDERID": 0, "OrderId": 1, "orderid": 2, "total": 3} {
		got, err := table.ResolveColumn(name)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	_, err := table.ResolveColumn("OrderID")
	require.ErrorContains(t, err, "ambiguous")
	require.ErrorContains(t, err, "ORDERID, OrderId, orderid")
	_, err = table.ResolveColumn("other")
	require.ErrorContains(t, err, "is missing")
}

func TestIncrementalSQLTargetOption(t *testing.T) {
	for _, scheme := range []string{"postgres", "oracle", "sqlserver"} {
		u := &url.URL{Scheme: scheme, Host: "host", RawQuery: "ddl-policy=manual&driver-option=keep"}
		opts := Options{WallClockTimeZone: true}
		cfg, driver, err := NewConfig(u, "feed", opts)
		require.NoError(t, err)
		require.False(t, cfg.IncrementalOnly)
		require.Equal(t, "driver-option=keep", driver.RawQuery)
		u.RawQuery += "&tibridge-incremental=true"
		cfg, driver, err = NewConfig(u, "feed", opts)
		require.NoError(t, err)
		require.True(t, cfg.IncrementalOnly)
		require.Equal(t, "driver-option=keep", driver.RawQuery)
		require.Equal(t, "true", u.Query().Get(IncrementalParam))
	}
	for _, raw := range []string{
		"tibridge-incremental=true", "ddl-policy=auto&tibridge-incremental=true",
		"ddl-policy=manual&tibridge-incremental=false", "ddl-policy=manual&tibridge-incremental=%zz",
		"ddl-policy=manual&tibridge-incremental=true&tibridge-incremental=true",
		"ddl-policy=manual&ddl-policy=auto&tibridge-incremental=true",
	} {
		_, _, err := NewConfig(&url.URL{Scheme: "postgres", RawQuery: raw}, "", Options{})
		require.Error(t, err, raw)
	}
}
