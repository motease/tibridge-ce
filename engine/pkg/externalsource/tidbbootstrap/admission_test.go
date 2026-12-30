// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbbootstrap

import (
	"context"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/stretchr/testify/require"
)

func TestIncrementalAdmissionSourceKey(t *testing.T) {
	for _, tc := range []struct {
		key     string
		offsets []int
	}{
		{"code", []int{1}},
		{"code, tenant", []int{1, 0}},
	} {
		model, err := externalsource.TableInfoFromCreateSQL(
			"CREATE TABLE links (tenant INT NOT NULL, code VARCHAR(64) NOT NULL, PRIMARY KEY ("+tc.key+"))", 1)
		require.NoError(t, err)
		info := common.WrapTableInfo("app", model)
		table := &mysqlbinlog.Table{Schema: "app", Name: "links", Key: tc.offsets,
			Columns: []mysqlbinlog.Column{{Name: "tenant"}, {Name: "code"}}}
		require.NoError(t, sourceShape(table, info, true))
		require.ErrorContains(t, sourceShape(table, info, false), "numeric primary key")
		table.Key[0] = 0
		require.Error(t, sourceShape(table, info, true))
	}
}

func TestIncrementalAdmissionSecondaryKeys(t *testing.T) {
	model, err := externalsource.TableInfoFromCreateSQL(
		"CREATE TABLE orders (id INT PRIMARY KEY, tenant INT NOT NULL, code VARCHAR(64), UNIQUE KEY u(tenant,code))", 2)
	require.NoError(t, err)
	info := common.WrapTableInfo("app", model).CloneWithRouting("public", "orders_copy")
	require.ErrorContains(t, checkSourceIndexes(info, false, false), "first bootstrap")
	require.ErrorContains(t, checkSourceIndexes(info, true, false), "conflict-protected")
	require.NoError(t, checkSourceIndexes(info, true, true))
	table := &mysqlbinlog.Table{Schema: "app", Name: "orders", Key: []int{0},
		Columns: []mysqlbinlog.Column{{Name: "id"}, {Name: "tenant"}, {Name: "code"}}}
	catalog := &sqltarget.TargetTable{
		Columns:    []sqltarget.TargetColumn{{Name: "Code"}, {Name: "Tenant"}, {Name: "ID"}},
		UniqueKeys: [][]int{{2}, {0, 1}},
		Indexes: []sqltarget.TargetIndex{
			{Name: "p", Primary: true, Unique: true, Columns: []int{2}},
			{Name: "q", Unique: true, Columns: []int{0, 1}},
		},
	}
	require.NoError(t, checkTargetKeys(info, table, catalog, true))
	require.Error(t, checkTargetKeys(info, table, catalog, false))
	catalog.UniqueKeys[1] = []int{1}
	require.ErrorContains(t, checkTargetKeys(info, table, catalog, true), "do not match")
	catalog.UniqueKeys = catalog.UniqueKeys[:1]
	require.ErrorContains(t, checkTargetKeys(info, table, catalog, true), "non-filtered")
	catalog.Indexes = catalog.Indexes[:1]
	require.ErrorContains(t, checkTargetKeys(info, table, catalog, true), "do not match")
	model, err = externalsource.TableInfoFromCreateSQL(
		"CREATE TABLE orders (id INT PRIMARY KEY, code VARCHAR(64), UNIQUE KEY u(code(10)))", 3)
	require.NoError(t, err)
	require.ErrorContains(t, checkSourceIndexes(common.WrapTableInfo("app", model), true, true), "prefix")
}

func TestIncrementalAdmissionIdentity(t *testing.T) {
	col := sqltarget.TargetColumn{Identity: true, IdentityByDefault: true}
	require.True(t, writableColumn(col, true))
	require.False(t, writableColumn(col, false))
	col.IdentityByDefault = false
	require.False(t, writableColumn(col, true))
	require.False(t, writableColumn(sqltarget.TargetColumn{Generated: true}, true))
}

func TestIncrementalAdmissionTargetBinding(t *testing.T) {
	cfg := Config{StateFile: filepath.Join(t.TempDir(), "state.db"), SourceClusterID: 1, SourceAddress: "src:4000",
		SourceUser: "reader", ReadTimeout: time.Second, Keyspace: common.DefaultKeyspaceName,
		Changefeed: "incremental-1", StartTS: 5000, FeedDigest: strings.Repeat("a", 64),
		Routes:               []Route{{Source: "app.orders", TargetSchema: "dest", TargetTable: "orders"}},
		VerifySourceAndLease: context.Cause}
	for _, raw := range []string{
		"postgres://app:dummy@db:5432/db?tibridge-incremental=true",
		"sqlserver://app:dummy@db:1433?database=db&tibridge-incremental=true",
		"oracle://app:dummy@db:1521/service?oracle-strict=true&tibridge-incremental=true",
	} {
		uri, err := url.Parse(raw)
		require.NoError(t, err)
		cfg.TargetURI = uri
		cfg.IncrementalOnly = false
		_, _, err = cfg.validate()
		require.ErrorContains(t, err, "requires incremental-only")
		cfg.IncrementalOnly = true
		h, normalized, err := cfg.validate()
		require.NoError(t, err)
		require.True(t, h.IncrementalOnly)
		require.Equal(t, "true", normalized.Query().Get(sqltarget.IncrementalParam))
		require.Equal(t, "manual", normalized.Query().Get("ddl-policy"))
		request, err := nativeChangefeedRequest(cfg, normalized)
		require.NoError(t, err)
		require.Contains(t, request.SinkURI, "tibridge-incremental=true")
		uri.RawQuery += "&tibridge-incremental=true"
		_, _, err = cfg.validate()
		require.Error(t, err)
	}
	for _, scheme := range []string{"mysql", "tidb"} {
		uri, err := url.Parse(scheme + "://app@db:4000?tibridge-incremental=true")
		require.NoError(t, err)
		_, err = normalizeTargetURI(uri)
		require.ErrorContains(t, err, "unsupported MySQL")
	}
}
