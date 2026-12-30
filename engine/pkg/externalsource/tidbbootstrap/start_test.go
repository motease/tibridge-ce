// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// TiBridge CE contributions by TenSafe.

package tidbbootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apiv2 "github.com/pingcap/ticdc/api/v2"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestNativeBootstrapMatchesServerRoundTrip(t *testing.T) {
	for _, test := range []struct {
		name, uri, schema string
	}{
		{"PostgreSQL", "postgres://app:test-secret@127.0.0.1:5432/dst?sslmode=disable", "public"},
		{"SQLServer", "sqlserver://app:test-secret@127.0.0.1:1433?database=dst", "dbo"},
		{"MSSQLAlias", "mssql://app:test-secret@127.0.0.1:1433?database=dst", "dbo"},
	} {
		t.Run(test.name, func(t *testing.T) {
			uri, err := url.Parse(test.uri)
			require.NoError(t, err)
			uri, err = normalizeTargetURI(uri)
			require.NoError(t, err)
			cfg := Config{StartTS: 5000, Changefeed: "bootstrap-1", Keyspace: common.DefaultKeyspaceName,
				Routes: []Route{{IgnoreTargetColumns: []string{"remark"}, Source: "source.original", TargetSchema: test.schema, TargetTable: "replica"}}}
			req, err := nativeChangefeedRequest(cfg, uri)
			require.NoError(t, err)
			require.Equal(t, []string{"source.original"}, req.ReplicaConfig.Filter.Rules)
			require.Equal(t, test.schema, req.ReplicaConfig.Sink.DispatchRules[0].TargetSchema)
			require.Equal(t, "manual", uri.Query().Get("ddl-policy"))
			require.Equal(t, "UTC", uri.Query().Get("time-zone"))
			load := req.ReplicaConfig.ToInternalReplicaConfig()
			require.NoError(t, load.ValidateAndAdjust(uri))
			feed := &apiv2.ChangeFeedInfo{
				ID: req.ID, Keyspace: req.Keyspace, UpstreamID: 12, StartTs: req.StartTs,
				SinkURI: util.MaskSensitiveDataInURI(req.SinkURI), Config: apiv2.ToAPIReplicaConfig(load),
				CheckpointTs: 5000, State: config.StateNormal, GID: common.NewGIDWithValue(1, 2),
			}
			require.NoError(t, verifyNativeFeed(feed, req, 12, ""))
			reloaded := &config.ChangeFeedInfo{SinkURI: req.SinkURI, Config: load}
			reloaded.VerifyAndComplete()
			feed.Config = apiv2.ToAPIReplicaConfig(reloaded.Config)
			require.NoError(t, verifyNativeFeed(feed, req, 12, ""))
			require.Equal(t, []string{"remark"}, feed.Config.Sink.IgnoreTargetColumns["source.original"])
			feed.Config.Sink.DispatchRules[0].TargetTable = "wrong_target"
			require.ErrorContains(t, verifyNativeFeed(feed, req, 12, ""), "replica configuration does not match")
			feed.Config.Sink.DispatchRules[0].TargetTable = "replica"
			require.NoError(t, verifyNativeFeed(feed, req, 12, ""))
			require.False(t, nativeOwnsHistory(feed, req.StartTs))
			feed.CheckpointTs++
			require.True(t, nativeOwnsHistory(feed, req.StartTs))
			st := &state{Ready: true, CreateAttempted: true}
			require.NoError(t, markNativeFeed(st, feed))
			feed.GID = common.NewGIDWithValue(5, 6)
			require.ErrorContains(t, verifyNativeFeed(feed, req, 12, st.NativeGID), "removed and recreated")
			feed.Config.Filter.Rules = []string{"source.*"}
			require.ErrorContains(t, verifyNativeFeed(feed, req, 12, ""), "replica configuration does not match")
			feed.StartTs++
			require.ErrorContains(t, verifyNativeFeed(feed, req, 12, ""), "fixed start TSO")
		})
	}
}

func TestNativeBootstrapRetryDuration(t *testing.T) {
	uri, err := url.Parse("mysql://app:secret@127.0.0.1:3306/")
	require.NoError(t, err)
	uri, err = normalizeTargetURI(uri)
	require.NoError(t, err)
	cfg := Config{StartTS: 5000, Changefeed: "bootstrap-1", Keyspace: common.DefaultKeyspaceName,
		Routes: []Route{{Source: "src.orders", TargetSchema: "dst", TargetTable: "orders"}}}
	original, err := nativeChangefeedRequest(cfg, uri)
	require.NoError(t, err)
	defaultDuration := *config.GetDefaultReplicaConfig().ChangefeedErrorStuckDuration
	require.Equal(t, defaultDuration, *original.ReplicaConfig.ToInternalReplicaConfig().ChangefeedErrorStuckDuration)
	legacyDigest, err := nativeRequestDigest(original, 12)
	require.NoError(t, err)
	for _, duration := range []time.Duration{defaultDuration, 0, time.Hour, 100 * 365 * 24 * time.Hour} {
		cfg.ChangefeedErrorStuckDuration = &duration
		req, err := nativeChangefeedRequest(cfg, uri)
		require.NoError(t, err)
		body, err := json.Marshal(req)
		require.NoError(t, err)
		var got apiv2.ChangefeedConfig
		require.NoError(t, json.Unmarshal(body, &got))
		require.Equal(t, duration, *got.ReplicaConfig.ToInternalReplicaConfig().ChangefeedErrorStuckDuration)
		digest, err := nativeRequestDigest(req, 12)
		require.NoError(t, err)
		require.Equal(t, duration == defaultDuration, digest == legacyDigest)
	}
	cfg.ChangefeedErrorStuckDuration = util.AddressOf(29 * time.Minute)
	_, err = nativeChangefeedRequest(cfg, uri)
	require.Error(t, err)
}

func TestNativeBootstrapRejectsUnsupportedTargetConfiguration(t *testing.T) {
	for _, test := range []struct {
		name, uri, reason string
	}{
		{"SQLServerDefaultDatabase", "sqlserver://app@127.0.0.1:1433", "requires an explicit database"},
		{"SQLServerBlankDatabase", "sqlserver://app@127.0.0.1:1433?database=+", "requires an explicit database"},
		{"SQLServerRepeatedDatabase", "sqlserver://app@127.0.0.1:1433?database=dst&database=alt", "parameters must be unique"},
		{"SQLServerCaseVariants", "sqlserver://app@127.0.0.1:1433?database=dst&Database=alt", "parameters must be unique"},
		{"SQLServerNonUTC", "sqlserver://app@127.0.0.1:1433?database=dst&time-zone=Asia%2FShanghai", "requires the native feed and target to use UTC"},
		{"SQLServerMixedCaseNonUTC", "sqlserver://app@127.0.0.1:1433?database=dst&Time-Zone=Asia%2FShanghai", "requires the native feed and target to use UTC"},
		{"SQLServerEndpointOverride", "sqlserver://app@127.0.0.1:1433?database=dst&Server=other", "without query overrides"},
		{"SQLServerPortOverride", "sqlserver://app@127.0.0.1:1433?database=dst&Port=1234", "without query overrides"},
		{"SQLServerPrincipalOverride", "sqlserver://app@127.0.0.1:1433?database=dst&User+ID=other", "without query overrides"},
		{"SQLServerFailover", "sqlserver://app@127.0.0.1:1433?database=dst&FailoverPartner=other", "without query overrides"},
		{"SQLServerReadOnly", "sqlserver://app@127.0.0.1:1433?database=dst&ApplicationIntent=ReadOnly", "requires a read-write target"},
		{"SQLServerAutoDDL", "sqlserver://app@127.0.0.1:1433?database=dst&DDL-Policy=auto", "requires manual DDL"},
		{"OracleWithoutStrictMode", "oracle://app@127.0.0.1:1521/service", "Oracle bootstrap requires oracle-strict=true"},
	} {
		t.Run(test.name, func(t *testing.T) {
			uri, err := url.Parse(test.uri)
			require.NoError(t, err)
			uri, err = normalizeTargetURI(uri)
			if err == nil {
				_, err = nativeChangefeedRequest(Config{}, uri)
			}
			require.ErrorContains(t, err, test.reason)
		})
	}
}

func TestNativeBootstrapMatchesPostgresServerReadback(t *testing.T) {
	// Config field of the v2 GET after a PostgreSQL changefeed was scheduled.
	payload, err := os.ReadFile("testdata/postgres-reloaded-replica-config.json")
	require.NoError(t, err)
	var replica apiv2.ReplicaConfig
	require.NoError(t, json.Unmarshal(payload, &replica))
	require.Len(t, replica.Filter.Rules, 1)
	schema, table, ok := strings.Cut(replica.Filter.Rules[0], ".")
	require.True(t, ok)
	uri, err := url.Parse("postgres://app:test-secret@127.0.0.1:5432/dst?sslmode=disable")
	require.NoError(t, err)
	uri, err = normalizeTargetURI(uri)
	require.NoError(t, err)
	cfg := Config{StartTS: 5000, Changefeed: "bootstrap-1", Keyspace: common.DefaultKeyspaceName,
		Routes: []Route{{Source: replica.Filter.Rules[0], TargetSchema: schema, TargetTable: table}}}
	req, err := nativeChangefeedRequest(cfg, uri)
	require.NoError(t, err)
	require.NotNil(t, req.ReplicaConfig.Sink.CSVConfig)
	require.Nil(t, replica.Sink.CSVConfig)
	feed := &apiv2.ChangeFeedInfo{
		ID: req.ID, Keyspace: req.Keyspace, UpstreamID: 12, StartTs: req.StartTs,
		SinkURI: util.MaskSensitiveDataInURI(req.SinkURI), Config: &replica,
		CheckpointTs: 5001, State: config.StateNormal, GID: common.NewGIDWithValue(1, 2),
	}
	require.NoError(t, verifyNativeFeed(feed, req, 12, ""))
	feed.Config.CheckGCSafePoint = util.AddressOf(false)
	require.ErrorContains(t, verifyNativeFeed(feed, req, 12, ""), "replica configuration does not match")
}

type leasePD struct {
	calls atomic.Int64
	fn    func(int64, string, int64, uint64) (uint64, error)
}

func (*leasePD) GetClusterID(context.Context) uint64 { return 12 }
func (pd *leasePD) UpdateServiceGCSafePoint(_ context.Context, id string, ttl int64, point uint64) (uint64, error) {
	return pd.fn(pd.calls.Add(1), id, ttl, point)
}

func TestBootstrapLeaseProtectsBelowTSOAndCancelsOnRenewalFailure(t *testing.T) {
	lost := errors.New("renewal failed")
	pd := &leasePD{fn: func(call int64, id string, ttl int64, point uint64) (uint64, error) {
		if id != "bootstrap-lease" || ttl != bootstrapLeaseTTL || point != 4999 {
			return 0, errors.New("unsafe service GC point")
		}
		if call > 1 {
			return 0, lost
		}
		return 4999, nil
	}}
	parent, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ctx, stop, err := acquireLease(parent, pd, "bootstrap-lease", 5000, time.Millisecond)
	require.NoError(t, err)
	defer stop()
	<-ctx.Done()
	require.Contains(t, context.Cause(ctx).Error(), lost.Error())
	require.Equal(t, int64(2), pd.calls.Load())
	past := &leasePD{fn: func(int64, string, int64, uint64) (uint64, error) { return 5000, nil }}
	require.ErrorContains(t, leaseSafePoint(parent, past, "old-lease", 5000), "behind the PD service GC safepoint")
}
