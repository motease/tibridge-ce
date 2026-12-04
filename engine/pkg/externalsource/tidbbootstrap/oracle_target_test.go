// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbbootstrap

import (
	"net/url"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	apiv2 "github.com/pingcap/ticdc/api/v2"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/require"
)

func TestOracleBootstrapTargetURI(t *testing.T) {
	for _, tc := range []struct {
		uri, wantError string
	}{
		{"oracle://app:dummy@127.0.0.1:1521/FREEPDB1?oracle-strict=true&SSL=true", ""},
		{"oracle://app:dummy@[::1]:1521/service.domain?oracle-strict=true", ""},
		{"oracle://app:dummy@db:1521/FREEPDB1", "oracle-strict=true"},
		{"oracle://app:dummy@db:1521/FREEPDB1?oracle-strict=false", "oracle-strict=true"},
		{"postgres://app:dummy@db:5432/cdc?oracle-strict=true", "requires an oracle:// target"},
		{"oracle://app:dummy@db/FREEPDB1?oracle-strict=true", "explicit port"},
		{"oracle://app:dummy@db:1521/?oracle-strict=true", "database service"},
		{"oracle://app@db:1521/FREEPDB1?oracle-strict=true", "account password"},
		{"oracle://app:dummy@db:1521/FREEPDB1?oracle-strict=true&server=other:1521", "unsupported option"},
		{"oracle://app:dummy@db:1521/FREEPDB1?oracle-strict=true&connStr=other", "unsupported option"},
		{"oracle://app:dummy@db:1521/FREEPDB1?oracle-strict=true&service+name=WRONG", "unsupported option"},
		{"oracle://app:dummy@db:1521/FREEPDB1?oracle-strict=true&ssl=true&SSL=true", "must be unique"},
		{"oracle://app:dummy@db:1521/FREEPDB1?oracle-strict=true&ssl=true&ssl+verify=false", "certificate verification"},
		{"oracle://app:dummy@db:1521/FREEPDB1?oracle-strict=true&ddl-policy=auto", "manual DDL"},
	} {
		t.Run(tc.uri, func(t *testing.T) {
			uri, err := url.Parse(tc.uri)
			require.NoError(t, err)
			target, err := normalizeTargetURI(uri)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "manual", target.Query().Get("ddl-policy"))
			require.Equal(t, "UTC", target.Query().Get("time-zone"))
			require.Equal(t, "true", target.Query().Get("oracle-strict"))
			again, err := normalizeTargetURI(target)
			require.NoError(t, err)
			require.Equal(t, target.String(), again.String())
			require.Equal(t, tc.uri, uri.String())
		})
	}
}

func TestOracleBootstrapBindsPrimaryPDBIdentity(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	read := func(pdbGUID, pdbInc, login string) (string, error) {
		mock.ExpectQuery(oracleTargetIdentity).WillReturnRows(sqlmock.NewRows([]string{
			"dbid", "reset", "db", "pdb", "guid", "db_inc", "pdb_inc", "pdb_reset", "user",
		}).AddRow("1001", "2000", "DB", "FREEPDB1", pdbGUID, "2", pdbInc, "3000", login))
		return oracleTargetDigest(t.Context(), db, "app", "uri-digest")
	}
	const guid = "CA82086572154FBDA34C0D50D6EACD66"
	first, err := read(guid, "1", "APP")
	require.NoError(t, err)
	// Previously saved PDB handoffs use this exact digest.
	require.Equal(t, "ae31699a7face9ab90b7d5249cac8382e75168b26ecb1f938474596c80e5642c", first)
	same, err := read(guid, "1", "APP")
	require.NoError(t, err)
	require.Equal(t, first, same)
	recovered, err := read(guid, "2", "APP")
	require.NoError(t, err)
	require.NotEqual(t, first, recovered)
	cloned, err := read("FABC086572154FBDA34C0D50D6EACD66", "1", "APP")
	require.NoError(t, err)
	require.NotEqual(t, first, cloned)
	_, err = read(guid, "1", "WRONG")
	require.ErrorContains(t, err, "session login differs")
	mock.ExpectQuery(oracleTargetIdentity).WillReturnRows(sqlmock.NewRows([]string{"dbid"}))
	_, err = oracleTargetDigest(t.Context(), db, "app", "uri-digest")
	require.ErrorContains(t, err, "read Oracle primary PDB identity")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestOracleBootstrapBinds11gIdentity(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	missingPDB := func() {
		mock.ExpectQuery(oracleTargetIdentity).WillReturnError(&network.OracleError{ErrCode: 942})
	}
	read := func(id, reset, name, login string) (string, error) {
		missingPDB()
		mock.ExpectQuery(oracle11gTargetIdentity).WillReturnRows(sqlmock.NewRows([]string{
			"dbid", "reset", "db", "user",
		}).AddRow(id, reset, name, login))
		return oracleTargetDigest(t.Context(), db, "app", "uri-digest")
	}
	first, err := read("1001", "2000", "DB", "APP")
	require.NoError(t, err)
	same, err := read("1001", "2000", "DB", "APP")
	require.NoError(t, err)
	require.Equal(t, first, same)
	for _, identity := range [][]string{{"1002", "2000", "DB"}, {"1001", "2010", "DB"}, {"1001", "2000", "COPY"}} {
		other, err := read(identity[0], identity[1], identity[2], "APP")
		require.NoError(t, err)
		require.NotEqual(t, first, other)
	}
	_, err = read("1001", "2000", "DB", "OTHER")
	require.ErrorContains(t, err, "session login differs")
	// A missing PDB grant by itself proves nothing about the server's version or role.
	missingPDB()
	mock.ExpectQuery(oracle11gTargetIdentity).WillReturnRows(sqlmock.NewRows([]string{"dbid", "reset", "db", "user"}))
	_, err = oracleTargetDigest(t.Context(), db, "app", "uri-digest")
	require.ErrorContains(t, err, "11g primary identity could not be verified")
	mock.ExpectQuery(oracleTargetIdentity).WillReturnError(&network.OracleError{ErrCode: 1031})
	_, err = oracleTargetDigest(t.Context(), db, "app", "uri-digest")
	require.ErrorContains(t, err, "read Oracle primary PDB identity")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestOracleBootstrapMatchesNativeReadback(t *testing.T) {
	uri, err := url.Parse("oracle://app:dummy@db:1521/FREEPDB1?oracle-strict=true")
	require.NoError(t, err)
	uri, err = normalizeTargetURI(uri)
	require.NoError(t, err)
	req, err := nativeChangefeedRequest(Config{
		Changefeed: "oracle-bootstrap", Keyspace: common.DefaultKeyspaceName, StartTS: 501,
		Routes: []Route{{Source: "source.orders", TargetSchema: "APP", TargetTable: "ORDERS_REPLICA"}},
	}, uri)
	require.NoError(t, err)
	require.Equal(t, []string{"source.orders"}, req.ReplicaConfig.Filter.Rules)
	require.Equal(t, "APP", req.ReplicaConfig.Sink.DispatchRules[0].TargetSchema)
	feed := &apiv2.ChangeFeedInfo{
		ID: req.ID, Keyspace: req.Keyspace, UpstreamID: 10, StartTs: req.StartTs,
		SinkURI: util.MaskSensitiveDataInURI(req.SinkURI), Config: req.ReplicaConfig,
		CheckpointTs: 502, State: config.StateNormal, GID: common.NewGIDWithValue(1, 2),
	}
	require.NoError(t, verifyNativeFeed(feed, req, 10, ""))
	reloaded := &config.ChangeFeedInfo{SinkURI: req.SinkURI, Config: req.ReplicaConfig.ToInternalReplicaConfig()}
	reloaded.VerifyAndComplete()
	feed.Config = apiv2.ToAPIReplicaConfig(reloaded.Config)
	require.NoError(t, verifyNativeFeed(feed, req, 10, ""))
	feed.Config.Sink.DispatchRules[0].TargetTable = "OTHER"
	require.ErrorContains(t, verifyNativeFeed(feed, req, 10, ""), "replica configuration does not match")
	feed.Config.Sink.DispatchRules[0].TargetTable = "ORDERS_REPLICA"
	require.NoError(t, verifyNativeFeed(feed, req, 10, ""))
	unbound, err := url.Parse(feed.SinkURI)
	require.NoError(t, err)
	options := unbound.Query()
	options.Del(config.OracleStrictParam)
	unbound.RawQuery = options.Encode()
	feed.SinkURI = unbound.String()
	require.ErrorContains(t, verifyNativeFeed(feed, req, 10, ""), "does not match the requested source, target or fixed start TSO")
}
