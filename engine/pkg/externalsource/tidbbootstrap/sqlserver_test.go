// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbbootstrap

import (
	"context"
	"net/url"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestSQLServerNormalizedTargetOptions(t *testing.T) {
	input, err := url.Parse("mssql://app@127.0.0.1:1433?DATABASE=dst&App+Name=TiBridge&Dial+Timeout=7&Time-Zone=UTC&ApplicationIntent=readwrite")
	require.NoError(t, err)
	normalized, err := normalizeTargetURI(input)
	require.NoError(t, err)
	require.Equal(t, "sqlserver", normalized.Scheme)
	require.Equal(t, url.Values{
		"app name": {"TiBridge"}, "database": {"dst"}, "dial timeout": {"7"},
		"applicationintent": {"ReadWrite"}, "ddl-policy": {"manual"}, "time-zone": {"UTC"},
	}, normalized.Query())
	same, err := normalizeTargetURI(normalized)
	require.NoError(t, err)
	require.Equal(t, normalized.String(), same.String())
}

func TestSQLServerTargetDigestBindsLiveDatabase(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()

	digest := func(server, database, guid string, fork any) (string, error) {
		mock.ExpectQuery(sqlServerTargetIdentity).WillReturnRows(sqlmock.NewRows([]string{"server", "database", "guid", "fork"}).
			AddRow(server, database, guid, fork))
		return sqlServerTargetDigest(context.Background(), db, "dst", "uri-digest")
	}
	before, err := digest("server-1", "dst", "guid-1", "fork-1")
	require.NoError(t, err)
	same, err := digest("server-1", "dst", "guid-1", "fork-1")
	require.NoError(t, err)
	require.Equal(t, before, same)

	otherEndpoint, err := digest("server-2", "dst", "guid-1", "fork-1")
	require.NoError(t, err)
	require.NotEqual(t, before, otherEndpoint)
	recreated, err := digest("server-1", "dst", "guid-2", "fork-1")
	require.NoError(t, err)
	require.NotEqual(t, before, recreated)
	newFork, err := digest("server-1", "dst", "guid-1", "fork-2")
	require.NoError(t, err)
	require.NotEqual(t, before, newFork)

	_, err = digest("server-1", "other-db", "guid-1", "fork-1")
	require.ErrorContains(t, err, "differs from the configured database")
	_, err = digest("server-1", "dst", "guid-1", nil)
	require.ErrorContains(t, err, "identity is unavailable")
	require.NoError(t, mock.ExpectationsWereMet())
}
