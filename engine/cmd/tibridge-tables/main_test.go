// Copyright 2026 TenSafe, Inc.

// TiBridge CE, 2026-11-22.
// TiBridge CE contributions by TenSafe.

package main

import (
	"bytes"
	"os"
	"strconv"
	"testing"

	"github.com/pingcap/ticdc/pkg/version"
	"github.com/stretchr/testify/require"
)

func TestRunVersion(t *testing.T) {
	for _, tc := range []struct {
		name        string
		args        []string
		code        int
		out         string
		diagnostics string
	}{
		{"version", []string{"version"}, 0, version.GetRawInfo(), ""},
		{"extra argument", []string{"version", "extra"}, 2, "", usage + "\n"},
		{"help", []string{"--help"}, 0, usage + "\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, diagnostics bytes.Buffer
			require.Equal(t, tc.code, run(t.Context(), tc.args, &out, &diagnostics))
			require.Equal(t, tc.out, out.String())
			require.Equal(t, tc.diagnostics, diagnostics.String())
		})
	}
}

func TestOracleTableArguments(t *testing.T) {
	for _, tc := range []struct {
		name       string
		args       []string
		diagnostic string
	}{
		{"datafile snapshot", []string{"--snapshot=datafile"}, "supports --snapshot auto, truncate or none"},
		{"worker options require the requesting parent", []string{"--object-worker-parent=0"}, "flag provided but not defined"},
		{"worker error path is derived from the cohort mapping", []string{
			"--object-worker-parent=" + strconv.Itoa(os.Getppid()), "--mapping=cohort.mapping.json",
			"--object-worker-error-file=another.json", "--object-failure-policy=stop",
			"--logminer-window-state-dir=windows",
		}, "invalid Oracle table worker arguments"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, diagnostics bytes.Buffer
			require.Equal(t, 2, run(t.Context(), append([]string{"oracle", "sync", "--source=logminer"}, tc.args...), &out, &diagnostics))
			require.Contains(t, diagnostics.String(), tc.diagnostic)
		})
	}
}

func TestOracleTableSourceHelp(t *testing.T) {
	var out, diagnostics bytes.Buffer
	require.Zero(t, run(t.Context(), []string{"oracle", "sync", "--help"}, &out, &diagnostics))
	require.Contains(t, diagnostics.String(), "Oracle capture source (required: logminer)")
	require.Contains(t, diagnostics.String(), "-committed-write-counters-file")
	require.Contains(t, diagnostics.String(), "-committed-write-counters-since")
	require.NotContains(t, diagnostics.String(), "shared-logminer")
	require.NotContains(t, diagnostics.String(), `default "ogg"`)
	require.NotContains(t, diagnostics.String(), "datafile")
}

func TestMySQLTableSyncExposesGTIDFailover(t *testing.T) {
	var out, diagnostics bytes.Buffer
	require.Zero(t, run(t.Context(), []string{"mysql", "sync", "--help"}, &out, &diagnostics))
	require.Contains(t, diagnostics.String(), "-mysql-failover-server-uuids")
	require.Contains(t, diagnostics.String(), "-mysql-gtid-state-dir")
}

func TestTableDefaultFlags(t *testing.T) {
	for _, driver := range []string{"oracle", "mysql", "postgres", "mssql"} {
		for _, command := range []string{"sync", "snapshot", "sync-cmp"} {
			var out, diagnostics bytes.Buffer
			require.Zero(t, run(t.Context(), []string{driver, command, "--help"}, &out, &diagnostics))
			for _, option := range []string{"-check-defaults-only", "-allow-default-loss"} {
				require.Equal(t, command != "sync-cmp", bytes.Contains(diagnostics.Bytes(), []byte(option)))
			}
		}
	}
}

func TestTableSnapshotCommands(t *testing.T) {
	for _, driver := range []string{"oracle", "mysql", "postgres", "mssql"} {
		var out, diagnostics bytes.Buffer
		require.Zero(t, run(t.Context(), []string{driver, "snapshot", "--help"}, &out, &diagnostics))
		require.Contains(t, diagnostics.String(), "-create-target-tables")
		require.Contains(t, diagnostics.String(), "-validate-target-tables-only")
		require.Contains(t, diagnostics.String(), "-txn-split-rows")
		require.Contains(t, diagnostics.String(), "-committed-write-counters-file")
		require.Contains(t, diagnostics.String(), "-committed-write-counters-since")
		if driver == "postgres" {
			require.Contains(t, diagnostics.String(), "-pg-snapshot-workers")
		}
		require.NotContains(t, diagnostics.String(), "-wm-handoff")
		require.NotContains(t, diagnostics.String(), "-wm-type")
		require.Equal(t, 2, run(t.Context(), []string{driver, "snapshot", "--snapshot=none"}, &out, &diagnostics))
	}
}
