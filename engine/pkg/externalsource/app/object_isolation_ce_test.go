// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"os"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTableIsolationChildArguments(t *testing.T) {
	const path = "cohort.mapping.json"
	var options Options
	options.Oracle.ViewInlineKeyJoin = true
	options.LogMinerWindowStateDir = "windows"
	args := []string{"oracle", "sync", "--object-failure-policy", "isolate", "--mapping=parent.json"}
	earlier := isolationChildArgs(args, &options, path)
	require.Contains(t, earlier, "--oracle-view-inline-key-join=true")
	options.BaseTablesOnly = true
	child := isolationChildArgs(args, &options, path)
	require.Equal(t, args[:2], child[:2])
	require.Contains(t, child, "--object-failure-policy=stop")
	require.Contains(t, child, "--mapping="+path)
	require.Contains(t, child, "--object-worker-parent="+strconv.Itoa(os.Getpid()))
	require.Contains(t, child, "--object-worker-error-file="+path+".error.json")
	require.Contains(t, child, "--logminer-window-state-dir=windows")
	for _, arg := range child {
		require.NotContains(t, arg, "oracle-view-inline-key-join")
	}
}
