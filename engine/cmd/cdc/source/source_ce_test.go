// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build tibridge_ce

// TiBridge CE contributions by TenSafe.

package source

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCEOrdinarySourceCommands(t *testing.T) {
	commands := NewCmdSource().Commands()
	require.Len(t, commands, 4)
	for i, name := range []string{"mssql", "mysql", "oracle", "postgres"} {
		require.Equal(t, name, commands[i].Name())
		ordinary := commands[i].Commands()
		require.Len(t, ordinary, 3)
		require.Equal(t, "snapshot", ordinary[0].Name())
		require.Equal(t, "sync", ordinary[1].Name())
		require.Equal(t, "sync-cmp", ordinary[2].Name())
		for _, cmd := range ordinary {
			require.True(t, cmd.DisableFlagParsing)
		}
	}
}
