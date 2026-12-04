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

import "github.com/spf13/cobra"

func registerSourceCommands(cmd *cobra.Command) {
	for _, source := range []string{"oracle", "postgres", "mysql", "mssql"} {
		sub := &cobra.Command{Use: source, Short: "Replicate ordinary " + source + " tables"}
		sub.AddCommand(
			toolCommand("snapshot", source, "Copy ordinary tables once using SQL reads"),
			toolCommand("sync", source, "Initialize ordinary tables and apply their changes"),
			toolCommand("sync-cmp", source, "Compare ordinary tables and repair with --fix"),
		)
		cmd.AddCommand(sub)
	}
}
