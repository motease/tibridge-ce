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

// Package source implements "cdc source": replicating other databases into
// TiDB. Every source database is a subcommand holding the tools of that
// database, for example "cdc source oracle sync".
// TenSafe modified this file for TiBridge Community Edition.

package source

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/spf13/cobra"
)

// NewCmdSource creates the `source` command.
func NewCmdSource() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "source",
		Short: "Replicate other databases into TiDB and compare them with it",
	}
	registerSourceCommands(cmd)
	return cmd
}

// toolCommand forwards a database command to cdc-source, which owns its
// flags and help. Each invocation still runs one independent process.
func toolCommand(use, database, short string) *cobra.Command {
	return &cobra.Command{
		Use:   use + " [flags]",
		Short: short,
		Long: short + ".\n\nIt runs cdc-source " + database + " " + use +
			", found next to cdc or else in PATH; see --help.",
		DisableFlagParsing: true,
		SilenceUsage:       true,
		SilenceErrors:      true, // cdc prints the error
		RunE: func(_ *cobra.Command, args []string) error {
			path, err := findTool("cdc-source")
			if err != nil {
				return err
			}
			return runTool(path, append([]string{database, use}, args...))
		},
	}
}

// findTool looks an executable up next to the running cdc, then in PATH.
func findTool(executable string) (string, error) {
	if runtime.GOOS == "windows" {
		executable += ".exe"
	}
	if self, err := os.Executable(); err == nil {
		path := filepath.Join(filepath.Dir(self), executable)
		if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0o111 != 0 {
			return path, nil
		}
	}
	path, err := exec.LookPath(executable)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
			executable+" is neither next to cdc nor in PATH")
	}
	return path, nil
}
