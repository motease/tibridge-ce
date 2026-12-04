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

// TiBridge CE contributions by TenSafe.

package postgresdiff

import (
	"context"
	"flag"
	"fmt"
	"io"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
)

// Tool is the name of the command.
const Tool = "postgres-diff"

// Command is the postgres-diff command line.
type Command struct {
	tablediff.Command
	Address, Database, User, PasswordFile, SSLMode string
	// BaseTablesOnly restricts the sources accepted by this comparison.
	BaseTablesOnly bool
}

// RegisterFlags binds the command line flags of postgres-diff.
func (c *Command) RegisterFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.Address, "pg-address", "", "PostgreSQL host:port")
	fs.StringVar(&c.Database, "pg-database", "", "database of the mapped tables")
	fs.StringVar(&c.User, "pg-user", "", "PostgreSQL user that can read the mapped tables")
	fs.StringVar(&c.PasswordFile, "pg-password-file", "", "file containing the PostgreSQL password")
	fs.StringVar(&c.SSLMode, "pg-sslmode", "prefer", "disable, allow, prefer, require, verify-ca or verify-full")
	c.Command.RegisterFlags(fs, Tool)
}

// Execute compares the tables of the mapping: it writes one line per table to
// stdout, and the progress and failures to stderr, and returns
// tablediff.ExitEqual, ExitDifferent or ExitError. It sets up the process
// logger.
func (c *Command) Execute(ctx context.Context, stdout, stderr io.Writer) int {
	if c.Address == "" || c.Database == "" || c.User == "" || c.PasswordFile == "" {
		fmt.Fprintln(stderr, Tool+":", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"--pg-address, --pg-database, --pg-user and --pg-password-file are required"))
		return tablediff.ExitError
	}
	cmd := c.Command
	cmd.RefuseViewDefinitions = cmd.RefuseViewDefinitions || c.BaseTablesOnly
	return cmd.Execute(ctx, Tool, func() (tablediff.Source, error) {
		password, err := tablediff.ReadSecret(c.PasswordFile, "--pg-password-file")
		if err != nil {
			return nil, err
		}
		// Values are read in the session time zone of the applier.
		cfg, err := postgreslogical.ConnConfig(c.Address, c.Database, c.User, password, c.SSLMode, Tool, c.TimeZone)
		if err != nil {
			return nil, err
		}
		return &source{cfg: cfg, database: c.Database, baseTablesOnly: c.BaseTablesOnly}, nil
	}, stdout, stderr)
}
