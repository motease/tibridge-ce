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

package mssqldiff

import (
	"context"
	"flag"
	"fmt"
	"io"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/mssqlcdc"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/ticdc/pkg/util"
)

// Tool is the name of the command.
const Tool = "mssql-diff"

// Command is the mssql-diff command line.
type Command struct {
	tablediff.Command
	Address, Database, User, PasswordFile, TLS, TLSCA string
	// BaseTablesOnly restricts the sources accepted by this comparison.
	BaseTablesOnly bool
}

// RegisterFlags binds the command line flags of mssql-diff.
func (c *Command) RegisterFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.Address, "mssql-address", "", "SQL Server host:port")
	fs.StringVar(&c.Database, "mssql-database", "", "database of the tables")
	fs.StringVar(&c.User, "mssql-user", "", "SQL Server user that can read the mapped tables")
	fs.StringVar(&c.PasswordFile, "mssql-password-file", "", "file containing the SQL Server password")
	fs.StringVar(&c.TLS, "mssql-tls", "", "TLS to the server: empty for none, verify, or skip-verify")
	fs.StringVar(&c.TLSCA, "mssql-tls-ca", "", "PEM file of the CA that verifies the server certificate; implies --mssql-tls=verify")
	c.Command.RegisterFlags(fs, Tool)
}

// Execute compares the tables of the mapping: it writes one line per table to
// stdout, and the progress and failures to stderr, and returns
// tablediff.ExitEqual, ExitDifferent or ExitError. It sets up the process
// logger.
func (c *Command) Execute(ctx context.Context, stdout, stderr io.Writer) int {
	if c.Address == "" || c.Database == "" || c.User == "" || c.PasswordFile == "" {
		fmt.Fprintln(stderr, Tool+":", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"--mssql-address, --mssql-database, --mssql-user and --mssql-password-file are required"))
		return tablediff.ExitError
	}
	cmd := c.Command
	cmd.RefuseViewDefinitions = cmd.RefuseViewDefinitions || c.BaseTablesOnly
	return cmd.Execute(ctx, Tool, func() (tablediff.Source, error) {
		password, err := tablediff.ReadSecret(c.PasswordFile, "--mssql-password-file")
		if err != nil {
			return nil, err
		}
		// datetimeoffset values are compared in the time zone the applier
		// writes them in.
		loc, err := util.GetTimezone(c.TimeZone)
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "invalid --time-zone "+c.TimeZone)
		}
		db, err := mssqlcdc.Open(c.Address, c.User, password, c.Database, c.TLS, c.TLSCA)
		if err != nil {
			return nil, err
		}
		return &source{db: db, loc: loc, baseTablesOnly: c.BaseTablesOnly}, nil
	}, stdout, stderr)
}
