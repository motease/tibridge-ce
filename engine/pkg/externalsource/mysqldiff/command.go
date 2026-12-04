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

package mysqldiff

import (
	"context"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/ticdc/pkg/util"
)

// Tool is the name of the command.
const Tool = "mysql-diff"

// Command is the mysql-diff command line.
type Command struct {
	tablediff.Command
	Address, User, PasswordFile, TLS, TLSCA string
	ReadTimeout                             time.Duration
	// BaseTablesOnly restricts the sources accepted by this comparison.
	BaseTablesOnly bool
}

// RegisterFlags binds the command line flags of mysql-diff.
func (c *Command) RegisterFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.Address, "mysql-address", "", "MySQL host:port")
	fs.StringVar(&c.User, "mysql-user", "", "MySQL user that can read the mapped tables")
	fs.StringVar(&c.PasswordFile, "mysql-password-file", "", "file containing the MySQL password")
	fs.StringVar(&c.TLS, "mysql-tls", "", "TLS to the server: empty for none, verify, or skip-verify")
	fs.StringVar(&c.TLSCA, "mysql-tls-ca", "", "PEM file of the CA that verifies the server certificate; implies --mysql-tls=verify")
	fs.DurationVar(&c.ReadTimeout, "mysql-read-timeout", 30*time.Minute,
		"network read timeout of MySQL sessions; a table whose key does not sort by bytes is read sorted in one query")
	c.Command.RegisterFlags(fs, Tool)
}

// Execute compares the tables of the mapping: it writes one line per table to
// stdout, and the progress and failures to stderr, and returns
// tablediff.ExitEqual, ExitDifferent or ExitError. It sets up the process
// logger.
func (c *Command) Execute(ctx context.Context, stdout, stderr io.Writer) int {
	if c.Address == "" || c.User == "" || c.PasswordFile == "" {
		fmt.Fprintln(stderr, Tool+":", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"--mysql-address, --mysql-user and --mysql-password-file are required"))
		return tablediff.ExitError
	}
	cmd := c.Command
	cmd.RefuseViewDefinitions = cmd.RefuseViewDefinitions || c.BaseTablesOnly
	return cmd.Execute(ctx, Tool, func() (tablediff.Source, error) {
		password, err := tablediff.ReadSecret(c.PasswordFile, "--mysql-password-file")
		if err != nil {
			return nil, err
		}
		// TIMESTAMP values are compared in the time zone the applier
		// writes them in.
		loc, err := util.GetTimezone(c.TimeZone)
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "invalid --time-zone "+c.TimeZone)
		}
		tlsCfg, err := mysqlbinlog.TLSConfig(c.TLS, c.TLSCA, c.Address)
		if err != nil {
			return nil, err
		}
		db, err := mysqlbinlog.Open(c.Address, c.User, password, tlsCfg, c.ReadTimeout)
		if err != nil {
			return nil, err
		}
		return &source{db: db, loc: loc, baseTablesOnly: c.BaseTablesOnly}, nil
	}, stdout, stderr)
}
