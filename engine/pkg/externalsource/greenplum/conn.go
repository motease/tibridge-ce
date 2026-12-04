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

package greenplum

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
)

// ConnConfig configures the connections to the coordinator, as
// postgreslogical.ConnConfig does for PostgreSQL. Greenplum 6 is PostgreSQL
// 9.4, which fails a connection whose startup parameters it does not know:
// idle_in_transaction_session_timeout, which PostgreSQL has since 9.6, is
// set after the connection on the servers that have it.
func ConnConfig(address, database, user, password, sslMode, application, timeZone string) (*pgconn.Config, error) {
	cfg, err := postgreslogical.ConnConfig(address, database, user, password, sslMode, application, timeZone)
	if err != nil {
		return nil, err
	}
	delete(cfg.RuntimeParams, "idle_in_transaction_session_timeout")
	after := cfg.AfterConnect
	cfg.AfterConnect = func(ctx context.Context, conn *pgconn.PgConn) error {
		if serverVersionNum(conn) >= 90600 {
			if err := conn.Exec(ctx, "SET idle_in_transaction_session_timeout = 0").Close(); err != nil {
				return err
			}
		}
		if after != nil {
			return after(ctx, conn)
		}
		return nil
	}
	return cfg, nil
}

// serverVersionNum returns server_version_num of a connection, as 90424 for
// Greenplum 6, from server_version, which the server reports at startup.
func serverVersionNum(conn *pgconn.PgConn) int {
	parts := strings.SplitN(conn.ParameterStatus("server_version"), ".", 3)
	num := func(i int) int {
		if i >= len(parts) {
			return 0
		}
		end := 0
		for end < len(parts[i]) && parts[i][end] >= '0' && parts[i][end] <= '9' {
			end++
		}
		n, _ := strconv.Atoi(parts[i][:end])
		return n
	}
	major := num(0)
	if major >= 10 {
		return major*10000 + num(1)
	}
	return major*10000 + num(1)*100 + num(2)
}

// segmentConfig configures a connection to a primary segment in utility
// mode, the only mode in which a segment takes connections other than from
// the coordinator. Greenplum 6 names the setting gp_session_role, 7 gp_role.
func segmentConfig(coordinator *pgconn.Config, host string, port uint16, gpMajor int) *pgconn.Config {
	cfg := coordinator.Copy()
	retarget := func(c *pgconn.FallbackConfig) {
		c.Host, c.Port = host, port
		if c.TLSConfig != nil {
			c.TLSConfig = c.TLSConfig.Clone()
			c.TLSConfig.ServerName = host
		}
	}
	main := pgconn.FallbackConfig{Host: cfg.Host, Port: cfg.Port, TLSConfig: cfg.TLSConfig}
	retarget(&main)
	cfg.Host, cfg.Port, cfg.TLSConfig = main.Host, main.Port, main.TLSConfig
	for _, fb := range cfg.Fallbacks {
		retarget(fb)
	}
	if gpMajor >= 7 {
		cfg.RuntimeParams["gp_role"] = "utility"
	} else {
		cfg.RuntimeParams["gp_session_role"] = "utility"
	}
	return cfg
}

// replicationConfig configures a logical replication connection.
func replicationConfig(cfg *pgconn.Config) *pgconn.Config {
	repl := cfg.Copy()
	repl.RuntimeParams["replication"] = "database"
	// A walsender of PostgreSQL 9.4 runs no queries, and no AfterConnect.
	repl.AfterConnect = nil
	return repl
}

var versionRE = regexp.MustCompile(`Greenplum Database (\d+)\.(\d+)\.(\d+)`)

// Version is the version of a Greenplum cluster.
type Version struct {
	Major, Minor, Patch int
}

func (v Version) String() string { return fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch) }

// ParseVersion reads the Greenplum version out of version(), such as
// "PostgreSQL 9.4.24 (Greenplum Database 6.5.0 build commit:...)".
func ParseVersion(text string) (Version, bool) {
	m := versionRE.FindStringSubmatch(text)
	if m == nil {
		return Version{}, false
	}
	major, _ := strconv.Atoi(m[1])
	minor, _ := strconv.Atoi(m[2])
	patch, _ := strconv.Atoi(m[3])
	return Version{Major: major, Minor: minor, Patch: patch}, true
}

// ServerVersion returns the Greenplum version of the coordinator, and fails
// on a server that is not Greenplum 6 or later.
func ServerVersion(ctx context.Context, conn *pgconn.PgConn) (Version, error) {
	rows, err := query(ctx, conn, "SELECT version()")
	if err != nil {
		return Version{}, err
	}
	v, ok := ParseVersion(rows[0][0])
	if !ok {
		return Version{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("the server is not Greenplum: %s", rows[0][0]))
	}
	if v.Major < 6 {
		return Version{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("Greenplum %s is not supported; the source needs Greenplum 6 or later", v))
	}
	return v, nil
}

// query runs a statement with text parameters and returns the rows as text,
// NULL as the empty string.
func query(ctx context.Context, conn *pgconn.PgConn, sql string, args ...string) ([][]string, error) {
	params := make([][]byte, len(args))
	for i, a := range args {
		params[i] = []byte(a)
	}
	result := conn.ExecParams(ctx, sql, params, nil, nil, nil).Read()
	if result.Err != nil {
		return nil, result.Err
	}
	rows := make([][]string, len(result.Rows))
	for i, r := range result.Rows {
		rows[i] = make([]string, len(r))
		for j, v := range r {
			rows[i][j] = string(v)
		}
	}
	return rows, nil
}

// quoteIdent quotes an identifier.
func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}
