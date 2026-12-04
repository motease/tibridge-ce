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

package postgreslogical

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/ticdc/pkg/errors"
)

// ConnConfig configures the connections to a database. Their session time
// zone is the one the target writes in, and their text formats are those
// the capture reads, so every tool reads the values alike. application
// names the connections in pg_stat_activity. A connection whose peer stops
// answering fails within about a minute, also while it waits for a query.
// The timeouts that a database or a role may set for its sessions are off:
// a snapshot or a comparison reads a table in one long statement, and a
// connection stays idle between the checks of streaming.
func ConnConfig(address, database, user, password, sslMode, application, timeZone string) (*pgconn.Config, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the PostgreSQL address must be host:port")
	}
	quote := func(v string) string {
		return `'` + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(v) + `'`
	}
	cfg, err := pgconn.ParseConfig(fmt.Sprintf("host=%s port=%s dbname=%s user=%s sslmode=%s connect_timeout=10",
		quote(host), quote(port), quote(database), quote(user), quote(sslMode)))
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "PostgreSQL connection options")
	}
	cfg.Password = password
	if len(application) > 63 {
		application = application[:63]
	}
	for k, v := range map[string]string{
		// The snapshot, pgoutput and every query send text in the client
		// encoding: without it an EUC_CN database sends its own bytes.
		"client_encoding":                     "UTF8",
		"application_name":                    application,
		"TimeZone":                            timeZone,
		"DateStyle":                           "ISO, YMD",
		"IntervalStyle":                       "postgres",
		"bytea_output":                        "hex",
		"extra_float_digits":                  "3",
		"statement_timeout":                   "0",
		"idle_in_transaction_session_timeout": "0",
	} {
		cfg.RuntimeParams[k] = v
	}
	// A startup parameter the server does not know fails the connection,
	// and idle_session_timeout exists since PostgreSQL 14.
	cfg.AfterConnect = func(ctx context.Context, conn *pgconn.PgConn) error {
		if serverMajor(conn.ParameterStatus("server_version")) >= 14 {
			return conn.Exec(ctx, "SET idle_session_timeout = 0").Close()
		}
		return nil
	}
	dialer := &net.Dialer{
		Timeout: 10 * time.Second,
		KeepAliveConfig: net.KeepAliveConfig{
			Enable: true, Idle: 30 * time.Second, Interval: 10 * time.Second, Count: 3,
		},
	}
	cfg.DialFunc = dialer.DialContext
	return cfg, nil
}

// NotGenerated is the condition on the pg_attribute rows a of conn that
// leaves out generated columns, which pgoutput does not send: PostgreSQL has
// them since 12.
func NotGenerated(conn *pgconn.PgConn) string {
	if serverMajor(conn.ParameterStatus("server_version")) < 12 {
		return "true"
	}
	return "a.attgenerated = ''"
}

// serverMajor returns the major version of a server_version such as
// "16.14" or "17beta1", 0 when it has none.
func serverMajor(version string) int {
	end := 0
	for end < len(version) && version[end] >= '0' && version[end] <= '9' {
		end++
	}
	major, _ := strconv.Atoi(version[:end])
	return major
}
