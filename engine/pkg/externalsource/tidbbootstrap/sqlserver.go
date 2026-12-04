// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbbootstrap

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"net/url"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

func normalizeSQLServerOptions(query url.Values) (url.Values, error) {
	normalized := make(url.Values, len(query))
	for key, values := range query {
		name := strings.ToLower(key)
		if normalized.Has(name) || len(values) != 1 {
			return nil, bootstrapConfigError("SQL Server target URI parameters must be unique, including case variants")
		}
		switch name {
		case "server", "port", "user id", "password", "change password", "protocol", "pipe", "failoverpartner", "failoverport":
			return nil, bootstrapConfigError("SQL Server bootstrap requires the target endpoint and login in the URL authority without query overrides or failover routing")
		case "applicationintent":
			if !strings.EqualFold(values[0], "ReadWrite") {
				return nil, bootstrapConfigError("SQL Server bootstrap requires a read-write target")
			}
			values = []string{"ReadWrite"}
		case "ddl-policy":
			if values[0] != sqltarget.DDLPolicyManual {
				return nil, bootstrapConfigError("SQL Server bootstrap requires manual DDL")
			}
		}
		normalized[name] = values
	}
	database := normalized.Get("database")
	if database == "" || database != strings.TrimSpace(database) {
		return nil, bootstrapConfigError("SQL Server target URI requires an explicit database parameter")
	}
	return normalized, nil
}

const sqlServerTargetIdentity = `SELECT CONVERT(nvarchar(128), SERVERPROPERTY('ServerName')), DB_NAME(),
 (SELECT CONVERT(varchar(36), database_guid) FROM sys.database_recovery_status WHERE database_id = DB_ID()),
 (SELECT CONVERT(varchar(36), recovery_fork_guid) FROM sys.database_recovery_status WHERE database_id = DB_ID())`

// Bind the same pool that writes the snapshot to the live SQL Server and database
// incarnation. Read the identity even when a saved handoff can skip loading.
func bindSQLServerTarget(ctx context.Context, binding *Handoff, uri *url.URL) (*sqltarget.Backend, error) {
	if uri.Scheme != config.SQLServerScheme {
		return nil, nil
	}
	backend, err := openSnapshotBackend(ctx, *binding, uri)
	if err != nil {
		return nil, err
	}
	digest, err := sqlServerTargetDigest(ctx, backend.DB, uri.Query().Get("database"), binding.TargetDigest)
	if err != nil {
		backend.Close()
		return nil, err
	}
	binding.TargetDigest = digest
	return backend, nil
}

func sqlServerTargetDigest(ctx context.Context, q sqltarget.Querier, expectedDatabase, uriDigest string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var server, database string
	var guid, fork sql.NullString
	if err := q.QueryRowContext(ctx, sqlServerTargetIdentity).Scan(&server, &database, &guid, &fork); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read SQL Server target identity")
	}
	if server == "" || database != expectedDatabase || !guid.Valid || guid.String == "" || !fork.Valid || fork.String == "" {
		return "", bootstrapConfigError("SQL Server target identity is unavailable or the connected database differs from the configured database")
	}
	sum := sha256.Sum256([]byte(strings.Join([]string{uriDigest, server, database, guid.String, fork.String}, "\x00")))
	return hex.EncodeToString(sum[:]), nil
}
