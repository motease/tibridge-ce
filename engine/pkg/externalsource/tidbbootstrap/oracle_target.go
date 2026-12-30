// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbbootstrap

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/oracle"
	"github.com/sijms/go-ora/v2/network"
)

var oracleService = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

func normalizeOracleTarget(uri *url.URL, query url.Values) (url.Values, error) {
	service := strings.TrimPrefix(uri.Path, "/")
	port, err := strconv.Atoi(uri.Port())
	host := uri.Hostname()
	if err != nil || port < 1 || port > 65535 ||
		(net.ParseIP(host) == nil && !oracleService.MatchString(host)) ||
		!oracleService.MatchString(service) || uri.EscapedPath() != "/"+service || uri.Opaque != "" || uri.Fragment != "" {
		return nil, bootstrapConfigError("Oracle target URI requires a single host, explicit port and database service path")
	}
	if password, _ := uri.User.Password(); password == "" {
		return nil, bootstrapConfigError("Oracle target URI requires the target account password in the URL authority")
	}
	// go-ora accepts options that replace the address, service or login.
	// Keep only options that leave the authority and service path in control.
	normalized := make(url.Values, len(query))
	for key, values := range query {
		name := strings.ToLower(key)
		if normalized.Has(name) || len(values) != 1 {
			return nil, bootstrapConfigError("Oracle target URI parameters must be unique, including case variants")
		}
		switch name {
		case config.OracleStrictParam, "worker-count", "max-txn-row", "max-retry", "time-zone", sqltarget.IncrementalParam,
			"connect timeout", "read timeout":
		case "ddl-policy":
			if values[0] != sqltarget.DDLPolicyManual {
				return nil, bootstrapConfigError("Oracle bootstrap requires manual DDL")
			}
		case "ssl", "ssl verify":
			if !strings.EqualFold(values[0], "true") {
				return nil, bootstrapConfigError("Oracle bootstrap requires ssl=true and certificate verification when TLS options are supplied")
			}
			values = []string{"true"}
		default:
			return nil, bootstrapConfigError("Oracle bootstrap target URI contains an unsupported option")
		}
		normalized[name] = values
	}
	if normalized.Has("ssl verify") && !normalized.Has("ssl") {
		return nil, bootstrapConfigError("Oracle bootstrap requires ssl=true with ssl verify")
	}
	return normalized, nil
}

// Query by the actual session container. The PDB may change incarnation
// independently of a RESETLOGS operation in the CDB.
const oracleTargetIdentity = `SELECT TO_CHAR(d.DBID), TO_CHAR(d.RESETLOGS_CHANGE#), d.DB_UNIQUE_NAME,
 p.NAME, RAWTOHEX(p.GUID), TO_CHAR(i.DB_INCARNATION#), TO_CHAR(i.PDB_INCARNATION#),
 TO_CHAR(i.BEGIN_RESETLOGS_SCN), SYS_CONTEXT('USERENV', 'SESSION_USER')
FROM V$DATABASE d CROSS JOIN V$PDBS p
JOIN V$PDB_INCARNATION i ON i.CON_ID = p.CON_ID
WHERE d.DATABASE_ROLE = 'PRIMARY' AND d.CDB = 'YES'
 AND p.CON_ID = TO_NUMBER(SYS_CONTEXT('USERENV', 'CON_ID')) AND p.CON_ID > 2
 AND p.OPEN_MODE = 'READ WRITE' AND p.PROXY_PDB = 'NO' AND i.STATUS = 'CURRENT'`

// Missing PDB views can also mean missing grants on a CDB. Bind the legacy
// identity only when the same query proves the server is an 11g primary.
const oracle11gTargetIdentity = `SELECT TO_CHAR(d.DBID), TO_CHAR(d.RESETLOGS_CHANGE#), d.DB_UNIQUE_NAME,
 SYS_CONTEXT('USERENV', 'SESSION_USER')
FROM SYS.V_$DATABASE d
WHERE d.DATABASE_ROLE = 'PRIMARY' AND d.OPEN_MODE = 'READ WRITE'
 AND EXISTS (` + oracle.Version11gQuery + `)`

func bindOracleTarget(ctx context.Context, binding *Handoff, uri *url.URL) (*sqltarget.Backend, error) {
	if uri.Scheme != config.OracleScheme {
		return nil, nil
	}
	backend, err := openSnapshotBackend(ctx, *binding, uri)
	if err != nil {
		return nil, err
	}
	digest, err := oracleTargetDigest(ctx, backend.DB, uri.User.Username(), binding.TargetDigest)
	if err != nil {
		backend.Close()
		return nil, err
	}
	binding.TargetDigest = digest
	return backend, nil
}

func oracleTargetDigest(ctx context.Context, q sqltarget.Querier, account, uriDigest string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var dbID, reset, dbName, pdbName, pdbGUID, dbInc, pdbInc, pdbReset, sessionUser string
	if err := q.QueryRowContext(ctx, oracleTargetIdentity).Scan(&dbID, &reset, &dbName, &pdbName, &pdbGUID,
		&dbInc, &pdbInc, &pdbReset, &sessionUser); err != nil {
		var oe *network.OracleError
		if errors.As(err, &oe) && oe.ErrCode == 942 {
			if err := q.QueryRowContext(ctx, oracle11gTargetIdentity).Scan(&dbID, &reset, &dbName, &sessionUser); err != nil {
				return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "PDB views unavailable and writable Oracle 11g primary identity could not be verified")
			}
			if dbID == "" || reset == "" || dbName == "" || sessionUser == "" || !strings.EqualFold(account, sessionUser) {
				return "", bootstrapConfigError("Oracle 11g identity is unavailable or the session login differs from the target account")
			}
			return oracleIdentityDigest(uriDigest, "non-cdb-11g", dbID, reset, dbName, sessionUser), nil
		}
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read Oracle primary PDB identity")
	}
	guid, err := hex.DecodeString(pdbGUID)
	if dbID == "" || reset == "" || dbName == "" || pdbName == "" || err != nil || len(guid) != 16 ||
		dbInc == "" || pdbInc == "" || pdbReset == "" || sessionUser == "" || !strings.EqualFold(account, sessionUser) {
		return "", bootstrapConfigError("Oracle PDB identity is unavailable or the session login differs from the target account")
	}
	return oracleIdentityDigest(uriDigest, dbID, reset, dbName, pdbName, hex.EncodeToString(guid), dbInc, pdbInc, pdbReset, sessionUser), nil
}

func oracleIdentityDigest(fields ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(fields, "\x00")))
	return hex.EncodeToString(sum[:])
}
