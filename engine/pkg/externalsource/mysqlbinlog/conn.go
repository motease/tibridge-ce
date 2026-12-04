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

package mysqlbinlog

import (
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
)

// TLSConfig returns the TLS configuration of connections to a server at
// address: nil for mode "" without a CA file, "verify" to verify its
// certificate against the system roots or the PEM file ca, "skip-verify" to
// accept any certificate.
func TLSConfig(mode, ca, address string) (*tls.Config, error) {
	if mode == "" && ca == "" {
		return nil, nil
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "the MySQL address must be host:port")
	}
	cfg := &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12, CipherSuites: cipherSuites()}
	if mode == "skip-verify" {
		cfg.InsecureSkipVerify = true
	}
	if ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read the MySQL CA file")
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the MySQL CA file holds no PEM certificate")
		}
		cfg.RootCAs = pool
	}
	return cfg, nil
}

// cipherSuites are the TLS 1.2 cipher suites offered to MySQL: those Go
// offers by default, and the RSA key exchange with AES-GCM, the only suites
// of these that MySQL 5.7 built with OpenSSL 1.0.2 negotiates, as it sets up
// no curve for ECDHE. Go prefers ECDHE, which servers that have it choose.
func cipherSuites() []uint16 {
	var ids []uint16
	for _, s := range tls.CipherSuites() {
		for _, v := range s.SupportedVersions {
			if v == tls.VersionTLS12 {
				ids = append(ids, s.ID)
				break
			}
		}
	}
	return append(ids, tls.TLS_RSA_WITH_AES_128_GCM_SHA256, tls.TLS_RSA_WITH_AES_256_GCM_SHA384)
}

// Open returns a pool of connections to the server, whose sessions read
// TIMESTAMP values in UTC, as the snapshot and the comparison expect.
func Open(address, user, password string, tlsCfg *tls.Config, readTimeout time.Duration) (*sql.DB, error) {
	return openAt(address, user, password, tlsCfg, readTimeout, 0)
}

// OpenTiDBSnapshot fixes every pooled connection, including reconnects, at one
// historical TiDB TSO. It must only be used for source catalog or snapshot reads.
func OpenTiDBSnapshot(address, user, password string, tlsCfg *tls.Config, readTimeout time.Duration, tso uint64) (*sql.DB, error) {
	if tso == 0 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("historical TiDB connection requires a positive snapshot TSO")
	}
	return openAt(address, user, password, tlsCfg, readTimeout, tso)
}

func openAt(address, user, password string, tlsCfg *tls.Config, readTimeout time.Duration, tso uint64) (*sql.DB, error) {
	cfg := mysql.NewConfig()
	cfg.Net = "tcp"
	cfg.Addr = address
	cfg.User = user
	cfg.Passwd = password
	cfg.TLS = tlsCfg
	cfg.ParseTime = false
	cfg.Timeout = 10 * time.Second
	cfg.ReadTimeout = readTimeout
	cfg.WriteTimeout = 30 * time.Second
	cfg.Params = map[string]string{
		"time_zone": "'+00:00'",
		// the snapshot of a table without a usable key reads while the
		// applier may block on a full sink
		"net_write_timeout": "3600",
		// timeouts a DBA may set for other clients must not fail a long
		// snapshot read or close an idle session of the applier
		"max_execution_time": "0",
		"wait_timeout":       "28800",
	}
	if tso != 0 {
		cfg.Params["tidb_snapshot"] = "'" + strconv.FormatUint(tso, 10) + "'"
	}
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "invalid MySQL connection options")
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(16)
	db.SetConnMaxIdleTime(time.Minute)
	return db, nil
}
