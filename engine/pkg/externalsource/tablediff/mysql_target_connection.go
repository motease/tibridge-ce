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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tablediff

import (
	"database/sql"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/security"
)

// OpenMySQLTarget creates the connection pool used for comparison and repair.
// The MySQL driver derives the verified TLS server name from the TCP address.
func OpenMySQLTarget(cfg *mysql.Config, caPath string) (*sql.DB, error) {
	if caPath == "" {
		return sql.Open("mysql", cfg.FormatDSN())
	}
	credentials := security.Credential{CAPath: caPath}
	tlsConfig, err := credentials.ToTLSConfig()
	if err != nil {
		return nil, err
	}
	secure := cfg.Clone()
	secure.TLS = tlsConfig
	secure.AllowFallbackToPlaintext = false
	connector, err := mysql.NewConnector(secure)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(connector), nil
}
