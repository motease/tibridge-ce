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

// Package dialects finds the SQL target dialect of a sink URI scheme.
package dialects

import (
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/oracle"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/postgres"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/sqlserver"
)

// Of returns the dialect of a SQL target scheme.
func Of(scheme string) (sqltarget.Dialect, bool) {
	switch scheme {
	case config.PostgresScheme, config.PostgreSQLScheme:
		return postgres.Dialect{}, true
	case config.SQLServerScheme, config.MSSQLScheme:
		return sqlserver.New(), true
	case config.OracleScheme:
		return oracle.New(), true
	case config.DamengScheme, config.DamengAliasScheme:
		return oracle.NewDameng(), true
	case config.YashanScheme, config.YashanAliasScheme:
		return oracle.NewYashan(), true
	}
	return nil, false
}
