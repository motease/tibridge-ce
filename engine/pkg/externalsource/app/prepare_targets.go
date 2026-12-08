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

// TenSafe modified this file for TiBridge Community Edition.

// TiBridge CE contributions by TenSafe.

package app

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mssqlcdc"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
)

// prepareTargetTablesOnly creates missing target tables from the source
// catalog and checks existing tables without reading or writing a capture
// checkpoint. Automatic preparation can complete supported missing attributes.
func prepareTargetTablesOnly(ctx context.Context, o *Options, mapping *externalsource.MappingConfig,
	router *externalsource.Router, ext Extension,
) error {
	target, err := openTarget(ctx, o)
	if err != nil {
		return err
	}
	defer target.Close()

	switch o.Source {
	case SourceLogMiner:
		source, err := o.Oracle.Open(o.Oracle.Service)
		if err != nil {
			return err
		}
		defer source.Close()
		var refiner ExactNumberTargetColumnRefiner
		if candidate, ok := ext.(ExactNumberTargetColumnRefiner); ok {
			refiner = candidate
		}
		return createTargetTables(ctx, target, source, o.Oracle.PDB, mapping, router, o, refiner)

	case SourceDameng:
		source, err := o.Dameng.open()
		if err != nil {
			return err
		}
		defer source.Close()
		if err := source.PingContext(ctx); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "connect to Dameng")
		}
		var refiner ExactNumberTargetColumnRefiner
		if candidate, ok := ext.(ExactNumberTargetColumnRefiner); ok {
			refiner = candidate
		}
		return createTargetTables(ctx, target, source, "", mapping, router, o, refiner)

	case SourcePostgres:
		config, err := postgresConnConfig(o)
		if err != nil {
			return err
		}
		var refiner PostgresTargetColumnRefiner
		if candidate, ok := ext.(PostgresTargetColumnRefiner); ok {
			refiner = candidate
		}
		return createPostgresTargetTables(ctx, target, config, o.Postgres.Database, mapping, router, o, refiner)

	case SourceGreenplum:
		config, err := greenplumConnConfig(o)
		if err != nil {
			return err
		}
		return createPostgresTargetTables(ctx, target, config, o.Greenplum.Database, mapping, router, o, nil)

	case SourceMySQL:
		return prepareMySQLTargetTablesOnly(ctx, o, target, mapping, router)

	case SourceMSSQL:
		return prepareMSSQLTargetTablesOnly(ctx, o, target, mapping, router)

	case SourceWatermark:
		source, err := openWatermark(o)
		if err != nil {
			return err
		}
		defer source.Close()
		// a table to create for an object without a key of its rows is
		// keyed by its row hash, as the copy keys it
		if err := chooseRowKeys(ctx, o, target, mapping, router, source, false, true); err != nil {
			return err
		}
		return createWatermarkTargetTables(ctx, o, target, mapping, router, source)
	}
	if prepare := sourceAdapters[o.Source].prepareTargetTables; prepare != nil {
		return prepare(ctx, o, target, mapping, router, ext)
	}
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
		"--prepare-target-tables-only does not support source " + o.Source)
}

// describeInitialTables keeps the all-source guard ahead of the first CREATE
// and catches aliases resolving to the same physical source across the batch.
func describeInitialTables[T fmt.Stringer](ctx context.Context, mapping *externalsource.MappingConfig, db *sql.DB,
	describe func(context.Context, *sql.DB, []string) ([]T, error),
) ([]T, error) {
	tables := make([]T, len(mapping.Tables))
	seen := make(map[string]string, len(tables))
	err := walkInitialStructures(ctx, mapping.Tables, "inspect", func(i int, rule externalsource.TableRule) error {
		one, err := describe(ctx, db, []string{rule.Source})
		if err != nil {
			return err
		}
		name := one[0].String()
		if other, exists := seen[name]; exists {
			return fmt.Errorf("mapping sources %s and %s are the same table %s", other, rule.Source, name)
		}
		seen[name], tables[i] = rule.Source, one[0]
		return nil
	})
	return tables, err
}

func prepareMySQLTargetTablesOnly(ctx context.Context, o *Options, target *sql.DB,
	mapping *externalsource.MappingConfig, router *externalsource.Router,
) error {
	sources, err := mappedSources(mapping)
	if err != nil {
		return err
	}
	password, err := readPassword(o.MySQL.PasswordFile, "--mysql-password-file")
	if err != nil {
		return err
	}
	tlsConfig, err := mysqlbinlog.TLSConfig(o.MySQL.TLS, o.MySQL.TLSCA, o.MySQL.Address)
	if err != nil {
		return err
	}
	source, err := mysqlbinlog.Open(o.MySQL.Address, o.MySQL.User, password, tlsConfig, o.MySQL.ReadTimeout)
	if err != nil {
		return err
	}
	defer source.Close()
	if o.BaseTablesOnly {
		tables, err := describeInitialTables(ctx, mapping, source, mysqlbinlog.DescribeTables)
		if err != nil {
			return err
		}
		return createMySQLTargetTables(ctx, o.CreateTargetTables || !o.BaseTablesOnly, o.target(), source, target, tables, mapping, router)
	}
	tables := make([]*mysqlbinlog.Table, len(sources))
	if err := walkInitialStructures(ctx, mapping.Tables, "inspect", func(i int, rule externalsource.TableRule) error {
		name := rule.Source
		table, _, err := mysqlbinlog.DescribeObject(ctx, source, name)
		if err != nil {
			return err
		}
		if table == nil {
			return errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(
				fmt.Sprintf("%s does not exist or the capture user cannot see it", name))
		}
		tables[i] = table
		return nil
	}); err != nil {
		return err
	}
	return createMySQLTargetTables(ctx, o.CreateTargetTables || !o.BaseTablesOnly, o.target(), source, target, tables, mapping, router)
}

func prepareMSSQLTargetTablesOnly(ctx context.Context, o *Options, target *sql.DB,
	mapping *externalsource.MappingConfig, router *externalsource.Router,
) error {
	sources, err := mappedSources(mapping)
	if err != nil {
		return err
	}
	password, err := readPassword(o.MSSQL.PasswordFile, "--mssql-password-file")
	if err != nil {
		return err
	}
	source, err := mssqlcdc.Open(o.MSSQL.Address, o.MSSQL.User, password, o.MSSQL.Database, o.MSSQL.TLS, o.MSSQL.TLSCA)
	if err != nil {
		return err
	}
	defer source.Close()
	tables := make([]*mssqlcdc.Table, len(sources))
	uniques := make(map[*mssqlcdc.Table][]mssqlcdc.UniqueIndex, len(sources))
	if err := walkInitialStructures(ctx, mapping.Tables, "inspect", func(i int, rule externalsource.TableRule) error {
		name := rule.Source
		var table *mssqlcdc.Table
		if o.BaseTablesOnly {
			table, err = mssqlcdc.DescribeBaseTable(ctx, source, name)
		} else {
			table, _, err = mssqlcdc.DescribeObject(ctx, source, name)
		}
		if err != nil {
			return err
		}
		if table == nil {
			return errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(
				fmt.Sprintf("%s does not exist or the capture user cannot see it", name))
		}
		if uniques[table], err = mssqlcdc.UniqueIndexes(ctx, source, table); err != nil {
			return err
		}
		tables[i] = table
		return nil
	}); err != nil {
		return err
	}
	return createMSSQLTargetTables(ctx, o.CreateTargetTables || !o.BaseTablesOnly, o.target(), source, target, tables, mapping, router, uniques)
}

func mappedSources(mapping *externalsource.MappingConfig) ([]string, error) {
	if mapping.AutoMap {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"preparing target tables needs explicit table rules; auto_map is not supported")
	}
	sources := make([]string, len(mapping.Tables))
	for i, rule := range mapping.Tables {
		if strings.TrimSpace(rule.Source) == "" {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("mapping rule %d has no source", i+1))
		}
		sources[i] = rule.Source
	}
	return sources, nil
}

func readPassword(path, flag string) (string, error) {
	secret, err := os.ReadFile(path)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read "+flag)
	}
	return strings.TrimRight(string(secret), "\r\n"), nil
}
