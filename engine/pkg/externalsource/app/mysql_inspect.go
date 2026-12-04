// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/util"
)

// InspectMySQLViews opens the runtime connections for a metadata-only callback.
// It never creates targets, checkpoint/state stores or a capture pipeline. The
// caller owns inspection queries and must not invoke Extension.Setup here.
func InspectMySQLViews(ctx context.Context, o *Options, inspect func(*Env) ([]string, error)) error {
	if o.Source != SourceMySQL {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("View plan inspection requires standalone MySQL binlog capture")
	}
	if err := o.complete(); err != nil {
		return err
	}
	mapping, err := externalsource.LoadMappingConfig(o.MappingFile)
	if err != nil {
		return err
	}
	if mapping.AutoMap || len(mapping.Tables) == 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("View plan inspection requires explicit View mappings and existing targets")
	}
	router, err := externalsource.NewRouter(mapping)
	if err != nil {
		return err
	}
	source, _, _, err := openMySQLSource(o)
	if err != nil {
		return err
	}
	defer source.Close()
	server, err := mysqlbinlog.CheckServer(ctx, source)
	if err != nil {
		return err
	}
	if o.MySQL.ConsistentSnapshot && server.Tracked {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--mysql-consistent-snapshot requires MySQL FULL row metadata")
	}
	target, err := openTarget(ctx, o)
	if err != nil {
		return err
	}
	defer target.Close()
	loc := time.UTC
	name, err := sinkTimeZone(o.SinkURI)
	if err != nil {
		return err
	}
	if name != "" {
		loc, err = util.GetTimezone(name)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "invalid sink time-zone")
		}
	}
	env := &Env{Options: o, MySQL: source, Target: target, Mapping: mapping, Router: router, Location: loc}
	var bases []string
	if o.MySQL.ConsistentSnapshot {
		names := make([]string, len(mapping.Tables))
		for i, r := range mapping.Tables {
			names[i] = r.Source
		}
		definitions, native, release, err := mysqlbinlog.LockViewDefinitions(ctx, source, names)
		if err != nil {
			return err
		}
		defer release()
		env.MySQLViewDefinitions = definitions
		bases = native
	}
	captured, err := inspect(env)
	if err != nil {
		return err
	}
	if o.MySQL.ConsistentSnapshot {
		seen := map[string]bool{}
		for _, name := range captured {
			seen[strings.ToLower(name)] = true
		}
		if len(seen) != len(bases) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("View plan does not capture its complete native dependency graph")
		}
		for _, name := range bases {
			if !seen[strings.ToLower(name)] {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("View plan omits native dependency: " + name)
			}
			schema, table, err := mysqlbinlog.SplitTable(name)
			if err != nil {
				return err
			}
			var engine string
			if err := source.QueryRowContext(ctx, "SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", schema, table).Scan(&engine); err != nil {
				return errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			if !strings.EqualFold(engine, "InnoDB") {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("consistent snapshot requires InnoDB: " + name)
			}

		}
	}
	return nil
}
