// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

func openTableJoin(o *Options, mapping *externalsource.MappingConfig) (*externalsource.TableJoin, error) {
	root := os.Getenv("TIBRIDGE_JOIN_ROOT")
	if root == "" || !o.BaseTablesOnly || o.SnapshotOnly {
		return nil, nil
	}
	engine := o.Source
	switch engine {
	case SourceLogMiner:
		engine = "oracle"
	case SourceMySQL, SourceMSSQL:
	default:
		return nil, nil
	}
	join, err := externalsource.OpenTableJoin(root, os.Getenv("TIBRIDGE_JOIN_WORKER"), engine, mapping)
	if err == nil && len(o.detachedJoins) > 0 {
		mapping.Tables = slices.DeleteFunc(mapping.Tables, func(rule externalsource.TableRule) bool { return o.detachedJoins[strings.ToUpper(rule.Source)] })
		join.Replay = slices.DeleteFunc(join.Replay, func(r externalsource.JoinReceipt) bool { return o.detachedJoins[strings.ToUpper(r.Rule.Source)] })
	}
	return join, err
}

func joinRoute(o *Options, db *sql.DB, mapping *externalsource.MappingConfig, router *externalsource.Router) func(context.Context, externalsource.TableRule) (func(), error) {
	return func(ctx context.Context, rule externalsource.TableRule) (func(), error) {
		one := *mapping
		one.Tables = []externalsource.TableRule{rule}
		routes, err := externalsource.NewRouter(&one)
		if err != nil {
			return nil, err
		}
		route, ok, err := routes.Resolve(rule.Source)
		if err != nil || !ok {
			return nil, fmt.Errorf("invalid live route for %s", rule.Source)
		}
		target, err := newTableSource(o, db).Get(ctx, route.TargetSchema, route.TargetTable)
		if err != nil {
			return nil, err
		}
		if target == nil {
			return nil, fmt.Errorf("missing destination for %s", rule.Source)
		}
		if err := route.ValidateTargetContext(ctx, target); err != nil {
			return nil, err
		}
		return func() { router.InstallRoute(route) }, nil
	}
}
