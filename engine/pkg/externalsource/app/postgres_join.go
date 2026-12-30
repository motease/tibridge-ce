// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"fmt"
	"os"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
)

func postgresLiveJoin(o *Options, db *sql.DB, mapping *externalsource.MappingConfig, router *externalsource.Router, pg postgreslogical.Config) *postgreslogical.LiveJoin {
	root := os.Getenv("TIBRIDGE_PG_JOIN_ROOT")
	if root == "" {
		return nil
	}
	join := &postgreslogical.LiveJoin{Root: root, Worker: os.Getenv("TIBRIDGE_PG_JOIN_WORKER")}
	if join.Worker != "" {
		if len(mapping.Tables) != 1 || len(pg.RowKeyTables) > 0 || len(pg.LargeObjects) > 0 || mapping.Tables[0].ExchangeType != nil {
			return nil
		}
		join.Rule = mapping.Tables[0]
		return join
	}
	join.Prepare = func(ctx context.Context, rule externalsource.TableRule) (func(), error) {
		one := *mapping
		one.Tables = []externalsource.TableRule{rule}
		routes, err := externalsource.NewRouter(&one)
		if err != nil {
			return nil, err
		}
		route, ok, err := routes.Resolve(rule.Source)
		if err != nil || !ok {
			return nil, fmt.Errorf("invalid live mapping for %s", rule.Source)
		}
		contracts, err := preparePostgresNumericTargets(ctx, o, db, pg.Conn, &one, routes, nil)
		if err != nil {
			return nil, err
		}
		table, err := newTableSource(o, db).Get(ctx, route.TargetSchema, route.TargetTable)
		if err != nil {
			return nil, err
		}
		if table == nil {
			return nil, fmt.Errorf("missing target table for %s", rule.Source)
		}
		if err := route.ValidateTargetContext(ctx, table); err != nil {
			return nil, err
		}
		return func() {
			if contracts != nil && o.postgresTargetTypes != nil {
				o.postgresTargetTypes.mu.Lock()
				for k, v := range contracts.columns {
					o.postgresTargetTypes.columns[k] = v
				}
				o.postgresTargetTypes.mu.Unlock()
			}
			router.InstallRoute(route)
		}, nil
	}
	return join
}
