// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/postgres"
)

// Numeric source constraints must survive rebuilding target-based carriers on
// restart. Check the same immutable requirements at startup, carrier creation,
// and sink plan creation; a startup-only comparison leaves a DDL race.
type postgresNumericTargets struct {
	mu            sync.RWMutex
	columns       map[[2]string]map[string]ir.Type
	allowRounding bool
}

func preparePostgresNumericTargets(ctx context.Context, o *Options, db *sql.DB, cfg *pgconn.Config,
	mapping *externalsource.MappingConfig, router *externalsource.Router, refiner PostgresTargetColumnRefiner,
) (*postgresNumericTargets, error) {
	if o.targetName() != "PostgreSQL" {
		return nil, nil
	}
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, postgreslogical.ClassifyError(err)
	}
	defer conn.Close(context.WithoutCancel(ctx))
	contracts := postgresNumericTargets{
		columns:       map[[2]string]map[string]ir.Type{},
		allowRounding: mapping.RoundNumbers || mapping.ExactNumbers != nil && !*mapping.ExactNumbers,
	}
	for _, rule := range mapping.Tables {
		route, ok, err := router.Resolve(rule.Source)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("cannot resolve numeric target for " + rule.Source)
		}
		relation, kind, err := postgreslogical.ResolveRelation(ctx, conn, o.Postgres.Database, rule.Source)
		if err != nil {
			return nil, postgreslogical.ClassifyError(err)
		}
		columns, _, err := postgreslogical.Describe(ctx, conn, relation)
		if err != nil {
			return nil, postgreslogical.ClassifyError(err)
		}
		if kind == "v" && refiner != nil {
			columns, err = refiner.RefinePostgresTargetColumns(ctx, o, cfg, o.Postgres.Database, rule.Source, rule.Key, columns)
			if err != nil {
				return nil, err
			}
		}
		expected := map[string]ir.Type{}
		for _, column := range columns {
			if column.OID != 1700 {
				continue
			}
			name, ignored := route.TargetColumn(column.Name)
			for _, skip := range route.IgnoreTargetColumns {
				ignored = ignored || strings.EqualFold(name, skip)
			}
			if ignored {
				continue
			}
			typ, _ := postgreslogical.IRType(column)
			expected[name] = typ
		}
		if len(expected) == 0 {
			continue
		}
		target, err := (postgres.Dialect{}).LoadTable(ctx, db, route.TargetSchema, route.TargetTable)
		if err != nil {
			return nil, err
		}
		if target == nil {
			return nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(route.TargetSchema+"."+route.TargetTable, "numeric source target is missing")
		}
		key := [2]string{target.Schema, target.Name}
		if contracts.columns[key] == nil {
			contracts.columns[key] = map[string]ir.Type{}
		}
		for name, typ := range expected {
			// Multiple mappings to the same target must all fit. Reject differing
			// contracts instead of silently retaining the last source's precision.
			if previous, ok := contracts.columns[key][name]; ok && (previous.Precision != typ.Precision || previous.Scale != typ.Scale) {
				return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("conflicting PostgreSQL numeric source contracts for " + target.Schema + "." + target.Name + "." + name)
			}
			contracts.columns[key][name] = typ
		}
		if err := contracts.validate(target); err != nil {
			return nil, err
		}
	}
	return &contracts, nil
}

func (contracts *postgresNumericTargets) validate(target *sqltarget.TargetTable) error {
	if contracts == nil {
		return nil
	}
	contracts.mu.RLock()
	defer contracts.mu.RUnlock()
	for name, source := range contracts.columns[[2]string{target.Schema, target.Name}] {
		var column *sqltarget.TargetColumn
		for i := range target.Columns {
			candidate := &target.Columns[i]
			if candidate.Name == name {
				column = candidate
				break
			}
			if strings.EqualFold(candidate.Name, name) {
				column = candidate
			}
		}
		reason := "column is missing"
		if column != nil {
			valid := false
			if contracts.allowRounding && column.Type.Kind == ir.KindDecimal {
				valid = source.Precision == 0 || column.Type.Precision == 0 || column.Type.Precision-column.Type.Scale >= source.Precision-source.Scale
				reason = "target integer capacity is less than the source; explicit rounding only permits scale reduction"
			} else if source.Precision == 0 {
				// An unconstrained numeric has no finite precision/scale contract.
				valid = column.Type.Kind == ir.KindDecimal && column.Type.Precision == 0 || column.Type.Kind == ir.KindString && column.Type.Length == 0 && !column.Type.Fixed
				reason = "unconstrained source numeric requires unconstrained numeric or text"
			} else if column.Type.Kind == ir.KindString {
				width := max(1, source.Precision-source.Scale) + max(0, source.Scale) + 1
				if source.Scale > 0 {
					width++
				}
				valid = column.Type.Length == 0 || column.Type.Length >= max(3, width)
				reason = fmt.Sprintf("numeric text requires at least %d characters", max(3, width))
			} else {
				valid, reason = ir.Assignable(source, column.Type)
			}
			if column.Generated {
				valid = false
				reason = "source numeric column is generated in the target"
			}
			if valid {
				continue
			}
			reason = column.TypeName + ": " + reason
		}
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"PostgreSQL numeric target cannot preserve source values: %s.%s.%s (%s): %s", target.Schema, target.Name, name, source.SourceName, reason))
	}
	return nil
}
