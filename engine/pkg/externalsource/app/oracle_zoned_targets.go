// Copyright 2026 TenSafe, Inc.

package app

import (
	"context"
	"fmt"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/tidb/pkg/parser/mysql"
)

func validateOracleZonedTargets(ctx context.Context, mapping *externalsource.MappingConfig, router *externalsource.Router,
	schemas externalsource.TableSource, objects []*cutObject,
) error {
	return inspectStructures(ctx, mapping.Tables, false, "oracle_zoned_columns", func(i int, r externalsource.TableRule) error {
		object := objects[i]
		if object == nil || len(object.zonedTextColumns)+len(object.utcColumns) == 0 {
			return nil
		}
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("cannot resolve table " + r.Source)
		}
		var target *externalsource.TargetTable
		check := func(source string, utcPrecision int) error {
			name, ignored := rule.TargetColumn(source)
			if ignored {
				return nil
			}
			if target == nil {
				target, err = schemas.Get(ctx, rule.TargetSchema, rule.TargetTable)
				if err != nil {
					return err
				}
			}
			if zonedTargetFits(target, name, utcPrecision) {
				return nil
			}
			want := "a text column (TEXT or VARCHAR with at least 128 characters) for nanoseconds and the original time zone"
			if utcPrecision >= 0 {
				want = fmt.Sprintf("a UTC-compatible timestamp with at least %d fractional digits (DATETIME on MySQL/TiDB, a time-zone-aware timestamp on portable targets)", utcPrecision)
			}
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"%s.%s.%s requires %s. Correct the target schema before starting and reload existing rows when upgrading a previous target",
				rule.TargetSchema, rule.TargetTable, name, want))
		}
		for _, name := range object.zonedTextColumns {
			if err := check(name, -1); err != nil {
				return err
			}
		}
		for _, column := range object.utcColumns {
			typ, _ := oracleschema.IRType(oracleschema.Column{DataType: column.typ, Scale: -1})
			if err := check(column.name, typ.FracDigits); err != nil {
				return err
			}
		}
		return nil
	})
}

func zonedTargetFits(target *externalsource.TargetTable, name string, utcPrecision int) bool {
	if target.Target != nil {
		offset, err := target.Target.ResolveColumn(name)
		if err != nil || target.Target.Columns[offset].Generated {
			return false
		}
		col := target.Target.Columns[offset]
		if utcPrecision < 0 {
			return col.Type.Kind == ir.KindString && (col.Type.Length == 0 || col.Type.Length >= 128)
		}
		return col.Type.Kind == ir.KindTimestampTZ && col.Type.FracDigits >= utcPrecision
	}
	offset, ok := target.ColumnOffset(name)
	if !ok {
		return false
	}
	col := target.Info.GetColumns()[offset]
	if col.IsGenerated() {
		return false
	}
	if utcPrecision < 0 {
		return externalsource.TextColumn(col) && (col.GetFlen() < 0 || col.GetFlen() >= 128)
	}
	return col.GetType() == mysql.TypeDatetime && col.GetDecimal() >= utcPrecision
}
