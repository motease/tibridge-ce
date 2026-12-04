// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclefingerprint"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/tidb/pkg/parser/mysql"
)

func validateFingerprintMapping(mapping *externalsource.MappingConfig) error {
	if mapping.BinaryEncoding != externalsource.BinaryHex || mapping.SchemaDrift != externalsource.SchemaDriftBlock ||
		!mapping.ExactNumbersOr(true) || mapping.RoundNumbers {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint sync requires hex binary encoding, block schema drift and exact numbers without rounding")
	}
	return oraclefingerprint.ValidateMapping(mapping)
}

func validateFingerprintKeys(ctx context.Context, router *externalsource.Router, schemas externalsource.TableSource, objects map[string][]oracleschema.Column) error {
	for source, keys := range objects {
		rule, ok, err := router.Resolve(source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unresolved fingerprint source " + source)
		}
		table, err := schemas.Get(ctx, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return err
		}
		ids := table.Info.GetOrderedHandleKeyColumnIDs()
		if len(ids) != len(keys) || externalsource.HasSecondaryUniqueKey(table) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint target needs the same handle key and no secondary unique keys: " + source)
		}
		for i, key := range keys {
			name, ignored := rule.TargetColumn(key.Name)
			offset, exists := table.ColumnOffset(strings.ToUpper(name))
			if ignored || !exists || table.Info.GetColumns()[offset].ID != ids[i] {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint key differs from target handle key: " + source)
			}
			column := table.Info.GetColumns()[offset]
			if len(keys) == 1 && strings.EqualFold(key.Name, externalsource.RowKeyColumn) {
				if (column.GetType() != mysql.TypeVarchar && column.GetType() != mysql.TypeVarString) ||
					column.GetFlen() < 64 || (column.GetCharset() != "binary" && column.GetCollate() != "utf8mb4_bin") ||
					!mysql.HasNotNullFlag(column.GetFlag()) || column.GeneratedExprString != "" {
					return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint repair requires a binary _cdc_row_key primary key of at least 64 characters: " + source)
				}
				continue
			}
			if err := validateFingerprintKey(key, column); err != nil {
				return err
			}
		}
	}
	return nil
}

// fingerprintAdmission checks metadata only. In particular it never opens a
// repair journal, creates/truncates a target or stops the running pipeline.
func (o *Options) fingerprintAdmission(ctx context.Context, allowMissing bool) error {
	if o.Source != SourceLogMiner || !o.target().mysql() || o.Oracle.Flashback == "off" || o.RowErrorDir != "" ||
		o.SnapshotMode == SnapshotDatafile || o.ObjectFailurePolicy == "isolate" {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("SCN repair requires independent Oracle LogMiner or fusion, flashback and no row quarantine; stop the task to change its write policy")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	mapping, err := externalsource.LoadMappingConfig(o.MappingFile)
	if err != nil {
		return err
	}
	if mapping.BinaryEncoding == "" {
		mapping.BinaryEncoding = externalsource.BinaryHex
	}
	if err := validateFingerprintMapping(mapping); err != nil {
		return err
	}
	router, err := externalsource.NewRouter(mapping)
	if err != nil {
		return err
	}
	source, err := o.Oracle.OpenSnapshotContext(ctx, o.Oracle.Service)
	if err != nil {
		return err
	}
	defer source.Close()
	keys, columns, err := oraclefingerprint.InspectRepair(ctx, source, o.Oracle.PDB, mapping)
	if err != nil {
		return err
	}
	target, err := openTarget(ctx, o)
	if err != nil {
		return err
	}
	defer target.Close()
	// A new task may create missing targets through its normal startup path.
	// That path repeats the full check before any snapshot rows are written.
	if allowMissing {
		for name := range keys {
			rule, _, err := router.Resolve(name)
			if err != nil {
				return err
			}
			var count int
			if err := target.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", rule.TargetSchema, rule.TargetTable).Scan(&count); err != nil {
				return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "inspect fingerprint target existence")
			}
			if count == 0 {
				delete(keys, name)
				delete(columns, name)
			}
		}
	}
	schemas := newTableSource(o, target)
	if err := validateFingerprintKeys(ctx, router, schemas, keys); err != nil {
		return err
	}
	return validateFingerprintRepairTargets(ctx, target, router, schemas, columns)
}

func (o *Options) fingerprintCapture() (*Options, error) {
	if o.Source == SourceWatermark && o.Handoff == handoffAuto {
		return handoffLogOptions(o)
	}
	copy := *o
	return &copy, nil
}
