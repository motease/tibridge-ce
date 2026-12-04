// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"database/sql"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
)

func validateFingerprintRepairColumn(source oracleschema.Column, target *model.ColumnInfo, contentKey bool) error {
	ok := false
	timeText := contentKey && (target.GetType() == mysql.TypeVarchar || target.GetType() == mysql.TypeVarString) && target.GetCharset() == "utf8mb4"
	switch typ := strings.ToUpper(source.DataType); {
	case typ == "NUMBER" || typ == "FLOAT":
		switch target.GetType() {
		case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong, mysql.TypeNewDecimal:
			ok = true
		case mysql.TypeVarchar, mysql.TypeVarString:
			// Content repair hashes both images through the normal target
			// converter. Numeric text therefore retains ordinary CDC semantics.
			ok = contentKey && (target.GetCharset() == "utf8mb4" || target.GetCharset() == "binary")
		}
	case typ == "VARCHAR2" || typ == "NVARCHAR2" || typ == "CHAR" || typ == "NCHAR" || typ == "RAW":
		// An untyped NULL View expression has zero character and byte
		// lengths. The normal converter preserves NULL in any nullable target.
		if contentKey && typ != "RAW" && source.Nullable && source.CharLength == 0 &&
			source.DataLength == 0 && !mysql.HasNotNullFlag(target.GetFlag()) {
			ok = true
			break
		}
		switch target.GetType() {
		case mysql.TypeVarchar, mysql.TypeVarString, mysql.TypeBlob, mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
			ok = target.GetCharset() == "binary" || typ != "RAW" && target.GetCharset() == "utf8mb4"
		}
	case typ == "DATE":
		ok = target.GetType() == mysql.TypeDatetime || timeText && target.GetFlen() >= 19
	case strings.HasPrefix(typ, "TIMESTAMP"):
		// RowReader transports all nine fractional digits even at a lower
		// source precision. Text targets must preserve that ordinary CDC image.
		ok = !strings.Contains(typ, "ZONE") && source.Scale <= 6 &&
			(target.GetType() == mysql.TypeDatetime && int64(target.GetDecimal()) >= source.Scale || timeText && target.GetFlen() >= 29)
	}
	if !ok || target.GeneratedExprString != "" || mysql.HasOnUpdateNowFlag(target.GetFlag()) || mysql.HasAutoIncrementFlag(target.GetFlag()) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint repair requires an exact ordinary target column: " + source.Name)
	}
	return nil
}

func validateFingerprintRepairTargets(ctx context.Context, db *sql.DB, router *externalsource.Router, schemas externalsource.TableSource, objects map[string][]oracleschema.Column) error {
	for source, columns := range objects {
		rule, ok, err := router.Resolve(source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unresolved repair target " + source)
		}
		table, err := schemas.Get(ctx, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return err
		}
		count := len(columns)
		_, contentKey := externalsource.RowKeyOffset(table)
		if contentKey {
			count += 1 + len(rule.IgnoreTargetColumns)
		}
		if count != len(table.Info.GetColumns()) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint repair requires a complete one to one target column mapping: " + source)
		}
		seen := map[string]bool{}
		for _, name := range rule.IgnoreTargetColumns {
			offset, exists := table.ColumnOffset(strings.ToUpper(name))
			if !exists || seen[strings.ToUpper(name)] || strings.EqualFold(name, externalsource.RowKeyColumn) {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint repair has an invalid target-owned column: " + source + "." + name)
			}
			column := table.Info.GetColumns()[offset]
			if column.GeneratedExprString != "" || mysql.HasOnUpdateNowFlag(column.GetFlag()) || mysql.HasAutoIncrementFlag(column.GetFlag()) ||
				mysql.HasNotNullFlag(column.GetFlag()) && column.GetDefaultValue() == nil {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint repair target-owned columns require a default or NULL without generated or automatic updates: " + source + "." + name)
			}
			seen[strings.ToUpper(name)] = true
		}
		for _, c := range columns {
			name, ignored := rule.TargetColumn(c.Name)
			offset, exists := table.ColumnOffset(strings.ToUpper(name))
			if ignored || !exists || seen[strings.ToUpper(name)] {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint repair target column mapping is ambiguous: " + source)
			}
			seen[strings.ToUpper(name)] = true
			if err := validateFingerprintRepairColumn(c, table.Info.GetColumns()[offset], contentKey); err != nil {
				return err
			}
		}
		// Side effects and cascades would escape the journal's row identities.
		for _, q := range []string{
			"SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?",
			"SELECT COUNT(*) FROM information_schema.KEY_COLUMN_USAGE WHERE REFERENCED_TABLE_SCHEMA=? AND REFERENCED_TABLE_NAME=?",
			"SELECT COUNT(*) FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND REFERENCED_TABLE_NAME IS NOT NULL",
		} {
			var count int
			if err := db.QueryRowContext(ctx, q, rule.TargetSchema, rule.TargetTable).Scan(&count); err != nil {
				return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "inspect fingerprint repair target side effects")
			}
			if count != 0 {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint repair target must not have triggers or foreign keys: " + source)
			}
		}
	}
	return nil
}

func fingerprintTargetReader(db *sql.DB, router *externalsource.Router, schemas externalsource.TableSource) func(context.Context, string, []oracleschema.Column, func([]externalsource.Column) error) error {
	return func(ctx context.Context, source string, columns []oracleschema.Column, emit func([]externalsource.Column) error) error {
		rule, ok, err := router.Resolve(source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unresolved fingerprint target " + source)
		}
		table, err := schemas.Get(ctx, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return err
		}
		selects := make([]string, len(columns))
		for i, c := range columns {
			name, ignored := rule.TargetColumn(c.Name)
			offset, exists := table.ColumnOffset(strings.ToUpper(name))
			if ignored || !exists {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unresolved fingerprint target column: " + source + "." + c.Name)
			}
			// DATE_FORMAT would normalize text or turn malformed text into
			// NULL, hiding target drift from the ordinary content hash.
			datetime := table.Info.GetColumns()[offset].GetType() == mysql.TypeDatetime
			q := common.QuoteName(name)
			switch typ := strings.ToUpper(c.DataType); {
			case typ == "RAW":
				q = "HEX(" + q + ")"
			case typ == "DATE" && datetime:
				q = "DATE_FORMAT(" + q + ", '%Y-%m-%d %H:%i:%s')"
			case strings.HasPrefix(typ, "TIMESTAMP") && datetime:
				q = "DATE_FORMAT(" + q + ", '%Y-%m-%d %H:%i:%s.%f')"
			}
			selects[i] = q
		}
		rows, err := db.QueryContext(ctx, "SELECT "+strings.Join(selects, ",")+" FROM "+common.QuoteName(rule.TargetSchema)+"."+common.QuoteName(rule.TargetTable))
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "scan fingerprint target baseline")
		}
		defer rows.Close()
		values, dest := make([]sql.NullString, len(columns)), make([]any, len(columns))
		for i := range values {
			dest[i] = &values[i]
		}
		for rows.Next() {
			if err := rows.Scan(dest...); err != nil {
				return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read fingerprint target baseline")
			}
			cols := make([]externalsource.Column, len(columns))
			for i, c := range columns {
				cols[i] = externalsource.Column{Name: c.Name, Value: values[i].String, Null: !values[i].Valid}
				switch strings.ToUpper(c.DataType) {
				case "VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR":
					// Text mapped to VARBINARY is literal, not hex transport.
					cols[i].Raw = true
				}
			}
			if err := emit(cols); err != nil {
				return err
			}
		}
		if err := rows.Err(); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "finish fingerprint target baseline")
		}
		return nil
	}
}
