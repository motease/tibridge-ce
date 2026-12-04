// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
)

// Use the same target staging/diff/verification transaction as snapshot repair.
// Source values are already canonical and must not be JSON converted: binary
// strings may contain invalid UTF-8, and decimals retain all significant digits.
func stageMaterializedMySQLRepair(ctx context.Context, o *Options, write *sql.Tx, table mysqlRepairTable, budget *mysqlRepairBudget, baseline *mysqlbinlog.ReadOnlySnapshot) error {
	if table.rowKey {
		return mysqlRepairRefused("materialized keyed baseline requires a business-key target")
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(table.columns)), ",")
	insert, err := write.PrepareContext(ctx, "INSERT INTO "+table.stage+" ("+mysqlRepairNames(table.columns, "")+") VALUES ("+placeholders+")")
	if err != nil {
		return mysqlRepairError(err)
	}
	defer insert.Close()
	return baseline.VisitRows(ctx, table.source.String(), func(columns []externalsource.Column) error {
		if len(columns) != len(table.source.Columns) {
			return mysqlRepairRefused("materialized row does not contain all columns")
		}
		size := int64(256)
		values := make([]any, len(columns))
		for i, col := range columns {
			expected := table.source.Columns[i]
			if col.Name != expected.Name {
				return mysqlRepairRefused("materialized row columns differ from target schema")
			}
			size += int64(len(col.Value))
			if col.Null {
				continue
			}
			switch expected.DataType {
			case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
				values[i] = []byte(col.Value)
			default:
				values[i] = col.Value
			}
		}
		if o.MaxRowBytes > 0 && size > o.MaxRowBytes {
			return mysqlRepairRefused("materialized row exceeds --max-row-bytes")
		}
		if budget.rows >= budget.maxRows || size > budget.maxBytes-budget.bytes {
			return mysqlRepairRefused("materialized snapshot exceeds target staging budget")
		}
		budget.rows++
		budget.bytes += size
		if _, err := insert.ExecContext(ctx, values...); err != nil {
			return mysqlRepairError(err)
		}
		return nil
	})
}
