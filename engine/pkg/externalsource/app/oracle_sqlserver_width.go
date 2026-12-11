// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

// The original IR remains the contract for existing targets. Only the
// definition of a new table gets the conservative Oracle text bounds.
func widenOracleSQLServerText(ctx context.Context, db *sql.DB, table ir.Table, widths map[string]int, d sqltarget.Dialect, indexes []ir.Index) (ir.Table, error) {
	if len(widths) == 0 {
		return table, nil
	}
	table.Columns = slices.Clone(table.Columns)
	widened := map[string]bool{}
	for i, col := range table.Columns {
		if size := widths[col.Name]; col.Type.Kind == ir.KindString && col.Type.Length > 0 && size > col.Type.Length {
			table.Columns[i].Type.Length = size
			widened[col.Name] = true
		}
	}
	if len(widened) == 0 {
		return table, nil
	}
	primary := ir.Index{Name: "PRIMARY KEY", Primary: true}
	for _, i := range table.HandleKey {
		primary.Columns = append(primary.Columns, table.Columns[i].Name)
	}
	keys := append([]ir.Index{primary}, indexes...)
	columns := make(map[string]ir.Type, len(table.Columns))
	for _, col := range table.Columns {
		columns[col.Name] = col.Type
	}
	nonclusteredLimit := 0
	for _, key := range keys {
		if !slices.ContainsFunc(key.Columns, func(name string) bool { return widened[name] }) {
			continue
		}
		limit := 900
		if !key.Primary {
			if nonclusteredLimit == 0 {
				var err error
				nonclusteredLimit, err = sqlServerNonclusteredKeyLimit(ctx, db)
				if err != nil {
					return ir.Table{}, fmt.Errorf("target %s.%s: %w", table.Schema, table.Name, err)
				}
			}
			limit = nonclusteredLimit
		}
		total := 0
		for _, name := range key.Columns {
			col := columns[name]
			if widened[name] {
				total += 2 * col.Length
			} else {
				total += sqlServerIndexColumnBytes(d.ColumnType(col), limit, key.Primary)
			}
		}
		if total > limit {
			return ir.Table{}, fmt.Errorf("target %s.%s index %s (%s) requires up to %d bytes for the mapped Oracle values; SQL Server permits %d",
				table.Schema, table.Name, key.Name, strings.Join(key.Columns, ", "), total, limit)
		}
	}
	return table, nil
}

func sqlServerNonclusteredKeyLimit(ctx context.Context, db *sql.DB) (int, error) {
	var productVersion string
	var edition int
	if err := db.QueryRowContext(ctx, `SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)),
 CONVERT(int, SERVERPROPERTY('EngineEdition'))`).Scan(&productVersion, &edition); err != nil {
		return 0, fmt.Errorf("read SQL Server version for nonclustered index key limit: %w", err)
	}
	majorText, _, _ := strings.Cut(productVersion, ".")
	major, err := strconv.Atoi(majorText)
	if err != nil {
		return 0, fmt.Errorf("invalid SQL Server version %q", productVersion)
	}
	// Azure SQL Database reports a product major of 12 even on the current service.
	if major >= 13 || edition == 5 || edition == 8 {
		return 1700, nil
	}
	return 900, nil
}

func sqlServerIndexColumnBytes(typ string, limit int, primary bool) int {
	base, arg, _ := strings.Cut(strings.TrimSuffix(typ, ")"), "(")
	n, _ := strconv.Atoi(arg)
	switch base {
	case "nvarchar", "varbinary", "varchar":
		if arg == "max" {
			// The renderer bounds pre-existing MAX primary key types.
			if primary {
				return limit
			}
			return limit + 1
		}
		if base == "nvarchar" {
			return n * 2
		}
		return n
	case "bit", "tinyint":
		return 1
	case "smallint":
		return 2
	case "date":
		return 3
	case "int", "real":
		return 4
	case "bigint", "float":
		return 8
	case "datetime2", "datetimeoffset":
		bytes := 6
		if n > 4 {
			bytes = 8
		} else if n > 2 {
			bytes = 7
		}
		if base == "datetimeoffset" {
			bytes += 2
		}
		return bytes
	case "decimal":
		text, _, _ := strings.Cut(arg, ",")
		precision, _ := strconv.Atoi(text)
		switch {
		case precision <= 9:
			return 5
		case precision <= 19:
			return 9
		case precision <= 28:
			return 13
		default:
			return 17
		}
	case "uniqueidentifier":
		return 16
	}
	return limit + 1
}
