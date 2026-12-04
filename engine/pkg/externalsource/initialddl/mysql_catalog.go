// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strconv"
	"strings"
	"time"
)

const mysqlAttributesSQL = `SELECT t.TABLE_COMMENT,c.COLUMN_NAME,c.COLUMN_COMMENT,c.DATA_TYPE,c.COLUMN_DEFAULT,c.EXTRA,@@GLOBAL.auto_increment_increment,@@GLOBAL.auto_increment_offset
FROM information_schema.TABLES t JOIN information_schema.COLUMNS c
ON c.TABLE_SCHEMA=t.TABLE_SCHEMA AND c.TABLE_NAME=t.TABLE_NAME
WHERE t.TABLE_SCHEMA=? AND t.TABLE_NAME=? ORDER BY c.ORDINAL_POSITION`

func ReadMySQLAttributes(ctx context.Context, pool *sql.DB, schema, table string, include func(string) bool) (Attributes, error) {
	db, err := pool.Conn(ctx)
	if err != nil {
		return Attributes{}, err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, mysqlAttributesSQL, schema, table)
	if err != nil {
		return Attributes{}, err
	}
	defer rows.Close()
	a := Attributes{Columns: map[string]ColumnAttributes{}, IndexComments: map[string]string{}}
	for rows.Next() {
		var name, typ, extra string
		var col ColumnAttributes
		var def sql.NullString
		var step, offset string
		if err := rows.Scan(&a.Comment, &name, &col.Comment, &typ, &def, &extra, &step, &offset); err != nil {
			return Attributes{}, err
		}
		if !include(name) {
			continue
		}
		col.Default = mysqlCatalogDefault(typ, extra, def)
		extra = strings.ToLower(extra)
		if strings.Contains(extra, "auto_increment") {
			col.Generator = &Generator{Source: "AUTO_INCREMENT", Start: offset, Increment: step}
		}
		if _, expr, found := strings.Cut(extra, "on update "); found {
			col.OnUpdate = Default{NativeExpression, expr}
			if value := strings.Fields(expr); len(value) > 0 && clockDefault.MatchString(value[0]) {
				col.OnUpdate = Default{CurrentTimestamp, value[0]}
			}
		}
		a.Columns[name] = col
	}
	if err := rows.Err(); err != nil {
		return Attributes{}, err
	}
	for _, col := range a.Columns {
		if col.Generator != nil {
			next, err := MySQLAllocation(ctx, db, schema, table)
			if err != nil {
				return Attributes{}, err
			}
			if next != 0 {
				col.Generator.Next = strconv.FormatUint(next, 10)
			}
		}
	}
	indices, err := db.QueryContext(ctx, `SELECT DISTINCT INDEX_NAME,INDEX_COMMENT FROM information_schema.STATISTICS
WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_COMMENT<>''`, schema, table)
	if err != nil {
		return Attributes{}, err
	}
	defer indices.Close()
	for indices.Next() {
		var name, comment string
		if err := indices.Scan(&name, &comment); err != nil {
			return Attributes{}, err
		}
		if name == "PRIMARY" {
			a.PrimaryComment = comment
		} else {
			a.IndexComments[name] = comment
		}
	}
	return a, indices.Err()
}

// MySQL 8 caches TABLES.AUTO_INCREMENT for up to a day by default.
// Read the live value on this connection, preserving the caller's setting.
// MySQL 5.7 and compatible servers can omit the statistics-expiry variable.
func MySQLAllocation(ctx context.Context, conn *sql.Conn, schema, table string) (uint64, error) {
	var variable string
	var expiry uint64
	err := conn.QueryRowContext(ctx, "SHOW SESSION VARIABLES LIKE 'information_schema_stats_expiry'").Scan(&variable, &expiry)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	if err == nil && expiry != 0 {
		if _, err = conn.ExecContext(ctx, "SET SESSION information_schema_stats_expiry=0"); err != nil {
			return 0, err
		}
		defer func() {
			restore, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if _, err := conn.ExecContext(restore, "SET SESSION information_schema_stats_expiry="+strconv.FormatUint(expiry, 10)); err != nil {
				// A pooled session must not be returned with modified settings.
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			}
		}()
	}
	var n sql.Null[uint64]
	err = conn.QueryRowContext(ctx, "SELECT AUTO_INCREMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", schema, table).Scan(&n)
	return n.V, err
}

func mysqlCatalogDefault(typ, extra string, value sql.NullString) Default {
	if !value.Valid {
		return Default{}
	}
	typ = strings.ToLower(typ)
	if (typ == "datetime" || typ == "timestamp") && clockDefault.MatchString(value.String) {
		return Default{CurrentTimestamp, value.String}
	}
	if strings.Contains(strings.ToUpper(extra), "DEFAULT_GENERATED") {
		return SourceFunction("MySQL", value.String)
	}
	switch typ {
	case "date", "datetime", "timestamp":
		if d, ok := temporalValue(typ, value.String); ok {
			return d
		}
	}
	switch typ {
	case "tinyint", "smallint", "mediumint", "int", "bigint", "decimal", "numeric", "float", "double", "year":
		return Default{NumberDefault, value.String}
	case "bit", "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return Default{NativeExpression, value.String}
	default:
		return Default{TextDefault, value.String}
	}
}
