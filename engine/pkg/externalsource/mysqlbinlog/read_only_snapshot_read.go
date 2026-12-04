// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Every source transaction closes before CDC wait/target work. Ordinary MDL
// can still delay DDL during the bounded read; this does not claim zero impact.
func readOnlySnapshotRows(parent context.Context, cfg *Config, table *Table, from, upper []string, maximum bool, timeout time.Duration) (_ []externalsource.RowChange, _ []string, _ bool, result error) {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	conn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return nil, nil, false, errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	defer conn.Close()
	var zone, server string
	if err := conn.QueryRowContext(ctx, "SELECT @@SESSION.time_zone,@@server_uuid").Scan(&zone, &server); err != nil {
		return nil, nil, false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if err := checkCheckpointServer(cfg.ServerUUID, server); err != nil {
		return nil, nil, false, err
	}
	for _, index := range table.Key {
		if table.Columns[index].DataType == "varchar" {
			if err := CheckReadOnlyTextKeySession(ctx, conn); err != nil {
				return nil, nil, false, err
			}
			break
		}
	}
	if _, err := conn.ExecContext(ctx, "SET SESSION time_zone='+00:00'"); err != nil {
		return nil, nil, false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(parent), 3*time.Second)
		defer stop()
		if _, err := conn.ExecContext(cleanup, "SET SESSION time_zone=?", zone); err != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			if result == nil {
				result = errors.WrapError(errors.ErrMySQLQueryError, err)
			}
		}
	}()
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted, ReadOnly: true})
	if err != nil {
		return nil, nil, false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer tx.Rollback()
	pin, err := tx.QueryContext(ctx, "SELECT 1 FROM "+table.quoted()+" LIMIT 0")
	if err != nil {
		return nil, nil, false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if err := pin.Close(); err != nil {
		return nil, nil, false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	var engine string
	if err := tx.QueryRowContext(ctx, "SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", table.Schema, table.Name).Scan(&engine); err != nil {
		return nil, nil, false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if engine != "InnoDB" {
		return nil, nil, false, errUnsupported("read-only snapshot requires InnoDB")
	}
	actual, err := DescribeTable(ctx, tx, table.String())
	if err != nil {
		return nil, nil, false, err
	}
	if actual == nil {
		return nil, nil, false, errSchema("read-only snapshot table disappeared")
	}
	expected := *table
	expected.Rows, actual.Rows = 0, 0
	if !reflect.DeepEqual(expected, *actual) {
		return nil, nil, false, errSchema("read-only snapshot table definition changed")
	}
	names := make([]string, len(table.Columns))
	for i, col := range table.Columns {
		names[i] = quoteIdent(col.Name)
	}
	keys, params := make([]string, len(table.Key)), make([]string, len(table.Key))
	for i, k := range table.Key {
		keys[i] = quoteIdent(table.Columns[k].Name)
		params[i], err = ReadOnlyKeyParameter(table.Columns[k])
		if err != nil {
			return nil, nil, false, err
		}
	}
	query := "SELECT " + strings.Join(names, ",") + " FROM " + table.quoted()
	var args []any
	if maximum {
		query += " ORDER BY " + strings.Join(keys, " DESC,") + " DESC LIMIT 1"
	} else {
		after, order := keysetAfter(keys, params)
		predicate := strings.TrimPrefix(after, " WHERE ")
		bind := func(key []string) error {
			values, err := keyArgs(table, key)
			if err != nil {
				return err
			}
			for _, k := range order {
				args = append(args, values[k])
			}
			return nil
		}
		query += " WHERE NOT (" + predicate + ")"
		if err := bind(upper); err != nil {
			return nil, nil, false, err
		}
		if from != nil {
			query += " AND (" + predicate + ")"
			if err := bind(from); err != nil {
				return nil, nil, false, err
			}
		}
		query += " ORDER BY " + strings.Join(keys, ",") + " LIMIT " + strconv.Itoa(cfg.SnapshotChunkRows)
	}
	stmt, err := tx.PrepareContext(ctx, query)
	if err != nil {
		return nil, nil, false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer stmt.Close()
	rows, err := stmt.QueryContext(ctx, args...)
	if err != nil {
		return nil, nil, false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	copier := &copier{cfg: cfg, table: table}
	limit := cfg.SnapshotChunkRows
	if maximum {
		limit = 1
	}
	batch, last, _, more, err := copier.readRows(rows, limit)
	if err != nil {
		return nil, nil, false, err
	}
	if err := rows.Close(); err != nil {
		return nil, nil, false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if err := tx.Rollback(); err != nil {
		return nil, nil, false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return batch, last, more, nil
}
