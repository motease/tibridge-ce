// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclebidir

import (
	"context"
	"database/sql"
	"sort"
	"strings"
)

const mysqlAutoIncrementQuery = "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND EXTRA LIKE '%auto_increment%'"

const mysqlTableEngineQuery = "SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND TABLE_TYPE = 'BASE TABLE'"

// guardMySQLTables runs before even trusting an existing origin receipt. Opening
// every routed table inside this transaction holds metadata locks until its end,
// including for MyISAM. Check engines only after taking those locks, so an ALTER
// cannot invalidate the checks before the business/ledger commit or rollback.
// LOCK TABLES is deliberately avoided because it implicitly commits in MySQL.
func (w *Writer) guardMySQLTables(ctx context.Context, tx *sql.Tx) error {
	tables := []string{strings.ReplaceAll(w.marker, "`", "")}
	for _, spec := range w.specs {
		tables = append(tables, spec.Target)
	}
	sort.Strings(tables)
	for _, table := range tables {
		parts := strings.Split(table, ".") // Both identifiers were validated at construction.
		rows, err := tx.QueryContext(ctx, "SELECT 1 FROM `"+parts[0]+"`.`"+parts[1]+"` LIMIT 0")
		if err != nil {
			return queryError(err, "pin bidirectional target table metadata")
		}
		if err := rows.Close(); err != nil {
			return queryError(err, "close bidirectional target metadata probe")
		}
	}
	for _, table := range tables {
		parts := strings.Split(table, ".")
		var engine string
		if err := tx.QueryRowContext(ctx, mysqlTableEngineQuery, parts[0], parts[1]).Scan(&engine); err != nil {
			return queryError(err, "verify bidirectional target transaction engine")
		}
		if !strings.EqualFold(engine, "InnoDB") {
			return feed("bidirectional replay requires InnoDB table " + table + "; stop and verify business data and origin ledger before resuming")
		}
		var generated int
		if err := tx.QueryRowContext(ctx, mysqlAutoIncrementQuery, parts[0], parts[1]).Scan(&generated); err != nil {
			return queryError(err, "verify bidirectional target allocation")
		}
		if generated != 0 {
			return feed("bidirectional replay requires ordinary target columns; auto-increment allocation is not coordinated: " + table)
		}
	}
	return nil
}
