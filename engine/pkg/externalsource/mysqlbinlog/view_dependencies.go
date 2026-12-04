// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"sort"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

// LockViewDefinitions pins the complete native View graph while its plans and
// base table metadata are compiled. It requires visible MySQL 8 dependency
// metadata; supplied definitions cannot prove this boundary. release must run
// after compilation and description, including on errors.
func LockViewDefinitions(ctx context.Context, db *sql.DB, sources []string) (_ map[string]string, _ []string, release func(), result error) {
	started := time.Now()
	operationStarted := started
	view, operation := "", "begin"
	startOperation := func(source, name string) {
		view, operation, operationStarted = source, name, time.Now()
	}
	var tx *sql.Tx
	defer func() {
		if result != nil {
			now := time.Now()
			log.Warn("mysql View dependency pin failed",
				zap.String("view", view), zap.String("operation", operation),
				zap.Int("requestedViews", len(sources)),
				zap.Duration("operationDuration", now.Sub(operationStarted)),
				zap.Duration("taskDuration", now.Sub(started)))
			if tx != nil {
				_ = tx.Rollback()
			}
		}
	}()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, nil, nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	cleanup := func() { _ = tx.Rollback() }
	release = cleanup
	definitions := map[string]string{}
	bases := map[string]bool{}
	var visit func(string) error
	visit = func(source string) error {
		if _, ok := definitions[source]; ok {
			return nil
		}
		startOperation(source, "validate view")
		if len(definitions) >= 64 {
			return errUnsupported("consistent snapshot View dependency graph exceeds 64 Views")
		}
		schema, name, err := SplitTable(source)
		if err != nil {
			return err
		}
		startOperation(source, "acquire metadata")
		rows, err := tx.QueryContext(ctx, "SELECT 1 FROM "+quoteIdent(schema)+"."+quoteIdent(name)+" LIMIT 0")
		if err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		startOperation(source, "close metadata")
		if err := rows.Close(); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		startOperation(source, "read definition")
		definition, found, err := ViewDefinition(ctx, tx, schema, name)
		if err != nil {
			return err
		}
		if !found {
			return errSchema("View disappeared while locking dependencies: " + source)
		}
		definitions[source] = definition
		var routines int
		startOperation(source, "check routines")
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.VIEW_ROUTINE_USAGE WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", schema, name).Scan(&routines); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		if routines != 0 {
			return errUnsupported("consistent snapshot stored function dependency identity is not yet supported: " + source)
		}
		startOperation(source, "read dependencies")
		rows, err = tx.QueryContext(ctx, `SELECT u.TABLE_SCHEMA, u.TABLE_NAME, t.TABLE_TYPE
FROM information_schema.VIEW_TABLE_USAGE u LEFT JOIN information_schema.TABLES t
ON t.TABLE_SCHEMA=u.TABLE_SCHEMA AND t.TABLE_NAME=u.TABLE_NAME
WHERE u.VIEW_SCHEMA=? AND u.VIEW_NAME=? ORDER BY u.TABLE_SCHEMA,u.TABLE_NAME`, schema, name)
		if err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		var nested []string
		startOperation(source, "iterate dependencies")
		for rows.Next() {
			startOperation(source, "scan dependency")
			var database, table string
			var kind sql.NullString
			if err := rows.Scan(&database, &table, &kind); err != nil {
				rows.Close()
				return errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			qualified := database + "." + table
			switch kind.String {
			case baseTable:
				bases[qualified] = true
			case viewTable:
				nested = append(nested, qualified)
			default:
				rows.Close()
				return errUnsupported("View dependency is not a visible table or View: " + qualified)
			}
			startOperation(source, "iterate dependencies")
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		for _, name := range nested {
			if err := visit(name); err != nil {
				return err
			}
		}
		return nil
	}
	for _, name := range sources {
		if err := visit(name); err != nil {
			return nil, nil, nil, err
		}
	}
	names := make([]string, 0, len(bases))
	for name := range bases {
		names = append(names, name)
	}
	sort.Strings(names)
	return definitions, names, release, nil
}
