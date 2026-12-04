// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package runtimeguard

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

// CheckOceanBaseDDLDisabled requires an externally maintained DDL freeze on the
// dedicated single-Observer pilot cluster. It cannot grant a transaction lock
// on the operator-owned switch. The sys administrator must stop and drain all
// writers before re-enabling DDL.
func CheckOceanBaseDDLDisabled(ctx context.Context, tx *sql.Tx) error {
	const reason = "OceanBase replay requires one Observer with cluster enable_ddl=False"
	rows, err := tx.QueryContext(ctx, "SELECT NAME,VALUE,SCOPE FROM oceanbase.GV$OB_PARAMETERS WHERE NAME='enable_ddl'")
	if err != nil {
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "inspect OceanBase DDL freeze")
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "read OceanBase DDL freeze")
		}
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(reason)
	}
	var name, value, scope string
	if err := rows.Scan(&name, &value, &scope); err != nil {
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "read OceanBase DDL freeze")
	}
	if name != "enable_ddl" || !strings.EqualFold(value, "false") || !strings.EqualFold(scope, "cluster") || rows.Next() {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(reason)
	}
	if err := rows.Err(); err != nil {
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "finish reading OceanBase DDL freeze")
	}
	return nil
}

// Global direct SELECT and TRIGGER establish visibility for every table.
// Per-schema and per-table grants still use the MySQL-compatible proof.
const oceanBaseGlobalVisibility = `SELECT
 EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.USER_PRIVILEGES WHERE GRANTEE=? AND PRIVILEGE_TYPE='SELECT') AND
 EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.USER_PRIVILEGES WHERE GRANTEE=? AND PRIVILEGE_TYPE='TRIGGER')`

// The requested names are SQL data, not SQL identifiers. Check both directions
// of foreign keys even when the other table is outside the replay mapping.
const oceanBaseLayoutIssues = `),
 issues AS (
 SELECT p.owner, p.relation, (t.TABLE_NAME IS NULL) AS missing
 FROM protected p LEFT JOIN INFORMATION_SCHEMA.TABLES t
 ON t.TABLE_SCHEMA=p.owner AND t.TABLE_NAME=p.relation
 WHERE t.TABLE_NAME IS NULL OR COALESCE(t.ENGINE,'')<>'InnoDB' OR COALESCE(t.TABLE_TYPE,'')<>'BASE TABLE'
 UNION ALL
 SELECT p.owner, p.relation, FALSE FROM protected p JOIN INFORMATION_SCHEMA.TRIGGERS t
 ON t.EVENT_OBJECT_SCHEMA=p.owner AND t.EVENT_OBJECT_TABLE=p.relation
 UNION ALL
 SELECT p.owner, p.relation, FALSE FROM protected p JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE k
 ON k.TABLE_SCHEMA=p.owner AND k.TABLE_NAME=p.relation WHERE k.REFERENCED_TABLE_NAME IS NOT NULL
 UNION ALL
 SELECT p.owner, p.relation, FALSE FROM protected p JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE k
 ON k.REFERENCED_TABLE_SCHEMA=p.owner AND k.REFERENCED_TABLE_NAME=p.relation
 UNION ALL
 SELECT p.owner, p.relation, FALSE FROM protected p JOIN INFORMATION_SCHEMA.COLUMNS c
 ON c.TABLE_SCHEMA=p.owner AND c.TABLE_NAME=p.relation WHERE c.EXTRA LIKE '%auto_increment%')
 SELECT owner, relation, missing FROM issues ORDER BY owner, relation, missing DESC LIMIT 1`

func protectOceanBase(ctx context.Context, tx *sql.Tx, tables []string) error {
	if err := CheckOceanBaseDDLDisabled(ctx, tx); err != nil {
		return err
	}
	names := slices.Clone(tables)
	slices.Sort(names)
	names = slices.Compact(names)
	for _, name := range names {
		schema, table, ok := strings.Cut(name, ".")
		if !ok || !validIdent(schema) || !validIdent(table) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid OceanBase runtime guard table: " + name)
		}
	}
	grantee, err := mysqlGuardAccount(ctx, tx)
	if err != nil {
		return err
	}
	if len(names) == 0 {
		return nil
	}
	var global bool
	if err := tx.QueryRowContext(ctx, oceanBaseGlobalVisibility, grantee, grantee).Scan(&global); err != nil {
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "verify global OceanBase metadata visibility")
	}
	if !global {
		for _, name := range names {
			schema, table, _ := strings.Cut(name, ".")
			if err := mysqlGuardTableVisibility(ctx, tx, grantee, schema, table); err != nil {
				return err
			}
		}
	}
	// A bounded set keeps query size and catalog work predictable for users
	// who map a large number of tables. The same transaction protects all sets.
	const batchSize = 64
	for batch := range slices.Chunk(names, batchSize) {
		if err := inspectOceanBaseLayouts(ctx, tx, batch); err != nil {
			return err
		}
	}
	return nil
}

func oceanBaseLayoutQuery(count int) string {
	const row = "SELECT CAST(? AS CHAR(64)), CAST(? AS CHAR(64))"
	return "WITH protected (owner, relation) AS (" + row +
		strings.Repeat(" UNION ALL "+row, count-1) + oceanBaseLayoutIssues
}

func inspectOceanBaseLayouts(ctx context.Context, tx *sql.Tx, names []string) error {
	args := make([]any, 0, 2*len(names))
	for _, name := range names {
		schema, table, _ := strings.Cut(name, ".")
		args = append(args, schema, table)
	}
	var schema, table string
	var missing bool
	err := tx.QueryRowContext(ctx, oceanBaseLayoutQuery(len(names)), args...).Scan(&schema, &table, &missing)
	switch err {
	case sql.ErrNoRows:
		return nil
	case nil:
		name := schema + "." + table
		if missing {
			return errors.ErrSQLTargetQuery.GenWithStackByArgs("protected OceanBase replay table is missing or invisible: " + name)
		}
		return &Violation{Table: name, cause: errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unsafe runtime replay layout; stop and reconcile before resuming: " + name)}
	default:
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "inspect protected OceanBase replay tables")
	}
}
