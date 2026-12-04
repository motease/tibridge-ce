// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package runtimeguard

import (
	"context"
	"database/sql"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

// KEY_COLUMN_USAGE hides incoming references from schemas the account cannot
// read, and TRIGGERS hides triggers without TRIGGER privilege. A zero count is
// safe only with complete visibility. Require direct grants; role-only grants
// and partial revokes are deliberately not inferred from an empty catalog.
const mysqlVisibility = `SELECT
 EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.USER_PRIVILEGES WHERE GRANTEE=? AND PRIVILEGE_TYPE='SELECT') AND
 (EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.USER_PRIVILEGES WHERE GRANTEE=? AND PRIVILEGE_TYPE='TRIGGER') OR
 EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.SCHEMA_PRIVILEGES WHERE GRANTEE=? AND TABLE_SCHEMA=? AND PRIVILEGE_TYPE='TRIGGER') OR
 EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.TABLE_PRIVILEGES WHERE GRANTEE=? AND TABLE_SCHEMA=? AND TABLE_NAME=? AND PRIVILEGE_TYPE='TRIGGER'))`

type mysqlGuardQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func mysqlGuardAccount(ctx context.Context, tx *sql.Tx) (string, error) {
	return mysqlGuardIdentity(ctx, tx, mysqlVisibilityError)
}

func mysqlGuardIdentity(ctx context.Context, tx mysqlGuardQueryer, visibilityError func() error) (string, error) {
	var account string
	if err := tx.QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&account); err != nil {
		return "", errors.WrapError(errors.ErrSQLTargetQuery, err, "identify runtime guard account")
	}
	at := strings.LastIndexByte(account, '@')
	if at < 0 {
		return "", visibilityError()
	}
	// I_S uses 'user'@'host' as data. This value is passed only as a parameter.
	grantee := "'" + account[:at] + "'@'" + account[at+1:] + "'"
	rows, err := tx.QueryContext(ctx, "SHOW GRANTS FOR CURRENT_USER")
	if err != nil {
		return "", errors.WrapError(errors.ErrSQLTargetQuery, err, "inspect runtime guard privilege restrictions")
	}
	defer rows.Close()
	count := 0
	restricted := false
	for rows.Next() {
		var grant string
		if err := rows.Scan(&grant); err != nil {
			return "", errors.WrapError(errors.ErrSQLTargetQuery, err, "read runtime guard privilege restrictions")
		}
		count++
		// MySQL serializes partial revokes as REVOKE statements. Global SELECT
		// alone does not establish visibility when any such restriction exists.
		if !strings.HasPrefix(strings.ToUpper(strings.TrimSpace(grant)), "GRANT ") {
			restricted = true
		}
	}
	if err := rows.Err(); err != nil {
		return "", errors.WrapError(errors.ErrSQLTargetQuery, err, "read runtime guard privilege restrictions")
	}
	if err := rows.Close(); err != nil {
		return "", errors.WrapError(errors.ErrSQLTargetQuery, err, "close runtime guard privilege restrictions")
	}
	if count == 0 || restricted {
		return "", visibilityError()
	}
	return grantee, nil
}

func mysqlVisibilityError() error {
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("cannot establish complete MySQL runtime metadata visibility; require direct global SELECT and direct TRIGGER on each protected table or schema (or globally), without partial revokes; role-only grants are not accepted")
}

// CheckMySQLVisibility verifies the account's complete catalog visibility before
// DDL inspection, including names that CREATE/RENAME may not have created yet.
// It does not lock tables or replace Protect for transaction replay.
func CheckMySQLVisibility(ctx context.Context, tx *sql.Tx, tables []string) error {
	if len(tables) == 0 {
		return nil
	}
	for _, name := range tables {
		p := strings.Split(name, ".")
		if len(p) != 2 || !validIdent(p[0]) || !validIdent(p[1]) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid runtime guard table: " + name)
		}
	}
	grantee, err := mysqlGuardAccount(ctx, tx)
	if err != nil {
		return err
	}
	for _, name := range tables {
		p := strings.Split(name, ".")
		if err := mysqlGuardTableVisibility(ctx, tx, grantee, p[0], p[1]); err != nil {
			return err
		}
	}
	return nil
}

func mysqlGuardTableVisibility(ctx context.Context, tx *sql.Tx, grantee, schema, table string) error {
	var visible bool
	if err := tx.QueryRowContext(ctx, mysqlVisibility, grantee, grantee, grantee, schema, grantee, schema, table).Scan(&visible); err != nil {
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "verify runtime metadata visibility")
	}
	if !visible {
		return mysqlVisibilityError()
	}
	return nil
}

// CheckMySQLSchemaReadVisibility prevents schema-wide capture from treating a
// privilege-filtered table list as complete. Table/column or role-only grants
// cannot prove visibility of existing and future tables in the selected scope.
func CheckMySQLSchemaReadVisibility(ctx context.Context, db *sql.DB, schemas []string) error {
	if len(schemas) == 0 {
		return mysqlSchemaReadVisibilityError()
	}
	for _, schema := range schemas {
		if !validIdent(schema) {
			return mysqlSchemaReadVisibilityError()
		}
	}
	grantee, err := mysqlGuardIdentity(ctx, db, mysqlSchemaReadVisibilityError)
	if err != nil {
		return err
	}
	for _, schema := range schemas {
		var visible bool
		if err := db.QueryRowContext(ctx, mysqlSchemaReadVisibility, grantee, grantee, schema).Scan(&visible); err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "verify source schema read visibility")
		}
		if !visible {
			return mysqlSchemaReadVisibilityError()
		}
	}
	return nil
}

const mysqlSchemaReadVisibility = `SELECT
 EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.USER_PRIVILEGES WHERE GRANTEE=? AND PRIVILEGE_TYPE='SELECT') OR
 EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.SCHEMA_PRIVILEGES WHERE GRANTEE=? AND TABLE_SCHEMA=? AND PRIVILEGE_TYPE='SELECT')`

func mysqlSchemaReadVisibilityError() error {
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("cannot establish complete MySQL source schema visibility; require direct SELECT on every captured schema or globally, without partial revokes; table/column and role-only grants are not accepted")
}
