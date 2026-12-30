// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// Package runtimeguard protects replay tables against runtime DDL before any
// ledger lookup or mutation. All catalog reads use the protected transaction.
package runtimeguard

import (
	"context"
	"database/sql"
	"encoding/json"
	"sort"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

const mysqlLayout = `SELECT COALESCE(ENGINE,''), TABLE_TYPE,
 (SELECT COUNT(*) FROM INFORMATION_SCHEMA.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?),
 (SELECT COUNT(*) FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE WHERE
 (TABLE_SCHEMA=? AND TABLE_NAME=? AND REFERENCED_TABLE_NAME IS NOT NULL) OR
 (REFERENCED_TABLE_SCHEMA=? AND REFERENCED_TABLE_NAME=?)),
 (SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND EXTRA LIKE '%auto_increment%')
 FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?`

const postgresLayoutColumns = `c.relkind::text, c.relpersistence::text,
 c.relispartition OR c.relrowsecurity OR c.relforcerowsecurity,
 (SELECT count(*) FROM pg_trigger WHERE tgrelid=c.oid AND NOT tgisinternal AND tgenabled<>'D') +
 (SELECT count(*) FROM pg_constraint WHERE (conrelid=c.oid OR confrelid=c.oid) AND (contype IN ('f','x') OR condeferrable)) +
 (SELECT count(*) FROM pg_inherits WHERE inhrelid=c.oid OR inhparent=c.oid) +
 (SELECT count(*) FROM pg_rewrite WHERE ev_class=c.oid)`

const postgresLayout = `SELECT ` + postgresLayoutColumns + `
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2`

const postgresLayouts = `SELECT n.nspname,c.relname,` + postgresLayoutColumns + `
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 JOIN jsonb_to_recordset($1::jsonb) AS requested(owner text, name text) ON n.nspname=requested.owner AND c.relname=requested.name`

// Violation means replay stopped before any ledger lookup or mutation. The
// caller must retain the incident across restarts until reconciliation.
type Violation struct {
	Table string
	cause error
}

func (v *Violation) Error() string { return v.cause.Error() }
func (v *Violation) Unwrap() error { return v.cause }

// transactionFenceKey is private so callers cannot accidentally bypass ownership.
type transactionFenceKey struct{}

// WithTransactionFence adds an ownership check that must lock its fencing row
// through commit. Protect runs it before any business, ledger or state access.
func WithTransactionFence(ctx context.Context, guard func(context.Context, *sql.Tx) error) context.Context {
	return context.WithValue(ctx, transactionFenceKey{}, guard)
}

// HasTransactionFence reports whether ownership must protect state mutations.
func HasTransactionFence(ctx context.Context) bool {
	_, ok := ctx.Value(transactionFenceKey{}).(func(context.Context, *sql.Tx) error)
	return ok
}

// Protect acquires transaction-duration locks in a deterministic order, then
// rejects nontransactional tables and mechanisms with unrecorded side effects.
// Names must be schema-qualified; validation happens before interpolating SQL.
// TiDB deliberately does not use this MySQL-specific locking protocol.
func Protect(ctx context.Context, tx *sql.Tx, kind string, tables []string) error {
	if guard, ok := ctx.Value(transactionFenceKey{}).(func(context.Context, *sql.Tx) error); ok {
		if err := guard(ctx, tx); err != nil {
			return err
		}
	}
	if kind == "oceanbase-frozen" {
		return protectOceanBase(ctx, tx, tables)
	}
	if kind != "mysql" && kind != "postgres" {
		return nil
	}
	names := append([]string(nil), tables...)
	sort.Strings(names)
	previous := ""
	var postgresLocks []string
	for _, name := range names {
		parts := strings.Split(name, ".")
		if len(parts) != 2 || !validIdent(parts[0]) || !validIdent(parts[1]) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid runtime guard table: " + name)
		}
		if name == previous {
			continue
		}
		previous = name
		quoted := `"` + parts[0] + `"."` + parts[1] + `"`
		if kind == "postgres" {
			postgresLocks = append(postgresLocks, quoted)
		} else {
			quoted = "`" + parts[0] + "`.`" + parts[1] + "`"
			// A locking read opens even an empty table and retains its
			// metadata lock until transaction end, without firing triggers.
			rows, err := tx.QueryContext(ctx, "SELECT * FROM "+quoted+" WHERE 1=0 FOR UPDATE")
			if err != nil {
				return errors.WrapError(errors.ErrSQLTargetQuery, err, "protect replay table against DDL")
			}
			err = rows.Err()
			closeErr := rows.Close()
			if err == nil {
				err = closeErr
			}
			if err != nil {
				return errors.WrapError(errors.ErrSQLTargetQuery, err, "close replay metadata lock query")
			}
		}
	}
	if len(postgresLocks) != 0 {
		// PostgreSQL locks the list in the specified order. Preserve the same
		// transaction-duration protection against triggers/FKs in one round trip.
		// SHARE UPDATE EXCLUSIVE conflicts with schema-changing locks, including
		// CREATE TRIGGER and concurrent index DDL, but permits ROW EXCLUSIVE DML.
		// SHARE ROW EXCLUSIVE would deadlock with local multi-table writers that
		// acquire their table locks in a different order from this sorted list.
		if _, err := tx.ExecContext(ctx, "LOCK TABLE "+strings.Join(postgresLocks, ", ")+" IN SHARE UPDATE EXCLUSIVE MODE"); err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "protect replay table against DDL")
		}
	}
	if len(postgresLocks) > 1 {
		return inspectPostgresTables(ctx, tx, names)
	}
	var grantee string
	if kind == "mysql" && len(names) != 0 {
		var err error
		grantee, err = mysqlGuardAccount(ctx, tx)
		if err != nil {
			return err
		}
	}
	// Do not take a PostgreSQL catalog snapshot until all locks are held.
	previous = ""
	for _, name := range names {
		if name == previous {
			continue
		}
		previous = name
		p := strings.Split(name, ".")
		var unsafe bool
		if kind == "mysql" {
			if err := mysqlGuardTableVisibility(ctx, tx, grantee, p[0], p[1]); err != nil {
				return err
			}
			var engine, typ string
			var triggers, foreignKeys, allocated int
			if err := tx.QueryRowContext(ctx, mysqlLayout, p[0], p[1], p[0], p[1], p[0], p[1], p[0], p[1], p[0], p[1]).Scan(&engine, &typ, &triggers, &foreignKeys, &allocated); err != nil {
				return errors.WrapError(errors.ErrSQLTargetQuery, err, "inspect protected replay table")
			}
			if triggers != 0 {
				return &Violation{Table: name, cause: errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unsafe runtime replay layout; MySQL triggers may repeat side effects; use a trigger-free target and reconcile before resuming: " + name)}
			}
			if allocated != 0 {
				return &Violation{Table: name, cause: errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unsafe runtime replay layout; auto-increment allocation is not coordinated; stop and reconcile before resuming: " + name)}
			}
			unsafe = engine != "InnoDB" || typ != "BASE TABLE" || foreignKeys != 0
		} else {
			var typ, persistence string
			var special bool
			var effects int
			if err := tx.QueryRowContext(ctx, postgresLayout, p[0], p[1]).Scan(&typ, &persistence, &special, &effects); err != nil {
				return errors.WrapError(errors.ErrSQLTargetQuery, err, "inspect protected replay table")
			}
			unsafe = typ != "r" || persistence != "p" || special || effects != 0
		}
		if unsafe {
			return &Violation{Table: name, cause: errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unsafe runtime replay layout; stop and reconcile before resuming: " + name)}
		}
	}
	return nil
}

// All table locks are already held. Inspect every protected object in the same
// statement snapshot, and reject missing rows instead of treating them as safe.
func inspectPostgresTables(ctx context.Context, tx *sql.Tx, names []string) error {
	wanted := make(map[string]bool, len(names))
	requested := make([]map[string]string, 0, len(names))
	for _, name := range names {
		if _, exists := wanted[name]; exists {
			continue
		}
		wanted[name] = false
		p := strings.Split(name, ".")
		requested = append(requested, map[string]string{"owner": p[0], "name": p[1]})
	}
	payload, err := json.Marshal(requested)
	if err != nil {
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "encode protected replay tables")
	}
	rows, err := tx.QueryContext(ctx, postgresLayouts, string(payload))
	if err != nil {
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "inspect protected replay tables")
	}
	defer rows.Close()
	return inspectPostgresRows(rows, wanted)
}

// Both database/sql and native pgx batches use the same fail-closed catalog checks.
func inspectPostgresRows(rows interface {
	Next() bool
	Scan(...any) error
	Err() error
}, wanted map[string]bool,
) error {
	for rows.Next() {
		var owner, name, typ, persistence string
		var special bool
		var effects int
		if err := rows.Scan(&owner, &name, &typ, &persistence, &special, &effects); err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "decode protected replay table")
		}
		key := owner + "." + name
		seen, exists := wanted[key]
		if !exists || seen {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("protected replay catalog has an unexpected or duplicate table: " + key)
		}
		wanted[key] = true
		if typ != "r" || persistence != "p" || special || effects != 0 {
			return &Violation{Table: key, cause: errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unsafe runtime replay layout; stop and reconcile before resuming: " + key)}
		}
	}
	if err := rows.Err(); err != nil {
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "read protected replay table rows")
	}
	for name, seen := range wanted {
		if !seen {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("protected replay table is missing from catalog: " + name)
		}
	}
	return nil
}

func validIdent(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r == 0 || r == '"' || r == '`' || r == '.' {
			return false
		}
	}
	return true
}

// StateWriteBeforeCommitError marks a state write that could not reach
// COMMIT. It preserves the underlying failure for the relay supervisor.
type StateWriteBeforeCommitError struct{ error }

func (e *StateWriteBeforeCommitError) Unwrap() error { return e.error }

// Exec protects a state-table write through its commit. An empty kind retains
// the legacy behavior for engines that do not use this locking protocol.
func Exec(ctx context.Context, db *sql.DB, kind, table, query string, args ...any) error {
	_, fenced := ctx.Value(transactionFenceKey{}).(func(context.Context, *sql.Tx) error)
	if kind == "" && !fenced {
		_, err := db.ExecContext(ctx, query, args...)
		if err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "write replay state")
		}
		return nil
	}
	var opts *sql.TxOptions
	// go-ora accepts only the driver's default isolation in BeginTx.
	if kind != "" && kind != "oracle" {
		opts = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	tx, err := db.BeginTx(ctx, opts)
	if err != nil {
		return &StateWriteBeforeCommitError{errors.WrapError(errors.ErrSQLTargetQuery, err, "begin protected replay state write")}
	}
	defer tx.Rollback()
	if err := Protect(ctx, tx, kind, []string{table}); err != nil {
		return &StateWriteBeforeCommitError{err}
	}
	if kind == "postgres" {
		if _, err := tx.ExecContext(ctx, "SET LOCAL synchronous_commit=on"); err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "make replay state durable")
		}
	}
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return &StateWriteBeforeCommitError{errors.WrapError(errors.ErrSQLTargetQuery, err, "write protected replay state")}
	}
	if kind == "oceanbase-frozen" {
		if err := CheckOceanBaseDDLDisabled(ctx, tx); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "commit protected replay state; outcome may be unknown")
	}
	return nil
}
