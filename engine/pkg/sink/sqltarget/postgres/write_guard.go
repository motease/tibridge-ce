// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgres

import (
	"context"
	"database/sql"
	"reflect"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

// Keep column types (including numeric typmods) and upsert keys tied to the
// catalog used by the cached writer. A successful type conversion is not proof
// of a lossless write: PostgreSQL rounds numeric values to the target scale.
func (d Dialect) writeGuard(expected *sqltarget.TargetTable, oid int64) func(context.Context, *sql.Tx) error {
	return func(ctx context.Context, tx *sql.Tx) error {
		name := d.qualified(expected)
		// The writer takes this lock anyway. Acquiring it before validation closes
		// the gap in which ALTER TABLE could change types before the first DML.
		if _, err := tx.ExecContext(ctx, "LOCK TABLE "+name+" IN ROW EXCLUSIVE MODE"); err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "lock target write schema "+name)
		}
		var currentOID int64
		if err := tx.QueryRowContext(ctx, "SELECT to_regclass($1)::oid::bigint", name).Scan(&currentOID); err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "identify target write schema "+name)
		}
		current, err := d.LoadTable(ctx, tx, expected.Schema, expected.Name)
		if err != nil {
			return err
		}
		if currentOID != oid || current == nil ||
			!reflect.DeepEqual(current.Columns, expected.Columns) ||
			!reflect.DeepEqual(current.UniqueKeys, expected.UniqueKeys) {
			// Fatal also for external sources: restarting their supervisor would
			// otherwise discard the cached expectation and accept the changed target.
			return errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs(
				"target write schema changed for " + name + "; restore the expected target schema before restarting")
		}
		return nil
	}
}
