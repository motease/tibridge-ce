// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package oraclediff

import (
	"context"
	"database/sql"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/types"
)

// The last target datum carries the tombstone separately from business columns.
// Keeping its original value also makes recheck observe marker changes.
func (t *table) deleted(row []types.Datum) bool {
	return t.exchange.DeletesSoftly() && len(row) == len(t.cols)+1 && !row[len(t.cols)].IsNull() && row[len(t.cols)].GetString() == t.exchange.Values.Delete
}

func (t *table) equalTargetRows(source, target []types.Datum) (bool, error) {
	if t.deleted(target) {
		return false, nil
	}
	if t.exchange.DeletesSoftly() && len(target) == len(t.cols)+1 {
		target = target[:len(t.cols)]
	}
	return equalRows(source, target)
}

func (t *table) mysqlUpsert(names, values []string) string {
	if t.keyedWrites {
		return strings.Join(t.mysqlKeyedStatements(names, values), "; ")
	}
	sets := make([]string, len(names))
	for i, n := range names {
		sets[i] = n + " = VALUES(" + n + ")"
	}
	return "INSERT INTO " + t.targetName() + " (" + strings.Join(names, ", ") + ") VALUES (" + strings.Join(values, ", ") + ") ON DUPLICATE KEY UPDATE " + strings.Join(sets, ", ")
}

func (t *table) exchangeLiteral(value string) string { return quoteString(value) }

// writeManaged uses upserts, so reserved target values survive a repair.
func (t *table) writeManaged(ctx context.Context, db *sql.DB, diffs []*difference) error {
	type stmt struct {
		sql  string
		args []any
	}
	var statements []stmt
	for _, diff := range diffs {
		if diff.kind == extra {
			where, args, err := t.tidbKeys([][]types.Datum{diff.key})
			if err != nil {
				return err
			}
			prefix := "DELETE FROM " + t.targetName()
			if t.exchange.DeletesSoftly() {
				prefix = "UPDATE " + t.targetName() + " SET " + common.QuoteName(t.exchange.Column) + " = ?"
				args = append([]any{t.exchange.Values.Delete}, args...)
			}
			statements = append(statements, stmt{prefix + where, args})
			continue
		}
		if t.lossyRow(diff.oracle) {
			continue
		}
		var names, marks []string
		var args []any
		for i, c := range t.cols {
			v, err := tidbValue(c.target, diff.oracle[i])
			if err != nil {
				return err
			}
			names, marks, args = append(names, common.QuoteName(c.target.Name.O)), append(marks, tidbOperand(c.target)), append(args, v)
		}
		if t.exchange != nil {
			label := t.exchange.Values.Insert
			if diff.kind == changed {
				label = t.exchange.Values.Update
			}
			names, marks, args = append(names, common.QuoteName(t.exchange.Column)), append(marks, "?"), append(args, label)
		}
		if t.keyedWrites {
			for _, k := range t.keys {
				v, err := tidbValue(t.cols[k].target, diff.oracle[k])
				if err != nil {
					return err
				}
				args = append(args, v)
			}
			for _, query := range t.mysqlKeyedStatements(names, marks) {
				statements = append(statements, stmt{query, args})
			}
		} else {
			statements = append(statements, stmt{t.upsertSQL(names, marks), args})
		}
	}
	if len(statements) == 0 {
		return nil
	}
	wrap := func(err error) error { return errors.WrapError(errors.ErrMySQLTxnError, err) }
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return wrap(err)
	}
	for _, s := range statements {
		if _, err := tx.ExecContext(ctx, s.sql, s.args...); err != nil {
			_ = tx.Rollback()
			return wrap(err)
		}
	}
	return wrap(tx.Commit())
}

func (t *table) upsertSQL(names, values []string) string {
	if t.managed {
		return t.mysqlUpsert(names, values)
	}
	return "REPLACE INTO " + t.targetName() + " (" + strings.Join(names, ", ") + ") VALUES (" + strings.Join(values, ", ") + ")"
}

// Keyed updates and conditional inserts fail on secondary unique collisions,
// instead of silently changing the identity of a retained tombstone.
func (t *table) mysqlKeyedStatements(names, values []string) []string {
	sets := make([]string, len(names))
	for i, n := range names {
		sets[i] = n + " = " + values[i]
	}
	keys := make([]string, len(t.keys))
	for i, k := range t.keys {
		keys[i] = names[k] + " = " + values[k]
	}
	where := strings.Join(keys, " AND ")
	return []string{
		"UPDATE " + t.targetName() + " SET " + strings.Join(sets, ", ") + " WHERE " + where,
		"INSERT INTO " + t.targetName() + " (" + strings.Join(names, ", ") + ") SELECT " + strings.Join(values, ", ") + " FROM DUAL WHERE NOT EXISTS (SELECT 1 FROM " + t.targetName() + " WHERE " + where + ")",
	}
}

// rowKeyDeleteSQL removes the target rows of the quoted keys of a table keyed
// by row hash, or marks them deleted under a soft delete unless hard.
func (t *table) rowKeyDeleteSQL(keyName string, quoted []string, hard bool) string {
	where := " WHERE " + keyName + " IN (" + strings.Join(quoted, ", ") + ")"
	if !hard && t.exchange.DeletesSoftly() {
		return "UPDATE " + t.targetName() + " SET " + common.QuoteName(t.exchange.Column) + " = " +
			quoteString(t.exchange.Values.Delete) + where
	}
	return "DELETE FROM " + t.targetName() + where
}

// rowKeyWriteSQL writes rows to a table keyed by row hash. With
// platform-managed columns it upserts, keeping their values, as a row
// written under the key of a row marked deleted is that row again.
func (t *table) rowKeyWriteSQL(names, values []string) string {
	if !t.managed {
		return "REPLACE INTO " + t.targetName() + " (" + strings.Join(names, ", ") + ") VALUES " + strings.Join(values, ", ")
	}
	sets := make([]string, len(names))
	for i, n := range names {
		sets[i] = n + " = VALUES(" + n + ")"
	}
	return "INSERT INTO " + t.targetName() + " (" + strings.Join(names, ", ") + ") VALUES " + strings.Join(values, ", ") +
		" ON DUPLICATE KEY UPDATE " + strings.Join(sets, ", ")
}
