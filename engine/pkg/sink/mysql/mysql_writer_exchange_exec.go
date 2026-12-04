// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

// Conflicts are reported only after the transaction commits. The record
// contains the incoming identity and the replaced identity/unique values.
type externalConflict struct {
	table     string
	commitSeq uint64
	incoming  map[string]any
	rows      []map[string]any
}

func externalWhere(names []string) string {
	terms := make([]string, len(names))
	for i, name := range names {
		terms[i] = common.QuoteName(name) + " <=> ?"
	}
	return strings.Join(terms, " AND ")
}

func externalRecords(ctx context.Context, tx *sql.Tx, query string, args []any) ([]map[string]any, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLTxnError, err)
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLTxnError, err)
	}
	var records []map[string]any
	for rows.Next() {
		values, dest := make([]any, len(names)), make([]any, len(names))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, errors.WrapError(errors.ErrMySQLTxnError, err)
		}
		record := map[string]any{}
		for i, name := range names {
			record[strings.ToLower(name)] = values[i]
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLTxnError, err)
	}
	return records, nil
}

// moveExternalRow reads target-owned values under a row lock and removes
// the old content identity. The caller inserts the new one in this same
// transaction, so a failed insert restores both the old row and its values.
func moveExternalRow(ctx context.Context, tx *sql.Tx, ev *commonEvent.DMLEvent, row commonEvent.RowChange) (map[string]any, error) {
	opts, ti := ev.ExternalWrite, ev.TableInfo
	keys, args := whereSlice(&row.PreRow, ti)
	where := externalWhere(keys)
	if opts.SoftDeleteColumn != "" {
		marker := common.QuoteName(opts.SoftDeleteColumn)
		where += " AND (" + marker + " IS NULL OR " + marker + " <> ?)"
		args = append(args, opts.SoftDeleteValue)
	}
	columns := append([]string(nil), keys...)
	for _, col := range ti.GetColumns() {
		if opts.IgnoreColumns[strings.ToLower(col.Name.O)] && !col.IsGenerated() {
			columns = append(columns, col.Name.O)
		}
	}
	quoted := make([]string, len(columns))
	for i, name := range columns {
		quoted[i] = common.QuoteName(name)
	}
	table := ti.TableName.QuoteTargetString()
	records, err := externalRecords(ctx, tx, "SELECT "+strings.Join(quoted, ",")+" FROM "+table+" WHERE "+where+" FOR UPDATE", args)
	if err != nil || len(records) == 0 {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE "+where, args...); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLTxnError, err)
	}
	return records[0], nil
}

// A first migration may reuse a deleted identity, but never an active one.
// Replays (no old live row) do not enter this path or reset maintained values.
func prepareExternalMoveTarget(ctx context.Context, tx *sql.Tx, ev *commonEvent.DMLEvent, row commonEvent.RowChange) (*externalConflict, error) {
	opts, ti := ev.ExternalWrite, ev.TableInfo
	keys, args := whereSlice(&row.Row, ti)
	columns := append([]string(nil), keys...)
	if opts.SoftDeleteColumn != "" {
		columns = append(columns, opts.SoftDeleteColumn)
	}
	quoted := make([]string, len(columns))
	for i, name := range columns {
		quoted[i] = common.QuoteName(name)
	}
	table, where := ti.TableName.QuoteTargetString(), externalWhere(keys)
	// Let the target compare the marker using its column type and collation.
	live := "1"
	var queryArgs []any
	if opts.SoftDeleteColumn != "" {
		marker := common.QuoteName(opts.SoftDeleteColumn)
		live = "(" + marker + " IS NULL OR " + marker + " <> ?)"
		queryArgs = append(queryArgs, opts.SoftDeleteValue)
	}
	queryArgs = append(queryArgs, args...)
	records, err := externalRecords(ctx, tx, "SELECT "+strings.Join(quoted, ",")+","+live+" AS `_cdc_move_live` FROM "+table+" WHERE "+where+" FOR UPDATE", queryArgs)
	if err != nil || len(records) == 0 {
		return nil, err
	}
	if fmt.Sprint(records[0]["_cdc_move_live"]) != "0" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(table + ": explicit key update conflicts with an active target identity")
	}
	delete(records[0], "_cdc_move_live")
	args = append(args, opts.SoftDeleteValue)
	if _, err := tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE "+where+" AND "+common.QuoteName(opts.SoftDeleteColumn)+" = ?", args...); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLTxnError, err)
	}
	incoming := map[string]any{}
	for i, name := range keys {
		incoming[name] = args[i]
	}
	return &externalConflict{table: table, commitSeq: ev.CommitTs, incoming: incoming, rows: records}, nil
}

// deleteExternalConflicts removes only tombstones of other identities.
// Live conflicts are deliberately left for the INSERT/UPDATE to reject.
// NULL unique values do not collide. Prefix unique indexes use the same
// prefix length; generated/default values come from the target candidate probe.
func deleteExternalConflicts(ctx context.Context, tx *sql.Tx, ev *commonEvent.DMLEvent, row commonEvent.RowChange, candidate map[string]any) (*externalConflict, error) {
	opts, ti := ev.ExternalWrite, ev.TableInfo
	if !opts.KeyedUpsert || opts.SoftDeleteColumn == "" {
		return nil, nil
	}
	keys, keyArgs := whereSlice(&row.Row, ti)
	var predicates []string
	var args []any
	recordNames := append([]string(nil), keys...)
	seen := map[string]bool{}
	for _, name := range keys {
		seen[strings.ToLower(name)] = true
	}
	for _, index := range ti.GetIndices() {
		if !index.Unique || len(index.Columns) == 0 {
			continue
		}
		var terms []string
		var vals []any
		valid := true
		for _, idx := range index.Columns {
			col := ti.GetColumns()[idx.Offset]
			name := strings.ToLower(col.Name.O)
			value, known := candidate[name]
			valid = valid && known
			if value == nil {
				valid = false
				break
			}
			term := common.QuoteName(col.Name.O) + " = ?"
			if idx.Length > 0 {
				term = fmt.Sprintf("LEFT(%s,%d) = LEFT(?,%d)", common.QuoteName(col.Name.O), idx.Length, idx.Length)
			}
			terms, vals = append(terms, term), append(vals, value)
			if !seen[name] {
				recordNames = append(recordNames, col.Name.O)
				seen[name] = true
			}
		}
		if valid {
			predicates = append(predicates, "("+strings.Join(terms, " AND ")+")")
			args = append(args, vals...)
		}
	}
	if len(predicates) == 0 {
		return nil, nil
	}
	where := "(" + strings.Join(predicates, " OR ") + ") AND " + common.QuoteName(opts.SoftDeleteColumn) + " = ? AND NOT (" + externalWhere(keys) + ")"
	args = append(args, opts.SoftDeleteValue)
	args = append(args, keyArgs...)
	quoted := make([]string, len(recordNames))
	for i, name := range recordNames {
		quoted[i] = common.QuoteName(name)
	}
	table := ti.TableName.QuoteTargetString()
	records, err := externalRecords(ctx, tx, "SELECT "+strings.Join(quoted, ",")+" FROM "+table+" WHERE "+where+" FOR UPDATE", args)
	if err != nil || len(records) == 0 {
		return nil, err
	}
	for _, record := range records {
		var vals []any
		for _, key := range keys {
			vals = append(vals, record[strings.ToLower(key)])
		}
		vals = append(vals, opts.SoftDeleteValue)
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE "+externalWhere(keys)+" AND "+common.QuoteName(opts.SoftDeleteColumn)+" = ?", vals...); err != nil {
			return nil, errors.WrapError(errors.ErrMySQLTxnError, err)
		}
	}
	incoming := map[string]any{}
	for i, key := range keys {
		incoming[key] = keyArgs[i]
	}
	return &externalConflict{table: table, commitSeq: ev.CommitTs, incoming: incoming, rows: records}, nil
}

func (w *Writer) executeExternalEvent(ctx context.Context, tx *sql.Tx, ev *commonEvent.DMLEvent) (int64, []externalConflict, error) {
	ev.Rewind()
	defer ev.Rewind()
	if guard := ev.ExternalWrite.BeforeWrite; guard != nil {
		if err := guard(ctx, tx); err != nil {
			return 0, nil, err
		}
	}
	var affected int64
	var conflicts []externalConflict
	if opts := ev.ExternalWrite; (opts.RowKeyStateOnly || opts.ApplyRowKeyState == nil) && !opts.MoveRowKey && !opts.KeyedUpsert {
		queries, values, _ := w.generateExternalSQLWithPreserved([]*commonEvent.DMLEvent{ev}, nil)
		for i, query := range queries {
			res, err := tx.ExecContext(ctx, query, values[i]...)
			if err != nil {
				return 0, nil, errors.WrapError(errors.ErrMySQLTxnError, err)
			}
			if n, err := res.RowsAffected(); err == nil {
				affected += n
			}
		}
		if opts.ApplyRowKeyState != nil {
			if err := opts.ApplyRowKeyState(ctx, tx); err != nil {
				return 0, nil, err
			}
		}
		return affected, nil, nil
	}
	for {
		row, ok := ev.GetNextRow()
		if !ok {
			break
		}
		var preserved map[string]any
		if ev.ExternalWrite.MoveRowKey {
			var err error
			preserved, err = moveExternalRow(ctx, tx, ev, row)
			if err != nil {
				return 0, nil, err
			}
			if preserved != nil {
				conflict, err := prepareExternalMoveTarget(ctx, tx, ev, row)
				if err != nil {
					return 0, nil, err
				}
				if conflict != nil {
					conflicts = append(conflicts, *conflict)
				}
			}
			row.RowType = common.RowTypeInsert
		}
		firstMove := ev.ExternalWrite.MoveRowKey && preserved != nil
		if row.RowType != common.RowTypeDelete {
			var candidate map[string]any
			var err error
			if ev.ExternalWrite.KeyedUpsert && ev.ExternalWrite.SoftDeleteColumn != "" {
				candidate, preserved, err = externalCandidateValues(ctx, tx, ev, row, preserved)
				if err != nil {
					return 0, nil, err
				}
			}
			conflict, err := deleteExternalConflicts(ctx, tx, ev, row, candidate)
			if err != nil {
				return 0, nil, err
			}
			if conflict != nil {
				conflicts = append(conflicts, *conflict)
			}
		}
		single := commonEvent.NewDMLEvent(ev.DispatcherID, ev.PhysicalTableID, ev.StartTs, ev.CommitTs, ev.TableInfo)
		opts := *ev.ExternalWrite
		opts.ApplyRowKeyState = nil
		opts.MoveRowKey = false
		opts.InsertOnly = firstMove
		single.ExternalWrite = &opts
		single.Length = 1
		data := chunk.NewChunkWithCapacity(ev.TableInfo.GetFieldSlice(), 2)
		single.RowTypes = []common.RowType{row.RowType}
		switch row.RowType {
		case common.RowTypeDelete:
			data.AppendRow(row.PreRow)
		case common.RowTypeUpdate:
			data.AppendRow(row.PreRow)
			data.AppendRow(row.Row)
			single.RowTypes = append(single.RowTypes, row.RowType)
		default:
			data.AppendRow(row.Row)
		}
		single.SetRows(data)
		single.Rewind()
		queries, values, _ := w.generateExternalSQLWithPreserved([]*commonEvent.DMLEvent{single}, preserved)
		for i, query := range queries {
			res, err := tx.ExecContext(ctx, query, values[i]...)
			if err != nil {
				return 0, nil, errors.WrapError(errors.ErrMySQLTxnError, err)
			}
			if n, err := res.RowsAffected(); err == nil {
				affected += n
			}
		}
	}
	if apply := ev.ExternalWrite.ApplyRowKeyState; apply != nil {
		if err := apply(ctx, tx); err != nil {
			return 0, nil, err
		}
	}
	return affected, conflicts, nil
}
