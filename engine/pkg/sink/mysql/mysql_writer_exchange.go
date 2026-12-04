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

package mysql

import (
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/tidb/pkg/types"
)

// generateExternalSQL keeps platform-owned columns on replay. REPLACE would
// delete the existing row and reset those columns to their defaults.
func (w *Writer) generateExternalSQL(events []*commonEvent.DMLEvent) ([]string, [][]any, []common.RowType) {
	return w.generateExternalSQLWithPreserved(events, nil)
}

// preserved is used only for inserting the replacement of a content-key
// row. Ignored columns are never assigned on duplicate-key replay.
func (w *Writer) generateExternalSQLWithPreserved(events []*commonEvent.DMLEvent, preserved map[string]any) ([]string, [][]any, []common.RowType) {
	var queries []string
	var args [][]any
	var kinds []common.RowType
	for _, ev := range events {
		if ev.ExternalWrite == nil {
			q, a, k := w.generateNormalSQL(ev)
			queries, args, kinds = append(queries, q...), append(args, a...), append(kinds, k...)
			continue
		}
		opts := ev.ExternalWrite
		ti := ev.TableInfo
		var names, sets, marks, same []string
		var offsets []int
		for i, col := range ti.GetColumns() {
			ignored := opts.IgnoreColumns[strings.ToLower(col.Name.O)]
			_, carried := preserved[strings.ToLower(col.Name.O)]
			if col.IsGenerated() || ignored && !carried {
				continue
			}
			name := common.QuoteName(col.Name.O)
			names, marks, offsets = append(names, name), append(marks, "?"), append(offsets, i)
			if !ignored && !strings.EqualFold(col.Name.O, opts.UpsertColumn) {
				sets = append(sets, name+" = VALUES("+name+")")
				same = append(same, "BINARY "+name+" <=> BINARY VALUES("+name+")")
			}
		}
		if opts.UpsertColumn != "" {
			name := common.QuoteName(opts.UpsertColumn)
			// Evaluate the old marker and payload before any assignments. This
			// preserves labels on retries and revives tombstones as new rows.
			assignment := name + " = CASE WHEN " + name + " <=> ? THEN VALUES(" + name + ") WHEN " + name +
				" IS NOT NULL AND (" + strings.Join(same, " AND ") + ") THEN " + name + " ELSE ? END"
			sets = append([]string{assignment}, sets...)
		}
		prefix := "INSERT INTO " + ti.TableName.QuoteTargetString() + " (" + strings.Join(names, ",") + ") VALUES "
		tuple := "(" + strings.Join(marks, ",") + ")"
		var tuples []string
		var values []any
		flush := func() {
			if len(tuples) == 0 {
				return
			}
			query := prefix + strings.Join(tuples, ",")
			if !opts.InsertOnly {
				query += " ON DUPLICATE KEY UPDATE " + strings.Join(sets, ",")
			}
			queries = append(queries, query)
			if opts.UpsertColumn != "" && !opts.InsertOnly {
				values = append(values, opts.UpsertDeleteValue, opts.UpsertUpdateValue)
			}
			args = append(args, values)
			kinds = append(kinds, common.RowTypeInsert)
			tuples, values = nil, nil
		}
		limit := 1
		if w.cfg.BatchDMLEnable || w.cfg.BatchDMLPerEvent {
			limit = max(1, w.cfg.MaxTxnRow)
		}
		for {
			row, ok := ev.GetNextRow()
			if !ok {
				break
			}
			if row.RowType == common.RowTypeDelete {
				flush()
				query, vals := buildDelete(ti, row)
				if opts.SoftDeleteColumn != "" && opts.HardDelete {
					// a row the source deleted stays, marked
					marker := common.QuoteName(opts.SoftDeleteColumn)
					query = strings.TrimSuffix(query, " LIMIT 1") + " AND (" + marker + " IS NULL OR " + marker + " <> ?) LIMIT 1"
					vals = append(vals, opts.SoftDeleteValue)
				} else if opts.SoftDeleteColumn != "" {
					prefix := "DELETE FROM " + ti.TableName.QuoteTargetString()
					query = "UPDATE " + ti.TableName.QuoteTargetString() + " SET " + common.QuoteName(opts.SoftDeleteColumn) + " = ?" + strings.TrimPrefix(query, prefix)
					vals = append([]any{opts.SoftDeleteValue}, vals...)
				}
				queries, args, kinds = append(queries, query), append(args, vals), append(kinds, common.RowTypeDelete)
			} else if opts.KeyedUpsert && !opts.InsertOnly {
				flush()
				var vals, insertVals, compareVals []any
				var markerValue any
				var assignments, conds, comparisons []string
				for _, off := range offsets {
					col := ti.GetColumns()[off]
					value := common.ExtractColVal(&row.Row, col, off)
					if opts.IgnoreColumns[strings.ToLower(col.Name.O)] {
						insertVals = append(insertVals, preserved[strings.ToLower(col.Name.O)])
						continue
					}
					insertVals = append(insertVals, value)
					if strings.EqualFold(col.Name.O, opts.UpsertColumn) {
						markerValue = value
						continue
					}
					name := common.QuoteName(col.Name.O)
					assignments = append(assignments, name+" = ?")
					vals = append(vals, value)
					comparison := name + " <=> ?"
					if col.FieldType.EvalType() == types.ETString {
						comparison = "BINARY " + name + " <=> BINARY ?"
					}
					comparisons = append(comparisons, comparison)
					compareVals = append(compareVals, value)
				}
				if opts.UpsertColumn != "" {
					name := common.QuoteName(opts.UpsertColumn)
					assignment := name + " = CASE WHEN " + name + " <=> ? THEN ? WHEN " + name +
						" IS NOT NULL AND (" + strings.Join(comparisons, " AND ") + ") THEN " + name + " ELSE ? END"
					assignments = append([]string{assignment}, assignments...)
					markerArgs := append([]any{opts.UpsertDeleteValue, markerValue}, compareVals...)
					markerArgs = append(markerArgs, opts.UpsertUpdateValue)
					vals = append(markerArgs, vals...)
				}
				keyNames, keyArgs := whereSlice(&row.Row, ti)
				for _, name := range keyNames {
					conds = append(conds, common.QuoteName(name)+" = ?")
				}
				where := strings.Join(conds, " AND ")
				vals = append(vals, keyArgs...)
				insertVals = append(insertVals, keyArgs...)
				queries = append(queries, "UPDATE "+ti.TableName.QuoteTargetString()+" SET "+strings.Join(assignments, ",")+" WHERE "+where)
				queries = append(queries, "INSERT INTO "+ti.TableName.QuoteTargetString()+" ("+strings.Join(names, ",")+") SELECT "+strings.Join(marks, ",")+" FROM DUAL WHERE NOT EXISTS (SELECT 1 FROM "+ti.TableName.QuoteTargetString()+" WHERE "+where+")")
				args = append(args, vals, insertVals)
				kinds = append(kinds, common.RowTypeUpdate, common.RowTypeInsert)
			} else {
				tuples = append(tuples, tuple)
				for _, off := range offsets {
					col := ti.GetColumns()[off]
					if opts.IgnoreColumns[strings.ToLower(col.Name.O)] {
						values = append(values, preserved[strings.ToLower(col.Name.O)])
					} else {
						values = append(values, common.ExtractColVal(&row.Row, col, off))
					}
				}
				if len(tuples) >= limit {
					flush()
				}
			}
		}
		flush()
		ev.Rewind()
	}
	return queries, args, kinds
}
