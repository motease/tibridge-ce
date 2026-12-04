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

package tablediff

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/tidb/pkg/types"
)

// rowKeyBatch is the rows one repair statement writes or deletes.
const rowKeyBatch = 200

// compareRowKeys compares a table without a key of its rows, whose target
// is keyed by externalsource.RowKeyColumn, by the content of its rows: of
// each content, as many target rows as the source has, every target row holding
// the values its key tells the hash of. A Fix deletes the target rows beyond
// those of the source and those whose values changed, and writes the rows of
// the source the target lacks under new keys. Such a table has no key to read a
// row again by, so the rows are neither rechecked nor read again before they
// are repaired. Under a soft delete, the target rows marked deleted are no
// rows of the target: a Fix marks rows deleted instead of deleting them, and
// writes a missing row under the key of a marked row of its content first.
func (r *runner) compareRowKeys(ctx context.Context, s *session, j *job) {
	t, res := j.table, j.result
	keyName := common.QuoteName(t.targetCols[t.rowKey].Name.O)
	width := len(t.targetCols)
	tally := externalsource.NewRowKeyTally()
	if t.exchange != nil {
		tally = externalsource.NewStableRowKeyTally()
	}
	exprs := make([]string, 0, len(t.cols)+1)
	for _, c := range t.cols {
		exprs = append(exprs, t.selectExpr(c))
	}
	exprs = append(exprs, keyName)
	soft := t.exchange.DeletesSoftly()
	if soft {
		exprs = append(exprs, t.quote(t.exchange.Column))
	}
	var filterArgs []any
	filterConds, err := t.targetFilters(&filterArgs)
	if err != nil {
		j.fail(err)
		return
	}
	rows, err := r.o.TiDB.QueryContext(ctx, "SELECT "+strings.Join(exprs, ", ")+" FROM "+t.targetName()+where(filterConds), filterArgs...)
	if err != nil {
		j.fail(errors.WrapError(errors.ErrExternalSourceDiff, err, "read "+t.targetName()))
		return
	}
	vals := make([]sql.NullString, len(exprs))
	ptrs := make([]any, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			rows.Close()
			j.fail(errors.WrapError(errors.ErrExternalSourceDiff, err, "read "+t.targetName()))
			return
		}
		row, err := t.row(t.tidbConv, vals[:len(t.cols)])
		if err != nil {
			rows.Close()
			j.fail(err)
			return
		}
		datums, present := make([]types.Datum, width), make([]bool, width)
		for i, c := range t.cols {
			datums[c.target.Offset], present[c.target.Offset] = row[i], true
		}
		hash, _, err := externalsource.ManagedRowHash(t.targetCols, t.rowKey, datums, present, t.targetManaged)
		if err != nil {
			rows.Close()
			j.fail(err)
			return
		}
		if soft && vals[len(t.cols)+1].Valid && vals[len(t.cols)+1].String == t.exchange.Values.Delete {
			tally.Deleted(vals[len(t.cols)].String, hash)
		} else {
			tally.Target(vals[len(t.cols)].String, hash)
		}
		res.TiDBRows++
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		j.fail(errors.WrapError(errors.ErrExternalSourceDiff, err, "read "+t.targetName()))
		return
	}
	var missing [][]types.Datum
	var gate Gate
	err = r.withSource(ctx, s, "compare "+t.source, func(sess Session) error {
		res.SourceRows, res.Missing, res.Changed = 0, 0, 0
		// a failed read of the source is read again from its start
		tally.ResetSource()
		missing = missing[:0]
		if r.o.RowKeyGates != nil {
			gated, ok := sess.(GatedSession)
			if !ok {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
					"the source cannot read " + t.source + " as of a point of its log, which a table keyed by row hash needs")
			}
			g, end, err := gated.BeginGated(ctx, t.src)
			defer end()
			if err != nil {
				return err
			}
			gate = g
		}
		return t.readSource(ctx, sess, Query{Filters: t.sourceFilters()}, nil, nil, func(row []types.Datum) error {
			res.SourceRows++
			r.sourceRows.Add(1)
			datums, present := make([]types.Datum, width), make([]bool, width)
			for i, c := range t.cols {
				datums[c.target.Offset], present[c.target.Offset] = row[i], true
			}
			hash, _, err := externalsource.ManagedRowHash(t.targetCols, t.rowKey, datums, present, t.targetManaged)
			if err != nil {
				return err
			}
			key := tally.Source(hash)
			if key == "" {
				return nil
			}
			res.Missing++
			if r.o.Fix {
				missing = append(missing, append(row, types.NewStringDatum(key)))
			}
			return nil
		})
	})
	if err != nil {
		j.fail(err)
		return
	}
	r.tidbRows.Add(res.TiDBRows)
	if r.o.RowKeyGates != nil {
		// the capture that takes the table over skips its changes up to the
		// read, which the target holds once repaired
		if err := r.o.RowKeyGates.Save(ctx, gate.Table, gate.Value); err != nil {
			j.fail(err)
			return
		}
	}
	// the target rows whose values changed since they were keyed, and those
	// beyond the rows of their content the source has
	wrong := tally.Wrong()
	res.Changed = len(wrong)
	extra := append(slices.Clone(wrong), tally.Extra()...)
	res.Extra = len(extra) - len(wrong)
	if !r.o.Fix || res.Missing+res.Extra+res.Changed == 0 {
		return
	}
	res.Repaired = true
	type deletes struct {
		keys []string
		hard bool
	}
	parts := []deletes{{extra, false}}
	if t.exchange.DeletesSoftly() {
		// the rows whose values changed are old contents, which no soft
		// delete keeps: those beyond the source rows are what it deleted
		parts = []deletes{{wrong, true}, {extra[len(wrong):], false}}
	}
	for _, part := range parts {
		for start := 0; start < len(part.keys); start += rowKeyBatch {
			batch := part.keys[start:min(start+rowKeyBatch, len(part.keys))]
			quoted := make([]string, len(batch))
			for i, key := range batch {
				quoted[i] = quoteString(key)
			}
			if err := externalsource.WriteRowKeyRepair(ctx, r.o.TiDB, t.rowKeyDeleteSQL(keyName, quoted, part.hard)); err != nil {
				j.fail(err)
				return
			}
			res.Deleted += len(batch)
			r.deleted.Add(int64(len(batch)))
		}
	}
	names := make([]string, 0, len(t.cols)+1)
	for _, c := range t.cols {
		names = append(names, common.QuoteName(c.target.Name.O))
	}
	names = append(names, keyName)
	if t.exchange != nil {
		names = append(names, t.quote(t.exchange.Column))
	}
	for start := 0; start < len(missing); start += rowKeyBatch {
		batch := missing[start:min(start+rowKeyBatch, len(missing))]
		values := make([]string, len(batch))
		for i, row := range batch {
			lits := make([]string, len(row))
			for k, c := range t.cols {
				lit, err := literal(c.target, row[k])
				if err != nil {
					j.fail(err)
					return
				}
				lits[k] = lit
			}
			key := row[len(t.cols)].GetString()
			lits[len(t.cols)] = quoteString(key)
			if t.exchange != nil {
				lits = append(lits, quoteString(t.exchange.Values.Insert))
			}
			values[i] = "(" + strings.Join(lits, ", ") + ")"
		}
		if err := externalsource.WriteRowKeyRepair(ctx, r.o.TiDB, t.rowKeyWriteSQL(names, values)); err != nil {
			j.fail(err)
			return
		}
		res.Written += len(batch)
		r.written.Add(int64(len(batch)))
	}
}
