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
	"slices"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
)

// rowKeyBatch is the rows one repair statement writes or deletes.
const rowKeyBatch = 200

// compareRowKeys compares a table without a key of its rows, whose target
// is keyed by externalsource.RowKeyColumn, by the content of its rows: of
// each content, as many target rows as Oracle has, every target row holding
// the values its key tells the hash of. A Fix deletes the target rows beyond
// those of Oracle and those whose values changed, and writes the rows of
// Oracle the target lacks under new keys. Such a table has no key to read a
// row again by, so repairs use the content of that source read. After a repair
// only the target is read again and checked against the retained content counts.
// A large one is compared by ranges of its slice column where
// it can be (compareRowKeyRanges). Under a soft delete, the target rows marked
// deleted are no rows of the target: a Fix marks rows deleted instead of
// deleting them, and writes a missing row under the key of a marked row of its
// content first.
func (r *runner) compareRowKeys(ctx context.Context, s *session, j *job) {
	t := j.table
	if r.o.RowKeySCN != 0 {
		// as the target holds them for the capture that takes them over
		t.asOf = " AS OF SCN " + strconv.FormatUint(r.o.RowKeySCN, 10)
	}
	if r.compareRowKeyRanges(ctx, s, j) {
		return
	}
	rk, err := r.rowKeyTarget(ctx, j, nil)
	if err != nil {
		j.fail(err)
		return
	}
	defer rk.closeMissing()
	err = r.withOracle(ctx, s.forTable(t), "compare "+t.source, func(conn *sql.Conn) error {
		// a failed read of the source is read again from its start
		rk.resetSource()
		var args []any
		conds, err := t.filterSQL(&args, true)
		if err != nil {
			return err
		}
		return t.readOracle(ctx, conn, where(conds), args, func(row []types.Datum) error {
			r.oracleRows.Add(1)
			return rk.source(row)
		})
	})
	if err != nil {
		j.fail(err)
		return
	}
	r.rowKeyFinish(ctx, j, rk)
}

// rowKeyCompare is the comparison of a table keyed by the hash of its rows:
// the target rows, tallied by content, and the source rows as they come.
type rowKeyCompare struct {
	t        *table
	tally    *externalsource.RowKeyTally
	fix      bool
	missing  [][]types.Datum
	spool    *rowKeySpool
	spillDir string
	history  bool
	verify   map[string]string // expected hashes of newly written physical keys
	// Hash conversion scratch is reused; a complete scan must not allocate
	// a second full-width datum/presence vector for every source row.
	datums  []types.Datum
	present []bool
	// the rows read and found missing, which rowKeyFinish adds to the
	// result
	oracleRows, tidbRows int64
	missingRows          int
	// rg is the range of the rows compared, nil for all of them.
	rg *keyRange
}

// rowKeyTarget tallies the target rows of a table keyed by row hash, of the
// range rg, or all of them for nil.
func (r *runner) rowKeyTarget(ctx context.Context, j *job, rg *keyRange) (*rowKeyCompare, error) {
	t := j.table
	where, args, err := rg.tidbWhere(t)
	if err != nil {
		return nil, err
	}
	filterConds, err := t.filterSQL(&args, false)
	if err != nil {
		return nil, err
	}
	if len(filterConds) > 0 {
		if where == "" {
			where = " WHERE "
		} else {
			where += " AND "
		}
		where += strings.Join(filterConds, " AND ")
	}
	tally := externalsource.NewRowKeyTally()
	if t.exchange != nil {
		tally = externalsource.NewStableRowKeyTally()
	}
	rk := &rowKeyCompare{t: t, tally: tally, fix: r.o.Fix, rg: rg, history: r.o.RowKeySnapshot}
	if r.o.SpillRowKeyRows && r.o.Fix {
		rk.spillDir = r.o.OutputDir
	}
	if r.rowKeyCanVerifyWrites(ctx, t) {
		rk.verify = map[string]string{}
	}
	rk.tidbRows, err = r.readRowKeyTarget(ctx, t, rg, where, args, func(key, hash string, deleted bool) {
		if deleted {
			tally.Deleted(key, hash)
		} else {
			tally.Target(key, hash)
		}
	})
	return rk, err
}

// Read and hash actual target payloads, including during bounded verification.
// A physical content key alone is never proof that its stored values match.
func (r *runner) readRowKeyTarget(ctx context.Context, t *table, rg *keyRange, where string, args []any, emit func(string, string, bool)) (int64, error) {
	return r.readRowKeyTargetRows(ctx, t, rg, where, args, func(_ []types.Datum, key, hash string, deleted bool) error {
		emit(key, hash, deleted)
		return nil
	})
}

// emit borrows normalized values in target column order until it returns.
func (r *runner) readRowKeyTargetRows(ctx context.Context, t *table, rg *keyRange, where string, args []any, emit func([]types.Datum, string, string, bool) error) (int64, error) {
	return r.readRowKeyTargetQuery(ctx, t, rg, where, args, "", emit)
}

func (r *runner) readRowKeyTargetQuery(ctx context.Context, t *table, rg *keyRange, where string, args []any, suffix string, emit func([]types.Datum, string, string, bool) error) (int64, error) {
	keyName := common.QuoteName(t.targetCols[t.rowKey].Name.O)
	width := len(t.targetCols)
	exprs := make([]string, 0, len(t.cols)+1)
	for _, c := range t.cols {
		name := common.QuoteName(c.target.Name.O)
		if c.target.GetType() == mysql.TypeFloat {
			name = "CAST(" + name + " AS DOUBLE)"
		}
		exprs = append(exprs, name)
	}
	exprs = append(exprs, keyName)
	soft := t.exchange.DeletesSoftly()
	if soft {
		exprs = append(exprs, common.QuoteName(t.exchange.Column))
	}
	var count int64
	rows, err := r.o.TiDB.QueryContext(ctx, "SELECT "+strings.Join(exprs, ", ")+" FROM "+t.targetName()+where+suffix, args...)
	if err != nil {
		return count, errors.WrapError(errors.ErrExternalSourceDiff, err, "read "+t.targetName())
	}
	defer rows.Close()
	vals := make([]sql.NullString, len(exprs))
	ptrs := make([]any, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	datums, present := make([]types.Datum, width), make([]bool, width)
	for _, c := range t.cols {
		present[c.target.Offset] = true
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return count, errors.WrapError(errors.ErrExternalSourceDiff, err, "read "+t.targetName())
		}
		for i, c := range t.cols {
			d, err := c.datum(t.tidbConv, externalsource.Column{Name: c.source, Value: vals[i].String, Null: !vals[i].Valid})
			if err != nil {
				return count, err
			}
			datums[c.target.Offset] = d
		}
		if rg != nil {
			if err := rg.check(&datums[t.cols[rg.col].target.Offset]); err != nil {
				return count, err
			}
		}
		hash, _, err := externalsource.ManagedRowHash(t.targetCols, t.rowKey, datums, present, t.targetManaged)
		if err != nil {
			return count, err
		}
		if err := emit(datums, vals[len(t.cols)].String, hash, soft && vals[len(t.cols)+1].Valid && vals[len(t.cols)+1].String == t.exchange.Values.Delete); err != nil {
			return count, err
		}
		count++
		r.tidbRows.Add(1)
	}
	if err := rows.Err(); err != nil {
		return count, errors.WrapError(errors.ErrExternalSourceDiff, err, "read "+t.targetName())
	}
	return count, nil
}

// resetSource forgets the source rows counted, to read them again.
func (rk *rowKeyCompare) resetSource() {
	rk.closeMissing()
	rk.tally.ResetSource()
	clear(rk.verify)
	rk.missing = rk.missing[:0]
	rk.oracleRows, rk.missingRows = 0, 0
}

// source tallies a source row, in the values of table.cols.
func (rk *rowKeyCompare) source(row []types.Datum) error {
	t := rk.t
	if rk.rg != nil {
		if err := rk.rg.check(&row[rk.rg.col]); err != nil {
			return err
		}
	}
	rk.oracleRows++
	if rk.datums == nil {
		rk.datums, rk.present = make([]types.Datum, len(t.targetCols)), make([]bool, len(t.targetCols))
		for _, c := range t.cols {
			rk.present[c.target.Offset] = true
		}
	}
	for i, c := range t.cols {
		rk.datums[c.target.Offset] = row[i]
	}
	hash, _, err := externalsource.ManagedRowHash(t.targetCols, t.rowKey, rk.datums, rk.present, t.targetManaged)
	if err != nil {
		return err
	}
	key := rk.tally.Source(hash)
	if key == "" {
		return nil
	}
	rk.missingRows++
	if rk.fix {
		if rk.verify != nil {
			rk.verify[key] = hash
		}
		if rk.spillDir != "" {
			value, err := rk.missingLiteral(append(slices.Clone(row), types.NewStringDatum(key)))
			if err != nil {
				return err
			}
			return rk.spillMissing(value)
		}
		rk.missing = append(rk.missing, append(row, types.NewStringDatum(key)))
	}
	return nil
}

// rowKeyFinish counts the differences of a table keyed by row hash once
// every source row was tallied, and repairs them with Fix.
func (r *runner) rowKeyFinish(ctx context.Context, j *job, rk *rowKeyCompare) {
	if err := r.rowKeyRepair(ctx, j, rk); err != nil {
		j.fail(err)
	}
}

// rowKeyRepair adds the rows and the differences of rk, the whole table or
// a range of it, to the result, and repairs the differences with Fix.
func (r *runner) rowKeyRepair(ctx context.Context, j *job, rk *rowKeyCompare) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rk.sealMissing(); err != nil {
		return err
	}
	t, res, tally := j.table, j.result, rk.tally
	keyName := common.QuoteName(t.targetCols[t.rowKey].Name.O)
	res.OracleRows += rk.oracleRows
	res.TiDBRows += rk.tidbRows
	res.Missing += rk.missingRows
	// the target rows whose values changed since they were keyed, and those
	// beyond the rows of their content the source has
	wrong := tally.Wrong()
	res.Changed += len(wrong)
	extra := append(slices.Clone(wrong), tally.Extra()...)
	res.Extra += len(extra) - len(wrong)
	if !r.o.Fix || len(extra)+rk.missingRows == 0 {
		return nil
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
				return err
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
		names = append(names, common.QuoteName(t.exchange.Column))
	}
	if err := rk.eachMissingBatch(ctx, func(values []string) error {
		if err := externalsource.WriteRowKeyRepair(ctx, r.o.TiDB, t.rowKeyWriteSQL(names, values)); err != nil {
			return err
		}
		res.Written += len(values)
		r.written.Add(int64(len(values)))
		return nil
	}); err != nil {
		return err
	}
	// Recheck only a repaired table or range, against the source image already
	// read. Repeating the Oracle query is both expensive for joined Views and
	// would compare a different source point while it continues changing.
	if r.o.SkipRepairVerification {
		return nil
	}
	if rk.verify != nil {
		remaining, err := r.verifyRowKeyWrites(ctx, rk, extra)
		res.Remaining += remaining
		return err
	}
	verified, err := r.rowKeyTarget(ctx, j, rk.rg)
	if err != nil {
		return err
	}
	res.Remaining += tally.Differences(verified.tally)
	return nil
}
