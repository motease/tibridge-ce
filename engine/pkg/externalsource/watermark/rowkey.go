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

package watermark

import (
	"context"
	"fmt"
	"strings"
	"unicode"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"golang.org/x/text/cases"
	"golang.org/x/text/runes"
	"golang.org/x/text/transform"
	"golang.org/x/text/unicode/norm"
)

// groupBatches bounds, in batches, the rows of one group of a snapshot of a
// table keyed by row hash held before they are applied: a larger group is
// applied without moving the cursor, and read again after a restart.
const groupBatches = 10

// readRowKeyOrdered copies a table keyed by row hash in the order of its
// snapshot key, so that a snapshot that stopped resumes after the last rows
// it wrote. The rows whose snapshot key holds a NULL come first, and a
// restart reads them again; then the others, in order.
//
// The rows alike, whose content and so whose key hash is the same, have the
// same snapshot key values, which the target holds too: they are read next
// to each other, in one group of rows of equal snapshot key values, and the
// builder numbers them from the start of their group (RowKeyGroup). The
// cursor moves only past whole groups, so a resumed snapshot neither reads
// the rows of a group again nor numbers rows alike twice from 1. Rows the
// source orders as equal are told apart only where no collation of the
// databases could hold them equal (groupOf), so that a group is never
// left before its end.
func (r *runner) readRowKeyOrdered(ctx context.Context, t *state, progress *snapshotProgress) (int64, error) {
	ordered, ok := r.d.(orderedDialect)
	if !ok {
		return 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("watermark snapshot dialect cannot read in key order")
	}
	tbl, where, args := r.snapshotRange(t)
	keys := tbl.SnapshotKey
	and := func(cond string) string {
		if where == "" {
			return cond
		}
		return "(" + where + ") AND (" + cond + ")"
	}
	var (
		n     int64
		batch []externalsource.RowChange
		// done is the snapshot key of the last group read whole
		done = progress.key
	)
	apply := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := r.snapshotApply(ctx, progress, batch, snapshotProgress{table: progress.table, key: done})
		batch = nil
		return err
	}
	add := func(cols []externalsource.Column, group bool) {
		n++
		batch = append(batch, externalsource.RowChange{
			SourceTable: tbl.Source, Op: externalsource.OpInsert, After: cols, RowKeyGroup: group,
		})
	}
	if len(progress.key) == 0 {
		// the rows with a NULL in their snapshot key: one group, read
		// again after a restart
		nulls := make([]string, len(keys))
		for i, k := range keys {
			nulls[i] = r.d.Quote(k) + " IS NULL"
		}
		first := true
		err := r.d.Read(ctx, tbl, nil, nil, and(strings.Join(nulls, " OR ")), args, func(cols []externalsource.Column, _ string) error {
			add(cols, first)
			first = false
			if len(batch) >= r.cfg.BatchRows {
				return apply()
			}
			return nil
		})
		if err != nil {
			return n, err
		}
	}
	notNull := make([]string, len(keys))
	for i, k := range keys {
		notNull[i] = r.d.Quote(k) + " IS NOT NULL"
	}
	cond, condArgs := and(strings.Join(notNull, " AND ")), args
	if len(progress.key) > 0 {
		after, afterArgs, err := r.snapshotAfter(tbl, keys, progress.key, len(args))
		if err != nil {
			return n, err
		}
		cond, condArgs = "("+cond+") AND ("+after+")", append(append([]string(nil), args...), afterArgs...)
	}
	var (
		group string
		last  []snapshotKeyValue
		fold  = newFold()
	)
	err := ordered.ReadOrdered(ctx, tbl, nil, nil, cond, condArgs, keys, func(cols []externalsource.Column, _ string) error {
		key, err := snapshotKeyOf(tbl, keys, cols)
		if err != nil {
			return err
		}
		g := groupOf(fold, key)
		start := last == nil || g != group
		if start && last != nil {
			// the group before is read whole: apply up to its end
			done = last
			if len(batch) >= r.cfg.BatchRows {
				if err := apply(); err != nil {
					return err
				}
			}
		}
		group, last = g, key
		add(cols, start)
		if len(batch) >= groupBatches*r.cfg.BatchRows {
			// a large group: written, but read again after a restart
			return apply()
		}
		return nil
	})
	if err != nil {
		return n, err
	}
	if last != nil {
		done = last
	}
	return n, apply()
}

// snapshotKeyOf returns the values of the snapshot key columns of a row.
func snapshotKeyOf(t *Table, keys []string, cols []externalsource.Column) ([]snapshotKeyValue, error) {
	key := make([]externalsource.Column, 0, len(keys))
	for _, k := range keys {
		found := false
		for i := range cols {
			if strings.EqualFold(cols[i].Name, k) {
				key, found = append(key, cols[i]), true
				break
			}
		}
		if !found {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("%s: snapshot key column %s is not read", t.Source, k))
		}
	}
	return snapshotKey(key), nil
}

// newFold returns a transformer to a form that every collation of the
// source databases holds equal texts in: without case, accents, width or
// trailing spaces.
func newFold() transform.Transformer {
	return transform.Chain(norm.NFKD, runes.Remove(runes.In(unicode.Mn)), cases.Fold(), norm.NFC)
}

// groupOf returns the group of a snapshot key: rows the source may order as
// equal, whatever its collation, fall in one group. Raw values are compared
// as they are.
func groupOf(fold transform.Transformer, key []snapshotKeyValue) string {
	var b strings.Builder
	for _, v := range key {
		value := v.Value
		if !v.Raw {
			if folded, _, err := transform.String(fold, value); err == nil {
				value = folded
			}
			value = strings.TrimRight(value, " ")
		}
		fmt.Fprintf(&b, "%d:%s|", len(value), value)
	}
	return b.String()
}
