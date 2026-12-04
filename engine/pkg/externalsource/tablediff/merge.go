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
	"fmt"
	"sort"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/types"
	"golang.org/x/sync/errgroup"
)

type kind int

const (
	// missing rows are in the source only.
	missing kind = iota + 1
	// extra rows are in TiDB only.
	extra
	// changed rows have the same key and different values.
	changed
)

// difference is one row that differs. Rows hold the values of table.cols.
type difference struct {
	kind   kind
	key    []types.Datum
	source []types.Datum
	tidb   []types.Datum
}

type mergeStats struct {
	sourceRows, tidbRows int64
	// stopped is set when report asked to stop before both streams ended.
	stopped bool
	// cut and offsets count by column the source values that lost digits
	// and their offsets.
	cut, offsets []int64
}

// stream is one side of a merge. next returns nil at the end.
type stream struct {
	next func() ([]types.Datum, error)
	name string
	row  []types.Datum
	key  []types.Datum
	rows int64
}

// advance reads the next row. Keys must strictly increase: a key read twice
// or out of order would make the merge report differences that do not
// exist.
func (s *stream) advance(t *table) error {
	row, err := s.next()
	if err != nil {
		return err
	}
	if row == nil {
		s.row, s.key = nil, nil
		return nil
	}
	key := t.key(row)
	if s.key != nil {
		c, err := compareKeys(s.key, key)
		if err != nil {
			return err
		}
		if c == 0 {
			return errors.ErrExternalSourceDiff.GenWithStackByArgs(
				fmt.Sprintf("%s returns key %s twice", s.name, t.formatKey(key)))
		}
		if c > 0 {
			return errors.ErrExternalSourceDiff.GenWithStackByArgs(fmt.Sprintf(
				"%s returns key %s after %s; %s and %s must sort the key alike, by binary collation",
				s.name, t.formatKey(key), t.formatKey(s.key), t.sourceName, t.targetLabel()))
		}
	}
	s.row, s.key = row, key
	s.rows++
	return nil
}

// merge walks the source and TiDB rows of one key range, both in key order,
// and reports every row that differs until report returns false.
func (t *table) merge(source, tidb func() ([]types.Datum, error), report func(*difference) bool) (mergeStats, error) {
	o := &stream{next: source, name: t.sourceName + " " + t.source}
	d := &stream{next: tidb, name: t.targetLabel() + " " + t.targetName()}
	stats := func(stopped bool) mergeStats {
		return mergeStats{sourceRows: o.rows, tidbRows: d.rows, stopped: stopped}
	}
	if err := o.advance(t); err != nil {
		return stats(false), err
	}
	if err := d.advance(t); err != nil {
		return stats(false), err
	}
	for o.row != nil || d.row != nil {
		c := 0
		switch {
		case d.row == nil:
			c = -1
		case o.row == nil:
			c = 1
		default:
			var err error
			if c, err = compareKeys(o.key, d.key); err != nil {
				return stats(false), err
			}
		}
		var diff *difference
		switch {
		case c < 0:
			diff = &difference{kind: missing, key: o.key, source: o.row}
		case c > 0:
			if !t.deleted(d.row) {
				diff = &difference{kind: extra, key: d.key, tidb: d.row}
			}
		default:
			eq, err := t.equalTargetRows(o.row, d.row)
			if err != nil {
				return stats(false), err
			}
			if !eq {
				diff = &difference{kind: changed, key: o.key, source: o.row, tidb: d.row}
			}
		}
		if diff != nil && !report(diff) {
			return stats(true), nil
		}
		if c <= 0 {
			if err := o.advance(t); err != nil {
				return stats(false), err
			}
		}
		if c >= 0 {
			if err := d.advance(t); err != nil {
				return stats(false), err
			}
		}
	}
	return stats(false), nil
}

// mergeUnordered compares one whole-table chunk as a set keyed by the target
// handle. It is used when the source object cannot be split and its text-key
// collation is not proven to match TiDB's binary key order.
func (t *table) mergeUnordered(source, tidb func() ([]types.Datum, error), report func(*difference) bool) (mergeStats, error) {
	read := func(name string, next func() ([]types.Datum, error)) (map[string][]types.Datum, int64, error) {
		rows := map[string][]types.Datum{}
		var count int64
		for {
			row, err := next()
			if err != nil {
				return nil, count, err
			}
			if row == nil {
				return rows, count, nil
			}
			count++
			key := t.key(row)
			encoded := keyString(key)
			if _, exists := rows[encoded]; exists {
				return nil, count, errors.ErrExternalSourceDiff.GenWithStackByArgs(
					fmt.Sprintf("%s returns key %s twice", name, t.formatKey(key)))
			}
			rows[encoded] = row
		}
	}
	sourceRows, sourceCount, err := read(t.sourceName+" "+t.source, source)
	if err != nil {
		return mergeStats{sourceRows: sourceCount}, err
	}
	tidbRows, tidbCount, err := read(t.targetLabel()+" "+t.targetName(), tidb)
	stats := mergeStats{sourceRows: sourceCount, tidbRows: tidbCount}
	if err != nil {
		return stats, err
	}
	keys := make([]string, 0, len(sourceRows)+len(tidbRows))
	for key := range sourceRows {
		keys = append(keys, key)
	}
	for key := range tidbRows {
		if _, exists := sourceRows[key]; !exists {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		sourceRow, sourceOK := sourceRows[key]
		tidbRow, tidbOK := tidbRows[key]
		var diff *difference
		switch {
		case !tidbOK:
			diff = &difference{kind: missing, key: t.key(sourceRow), source: sourceRow}
		case !sourceOK:
			if !t.deleted(tidbRow) {
				diff = &difference{kind: extra, key: t.key(tidbRow), tidb: tidbRow}
			}
		default:
			equal, err := t.equalTargetRows(sourceRow, tidbRow)
			if err != nil {
				return stats, err
			}
			if !equal {
				diff = &difference{kind: changed, key: t.key(sourceRow), source: sourceRow, tidb: tidbRow}
			}
		}
		if diff != nil && !report(diff) {
			stats.stopped = true
			return stats, nil
		}
	}
	return stats, nil
}

// combine merges the two differences of a key that the source and TiDB put
// in different chunks, which happens when they compare the leading key
// column differently, and drops the keys whose rows turn out equal.
func combine(diffs []*difference, comparisons ...func([]types.Datum, []types.Datum) (bool, error)) ([]*difference, error) {
	compare := equalRows
	if len(comparisons) > 0 {
		compare = comparisons[0]
	}
	byKey := make(map[string]*difference, len(diffs))
	out := make([]*difference, 0, len(diffs))
	for _, d := range diffs {
		k := keyString(d.key)
		prev, ok := byKey[k]
		if !ok {
			byKey[k] = d
			out = append(out, d)
			continue
		}
		if prev.source == nil {
			prev.source = d.source
		}
		if prev.tidb == nil {
			prev.tidb = d.tidb
		}
		prev.kind = changed
	}
	kept := out[:0]
	for _, d := range out {
		if d.source != nil && d.tidb != nil {
			eq, err := compare(d.source, d.tidb)
			if err != nil {
				return nil, err
			}
			if eq {
				continue
			}
		}
		kept = append(kept, d)
	}
	return kept, nil
}

const (
	// keyBatch bounds the keys read back or repaired by one statement. It
	// amortizes database round trips without making parsing dominate reads.
	keyBatch = 800
	// SQL Server accepts at most 2100 parameters. Leave room for driver and
	// session parameters while adapting the batch to composite keys.
	sqlServerKeyParameters = 2000
)

func (t *table) keyBatch() int {
	n := keyBatch
	if t.sourceName == "SQL Server" {
		n = min(n, max(1, sqlServerKeyParameters/len(t.keys)))
	}
	return n
}

// batches splits diffs into key batches.
func (t *table) batches(diffs []*difference) [][][]types.Datum {
	var out [][][]types.Datum
	n := t.keyBatch()
	for start := 0; start < len(diffs); start += n {
		part := diffs[start:min(start+n, len(diffs))]
		keys := make([][]types.Datum, len(part))
		for i, d := range part {
			keys[i] = d.key
		}
		out = append(out, keys)
	}
	return out
}

// reread reads the rows of keys again from both sides and returns the keys
// that differ now, with the values read.
func (t *table) reread(ctx context.Context, s Session, db *sql.DB, keys [][]types.Datum) ([]*difference, error) {
	source := make(map[string][]types.Datum, len(keys))
	where, args, err := t.tidbKeys(keys)
	if err != nil {
		return nil, err
	}
	tidb := make(map[string][]types.Datum, len(keys))
	// The source and TiDB reads are independent. Run them together so each
	// repair batch pays the slower latency instead of the sum of both.
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return t.readSource(gctx, s, Query{Keys: keys}, nil, nil, func(row []types.Datum) error {
			source[keyString(t.key(row))] = row
			return nil
		})
	})
	g.Go(func() error {
		return t.readTiDB(gctx, db, where, args, func(row []types.Datum) error {
			tidb[keyString(t.key(row))] = row
			return nil
		})
	})
	if err := g.Wait(); err != nil {
		return nil, err
	}
	var included map[string]bool
	if len(t.filters) > 0 {
		included = map[string]bool{}
		if err := t.readSource(ctx, s, Query{Keys: keys, Filters: t.sourceFilters()}, nil, nil, func(row []types.Datum) error { included[keyString(t.key(row))] = true; return nil }); err != nil {
			return nil, err
		}
		conds, err := t.targetFilters(&args)
		if err != nil {
			return nil, err
		}
		filteredWhere := " WHERE (" + strings.TrimPrefix(where, " WHERE ") + ") AND " + strings.Join(conds, " AND ")
		if err := t.readTiDB(ctx, db, filteredWhere, args, func(row []types.Datum) error { included[keyString(t.key(row))] = true; return nil }); err != nil {
			return nil, err
		}
	}
	var diffs []*difference
	for _, key := range keys {
		k := keyString(key)
		if included != nil && !included[k] {
			continue
		}
		o, d := source[k], tidb[k]
		switch {
		case o == nil && d == nil:
		case d == nil:
			diffs = append(diffs, &difference{kind: missing, key: key, source: o})
		case o == nil:
			if !t.deleted(d) {
				diffs = append(diffs, &difference{kind: extra, key: key, tidb: d})
			}
		default:
			eq, err := t.equalTargetRows(o, d)
			if err != nil {
				return nil, err
			}
			if !eq {
				diffs = append(diffs, &difference{kind: changed, key: key, source: o, tidb: d})
			}
		}
	}
	return diffs, nil
}

// settle splits the differences read by a recheck into the rows that did
// not change on either side since the read before, and the rows that did:
// those are still being written in the source or replicated into TiDB, so
// their difference is not confirmed.
func settle(before, after []*difference) (stable, moving []*difference, err error) {
	prev := make(map[string]*difference, len(before))
	for _, d := range before {
		prev[keyString(d.key)] = d
	}
	for _, d := range after {
		p, ok := prev[keyString(d.key)]
		same := ok
		if same {
			if same, err = sameRow(p.source, d.source); err == nil && same {
				same, err = sameRow(p.tidb, d.tidb)
			}
			if err != nil {
				return nil, nil, err
			}
		}
		if same {
			stable = append(stable, d)
		} else {
			moving = append(moving, d)
		}
	}
	return stable, moving, nil
}

// sameRow compares two reads of one row; nil is a row that was absent.
func sameRow(a, b []types.Datum) (bool, error) {
	if a == nil || b == nil {
		return a == nil && b == nil, nil
	}
	return equalRows(a, b)
}
