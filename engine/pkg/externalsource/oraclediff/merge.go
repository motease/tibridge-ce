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
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/types"
	"golang.org/x/sync/errgroup"
)

type kind int

const (
	// missing rows are in Oracle only.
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
	oracle []types.Datum
	tidb   []types.Datum
}

type mergeStats struct {
	digest               ShardDigest
	oracleRows, tidbRows int64
	// stopped is set when report asked to stop before both streams ended.
	stopped bool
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
				"%s returns key %s after %s; Oracle and TiDB must sort the key alike, by binary collation",
				s.name, t.formatKey(key), t.formatKey(s.key)))
		}
	}
	s.row, s.key = row, key
	s.rows++
	return nil
}

// merge walks the Oracle and TiDB rows of one key range, both in key order,
// and reports every row that differs until report returns false.
func (t *table) merge(oracle, tidb func() ([]types.Datum, error), report func(*difference) bool) (mergeStats, error) {
	o := &stream{next: oracle, name: "Oracle " + t.source}
	d := &stream{next: tidb, name: "TiDB " + t.targetName()}
	stats := func(stopped bool) mergeStats {
		return mergeStats{oracleRows: o.rows, tidbRows: d.rows, stopped: stopped}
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
			diff = &difference{kind: missing, key: o.key, oracle: o.row}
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
				diff = &difference{kind: changed, key: o.key, oracle: o.row, tidb: d.row}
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

// combine merges the two differences of a key that Oracle and TiDB put in
// different chunks, which happens when they compare the leading key column
// differently, and drops the keys whose rows turn out equal.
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
		if prev.oracle == nil {
			prev.oracle = d.oracle
		}
		if prev.tidb == nil {
			prev.tidb = d.tidb
		}
		prev.kind = changed
	}
	kept := out[:0]
	for _, d := range out {
		if d.oracle != nil && d.tidb != nil {
			eq, err := compare(d.oracle, d.tidb)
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

// keyBatch bounds the keys read back or repaired by one statement. Keeping
// this below Oracle's 1000-expression limit cuts database round trips for a
// large repair without making the lookup statements unbounded.
const keyBatch = 800

// batches splits diffs into key batches.
func batches(diffs []*difference) [][][]types.Datum {
	var out [][][]types.Datum
	for start := 0; start < len(diffs); start += keyBatch {
		part := diffs[start:min(start+keyBatch, len(diffs))]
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
func (t *table) reread(ctx context.Context, conn *sql.Conn, db *sql.DB, keys [][]types.Datum) ([]*difference, error) {
	var oracle, tidb map[string][]types.Datum
	// Oracle and TiDB are independent read paths. Reading them together cuts
	// one network wait from every repair and verification batch.
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var err error
		oracle, err = t.lookup(keys, func(where string, args []any, fn func([]types.Datum) error) error {
			return t.readOracle(gctx, conn, where, args, fn)
		}, t.oracleKeys)
		return err
	})
	g.Go(func() error {
		var err error
		tidb, err = t.lookup(keys, func(where string, args []any, fn func([]types.Datum) error) error {
			return t.readTiDB(gctx, db, where, args, fn)
		}, t.tidbKeys)
		return err
	})
	if err := g.Wait(); err != nil {
		return nil, err
	}
	var included map[string]bool
	if len(t.filters) > 0 {
		included = map[string]bool{}
		for _, source := range []bool{true, false} {
			keyWhere := t.tidbKeys
			read := func(w string, a []any, fn func([]types.Datum) error) error { return t.readTiDB(ctx, db, w, a, fn) }
			if source {
				keyWhere = t.oracleKeys
				read = func(w string, a []any, fn func([]types.Datum) error) error { return t.readOracle(ctx, conn, w, a, fn) }
			}
			w, a, err := keyWhere(keys)
			if err != nil {
				return nil, err
			}
			conds, err := t.filterSQL(&a, source)
			if err != nil {
				return nil, err
			}
			w = " WHERE (" + strings.TrimPrefix(w, " WHERE ") + ") AND " + strings.Join(conds, " AND ")
			if err := read(w, a, func(row []types.Datum) error { included[keyString(t.key(row))] = true; return nil }); err != nil {
				return nil, err
			}
		}
	}
	var diffs []*difference
	for _, key := range keys {
		k := keyString(key)
		if included != nil && !included[k] {
			continue
		}
		o, d := oracle[k], tidb[k]
		switch {
		case o == nil && d == nil:
		case d == nil:
			diffs = append(diffs, &difference{kind: missing, key: key, oracle: o})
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
				diffs = append(diffs, &difference{kind: changed, key: key, oracle: o, tidb: d})
			}
		}
	}
	return diffs, nil
}

// settle splits the differences read by a recheck into the rows that did
// not change on either side since the read before, and the rows that did:
// those are still being written in Oracle or replicated into TiDB, so their
// difference is not confirmed.
func settle(before, after []*difference) (stable, moving []*difference, err error) {
	prev := make(map[string]*difference, len(before))
	for _, d := range before {
		prev[keyString(d.key)] = d
	}
	for _, d := range after {
		p, ok := prev[keyString(d.key)]
		same := ok
		if same {
			if same, err = sameRow(p.oracle, d.oracle); err == nil && same {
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

// lookup reads the rows of keys from one side, by key text.
func (t *table) lookup(keys [][]types.Datum,
	read func(where string, args []any, fn func([]types.Datum) error) error,
	predicate func([][]types.Datum) (string, []any, error),
) (map[string][]types.Datum, error) {
	where, args, err := predicate(keys)
	if err != nil {
		return nil, err
	}
	rows := make(map[string][]types.Datum, len(keys))
	err = read(where, args, func(row []types.Datum) error {
		rows[keyString(t.key(row))] = row
		return nil
	})
	return rows, err
}
