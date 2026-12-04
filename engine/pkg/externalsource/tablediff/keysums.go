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
	"math/big"
	"sort"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"go.uber.org/zap"
)

// A table whose key is one numeric column compares its keys (ScanKeys) by
// sums first: both databases sum the keys of ranges of equal width, a scan
// of the key index that returns a few numbers per range, and only the
// ranges whose sums differ are read key by key. The sums are exact
// decimals, alike in every database; they only skip the ranges that are
// equal, and the keys of the others decide.

// keyBuckets is the number of ranges of the keys.
const keyBuckets = 4096

// The second sum mixes the key by two primes, so that keys that move
// between rows of a range without changing their count and sum still change
// it. A product of the residues stays below 10^12.
const (
	KeyMixPrime1 = 1000003
	KeyMixPrime2 = 999983
)

// KeySum is the sum of the keys of one range: the rows, the sum of the
// keys, and the sum of MOD(key, KeyMixPrime1) * MOD(key, KeyMixPrime2), as
// decimal text.
type KeySum struct {
	Bucket   int64
	Rows     int64
	Sum, Mix string
}

// KeySummer is a Session that sums the numeric key of a table in the
// database.
type KeySummer interface {
	// SummableKey reports whether the leading key column of t is of a
	// numeric type that the database sums exactly; the keys of a table
	// keyed by it alone are summed, and the rows of any are fingerprinted
	// by its ranges. KeyBounds, KeySums and RowSums read that column.
	SummableKey(t *Table) bool
	// KeyBounds returns the smallest and the largest key of t as decimal
	// text; empty when t has no rows.
	KeyBounds(ctx context.Context, t *Table) (lo, hi string, err error)
	// KeySums returns the sums of the keys of t by range
	// FLOOR((key - base) / width), of the keys from lo up to hi, each nil
	// when open (KeyRangeWhere); base and width are integers.
	KeySums(ctx context.Context, t *Table, base, width string, lo, hi *big.Int) ([]KeySum, error)
}

// KeyRangeWhere is the condition " WHERE col >= lo AND col < hi" of a
// range of keys, without a nil bound; empty without bounds.
func KeyRangeWhere(col string, lo, hi *big.Int) string {
	var conds []string
	if lo != nil {
		conds = append(conds, col+" >= "+lo.String())
	}
	if hi != nil {
		conds = append(conds, col+" < "+hi.String())
	}
	if len(conds) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(conds, " AND ")
}

// ScanKeySums reads the rows of a KeySums query: the range, the rows, the
// sum and the mixed sum.
func ScanKeySums(rows *sql.Rows) ([]KeySum, error) {
	defer rows.Close()
	var out []KeySum
	for rows.Next() {
		var s KeySum
		if err := rows.Scan(&s.Bucket, &s.Rows, &s.Sum, &s.Mix); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// TiDBKeyNumeric reports whether a target key column holds numbers that
// TiDB sums exactly.
func TiDBKeyNumeric(tp byte) bool {
	switch tp {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong, mysql.TypeNewDecimal:
		return true
	}
	return false
}

// keySummer returns the summer of a table compared by its keys, nil when it
// cannot be summed: a key of several or non-numeric columns, a View, a
// target that is not MySQL compatible, or a source that does not sum.
func (r *runner) keySummer(sess Session, t *table) KeySummer {
	// the sums of a leading column do not tell the keys of several columns
	ks, ok := sess.(KeySummer)
	if !ok || r.o.Dialect != nil || t.unordered || len(t.keys) != 1 || (t.rng != nil || len(t.filters) > 0) ||
		!TiDBKeyNumeric(t.cols[t.keys[0]].target.GetType()) || !ks.SummableKey(t.src) {
		return nil
	}
	return ks
}

// TiDBKeySumsSQL is the KeySums query of a MySQL-compatible database.
func TiDBKeySumsSQL(col, table, base, width, where string) string {
	bucket := "FLOOR((" + col + " - " + base + ") / " + width + ")"
	return fmt.Sprintf("SELECT %s, COUNT(*), CAST(SUM(%s) AS CHAR), CAST(SUM(MOD(%s, %d) * MOD(%s, %d)) AS CHAR) FROM %s%s GROUP BY %s",
		bucket, col, col, KeyMixPrime1, col, KeyMixPrime2, table, where, bucket)
}

// tidbKeyBounds returns the smallest and the largest target key.
func (t *table) tidbKeyBounds(ctx context.Context, db *sql.DB) (string, string, error) {
	col := t.keyExpr(t.cols[t.keys[0]])
	var lo, hi sql.NullString
	err := db.QueryRowContext(ctx, "SELECT CAST(MIN("+col+") AS CHAR), CAST(MAX("+col+") AS CHAR) FROM "+t.targetName()).
		Scan(&lo, &hi)
	if err != nil {
		return "", "", errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return lo.String, hi.String, nil
}

// tidbKeySums returns the sums of the target keys by range.
func (t *table) tidbKeySums(ctx context.Context, db *sql.DB, base, width string, lo, hi *big.Int) ([]KeySum, error) {
	col := t.keyExpr(t.cols[t.keys[0]])
	rows, err := db.QueryContext(ctx, TiDBKeySumsSQL(col, t.targetName(), base, width, KeyRangeWhere(col, lo, hi)))
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	out, err := ScanKeySums(rows)
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return out, nil
}

// KeyRanges chooses the ranges of the keys between the smallest and the
// largest of both sides: an integer base at or below the smallest, and an
// integer width that splits them into keyBuckets ranges at most.
func KeyRanges(bounds ...string) (base, width, last *big.Int, ok bool, err error) {
	var lo, hi *big.Rat
	for _, b := range bounds {
		if b == "" {
			continue
		}
		v, valid := new(big.Rat).SetString(b)
		if !valid {
			return nil, nil, nil, false, errors.ErrExternalSourceDiff.GenWithStackByArgs("key bound " + b)
		}
		if lo == nil || v.Cmp(lo) < 0 {
			lo = v
		}
		if hi == nil || v.Cmp(hi) > 0 {
			hi = v
		}
	}
	if lo == nil {
		return nil, nil, nil, false, nil
	}
	floor := func(v *big.Rat) *big.Int {
		q := new(big.Int).Div(v.Num(), v.Denom()) // Euclidean: floor for a positive denominator
		return q
	}
	base, last = floor(lo), floor(hi)
	span := new(big.Int).Sub(last, base)
	span.Add(span, big.NewInt(1))
	width = new(big.Int).Add(span, big.NewInt(keyBuckets-1))
	width.Div(width, big.NewInt(keyBuckets))
	if width.Sign() <= 0 {
		width.SetInt64(1)
	}
	return base, width, last, true, nil
}

// SameKeySum compares two sums of a range as decimals.
func SameKeySum(a, b KeySum) bool {
	if a.Rows != b.Rows {
		return false
	}
	for _, p := range [][2]string{{a.Sum, b.Sum}, {a.Mix, b.Mix}} {
		x, ok1 := new(big.Rat).SetString(p[0])
		y, ok2 := new(big.Rat).SetString(p[1])
		if !ok1 || !ok2 || x.Cmp(y) != 0 {
			return false
		}
	}
	return true
}

// keySumChunks compares the sums of the keys of a table and returns the
// ranges whose sums differ, as chunks of the leading key, with the rows of
// the ranges that are equal, which need no read.
func (r *runner) keySumChunks(ctx context.Context, s *session, t *table) ([]chunk, int64, error) {
	var (
		srcLo, srcHi string
		summer       KeySummer
	)
	err := r.withSource(ctx, s, "key bounds of "+t.source, func(sess Session) error {
		summer = r.keySummer(sess, t)
		if summer == nil {
			return nil
		}
		var err error
		srcLo, srcHi, err = summer.KeyBounds(ctx, t.src)
		return err
	})
	if err != nil || summer == nil {
		return nil, 0, err
	}
	var tidbLo, tidbHi string
	if err := r.retry(ctx, "key bounds of "+t.targetName(), nil, func() error {
		var err error
		tidbLo, tidbHi, err = t.tidbKeyBounds(ctx, r.o.TiDB)
		return err
	}); err != nil {
		return nil, 0, err
	}
	ranges, equalRows, found, err := SumRanges(srcLo, srcHi, tidbLo, tidbHi,
		func(base, width string, lo, hi *big.Int) (src, dst []KeySum, err error) {
			err = r.withSource(ctx, s, "key sums of "+t.source, func(sess Session) error {
				var err error
				src, err = sess.(KeySummer).KeySums(ctx, t.src, base, width, lo, hi)
				return err
			})
			if err != nil {
				return nil, nil, err
			}
			err = r.retry(ctx, "key sums of "+t.targetName(), nil, func() error {
				var err error
				dst, err = t.tidbKeySums(ctx, r.o.TiDB, base, width, lo, hi)
				return err
			})
			return src, dst, err
		})
	if err != nil || !found {
		// both sides are empty
		return []chunk{}, 0, err
	}
	out, err := t.rangeChunks(ranges)
	return out, equalRows, err
}

// rangeChunks converts ranges of the leading key to chunks.
func (t *table) rangeChunks(ranges []KeyRange) ([]chunk, error) {
	lead := t.cols[t.keys[0]]
	bound := func(v *big.Int) (*types.Datum, error) {
		if v == nil {
			return nil, nil
		}
		d, err := lead.datum(t.sourceConv, sql.NullString{String: v.String(), Valid: true}, true)
		return &d, err
	}
	out := make([]chunk, 0, len(ranges))
	for _, kr := range ranges {
		lo, err := bound(kr.Lo)
		if err != nil {
			return nil, err
		}
		hi, err := bound(kr.Hi)
		if err != nil {
			return nil, err
		}
		out = append(out, chunk{lo: lo, hi: hi})
	}
	return out, nil
}

// KeyRange is a range of keys, from Lo up to Hi, excluded; nil is open.
// Rows is the larger number of rows of the two sides.
type KeyRange struct {
	Lo, Hi *big.Int
	Rows   int64
}

// refineRows is the most rows of a range whose sums differ that are read key
// by key: a larger range is summed again in keyBuckets ranges, as a key
// range with a few distant keys puts most keys in one range.
const (
	refineRows   = keyBuckets
	refineLevels = 4
)

// SumRanges sums the keys of both sides by ranges between the bounds of
// both, and the ranges whose sums differ and hold more than refineRows rows
// again, within themselves; sums sums both sides by range FLOOR((key -
// base) / width) between lo and hi, each nil when open. It returns the
// ranges to read key by key, in key order, and the rows of the ranges found
// equal; found is false when both sides are empty.
func SumRanges(srcLo, srcHi, dstLo, dstHi string,
	sums func(base, width string, lo, hi *big.Int) (src, dst []KeySum, err error),
) (ranges []KeyRange, equalRows int64, found bool, err error) {
	base, _, last, found, err := KeyRanges(srcLo, srcHi, dstLo, dstHi)
	if err != nil || !found {
		return nil, 0, found, err
	}
	end := new(big.Int).Add(last, big.NewInt(1))
	pending := []KeyRange{{Rows: refineRows + 1}}
	for level := 0; level < refineLevels && len(pending) > 0; level++ {
		var next []KeyRange
		for _, r := range pending {
			from, to := base, end
			if r.Lo != nil {
				from = r.Lo
			}
			if r.Hi != nil {
				to = r.Hi
			}
			span := new(big.Int).Sub(to, from)
			if r.Rows <= refineRows || span.Cmp(big.NewInt(1)) <= 0 {
				ranges = append(ranges, r)
				continue
			}
			width := new(big.Int).Add(span, big.NewInt(keyBuckets-1))
			width.Div(width, big.NewInt(keyBuckets))
			start := time.Now()
			src, dst, err := sums(from.String(), width.String(), r.Lo, r.Hi)
			if err != nil {
				return nil, 0, true, err
			}
			sub, equal := DifferingRanges(src, dst, from, width, to, r.Lo, r.Hi)
			log.Debug("table diff summed a range of keys", zap.Int("level", level), zap.Stringer("from", from),
				zap.Stringer("to", to), zap.Int("differ", len(sub)), zap.Duration("duration", time.Since(start)))
			equalRows += equal
			next = append(next, sub...)
		}
		pending = next
	}
	ranges = append(ranges, pending...)
	sort.Slice(ranges, func(i, j int) bool {
		a, b := ranges[i].Lo, ranges[j].Lo
		return a == nil && b != nil || a != nil && b != nil && a.Cmp(b) < 0
	})
	return ranges, equalRows, true, nil
}

// DifferingRanges compares the sums of the ranges FLOOR((key - base) /
// width) of both sides, of the keys from base up to end, and returns the
// ranges whose sums differ, or that one side lacks, with the rows of the
// ranges that are equal. The first range starts at lo and the last ends at
// hi, the bounds of the whole, which are nil when open: a bound beyond the
// keys may not fit the key type.
func DifferingRanges(src, dst []KeySum, base, width, end, lo, hi *big.Int) ([]KeyRange, int64) {
	byBucket := make(map[int64]KeySum, len(dst))
	for _, d := range dst {
		byBucket[d.Bucket] = d
	}
	differ := map[int64]int64{}
	var equalRows int64
	for _, a := range src {
		b, ok := byBucket[a.Bucket]
		delete(byBucket, a.Bucket)
		if ok && SameKeySum(a, b) {
			equalRows += a.Rows
			continue
		}
		differ[a.Bucket] = max(a.Rows, b.Rows)
	}
	for bucket, b := range byBucket {
		differ[bucket] = b.Rows
	}
	buckets := make([]int64, 0, len(differ))
	for b := range differ {
		buckets = append(buckets, b)
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i] < buckets[j] })
	at := func(b int64) *big.Int {
		v := new(big.Int).Mul(big.NewInt(b), width)
		return v.Add(v, base)
	}
	out := make([]KeyRange, 0, len(buckets))
	for _, b := range buckets {
		r := KeyRange{Lo: at(b), Hi: at(b + 1), Rows: differ[b]}
		if r.Lo.Cmp(base) <= 0 {
			r.Lo = lo
		}
		if r.Hi.Cmp(end) >= 0 {
			r.Hi = hi
		}
		out = append(out, r)
	}
	return out, equalRows
}
