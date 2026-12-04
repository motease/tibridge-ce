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
	"math/big"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"go.uber.org/zap"
)

// A View pipeline finds the deletes of a large base table whose key is, or
// leads with, a number by sums: the database sums the keys of ranges of equal width, a
// scan of the key index that sends a few numbers per range, and the sums of
// the cached keys are taken alike (tablediff.SumRanges); only the keys of
// the ranges whose sums differ are read, and compared with the cache.

// KeySummer is a Dialect that sums the numeric key of a table by ranges.
type KeySummer interface {
	// KeyBounds returns the smallest and the largest key of t as decimal
	// text; empty when t has no rows.
	KeyBounds(ctx context.Context, t *Table) (lo, hi string, err error)
	// KeySums returns the sums of the keys of t by range FLOOR((key - base)
	// / width), of the keys from lo up to hi, each nil when open.
	KeySums(ctx context.Context, t *Table, base, width string, lo, hi *big.Int) ([]tablediff.KeySum, error)
}

// keyNums are the integer keys of the cached rows of a table: ints when
// every one fits an int64, which sum without an allocation, bigs otherwise.
type keyNums struct {
	ints []int64
	bigs []*big.Int
}

func (n keyNums) len() int { return max(len(n.ints), len(n.bigs)) }

// in reports whether key i is from lo up to hi, each nil when open.
func (n keyNums) in(i int, lo, hi *big.Int) bool {
	if n.bigs != nil {
		return inRange(n.bigs[i], lo, hi)
	}
	k := n.ints[i]
	return (lo == nil || !lo.IsInt64() && lo.Sign() < 0 || lo.IsInt64() && k >= lo.Int64()) &&
		(hi == nil || !hi.IsInt64() && hi.Sign() > 0 || hi.IsInt64() && k < hi.Int64())
}

// big returns the keys as bigs.
func (n keyNums) big() []*big.Int {
	if n.bigs != nil {
		return n.bigs
	}
	out := make([]*big.Int, len(n.ints))
	for i, k := range n.ints {
		out[i] = big.NewInt(k)
	}
	return out
}

// cachedKeys returns the leading key column of the cached rows of a table
// whose leading key column holds integers, with the cache keys they stand
// for; false when a value is not an integer.
func cachedKeys(t *Table, cache map[string][]externalsource.Column) (keyNums, []string, bool) {
	ints := make([]int64, 0, len(cache))
	keys := make([]string, 0, len(cache))
	var bigs []*big.Int
	for key, cols := range cache {
		value, found := "", false
		for _, c := range cols {
			if strings.EqualFold(c.Name, t.Key[0]) && !c.Null {
				value, found = c.Value, true
			}
		}
		if !found {
			return keyNums{}, nil, false
		}
		if bigs == nil {
			if k, err := strconv.ParseInt(value, 10, 64); err == nil {
				ints, keys = append(ints, k), append(keys, key)
				continue
			}
			bigs = keyNums{ints: ints}.big()
			bigs = slices.Grow(bigs, len(cache)-len(bigs))
		}
		v, ok := new(big.Int).SetString(value, 10)
		if !ok {
			return keyNums{}, nil, false
		}
		bigs, keys = append(bigs, v), append(keys, key)
	}
	if bigs != nil {
		return keyNums{bigs: bigs}, keys, true
	}
	return keyNums{ints: ints}, keys, true
}

// boundsOf returns the smallest and the largest key as text.
func boundsOf(n keyNums) (string, string) {
	if n.bigs != nil {
		return bigBounds(n.bigs)
	}
	if len(n.ints) == 0 {
		return "", ""
	}
	lo, hi := n.ints[0], n.ints[0]
	for _, k := range n.ints {
		lo, hi = min(lo, k), max(hi, k)
	}
	return strconv.FormatInt(lo, 10), strconv.FormatInt(hi, 10)
}

func bigBounds(keys []*big.Int) (string, string) {
	if len(keys) == 0 {
		return "", ""
	}
	lo, hi := keys[0], keys[0]
	for _, k := range keys {
		if k.Cmp(lo) < 0 {
			lo = k
		}
		if k.Cmp(hi) > 0 {
			hi = k
		}
	}
	return lo.String(), hi.String()
}

// inRange reports whether a key is from lo up to hi, each nil when open.
func inRange(k, lo, hi *big.Int) bool {
	return (lo == nil || k.Cmp(lo) >= 0) && (hi == nil || k.Cmp(hi) < 0)
}

// int128 is a signed sum of int64s, in two's complement.
type int128 struct {
	hi int64
	lo uint64
}

func (a *int128) add(v int64) {
	var carry uint64
	a.lo, carry = bits.Add64(a.lo, uint64(v), 0)
	a.hi += v>>63 + int64(carry)
}

func (a int128) String() string {
	v := new(big.Int).Lsh(big.NewInt(a.hi), 64)
	return v.Add(v, new(big.Int).SetUint64(a.lo)).String()
}

// sumKeys sums keys as KeySums does.
func sumKeys(n keyNums, base, width string, lo, hi *big.Int) []tablediff.KeySum {
	b, err1 := strconv.ParseInt(base, 10, 64)
	w, err2 := strconv.ParseInt(width, 10, 64)
	if n.bigs != nil || err1 != nil || err2 != nil || w <= 0 {
		return sumBigKeys(n.big(), base, width, lo, hi)
	}
	type acc struct {
		rows     int64
		sum, mix int128
	}
	byBucket := map[int64]*acc{}
	for i, k := range n.ints {
		if !n.in(i, lo, hi) {
			continue
		}
		d := k - b
		if (k >= 0) != (b >= 0) && (d >= 0) != (k >= 0) || d < 0 {
			// beyond an int64, or below the base: the floor of bigs
			return sumBigKeys(n.big(), base, width, lo, hi)
		}
		a := byBucket[d/w]
		if a == nil {
			a = &acc{}
			byBucket[d/w] = a
		}
		a.rows++
		a.sum.add(k)
		// % keeps the sign of the key, as MOD of SQL does; the product is
		// below 10^12
		a.mix.add((k % tablediff.KeyMixPrime1) * (k % tablediff.KeyMixPrime2))
	}
	out := make([]tablediff.KeySum, 0, len(byBucket))
	for b, a := range byBucket {
		out = append(out, tablediff.KeySum{Bucket: b, Rows: a.rows, Sum: a.sum.String(), Mix: a.mix.String()})
	}
	return out
}

// sumBigKeys sums keys of any size as KeySums does.
func sumBigKeys(keys []*big.Int, base, width string, lo, hi *big.Int) []tablediff.KeySum {
	b, _ := new(big.Int).SetString(base, 10)
	w, _ := new(big.Int).SetString(width, 10)
	p1, p2 := big.NewInt(tablediff.KeyMixPrime1), big.NewInt(tablediff.KeyMixPrime2)
	type acc struct {
		rows     int64
		sum, mix *big.Int
	}
	byBucket := map[int64]*acc{}
	var bucket, r1, r2 big.Int
	for _, k := range keys {
		if !inRange(k, lo, hi) {
			continue
		}
		bucket.Sub(k, b)
		bucket.Quo(&bucket, w)
		a := byBucket[bucket.Int64()]
		if a == nil {
			a = &acc{sum: new(big.Int), mix: new(big.Int)}
			byBucket[bucket.Int64()] = a
		}
		a.rows++
		a.sum.Add(a.sum, k)
		// MOD of SQL keeps the sign of the key, as Rem does
		r1.Rem(k, p1)
		r2.Rem(k, p2)
		a.mix.Add(a.mix, r1.Mul(&r1, &r2))
	}
	out := make([]tablediff.KeySum, 0, len(byBucket))
	for b, a := range byBucket {
		out = append(out, tablediff.KeySum{Bucket: b, Rows: a.rows, Sum: a.sum.String(), Mix: a.mix.String()})
	}
	return out
}

// sumDeletes finds the deletes of a base table by the sums of ranges of its
// key; false when the table or the dialect cannot be summed, which leaves it
// to the read of all its keys.
func (r *runner) sumDeletes(ctx context.Context, t *state) (bool, error) {
	tbl := t.Table
	// A key of several columns is summed by its leading one: a delete
	// changes the count of its range, whose keys are then read whole.
	summer, ok := r.d.(KeySummer)
	if !ok || len(tbl.Key) == 0 {
		return false, nil
	}
	if c := tbl.Column(tbl.Key[0]); c == nil || c.Mark != MarkNumber {
		return false, nil
	}
	cache := r.cache[tbl.Source]
	nums, keys, ok := cachedKeys(tbl, cache)
	if !ok {
		return false, nil
	}
	start := time.Now()
	dbLo, dbHi, err := summer.KeyBounds(ctx, tbl)
	if err != nil {
		return true, err
	}
	cacheLo, cacheHi := boundsOf(nums)
	ranges, _, found, err := tablediff.SumRanges(dbLo, dbHi, cacheLo, cacheHi,
		func(base, width string, lo, hi *big.Int) ([]tablediff.KeySum, []tablediff.KeySum, error) {
			src, err := summer.KeySums(ctx, tbl, base, width, lo, hi)
			return src, sumKeys(nums, base, width, lo, hi), err
		})
	if err != nil || !found {
		return true, err
	}
	if len(ranges) == 0 {
		log.Info("watermark View capture summed the keys of a base table", zap.String("table", tbl.Source),
			zap.Int("rangesRead", 0), zap.Int("vanished", 0), zap.Duration("duration", time.Since(start).Round(time.Millisecond)))
		return true, nil
	}
	// The keys of the ranges that differ, from the key index: the cursor of
	// the windows and its hint are not theirs.
	keyTable := *tbl
	keyTable.MarkIndex = ""
	col := r.d.Quote(tbl.Key[0])
	gone := map[string][]externalsource.Column{}
	// keys the cache lacks: rows no window reads, of a table without a
	// watermark column
	fresh := map[string][]externalsource.Column{}
	for _, kr := range ranges {
		seen := map[string]struct{}{}
		where := strings.TrimPrefix(tablediff.KeyRangeWhere(col, kr.Lo, kr.Hi), " WHERE ")
		if where == "" {
			where = "1 = 1"
		}
		err := r.d.Read(ctx, &keyTable, tbl.Key, nil, where, nil, func(cols []externalsource.Column, _ string) error {
			key, keyCols, err := keyOf(tbl, cols)
			seen[key] = struct{}{}
			if _, ok := cache[key]; !ok && err == nil {
				fresh[key] = keyCols
			}
			return err
		})
		if err != nil {
			return true, err
		}
		for i := range nums.len() {
			if !nums.in(i, kr.Lo, kr.Hi) {
				continue
			}
			if _, ok := seen[keys[i]]; !ok {
				_, cols, err := keyOf(tbl, cache[keys[i]])
				if err != nil {
					return true, err
				}
				gone[keys[i]] = cols
			}
		}
	}
	log.Info("watermark View capture summed the keys of a base table", zap.String("table", tbl.Source),
		zap.Int("rangesRead", len(ranges)), zap.Int("vanished", len(gone)), zap.Int("new", len(fresh)),
		zap.Duration("duration", time.Since(start).Round(time.Millisecond)))
	if err := r.sendDeletes(ctx, t, gone); err != nil {
		return true, err
	}
	return true, r.sendNew(ctx, t, fresh)
}
