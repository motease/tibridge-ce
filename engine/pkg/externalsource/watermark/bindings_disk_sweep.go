// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package watermark

import (
	"context"
	"math/big"
	"sort"
	"strings"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"go.uber.org/zap"
)

func leadingBindingNumber(tbl *Table, cols []externalsource.Column) (*big.Int, bool) {
	for _, c := range cols {
		if strings.EqualFold(c.Name, tbl.Key[0]) && !c.Null {
			return new(big.Int).SetString(c.Value, 10)
		}
	}
	return nil, false
}

// Preserve the source key-range aggregate optimization. Use one level of at
// most 4096 ranges: recursively refining each differing range would repeatedly
// scan the entire disk index, whose keys are not ordered by numeric value.
// Larger differing ranges remain safe because their key sets are also on disk.
func (r *runner) diskDeleteRanges(ctx context.Context, t *state) ([]tablediff.KeyRange, bool, error) {
	summer, ok := r.d.(KeySummer)
	if !ok || len(t.Table.Key) == 0 {
		return nil, false, nil
	}
	if col := t.Table.Column(t.Table.Key[0]); col == nil || col.Mark != MarkNumber {
		return nil, false, nil
	}
	cache := r.bindingDisk.tables[t.Table.Source]
	var lo, hi *big.Int
	valid := true
	err := cache.each(ctx, func(_ string, cols []externalsource.Column) error {
		v, ok := leadingBindingNumber(t.Table, cols)
		if !ok {
			valid = false
			return nil
		}
		if lo == nil || v.Cmp(lo) < 0 {
			lo = new(big.Int).Set(v)
		}
		if hi == nil || v.Cmp(hi) > 0 {
			hi = new(big.Int).Set(v)
		}
		return nil
	})
	if err != nil || !valid {
		return nil, false, err
	}
	low, high := "", ""
	if lo != nil {
		low, high = lo.String(), hi.String()
	}
	dbLo, dbHi, err := summer.KeyBounds(ctx, t.Table)
	if err != nil {
		return nil, true, err
	}
	sums := func(base, width string, lo, hi *big.Int) ([]tablediff.KeySum, []tablediff.KeySum, error) {
		src, err := summer.KeySums(ctx, t.Table, base, width, lo, hi)
		if err != nil {
			return nil, nil, err
		}
		type sum struct {
			n        int64
			sum, mix big.Int
		}
		buckets := map[int64]*sum{}
		chunk := keyNums{}
		merge := func() {
			for _, x := range sumKeys(chunk, base, width, lo, hi) {
				a := buckets[x.Bucket]
				if a == nil {
					a = &sum{}
					buckets[x.Bucket] = a
				}
				a.n += x.Rows
				var v big.Int
				v.SetString(x.Sum, 10)
				a.sum.Add(&a.sum, &v)
				v.SetString(x.Mix, 10)
				a.mix.Add(&a.mix, &v)
			}
			chunk = keyNums{}
		}
		err = cache.each(ctx, func(_ string, cols []externalsource.Column) error {
			v, _ := leadingBindingNumber(t.Table, cols)
			if !inRange(v, lo, hi) {
				return nil
			}
			if chunk.bigs == nil && v.IsInt64() {
				chunk.ints = append(chunk.ints, v.Int64())
			} else {
				if chunk.bigs == nil {
					chunk.bigs = chunk.big()
				}
				chunk.bigs = append(chunk.bigs, v)
			}
			if chunk.len() >= bindingBatchRows {
				merge()
			}
			return nil
		})
		if err != nil {
			return nil, nil, err
		}
		merge()
		dst := make([]tablediff.KeySum, 0, len(buckets))
		for bucket, a := range buckets {
			dst = append(dst, tablediff.KeySum{Bucket: bucket, Rows: a.n, Sum: a.sum.String(), Mix: a.mix.String()})
		}
		return src, dst, nil
	}
	base, width, last, found, err := tablediff.KeyRanges(dbLo, dbHi, low, high)
	if err != nil || !found {
		return nil, true, err
	}
	src, dst, err := sums(base.String(), width.String(), nil, nil)
	if err != nil {
		return nil, true, err
	}
	end := new(big.Int).Add(last, big.NewInt(1))
	ranges, _ := tablediff.DifferingRanges(src, dst, base, width, end, nil, nil)
	return ranges, true, nil
}

func (r *runner) sweepDiskDeletes(ctx context.Context, t *state) error {
	tbl := t.Table
	cache := r.bindingDisk.tables[tbl.Source]
	if cache == nil {
		return nil
	}
	ranges, summed, err := r.diskDeleteRanges(ctx, t)
	if err != nil {
		return err
	}
	if summed && len(ranges) == 0 {
		return nil
	}
	sort.Slice(ranges, func(i, j int) bool {
		if ranges[i].Lo == nil {
			return ranges[j].Lo != nil
		}
		return ranges[j].Lo != nil && ranges[i].Lo.Cmp(ranges[j].Lo) < 0
	})
	inScannedRange := func(cols []externalsource.Column) bool {
		if !summed {
			return true
		}
		v, ok := leadingBindingNumber(tbl, cols)
		if !ok {
			return false
		}
		i := sort.Search(len(ranges), func(i int) bool { return ranges[i].Lo != nil && ranges[i].Lo.Cmp(v) > 0 }) - 1
		return i >= 0 && inRange(v, ranges[i].Lo, ranges[i].Hi)
	}
	seen := r.bindingDisk.table("sweep", tbl.Source)
	defer seen.clear()
	if err := seen.clear(); err != nil {
		return err
	}
	valid := true
	read := func(where string) error {
		keyTable := *tbl
		keyTable.MarkIndex = ""
		return r.d.Read(ctx, &keyTable, tbl.Key, nil, where, nil, func(cols []externalsource.Column, _ string) error {
			if r.quarantinableNull(tbl, cols) {
				valid = false
				return nil
			}
			key, keyCols, err := keyOf(tbl, cols)
			if err != nil {
				return err
			}
			return seen.set(key, keyCols)
		})
	}
	if summed {
		for _, kr := range ranges {
			where := strings.TrimPrefix(tablediff.KeyRangeWhere(r.d.Quote(tbl.Key[0]), kr.Lo, kr.Hi), " WHERE ")
			if where == "" {
				where = "1 = 1"
			}
			if err := read(where); err != nil {
				return err
			}
		}
	} else if err := read(""); err != nil {
		return err
	}
	if !valid {
		return r.recordNullKeys(ctx, tbl)
	}
	// Only compare after every source range was scanned successfully. A failed
	// or cancelled scan can never turn unvisited rows into delete candidates.
	if err := seen.flush(); err != nil {
		return err
	}
	batch := map[string][]externalsource.Column{}
	bytesUsed, gone, fresh := 0, 0, 0
	flush := func(deleted bool) error {
		var err error
		if deleted {
			err = r.sendDeletes(ctx, t, batch)
		} else {
			err = r.sendNew(ctx, t, batch)
		}
		batch = map[string][]externalsource.Column{}
		bytesUsed = 0
		return err
	}
	err = cache.each(ctx, func(key string, cols []externalsource.Column) error {
		if !inScannedRange(cols) {
			return nil
		}
		_, exists, err := seen.get(key)
		if err != nil || exists {
			return err
		}
		_, keyCols, err := keyOf(tbl, cols)
		if err != nil {
			return err
		}
		batch[key] = keyCols
		bytesUsed += bindingRowBytes(keyCols) + len(key)
		gone++
		if len(batch) >= min(r.cfg.BatchRows, 500) || bytesUsed >= bindingBatchBytes {
			return flush(true)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := flush(true); err != nil {
		return err
	}
	err = seen.each(ctx, func(key string, cols []externalsource.Column) error {
		_, exists, err := cache.get(key)
		if err != nil || exists {
			return err
		}
		batch[key] = cols
		bytesUsed += bindingRowBytes(cols) + len(key)
		fresh++
		if len(batch) >= min(r.cfg.BatchRows, 500) || bytesUsed >= bindingBatchBytes {
			return flush(false)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := flush(false); err != nil {
		return err
	}
	log.Info("watermark View capture compared base keys on disk", zap.String("table", tbl.Source), zap.Bool("summed", summed), zap.Int("vanished", gone), zap.Int("new", fresh))
	return nil
}

// A bounded batch of keys may still select very wide rows. Consume the
// existing multi-key queries into byte-bounded writes instead of retaining
// every full result until all queries finish.
func (r *runner) sendDiskNew(ctx context.Context, t *state, fresh map[string][]externalsource.Column) error {
	keys := make([]string, 0, len(fresh))
	for key := range fresh {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	keyTable := *t.Table
	keyTable.MarkIndex = ""
	var batch []externalsource.RowChange
	bytesUsed, count := 0, 0
	flush := func() error {
		err := r.apply(ctx, batch, nil)
		batch, bytesUsed = nil, 0
		return err
	}
	for from := 0; from < len(keys); from += confirmBatch {
		where, args := r.keysWhere(t.Table, fresh, keys[from:min(from+confirmBatch, len(keys))])
		err := r.d.Read(ctx, &keyTable, nil, nil, where, args, func(cols []externalsource.Column, _ string) error {
			count++
			batch = append(batch, externalsource.RowChange{SourceTable: t.Table.Source, Op: externalsource.OpInsert, After: cols})
			bytesUsed += bindingRowBytes(cols)
			if len(batch) >= r.cfg.BatchRows || bytesUsed >= bindingBatchBytes {
				return flush()
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	if err := flush(); err != nil {
		return err
	}
	log.Info("watermark View capture inserts the base rows the windows did not read", zap.String("table", t.Table.Source), zap.Int("rows", count))
	return nil
}
