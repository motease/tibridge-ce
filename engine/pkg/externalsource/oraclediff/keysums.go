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
	"math/big"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
)

// A table whose key is one NUMBER column compares its keys by the sums of
// ranges first, as tablediff does (tablediff/keysums.go). The dictionary
// names NUMBER without its scale: a target key of an integer type, or a
// DECIMAL without fraction digits, tells that the keys are integers.

// summable reports whether the keys of a table can be summed: its key is
// one column whose values sum (leadSummable).
func (t *table) summable(view bool) bool {
	return len(t.keys) == 1 && t.rng == nil && len(t.filters) == 0 && t.leadSummable(view)
}

// leadSummable reports whether the leading key column holds integers that
// sum, by whose ranges the rows of a table are fingerprinted, its whole
// key compared within each range.
func (t *table) leadSummable(view bool) bool {
	if view || len(t.keys) == 0 {
		return false
	}
	c := t.cols[t.keys[0]]
	switch strings.ToUpper(c.oracleType) {
	case "NUMBER", "INTEGER":
	default:
		return false
	}
	tp := c.target.GetType()
	return tablediff.TiDBKeyNumeric(tp) && (tp != mysql.TypeNewDecimal || c.target.GetDecimal() == 0)
}

func (t *table) oracleKeyBounds(ctx context.Context, conn *sql.Conn) (string, string, error) {
	col := quoteOracle(t.cols[t.keys[0]].source)
	var lo, hi sql.NullString
	// apart, each is a probe of an end of the key index
	from := " FROM " + t.oracleObject() + ")"
	err := conn.QueryRowContext(ctx, "SELECT TO_CHAR((SELECT MIN("+col+")"+from+", 'TM9'), "+
		"TO_CHAR((SELECT MAX("+col+")"+from+", 'TM9') FROM DUAL").Scan(&lo, &hi)
	return lo.String, hi.String, oracleError(err, "key bounds of "+t.source)
}

func (t *table) oracleKeySums(ctx context.Context, conn *sql.Conn, base, width string, lo, hi *big.Int) ([]tablediff.KeySum, error) {
	k := quoteOracle(t.cols[t.keys[0]].source)
	bucket := "FLOOR((" + k + " - " + base + ") / " + width + ")"
	rows, err := conn.QueryContext(ctx, fmt.Sprintf("SELECT %s, COUNT(*), TO_CHAR(SUM(%s), 'TM9'), "+
		"TO_CHAR(SUM(MOD(%s, %d) * MOD(%s, %d)), 'TM9') FROM %s%s GROUP BY %s",
		bucket, k, k, tablediff.KeyMixPrime1, k, tablediff.KeyMixPrime2, t.oracleObject(),
		tablediff.KeyRangeWhere(k, lo, hi), bucket))
	if err != nil {
		return nil, oracleError(err, "key sums of "+t.source)
	}
	sums, err := tablediff.ScanKeySums(rows)
	return sums, oracleError(err, "key sums of "+t.source)
}

func (t *table) tidbKeyBounds(ctx context.Context, db *sql.DB) (string, string, error) {
	col := common.QuoteName(t.cols[t.keys[0]].target.Name.O)
	var lo, hi sql.NullString
	err := db.QueryRowContext(ctx, "SELECT CAST(MIN("+col+") AS CHAR), CAST(MAX("+col+") AS CHAR) FROM "+t.targetName()).
		Scan(&lo, &hi)
	return lo.String, hi.String, errors.WrapError(errors.ErrMySQLQueryError, err)
}

func (t *table) tidbKeySums(ctx context.Context, db *sql.DB, base, width string, lo, hi *big.Int) ([]tablediff.KeySum, error) {
	col := common.QuoteName(t.cols[t.keys[0]].target.Name.O)
	rows, err := db.QueryContext(ctx, tablediff.TiDBKeySumsSQL(col, t.targetName(), base, width, tablediff.KeyRangeWhere(col, lo, hi)))
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	sums, err := tablediff.ScanKeySums(rows)
	return sums, errors.WrapError(errors.ErrMySQLQueryError, err)
}

// keySumChunks returns the ranges of the keys whose sums differ, as chunks,
// with the rows of the ranges that are equal; nil chunks when the keys of
// the table cannot be summed.
func (r *runner) keySumChunks(ctx context.Context, s *session, t *table, view bool) ([]chunk, int64, error) {
	if !t.summable(view) {
		return nil, 0, nil
	}
	var srcLo, srcHi, tidbLo, tidbHi string
	err := r.withOracle(ctx, s, "key bounds of "+t.source, func(conn *sql.Conn) error {
		var err error
		srcLo, srcHi, err = t.oracleKeyBounds(ctx, conn)
		return err
	})
	if err != nil {
		return nil, 0, err
	}
	if err := retry(ctx, "key bounds of "+t.targetName(), nil, func() error {
		var err error
		tidbLo, tidbHi, err = t.tidbKeyBounds(ctx, r.o.TiDB)
		return err
	}); err != nil {
		return nil, 0, err
	}
	ranges, equalRows, found, err := tablediff.SumRanges(srcLo, srcHi, tidbLo, tidbHi,
		func(base, width string, lo, hi *big.Int) (src, dst []tablediff.KeySum, err error) {
			err = r.withOracle(ctx, s, "key sums of "+t.source, func(conn *sql.Conn) error {
				var err error
				src, err = t.oracleKeySums(ctx, conn, base, width, lo, hi)
				return err
			})
			if err != nil {
				return nil, nil, err
			}
			err = retry(ctx, "key sums of "+t.targetName(), nil, func() error {
				var err error
				dst, err = t.tidbKeySums(ctx, r.o.TiDB, base, width, lo, hi)
				return err
			})
			return src, dst, err
		})
	if err != nil || !found {
		return []chunk{}, 0, err
	}
	out, err := t.rangeChunks(ranges)
	return out, equalRows, err
}

// rangeChunks converts ranges of the key to chunks.
func (t *table) rangeChunks(ranges []tablediff.KeyRange) ([]chunk, error) {
	lead := t.cols[t.keys[0]]
	bound := func(v *big.Int) (*types.Datum, error) {
		if v == nil {
			return nil, nil
		}
		d, _, err := lead.oracleDatum(t.oracleConv, externalsource.Column{Name: lead.source, Value: v.String()})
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
