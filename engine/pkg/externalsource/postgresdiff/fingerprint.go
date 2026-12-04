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

package postgresdiff

import (
	"context"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/meta/model"
)

// PostgreSQL writes the canonical text of a row (tablediff.Fingerprinter)
// in a UTF8 database; large objects and timestamps with a time zone are
// compared row by row.

// canonical returns the canonical text of a column for its target column.
func canonical(c tablediff.Column, target *model.ColumnInfo) (string, bool) {
	info := c.Info.(*column)
	x := quoteIdent(c.Name)
	if c.LargeObject {
		return "", false
	}
	switch kind := tablediff.CanonicalKindOf(target); {
	case kind == tablediff.CanonicalInteger && (info.oid == oidInt2 || info.oid == oidInt4 || info.oid == oidInt8 || info.oid == oidNumeric):
		return x + "::text", true
	case kind == tablediff.CanonicalDecimal && info.oid == oidNumeric:
		t := x + "::text"
		// no trailing zeros, no trailing point, no zero before the point
		t1 := "CASE WHEN strpos(" + t + ", '.') > 0 THEN rtrim(rtrim(" + t + ", '0'), '.') ELSE " + t + " END"
		return "regexp_replace(" + t1 + `, '^(-?)0\.', '\1.')`, true
	case kind == tablediff.CanonicalChar && info.oid == oidBpchar:
		return "rtrim(" + x + ")", true
	case kind == tablediff.CanonicalString && (info.oid == oidVarchar || info.oid == oidText || info.oid == oidBpchar):
		return x + "::text", true
	case kind == tablediff.CanonicalDatetime && info.oid == oidTimestamp:
		return "to_char(" + x + ", 'YYYY-MM-DD HH24:MI:SS')", true
	case kind == tablediff.CanonicalDatetimeFraction && info.oid == oidTimestamp:
		return "to_char(" + x + ", 'YYYY-MM-DD HH24:MI:SS.US')", true
	case kind == tablediff.CanonicalDate && info.oid == oidDate:
		return "to_char(" + x + ", 'YYYY-MM-DD')", true
	case kind == tablediff.CanonicalBinary && info.oid == oidBytea:
		return "upper(encode(" + x + ", 'hex'))", true
	}
	return "", false
}

// RowText returns the canonical text of the rows of t.
func (s *session) RowText(ctx context.Context, t *tablediff.Table, targets []*model.ColumnInfo) (string, string, error) {
	rows, err := s.query(ctx, "SHOW server_encoding")
	if err != nil {
		return "", "", feedError(err, "read the encoding")
	}
	if enc := rows[0][0]; enc != "UTF8" {
		return "", "the database encoding " + enc, nil
	}
	parts := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		expr, ok := canonical(c, targets[i])
		if !ok {
			return "", fmt.Sprintf("column %s of type %s", c.Name, c.Type), nil
		}
		parts[i] = fmt.Sprintf("coalesce(%s, chr(%d))", expr, tablediff.FingerprintNull)
	}
	return strings.Join(parts, fmt.Sprintf(" || chr(%d) || ", tablediff.FingerprintSeparator)), "", nil
}

// RowSums sums the MD5 of text by range of the key.
func (s *session) RowSums(ctx context.Context, t *tablediff.Table, text, base, width string, lo, hi *big.Int,
) ([]tablediff.KeySum, error) {
	col := quoteIdent(t.Columns[t.Key[0]].Name)
	slice := func(from int) string {
		return fmt.Sprintf("sum(('x' || lpad(substr(h_, %d, 15), 16, '0'))::bit(64)::bigint)::text", from)
	}
	rows, err := s.query(ctx, fmt.Sprintf("SELECT floor((k_::numeric - %s) / %s)::bigint::text, count(*)::text, %s, %s "+
		"FROM (SELECT %s k_, md5(%s) h_ FROM %s%s) x GROUP BY 1",
		base, width, slice(1), slice(16), col, text, t.Info.(*relation).quoted, tablediff.KeyRangeWhere(col, lo, hi)))
	if err != nil {
		return nil, feedError(err, "fingerprint "+t.Source)
	}
	out := make([]tablediff.KeySum, 0, len(rows))
	for _, r := range rows {
		b, err1 := strconv.ParseInt(r[0], 10, 64)
		n, err2 := strconv.ParseInt(r[1], 10, 64)
		if err1 != nil || err2 != nil {
			return nil, feedError(fmt.Errorf("fingerprint row %v", r), "fingerprint "+t.Source)
		}
		out = append(out, tablediff.KeySum{Bucket: b, Rows: n, Sum: r[2], Mix: r[3]})
	}
	return out, nil
}
