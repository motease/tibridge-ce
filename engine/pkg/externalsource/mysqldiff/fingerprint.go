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

package mysqldiff

import (
	"context"
	"fmt"
	"math/big"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/meta/model"
)

// MySQL writes the canonical text of a row (tablediff.Fingerprinter) with
// the functions TiDB has, and hashes the strings as utf8mb4. TIMESTAMP
// values depend on the time zone of the session and are compared row by
// row.

// canonicalKinds are the MySQL types that write the canonical text of a
// kind.
var canonicalKinds = map[tablediff.CanonicalKind][]string{
	tablediff.CanonicalInteger:          {"tinyint", "smallint", "mediumint", "int", "bigint", "decimal"},
	tablediff.CanonicalDecimal:          {"decimal"},
	tablediff.CanonicalChar:             {"char"},
	tablediff.CanonicalString:           {"char", "varchar", "tinytext", "text", "mediumtext", "longtext"},
	tablediff.CanonicalDatetime:         {"datetime"},
	tablediff.CanonicalDatetimeFraction: {"datetime"},
	tablediff.CanonicalDate:             {"date"},
	tablediff.CanonicalBinary:           {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"},
}

// canonical returns the canonical text of a column for its target column.
func canonical(c *mysqlbinlog.Column, target *model.ColumnInfo) (string, bool) {
	kind := tablediff.CanonicalKindOf(target)
	match := false
	for _, typ := range canonicalKinds[kind] {
		match = match || c.DataType == typ
	}
	switch {
	case !match:
		return "", false
	case kind == tablediff.CanonicalInteger && c.DataType == "decimal" && c.Scale != 0,
		kind == tablediff.CanonicalDecimal && c.Scale == 0:
		return "", false
	}
	x := quoteIdent(c.Name)
	if kind == tablediff.CanonicalChar || kind == tablediff.CanonicalString {
		x = "CONVERT(" + x + " USING utf8mb4)"
	}
	return tablediff.MySQLCanonical(x, kind)
}

// RowText returns the canonical text of the rows of t.
func (s *session) RowText(_ context.Context, t *tablediff.Table, targets []*model.ColumnInfo) (string, string, error) {
	parts := make([]string, len(t.Columns))
	for i, col := range t.Columns {
		c := col.Info.(*mysqlbinlog.Column)
		expr, ok := canonical(c, targets[i])
		if !ok {
			return "", fmt.Sprintf("column %s of type %s", c.Name, c.ColumnType), nil
		}
		parts[i] = expr
	}
	return tablediff.JoinCanonical(parts), "", nil
}

// RowSums sums the MD5 of text by range of the key.
func (s *session) RowSums(ctx context.Context, t *tablediff.Table, text, base, width string, lo, hi *big.Int,
) ([]tablediff.KeySum, error) {
	rows, err := s.conn.QueryContext(ctx, tablediff.TiDBFingerprintSQL(quoteIdent(t.Columns[t.Key[0]].Name), quotedTable(t),
		text, base, width, lo, hi))
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	sums, err := tablediff.ScanKeySums(rows)
	return sums, errors.WrapError(errors.ErrMySQLQueryError, err)
}
