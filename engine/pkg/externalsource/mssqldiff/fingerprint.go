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

package mssqldiff

import (
	"context"
	"fmt"
	"math/big"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/mssqlcdc"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/meta/model"
)

// The canonical text of a row (tablediff.Fingerprinter) is built as
// nvarchar and hashed as UTF-8, which a UTF-8 collation of SQL Server 2019
// writes; before 2019, a table with string columns has none, and the ASCII
// text of the others is hashed as varchar, of at most 8000 bytes before
// SQL Server 2016.

const utf8Collation = "Latin1_General_100_CI_AS_SC_UTF8"

// majorVersion returns the major version of the server.
func (s *session) majorVersion(ctx context.Context) (int, error) {
	var v int
	err := s.conn.QueryRowContext(ctx, "SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS INT)").Scan(&v)
	return v, errors.WrapError(errors.ErrExternalSourceFeed, err, "SQL Server: version")
}

// canonical returns the canonical text of a column as nvarchar, the most
// bytes of its ASCII text (0 for a string), and false for a type without
// one.
func canonical(c *mssqlcdc.Column, target *model.ColumnInfo) (string, int64, bool) {
	x := quoteIdent(c.Name)
	kind := tablediff.CanonicalKindOf(target)
	switch c.DataType {
	case "tinyint", "smallint", "int", "bigint":
		if kind == tablediff.CanonicalInteger {
			return "CAST(" + x + " AS NVARCHAR(40))", 40, true
		}
	case "decimal", "numeric":
		v := "CAST(" + x + " AS NVARCHAR(50))"
		switch {
		case kind == tablediff.CanonicalInteger && c.Scale == 0:
			return v, 50, true
		case kind == tablediff.CanonicalDecimal && c.Scale > 0:
			// no trailing zeros, no trailing point, no zero before the point
			t1 := "LEFT(" + v + ", LEN(" + v + ") - PATINDEX(N'%[^0]%', REVERSE(" + v + ")) + 1)"
			t2 := "CASE WHEN RIGHT(" + t1 + ", 1) = N'.' THEN LEFT(" + t1 + ", LEN(" + t1 + ") - 1) ELSE " + t1 + " END"
			return "CASE WHEN " + t2 + " LIKE N'0.%' THEN SUBSTRING(" + t2 + ", 2, 100) " +
				"WHEN " + t2 + " LIKE N'-0.%' THEN N'-' + SUBSTRING(" + t2 + ", 3, 100) ELSE " + t2 + " END", 50, true
		}
	case "char", "nchar", "varchar", "nvarchar":
		if c.MaxLength < 0 {
			return "", 0, false
		}
		switch kind {
		case tablediff.CanonicalChar:
			return "RTRIM(CAST(" + x + " AS NVARCHAR(MAX)))", 0, true
		case tablediff.CanonicalString:
			return "CAST(" + x + " AS NVARCHAR(MAX))", 0, true
		}
	case "date":
		if kind == tablediff.CanonicalDate {
			return "CONVERT(NVARCHAR(10), " + x + ", 23)", 10, true
		}
	case "datetime", "smalldatetime", "datetime2":
		switch {
		case kind == tablediff.CanonicalDatetime:
			return "CONVERT(NVARCHAR(19), " + x + ", 120)", 19, true
		case kind == tablediff.CanonicalDatetimeFraction && c.DataType == "datetime":
			// the three digits datetime writes, as the applier reads them
			return "CONVERT(NVARCHAR(23), " + x + ", 121) + N'000'", 26, true
		case kind == tablediff.CanonicalDatetimeFraction && c.DataType == "datetime2":
			// cut to the microsecond, as the applier does
			return "LEFT(CONVERT(NVARCHAR(27), CAST(" + x + " AS DATETIME2(7)), 121), 26)", 26, true
		}
	case "binary", "varbinary":
		if c.MaxLength >= 0 && kind == tablediff.CanonicalBinary {
			return "CAST(CONVERT(VARCHAR(MAX), " + x + ", 2) AS NVARCHAR(MAX))", 2 * c.MaxLength, true
		}
	}
	return "", 0, false
}

// RowText returns the canonical text of the rows of t as varchar.
func (s *session) RowText(ctx context.Context, t *tablediff.Table, targets []*model.ColumnInfo) (string, string, error) {
	version, err := s.majorVersion(ctx)
	if err != nil {
		return "", "", err
	}
	var (
		parts   []string
		hasText bool
		bytes   int64
	)
	for i, col := range t.Columns {
		c := col.Info.(*mssqlcdc.Column)
		expr, n, ok := canonical(c, targets[i])
		if !ok {
			return "", fmt.Sprintf("column %s of type %s", c.Name, displayType(c)), nil
		}
		hasText = hasText || n == 0
		bytes += n + 1
		parts = append(parts, fmt.Sprintf("ISNULL(%s, NCHAR(%d))", expr, tablediff.FingerprintNull))
	}
	text := strings.Join(parts, fmt.Sprintf(" + NCHAR(%d) + ", tablediff.FingerprintSeparator))
	switch {
	case version >= 15:
		return "CAST(CAST(" + text + " AS NVARCHAR(MAX)) COLLATE " + utf8Collation + " AS VARCHAR(MAX))", "", nil
	case hasText:
		return "", "string columns on SQL Server before 2019, which cannot write UTF-8", nil
	case version < 13 && bytes > 8000:
		return "", fmt.Sprintf("rows of up to %d bytes of text, more than HASHBYTES takes before SQL Server 2016", bytes), nil
	}
	return "CAST(" + text + " AS VARCHAR(MAX))", "", nil
}

// RowSums sums the MD5 of text by range of the key, in DECIMAL(38,0).
func (s *session) RowSums(ctx context.Context, t *tablediff.Table, text, base, width string, lo, hi *big.Int,
) ([]tablediff.KeySum, error) {
	col := quoteIdent(t.Columns[t.Key[0]].Name)
	bucket := "CAST(FLOOR((CAST(k_ AS DECIMAL(38,0)) - " + base + ") / " + width + ") AS BIGINT)"
	slice := func(from int) string {
		return fmt.Sprintf("CAST(SUM(CAST(CONVERT(BIGINT, CONVERT(VARBINARY(8), '0' + SUBSTRING(h_, %d, 15), 2)) "+
			"AS DECIMAL(38,0))) AS VARCHAR(60))", from)
	}
	rows, err := s.conn.QueryContext(ctx, "SELECT "+bucket+", COUNT_BIG(*), "+slice(1)+", "+slice(16)+
		" FROM (SELECT "+col+" k_, CONVERT(VARCHAR(32), HASHBYTES('MD5', "+text+"), 2) h_ FROM "+quotedTable(t)+
		tablediff.KeyRangeWhere(col, lo, hi)+") x GROUP BY "+bucket)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "SQL Server: fingerprint "+t.Source)
	}
	sums, err := tablediff.ScanKeySums(rows)
	return sums, errors.WrapError(errors.ErrExternalSourceFeed, err, "SQL Server: fingerprint "+t.Source)
}
