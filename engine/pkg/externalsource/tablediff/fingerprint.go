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
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"golang.org/x/sync/errgroup"
)

// With Options.Fingerprint, a table keyed by one numeric column is compared
// whole by fingerprints first: both databases write every row as the same
// canonical text, take its MD5 and sum two 60-bit slices of it by range of
// the key (SumRanges), one read of the table each that sends only the sums;
// only the ranges whose sums differ are read row by row. The canonical text
// is that of the target column type (TiDBCanonical), which the source
// writes alike for its own types (Fingerprinter). A source, column type or
// row length without one leaves the table to the row comparison, which the
// result tells. The sums only skip ranges that are equal: a value written
// differently makes its range differ, and the rows decide.

// FingerprintMode is when the comparison of a table read whole uses
// fingerprints: never, always where the table allows it, or where it also
// pays (auto): not for a table of fewer than FingerprintMinRows rows, which
// costs little to send, nor where the source hashes slowly (Oracle before
// 12c).
type FingerprintMode string

// The modes of --fingerprint.
const (
	FingerprintOff  FingerprintMode = "off"
	FingerprintAuto FingerprintMode = "auto"
	FingerprintOn   FingerprintMode = "on"
)

// FingerprintMinRows is the fewest rows, as the statistics of TiDB count
// them, of a table that auto fingerprints: TiDB hashes a row in about 5
// microseconds, on its servers, so on a local network a smaller table is
// compared as fast row by row, and the rows sent and converted are what
// fingerprints save.
const FingerprintMinRows = 1000000

// ParseFingerprintMode reads a --fingerprint flag.
func ParseFingerprintMode(s string) (FingerprintMode, error) {
	switch m := FingerprintMode(s); m {
	case FingerprintOff, FingerprintAuto, FingerprintOn:
		return m, nil
	}
	return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--fingerprint must be auto, on or off")
}

// TiDBTableRows returns the rows of a TiDB table as its statistics count
// them.
func TiDBTableRows(ctx context.Context, db *sql.DB, schema, table string) (int64, error) {
	var rows sql.NullInt64
	err := db.QueryRowContext(ctx, "SELECT TABLE_ROWS FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
		schema, table).Scan(&rows)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	return rows.Int64, errors.WrapError(errors.ErrMySQLQueryError, err)
}

// Fingerprinter is a Session that writes the rows of a table as canonical
// text and sums their MD5 by range of the key.
type Fingerprinter interface {
	KeySummer
	// RowText returns the canonical text of the rows of t, whose columns
	// feed the target columns targets, or why it has none.
	RowText(ctx context.Context, t *Table, targets []*model.ColumnInfo) (text, reason string, err error)
	// RowSums sums the MD5 of text, as two 60-bit slices of its 32 hex
	// digits, by range FLOOR((key - base) / width) of the keys from lo up
	// to hi, each nil when open.
	RowSums(ctx context.Context, t *Table, text, base, width string, lo, hi *big.Int) ([]KeySum, error)
}

// Canonical text of a value, by target column type: an integer in decimal
// digits; a decimal with fraction digits without trailing zeros, without a
// trailing point and without a zero before the point (as TO_CHAR TM9
// writes it); a string as it is, CHAR without trailing blanks; DATETIME as
// YYYY-MM-DD HH:MM:SS, with six fraction digits when the column keeps any;
// DATE as YYYY-MM-DD; binary values in upper-case hex. NULL is the byte 30,
// and the values of a row are joined by the byte 31.
const (
	FingerprintNull      = 30
	FingerprintSeparator = 31
)

// CanonicalKind is the canonical text a target column type takes.
type CanonicalKind int

// The kinds of canonical text.
const (
	CanonicalNone CanonicalKind = iota
	// CanonicalInteger is decimal digits, as of an integer or a decimal
	// without fraction digits.
	CanonicalInteger
	// CanonicalDecimal is a decimal with fraction digits, as TM9 writes it.
	CanonicalDecimal
	// CanonicalChar is a string without trailing blanks, CanonicalString a
	// string as it is.
	CanonicalChar
	CanonicalString
	// CanonicalDatetime is YYYY-MM-DD HH:MM:SS, CanonicalDatetimeFraction
	// that and six fraction digits, CanonicalDate YYYY-MM-DD.
	CanonicalDatetime
	CanonicalDatetimeFraction
	CanonicalDate
	// CanonicalBinary is upper-case hex.
	CanonicalBinary
)

// CanonicalKindOf returns the canonical text a target column takes.
func CanonicalKindOf(c *model.ColumnInfo) CanonicalKind {
	switch tp := c.GetType(); {
	case tp == mysql.TypeTiny || tp == mysql.TypeShort || tp == mysql.TypeInt24 || tp == mysql.TypeLong || tp == mysql.TypeLonglong:
		return CanonicalInteger
	case tp == mysql.TypeNewDecimal && c.GetDecimal() == 0:
		return CanonicalInteger
	case tp == mysql.TypeNewDecimal:
		return CanonicalDecimal
	case tp == mysql.TypeString || tp == mysql.TypeVarchar || tp == mysql.TypeVarString || tp == mysql.TypeTinyBlob ||
		tp == mysql.TypeBlob || tp == mysql.TypeMediumBlob || tp == mysql.TypeLongBlob:
		// every type but strings has the binary character set too
		switch {
		case c.GetCharset() == charset.CharsetBin:
			return CanonicalBinary
		case tp == mysql.TypeString:
			return CanonicalChar
		}
		return CanonicalString
	case tp == mysql.TypeDatetime && c.GetDecimal() == 0:
		return CanonicalDatetime
	case tp == mysql.TypeDatetime:
		return CanonicalDatetimeFraction
	case tp == mysql.TypeDate:
		return CanonicalDate
	}
	return CanonicalNone
}

// TiDBCanonical returns the canonical text of the values of a target
// column, false for a type without one.
func TiDBCanonical(c *model.ColumnInfo) (string, bool) {
	return MySQLCanonical("`"+strings.ReplaceAll(c.Name.O, "`", "``")+"`", CanonicalKindOf(c))
}

// MySQLCanonical returns the canonical text of the values of a column of a
// kind in MySQL or TiDB, false for CanonicalNone.
func MySQLCanonical(d string, kind CanonicalKind) (string, bool) {
	switch kind {
	case CanonicalInteger:
		return "CAST(" + d + " AS CHAR)", true
	case CanonicalDecimal:
		x := "TRIM(TRAILING '.' FROM TRIM(TRAILING '0' FROM CAST(" + d + " AS CHAR)))"
		return "CASE WHEN " + x + " LIKE '0.%' THEN SUBSTRING(" + x + ", 2) " +
			"WHEN " + x + " LIKE '-0.%' THEN CONCAT('-', SUBSTRING(" + x + ", 3)) ELSE " + x + " END", true
	case CanonicalChar:
		return "RTRIM(" + d + ")", true
	case CanonicalString:
		return d, true
	case CanonicalDatetime:
		return "DATE_FORMAT(" + d + ", '%Y-%m-%d %H:%i:%s')", true
	case CanonicalDatetimeFraction:
		return "DATE_FORMAT(" + d + ", '%Y-%m-%d %H:%i:%s.%f')", true
	case CanonicalDate:
		return "DATE_FORMAT(" + d + ", '%Y-%m-%d')", true
	case CanonicalBinary:
		return "HEX(" + d + ")", true
	}
	return "", false
}

// JoinCanonical joins the canonical texts of the values of a row with
// CONCAT, as MySQL and TiDB do.
func JoinCanonical(parts []string) string {
	wrapped := make([]string, len(parts))
	for i, p := range parts {
		wrapped[i] = fmt.Sprintf("IFNULL(%s, CHAR(%d))", p, FingerprintNull)
	}
	return "CONCAT(" + strings.Join(wrapped, fmt.Sprintf(", CHAR(%d), ", FingerprintSeparator)) + ")"
}

// TiDBFingerprintSQL sums the MD5 of the canonical text of the rows of a
// MySQL-compatible table by range of the key column key.
func TiDBFingerprintSQL(key, table, text, base, width string, lo, hi *big.Int) string {
	slice := func(from int) string {
		return fmt.Sprintf("CAST(SUM(CAST(CONV(SUBSTR(h_, %d, 15), 16, 10) AS UNSIGNED)) AS CHAR)", from)
	}
	return "SELECT FLOOR((k_ - " + base + ") / " + width + "), COUNT(*), " + slice(1) + ", " + slice(16) +
		" FROM (SELECT " + key + " k_, MD5(" + text + ") h_ FROM " + table + KeyRangeWhere(key, lo, hi) + ") x GROUP BY 1"
}

// SplitKeyRange splits the ranges FLOOR((key - base) / width) of the keys
// from lo up to hi, each nil when open, into up to n parts at range bounds,
// so that the sums of the parts are those of the whole.
func SplitKeyRange(base, width string, lo, hi *big.Int, n int) []KeyRange {
	b, _ := new(big.Int).SetString(base, 10)
	w, _ := new(big.Int).SetString(width, 10)
	if n <= 1 || b == nil || w == nil || w.Sign() <= 0 {
		return []KeyRange{{Lo: lo, Hi: hi}}
	}
	// the ranges of a level are at most keyBuckets
	per := int64((keyBuckets + n - 1) / n)
	parts := make([]KeyRange, 0, n)
	prev := lo
	for i := 1; i < n; i++ {
		at := new(big.Int).Mul(big.NewInt(per*int64(i)), w)
		at.Add(at, b)
		if (prev != nil && at.Cmp(prev) <= 0) || (hi != nil && at.Cmp(hi) >= 0) {
			continue
		}
		parts = append(parts, KeyRange{Lo: prev, Hi: at})
		prev = at
	}
	return append(parts, KeyRange{Lo: prev, Hi: hi})
}

// tidbRowText returns the canonical text of the target rows of a table.
func (t *table) tidbRowText() (string, string) {
	parts := make([]string, 0, len(t.cols))
	for _, c := range t.cols {
		expr, ok := TiDBCanonical(c.target)
		if !ok {
			return "", fmt.Sprintf("target column %s of type %s", c.target.Name.O, c.target.FieldType.String())
		}
		parts = append(parts, expr)
	}
	return JoinCanonical(parts), ""
}

// fingerprintChunks compares a table by the fingerprints of ranges of its
// key and returns the ranges whose fingerprints differ, as chunks, with the
// rows of the others; nil chunks, with the reason, when the table cannot be
// fingerprinted.
func (r *runner) fingerprintChunks(ctx context.Context, s *session, t *table) ([]chunk, int64, string, error) {
	// The rows are fingerprinted by ranges of the leading key column, their
	// whole keys compared within the ranges that differ.
	if r.o.Dialect != nil || t.unordered || len(t.keys) == 0 || !TiDBKeyNumeric(t.cols[t.keys[0]].target.GetType()) {
		return nil, 0, "a key whose leading column is not numeric, or a target that is not TiDB", nil
	}
	if t.rng != nil || len(t.filters) > 0 {
		return nil, 0, "a range of rows (--compare-from/--compare-to), which the sums of whole ranges of keys do not bound", nil
	}
	tidbText, reason := t.tidbRowText()
	if reason != "" {
		return nil, 0, reason, nil
	}
	if r.o.Fingerprint == FingerprintAuto {
		var rows int64
		if err := r.retry(ctx, "rows of "+t.targetName(), nil, func() error {
			var err error
			rows, err = TiDBTableRows(ctx, r.o.TiDB, t.schema, t.targetTable)
			return err
		}); err != nil {
			return nil, 0, "", err
		}
		if rows < FingerprintMinRows {
			return nil, 0, fmt.Sprintf("about %d rows, which cost little to send (auto)", rows), nil
		}
	}
	var (
		srcText, srcLo, srcHi string
		f                     Fingerprinter
	)
	err := r.withSource(ctx, s, "fingerprint "+t.source, func(sess Session) error {
		var ok bool
		if f, ok = sess.(Fingerprinter); !ok {
			reason = t.sourceName + " does not fingerprint rows"
			return nil
		}
		if !f.SummableKey(t.src) {
			reason = "a leading key column that the source does not sum"
			return nil
		}
		targets := make([]*model.ColumnInfo, len(t.cols))
		for i, c := range t.cols {
			targets[i] = c.target
		}
		var err error
		if srcText, reason, err = f.RowText(ctx, t.src, targets); err != nil || reason != "" {
			return err
		}
		srcLo, srcHi, err = f.KeyBounds(ctx, t.src)
		return err
	})
	if err != nil || reason != "" {
		return nil, 0, reason, err
	}
	var tidbLo, tidbHi string
	if err := r.retry(ctx, "key bounds of "+t.targetName(), nil, func() error {
		var err error
		tidbLo, tidbHi, err = t.tidbKeyBounds(ctx, r.o.TiDB)
		return err
	}); err != nil {
		return nil, 0, "", err
	}
	key := t.keyExpr(t.cols[t.keys[0]])
	ranges, equalRows, found, err := SumRanges(srcLo, srcHi, tidbLo, tidbHi,
		func(base, width string, lo, hi *big.Int) (src, dst []KeySum, err error) {
			// Both databases sum at once, each in parts of the range on
			// several sessions: the time is the hashing of the rows in the
			// databases.
			parts := SplitKeyRange(base, width, lo, hi, r.o.Threads)
			srcParts := make([][]KeySum, len(parts))
			dstParts := make([][]KeySum, len(parts))
			var g errgroup.Group
			for i, p := range parts {
				g.Go(func() error {
					sess := s
					if i > 0 {
						sess = &session{r: r}
						defer sess.reset()
					}
					return r.withSource(ctx, sess, "fingerprint "+t.source, func(src Session) error {
						var err error
						srcParts[i], err = src.(Fingerprinter).RowSums(ctx, t.src, srcText, base, width, p.Lo, p.Hi)
						return err
					})
				})
				g.Go(func() error {
					return r.retry(ctx, "fingerprint "+t.targetName(), nil, func() error {
						rows, err := r.o.TiDB.QueryContext(ctx, TiDBFingerprintSQL(key, t.targetName(), tidbText, base, width, p.Lo, p.Hi))
						if err != nil {
							return errors.WrapError(errors.ErrMySQLQueryError, err)
						}
						dstParts[i], err = ScanKeySums(rows)
						return errors.WrapError(errors.ErrMySQLQueryError, err)
					})
				})
			}
			if err := g.Wait(); err != nil {
				return nil, nil, err
			}
			for i := range parts {
				src, dst = append(src, srcParts[i]...), append(dst, dstParts[i]...)
			}
			return src, dst, nil
		})
	if err != nil {
		return nil, 0, "", err
	}
	if !found {
		return []chunk{}, 0, "", nil
	}
	out, err := t.rangeChunks(ranges)
	return out, equalRows, "", err
}
