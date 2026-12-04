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

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// With Options.Fingerprint, a table keyed by one NUMBER column is compared
// whole by fingerprints first: Oracle and TiDB each write every row as the
// same canonical text, take its MD5 and sum two 60-bit slices of it by
// range of the key (tablediff.SumRanges), one read of the table each with
// nothing sent but the sums; only the ranges whose sums differ are read row
// by row. The canonical text of a value is the text both databases write
// for it alike: numbers without trailing zeros (as TO_CHAR TM9), strings as
// they are, DATE and TIMESTAMP to the microsecond, RAW in hex, NULL as
// CHR(30), the values joined by CHR(31). A table with a column of another
// type, a database character set other than AL32UTF8, or rows whose text
// may exceed the 4000 bytes of a VARCHAR2 is compared row by row. The sums
// only skip the ranges that are equal: a value that both databases write
// differently makes its range differ, and the rows decide.

// fingerprintMaxBytes bounds the canonical text of a row, a VARCHAR2 of SQL.
const fingerprintMaxBytes = 4000

// fingerprint is the canonical text of the rows of a table in Oracle and in
// TiDB.
type fingerprint struct {
	oracle, tidb string
}

// oracleColumnBytes returns the bytes of the values of the columns of an
// Oracle table.
func oracleColumnBytes(ctx context.Context, conn *sql.Conn, owner, name string) (map[string]int64, error) {
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_LENGTH FROM ALL_TAB_COLS
 WHERE OWNER = :1 AND TABLE_NAME = :2`, owner, name)
	if err != nil {
		return nil, oracleError(err, "describe "+owner+"."+name)
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var c string
		var n int64
		if err := rows.Scan(&c, &n); err != nil {
			return nil, oracleError(err, "describe "+owner+"."+name)
		}
		out[c] = n
	}
	return out, oracleError(rows.Err(), "describe "+owner+"."+name)
}

// canonical returns the canonical texts of the values of a column in
// Oracle and TiDB, with the most bytes of the text; ok is false for a type
// without one.
func (c *column) canonical() (oracle, tidb string, bytes int64, ok bool) {
	o := quoteOracle(c.source)
	d := common.QuoteName(c.target.Name.O)
	typ := strings.ToUpper(c.oracleType)
	tp := c.target.GetType()
	switch {
	case typ == "NUMBER" || typ == "INTEGER":
		switch tp {
		case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
			return "TO_CHAR(" + o + ", 'TM9')", "CAST(" + d + " AS CHAR)", 41, true
		case mysql.TypeNewDecimal:
			if c.target.GetDecimal() == 0 {
				return "TO_CHAR(" + o + ", 'TM9')", "CAST(" + d + " AS CHAR)", 41, true
			}
			// TM9 writes no trailing zeros and no zero before the point
			x := "TRIM(TRAILING '.' FROM TRIM(TRAILING '0' FROM CAST(" + d + " AS CHAR)))"
			return "TO_CHAR(" + o + ", 'TM9')", "CASE WHEN " + x + " LIKE '0.%' THEN SUBSTRING(" + x + ", 2) " +
				"WHEN " + x + " LIKE '-0.%' THEN CONCAT('-', SUBSTRING(" + x + ", 3)) ELSE " + x + " END", 68, true
		}
	case typ == "VARCHAR2" || typ == "CHAR":
		if !isTextType(tp) || c.target.GetCharset() == charset.CharsetBin {
			return "", "", 0, false
		}
		if typ == "CHAR" {
			// blank-padded in Oracle, not in TiDB
			return "RTRIM(" + o + ")", "RTRIM(" + d + ")", 0, true
		}
		return o, d, 0, true
	case typ == "DATE":
		if tp == mysql.TypeDatetime {
			return "TO_CHAR(" + o + ", 'YYYY-MM-DD HH24:MI:SS')", "DATE_FORMAT(" + d + ", '%Y-%m-%d %H:%i:%s')", 19, true
		}
	case strings.HasPrefix(typ, "TIMESTAMP") && !strings.Contains(typ, "ZONE"):
		if tp == mysql.TypeDatetime {
			// FF6 cuts the digits below a microsecond, as the applier does
			return "TO_CHAR(" + o + ", 'YYYY-MM-DD HH24:MI:SS.FF6')", "DATE_FORMAT(" + d + ", '%Y-%m-%d %H:%i:%s.%f')", 26, true
		}
	case typ == "RAW":
		if c.target.GetCharset() == charset.CharsetBin {
			return "RAWTOHEX(" + o + ")", "HEX(" + d + ")", 0, true
		}
	}
	return "", "", 0, false
}

// isTextType reports whether a TiDB column type holds text.
func isTextType(tp byte) bool {
	switch tp {
	case mysql.TypeVarchar, mysql.TypeString, mysql.TypeVarString, mysql.TypeTinyBlob, mysql.TypeBlob,
		mysql.TypeMediumBlob, mysql.TypeLongBlob:
		return true
	}
	return false
}

// fingerprintOf returns the canonical text of the rows of a table, or why
// it has none.
func (t *table) fingerprintOf(lengths map[string]int64) (*fingerprint, string) {
	var o, d []string
	total := int64(0)
	for _, c := range t.cols {
		oracle, tidb, bytes, ok := c.canonical()
		if !ok {
			return nil, fmt.Sprintf("column %s of type %s", c.source, c.oracleType)
		}
		if bytes == 0 {
			// a string is its bytes, RAW twice in hex
			bytes = lengths[c.source]
			if strings.EqualFold(c.oracleType, "RAW") {
				bytes *= 2
			}
		}
		total += bytes + 1
		o = append(o, "NVL("+oracle+", CHR(30))")
		d = append(d, "IFNULL("+tidb+", CHAR(30))")
	}
	if total > fingerprintMaxBytes {
		return nil, fmt.Sprintf("rows of up to %d bytes of text", total)
	}
	return &fingerprint{
		oracle: strings.Join(o, " || CHR(31) || "),
		tidb:   "CONCAT(" + strings.Join(d, ", CHAR(31), ") + ")",
	}, ""
}

// oracleFingerprintSQL is the sums of the MD5 of the rows by range of the key;
// md5 makes the RAW MD5 of a text.
func (t *table) oracleFingerprintSQL(f *fingerprint, md5 func(string) string, base, width string, lo, hi *big.Int) string {
	k := quoteOracle(t.cols[t.keys[0]].source)
	slice := func(from int) string {
		return fmt.Sprintf("TO_CHAR(SUM(TO_NUMBER(SUBSTR(H_, %d, 15), 'XXXXXXXXXXXXXXX')), 'TM9')", from)
	}
	bucket := "FLOOR((K_ - " + base + ") / " + width + ")"
	return "SELECT " + bucket + ", COUNT(*), " + slice(1) + ", " + slice(16) + " FROM (SELECT " + k + " K_, RAWTOHEX(" +
		md5(f.oracle) + ") H_ FROM " + t.oracleObject() + tablediff.KeyRangeWhere(k, lo, hi) + ") GROUP BY " + bucket
}

// tidbFingerprintSQL is the sums of the MD5 of the target rows.
func (t *table) tidbFingerprintSQL(f *fingerprint, base, width string, lo, hi *big.Int) string {
	k := common.QuoteName(t.cols[t.keys[0]].target.Name.O)
	slice := func(from int) string {
		return fmt.Sprintf("CAST(SUM(CAST(CONV(SUBSTR(h_, %d, 15), 16, 10) AS UNSIGNED)) AS CHAR)", from)
	}
	return "SELECT FLOOR((k_ - " + base + ") / " + width + "), COUNT(*), " + slice(1) + ", " + slice(16) +
		" FROM (SELECT " + k + " k_, MD5(" + f.tidb + ") h_ FROM " + t.targetName() + tablediff.KeyRangeWhere(k, lo, hi) +
		") x GROUP BY 1"
}

// oracleMD5 returns how the Oracle server makes the RAW MD5 of a text:
// STANDARD_HASH from 12c, DBMS_OBFUSCATION_TOOLKIT before, which auto
// does not use; none, with the reason, when its character set is not
// AL32UTF8, whose bytes TiDB hashes.
func oracleMD5(ctx context.Context, conn *sql.Conn, mode tablediff.FingerprintMode) (func(string) string, string, error) {
	var cs string
	if err := conn.QueryRowContext(ctx, "SELECT VALUE FROM NLS_DATABASE_PARAMETERS WHERE PARAMETER = 'NLS_CHARACTERSET'").
		Scan(&cs); err != nil {
		return nil, "", oracleError(err, "read the character set")
	}
	if cs != "AL32UTF8" {
		return nil, "the database character set " + cs, nil
	}
	var probe sql.NullString
	if err := conn.QueryRowContext(ctx, "SELECT RAWTOHEX(STANDARD_HASH('x', 'MD5')) FROM DUAL").Scan(&probe); err == nil {
		return func(text string) string { return "STANDARD_HASH(" + text + ", 'MD5')" }, "", nil
	}
	if mode == tablediff.FingerprintAuto {
		return nil, "Oracle before 12c, which hashes in PL/SQL, about 16 microseconds of server CPU a row (auto)", nil
	}
	log.Warn("oracle diff fingerprints rows with DBMS_OBFUSCATION_TOOLKIT.MD5: the server has no STANDARD_HASH (before 12c), "+
		"and the package costs about 16 microseconds of server CPU a row, against 0.5 for STANDARD_HASH; "+
		"compare row by row, without --fingerprint, where that CPU matters more than the rows sent",
		zap.String("characterSet", cs))
	return func(text string) string {
		return "DBMS_OBFUSCATION_TOOLKIT.MD5(input => UTL_RAW.CAST_TO_RAW(" + text + "))"
	}, "", nil
}

// fingerprintChunks compares a table by the fingerprints of ranges of its
// key and returns the ranges whose fingerprints differ, as chunks, with the
// rows of the others; nil chunks, with the reason, when the table cannot be
// fingerprinted.
func (r *runner) fingerprintChunks(ctx context.Context, s *session, t *table) ([]chunk, int64, string, error) {
	if !t.leadSummable(t.view) {
		return nil, 0, "a key whose leading column is not an integer NUMBER", nil
	}
	if t.rng != nil || len(t.filters) > 0 {
		return nil, 0, "a range of rows (--compare-from/--compare-to), which the sums of whole ranges of keys do not bound", nil
	}
	if r.o.Fingerprint == tablediff.FingerprintAuto {
		var rows int64
		if err := retry(ctx, "rows of "+t.targetName(), nil, func() error {
			var err error
			rows, err = tablediff.TiDBTableRows(ctx, r.o.TiDB, t.schema, t.targetTable)
			return err
		}); err != nil {
			return nil, 0, "", err
		}
		if rows < tablediff.FingerprintMinRows {
			return nil, 0, fmt.Sprintf("about %d rows, which cost little to send (auto)", rows), nil
		}
	}
	var (
		f      *fingerprint
		md5    func(string) string
		reason string
	)
	err := r.withOracle(ctx, s, "fingerprint "+t.source, func(conn *sql.Conn) error {
		var err error
		if md5, reason, err = oracleMD5(ctx, conn, r.o.Fingerprint); err != nil || reason != "" {
			return err
		}
		lengths, err := oracleColumnBytes(ctx, conn, t.owner, t.name)
		if err != nil {
			return err
		}
		f, reason = t.fingerprintOf(lengths)
		return nil
	})
	if err != nil || reason != "" {
		return nil, 0, reason, err
	}
	var srcLo, srcHi, tidbLo, tidbHi string
	err = r.withOracle(ctx, s, "key bounds of "+t.source, func(conn *sql.Conn) error {
		var err error
		srcLo, srcHi, err = t.oracleKeyBounds(ctx, conn)
		return err
	})
	if err != nil {
		return nil, 0, "", err
	}
	if err := retry(ctx, "key bounds of "+t.targetName(), nil, func() error {
		var err error
		tidbLo, tidbHi, err = t.tidbKeyBounds(ctx, r.o.TiDB)
		return err
	}); err != nil {
		return nil, 0, "", err
	}
	ranges, equalRows, found, err := tablediff.SumRanges(srcLo, srcHi, tidbLo, tidbHi,
		func(base, width string, lo, hi *big.Int) (src, dst []tablediff.KeySum, err error) {
			// Both databases sum at once, each in parts of the range on
			// several sessions: the time is the hashing of the rows.
			parts := tablediff.SplitKeyRange(base, width, lo, hi, r.o.Threads)
			srcParts := make([][]tablediff.KeySum, len(parts))
			dstParts := make([][]tablediff.KeySum, len(parts))
			var g errgroup.Group
			for i, p := range parts {
				g.Go(func() error {
					sess := s
					if i > 0 {
						sess = &session{r: r, db: s.db}
						defer sess.reset()
					}
					return r.withOracle(ctx, sess, "fingerprint "+t.source, func(conn *sql.Conn) error {
						rows, err := conn.QueryContext(ctx, t.oracleFingerprintSQL(f, md5, base, width, p.Lo, p.Hi))
						if err != nil {
							return oracleError(err, "fingerprint "+t.source)
						}
						srcParts[i], err = tablediff.ScanKeySums(rows)
						return oracleError(err, "fingerprint "+t.source)
					})
				})
				g.Go(func() error {
					return retry(ctx, "fingerprint "+t.targetName(), nil, func() error {
						rows, err := r.o.TiDB.QueryContext(ctx, t.tidbFingerprintSQL(f, base, width, p.Lo, p.Hi))
						if err != nil {
							return errors.WrapError(errors.ErrMySQLQueryError, err)
						}
						dstParts[i], err = tablediff.ScanKeySums(rows)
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
