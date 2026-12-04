// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclefingerprint

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/sijms/go-ora/v2/network"
)

type hashAlgorithm string

const (
	standardSHA256 hashAlgorithm = "standard-sha256-v1"
	cryptoSHA1     hashAlgorithm = "dbms-crypto-sha1-ascii-v1"
	repairSHA1     hashAlgorithm = "repair-sha1-ascii-v1"
	repairSHA256   hashAlgorithm = "repair-sha256-ascii-v1"
)

func (a hashAlgorithm) portable() bool { return a == repairSHA1 || a == repairSHA256 }

func (a hashAlgorithm) hexLength() int {
	if a == cryptoSHA1 || a == repairSHA1 {
		return 40
	}
	return 64
}

// detectHash probes known vectors before creating state or preparing targets.
// Only a missing STANDARD_HASH allows the 11g fallback: connection errors and
// incorrect results must not silently change the persisted fingerprint format.
func detectHash(ctx context.Context, conn *sql.Conn) (hashAlgorithm, error) {
	const probe = "ticdc-fingerprint"
	var hash string
	err := conn.QueryRowContext(ctx, "SELECT RAWTOHEX(STANDARD_HASH('"+probe+"', 'SHA256')) FROM DUAL").Scan(&hash)
	if err == nil {
		want := sha256.Sum256([]byte(probe))
		if !strings.EqualFold(hash, hex.EncodeToString(want[:])) {
			return "", invalid("Oracle STANDARD_HASH did not return the expected SHA256 fingerprint")
		}
		return standardSHA256, nil
	}
	var oracleErr *network.OracleError
	if !errors.As(err, &oracleErr) || oracleErr.ErrCode != 904 {
		return "", sourceError(err)
	}
	if err := conn.QueryRowContext(ctx, "SELECT RAWTOHEX(SYS.DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW('"+probe+"'), 3)) FROM DUAL").Scan(&hash); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
			"Oracle 11g fingerprint sync requires EXECUTE on SYS.DBMS_CRYPTO and UTL_RAW for SHA1 fingerprints")
	}
	want := sha1.Sum([]byte(probe)) // Row change detection, not authentication.
	if !strings.EqualFold(hash, hex.EncodeToString(want[:])) {
		return "", invalid("Oracle DBMS_CRYPTO did not return the expected SHA1 fingerprint")
	}
	return cryptoSHA1, nil
}

// hashExpression uses fixed-width, null-tagged column hashes. Grouping bounds
// VARCHAR2 below 4000 bytes and 11g SQL RAW below 2000 bytes, even for wide rows.
func hashExpression(cols []oracleschema.Column, algorithm hashAlgorithm) (string, error) {
	if algorithm != standardSHA256 && algorithm != cryptoSHA1 && !algorithm.portable() {
		return "", invalid("unsupported Oracle fingerprint algorithm")
	}
	parts := make([]string, len(cols))
	for i, c := range cols {
		t := strings.ToUpper(c.DataType)
		switch {
		case t == "NUMBER", t == "FLOAT", t == "VARCHAR2", t == "NVARCHAR2", t == "CHAR", t == "NCHAR", t == "RAW", t == "DATE", strings.HasPrefix(t, "TIMESTAMP"):
		default:
			return "", invalid("fingerprint scan does not support column " + c.Name + " of type " + c.DataType)
		}
		q := quote(c.Name)
		hash := "RAWTOHEX(STANDARD_HASH(" + q + ", 'SHA256'))"
		if algorithm == cryptoSHA1 || algorithm.portable() {
			var err error
			hash, err = canonicalColumnHash(c, algorithm)
			if err != nil {
				return "", err
			}
		}
		parts[i] = nullTaggedHash(q, hash, algorithm)
	}
	if len(parts) == 0 {
		return "", invalid("fingerprint source has no replicated columns")
	}
	return groupHashes(parts, algorithm), nil
}

func nullTaggedHash(value, hash string, algorithm hashAlgorithm) string {
	return "CASE WHEN " + value + " IS NULL THEN 'N" + strings.Repeat("0", algorithm.hexLength()) + "' ELSE 'V'||" + hash + " END"
}

func groupHashes(parts []string, algorithm hashAlgorithm) string {
	for {
		var grouped []string
		for i := 0; i < len(parts); i += 30 {
			joined := strings.Join(parts[i:min(i+30, len(parts))], "||")
			if algorithm.hexLength() == 40 {
				grouped = append(grouped, "RAWTOHEX(SYS.DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW("+joined+"), 3))")
			} else {
				grouped = append(grouped, "RAWTOHEX(STANDARD_HASH("+joined+", 'SHA256'))")
			}
		}
		if len(grouped) == 1 {
			return grouped[0]
		}
		parts = grouped
	}
}

func canonicalColumnHash(c oracleschema.Column, algorithm hashAlgorithm) (string, error) {
	q, typ := quote(c.Name), strings.ToUpper(c.DataType)
	hashRaw := func(raw string) string {
		if algorithm.hexLength() == 40 {
			return "RAWTOHEX(SYS.DBMS_CRYPTO.HASH(" + raw + ", 3))"
		}
		return "RAWTOHEX(STANDARD_HASH(" + raw + ", 'SHA256'))"
	}
	switch {
	case typ == "VARCHAR2" || typ == "NVARCHAR2" || typ == "CHAR" || typ == "NCHAR":
		// Oracle exposes an untyped NULL View expression as nullable CHAR(0).
		// Its outer null tag is sufficient; no character chunks exist to hash.
		if c.Nullable && c.CharLength == 0 && c.DataLength == 0 {
			return "NULL", nil
		}
		if c.CharLength < 1 || c.CharLength > 32767 {
			return "", invalid("fingerprint text column needs a bounded character length: " + c.Name)
		}
		// SUBSTR4 keeps supplementary Unicode characters whole. ASCIISTR
		// escapes non-ASCII UTF-16 units and literal backslashes without a
		// lossy intermediate conversion to the database charset. At most
		// 200 codepoints expand to 2000 ASCII bytes (two \hhhh units each).
		var chunks []string
		for offset := int64(1); offset <= c.CharLength; offset += 200 {
			part := fmt.Sprintf("SUBSTR4(%s, %d, 200)", q, offset)
			chunks = append(chunks, nullTaggedHash(part, hashRaw("UTL_RAW.CAST_TO_RAW(ASCIISTR("+part+"))"), algorithm))
		}
		return groupHashes(chunks, algorithm), nil
	case typ == "RAW":
		return hashRaw(q), nil
	case typ == "NUMBER" || typ == "FLOAT":
		q = "TO_CHAR(" + q + ", 'TM9', 'NLS_NUMERIC_CHARACTERS=''.,''')"
	case typ == "DATE":
		q = "TO_CHAR(" + q + ", 'SYYYY-MM-DD HH24:MI:SS')"
		if algorithm.portable() {
			q = "TO_CHAR(" + quote(c.Name) + ", 'YYYY-MM-DD HH24:MI:SS AD', 'NLS_DATE_LANGUAGE=AMERICAN')"
		}
	case strings.HasPrefix(typ, "TIMESTAMP"):
		if algorithm.portable() && (strings.Contains(typ, "ZONE") || c.Scale > 6) {
			return "", invalid("fingerprint repair requires timestamps without a time zone and precision at most 6: " + c.Name)
		}
		format := "SYYYY-MM-DD HH24:MI:SS.FF9"
		if algorithm.portable() {
			format = "YYYY-MM-DD HH24:MI:SS.FF6 AD"
		}
		if strings.Contains(typ, "WITH TIME ZONE") {
			format += " TZH:TZM TZR TZD"
		}
		q = "TO_CHAR(" + q + ", '" + format + "', 'NLS_DATE_LANGUAGE=AMERICAN')"
	default:
		return "", invalid("unsupported Oracle 11g fingerprint column type " + typ)
	}
	return hashRaw("UTL_RAW.CAST_TO_RAW(" + q + ")"), nil
}
