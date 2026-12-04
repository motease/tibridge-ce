// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclefingerprint

import (
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/tidb/pkg/types"
)

// Portable hashes describe the exact values written to MySQL, with explicit
// null and column boundaries. They never hash connection-dependent encodings.
func hashBytes(value []byte, algorithm hashAlgorithm) string {
	if algorithm.hexLength() == 40 {
		h := sha1.Sum(value)
		return strings.ToUpper(hex.EncodeToString(h[:]))
	}
	h := sha256.Sum256(value)
	return strings.ToUpper(hex.EncodeToString(h[:]))
}

func hashGroups(parts []string, algorithm hashAlgorithm) string {
	for {
		var next []string
		for i := 0; i < len(parts); i += 30 {
			next = append(next, hashBytes([]byte(strings.Join(parts[i:min(i+30, len(parts))], "")), algorithm))
		}
		if len(next) == 1 {
			return next[0]
		}
		parts = next
	}
}

func asciiString(value string) string {
	var b strings.Builder
	for _, r := range value {
		if r < 128 && r != '\\' {
			b.WriteRune(r)
		} else {
			for _, unit := range utf16.Encode([]rune{r}) {
				fmt.Fprintf(&b, "\\%04X", unit)
			}
		}
	}
	return b.String()
}

func canonicalNumber(value string) (string, error) {
	var d types.MyDecimal
	if err := d.FromString([]byte(value)); err != nil {
		return "", invalid("fingerprint repair encountered an unrepresentable exact number")
	}
	value = d.String()
	if strings.Contains(value, ".") {
		value = strings.TrimRight(strings.TrimRight(value, "0"), ".")
	}
	if strings.HasPrefix(value, "0.") {
		value = value[1:]
	} else if strings.HasPrefix(value, "-0.") {
		value = "-" + value[2:]
	}
	return value, nil
}

// Normalize both source and target identities before indexing. Oracle NUMBER
// and TIMESTAMP readers use a different textual scale from MySQL drivers.
func portableValue(value string, col oracleschema.Column) (string, error) {
	switch typ := strings.ToUpper(col.DataType); {
	case typ == "NUMBER" || typ == "FLOAT":
		return canonicalNumber(value)
	case strings.HasPrefix(typ, "TIMESTAMP"):
		whole, fraction, _ := strings.Cut(value, ".")
		if len(fraction) > 9 || strings.Trim(fraction, "0123456789") != "" {
			return "", invalid("fingerprint repair encountered an invalid timestamp")
		}
		return whole + "." + fraction + strings.Repeat("0", 9-len(fraction)), nil
	case typ == "RAW":
		return strings.ToUpper(value), nil
	}
	return value, nil
}

func portableHash(cols []oracleschema.Column, values []externalsource.Column, algorithm hashAlgorithm) (string, error) {
	parts := make([]string, len(cols))
	null := "N" + strings.Repeat("0", algorithm.hexLength())
	for i, col := range cols {
		value := values[i]
		if value.Null {
			parts[i] = null
			continue
		}
		var hash string
		switch typ := strings.ToUpper(col.DataType); {
		case typ == "VARCHAR2" || typ == "NVARCHAR2" || typ == "CHAR" || typ == "NCHAR":
			if !utf8.ValidString(value.Value) {
				return "", invalid("fingerprint repair target contains invalid UTF8")
			}
			runes := []rune(value.Value)
			// Extra target bytes must not be hidden by the source column width.
			if int64(len(runes)) > col.CharLength {
				return "target-value-exceeds-source-width", nil
			}
			var chunks []string
			for offset := 0; int64(offset) < col.CharLength; offset += 200 {
				part := null
				if offset < len(runes) {
					part = "V" + hashBytes([]byte(asciiString(string(runes[offset:min(offset+200, len(runes))]))), algorithm)
				}
				chunks = append(chunks, part)
			}
			hash = hashGroups(chunks, algorithm)
		case typ == "RAW":
			bytes, err := hex.DecodeString(value.Value)
			if err != nil {
				return "", invalid("fingerprint repair target contains invalid RAW transport")
			}
			hash = hashBytes(bytes, algorithm)
		default:
			text, err := portableValue(value.Value, col)
			if err != nil {
				return "", err
			}
			if strings.HasPrefix(typ, "TIMESTAMP") {
				text = text[:len(text)-3] // Exact source precision was admitted at <= 6.
			}
			if typ == "DATE" || strings.HasPrefix(typ, "TIMESTAMP") {
				text += " AD" // MySQL cannot represent Oracle BC dates.
			}
			hash = hashBytes([]byte(text), algorithm)
		}
		parts[i] = "V" + hash
	}
	return hashGroups(parts, algorithm), nil
}
