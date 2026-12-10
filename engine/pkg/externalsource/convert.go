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

package externalsource

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"go.uber.org/zap"
)

// Converter converts textual source values to TiDB datums of the target
// column type. Conversion is strict: truncation, overflow and malformed
// values are errors instead of silently written approximations. Numbers
// are the exception unless ExactNumbers is set: decimals are rounded to the
// scale of the target column, which computed View columns such as AVG
// need, and JSON numbers to what TiDB keeps.
type Converter struct {
	Binary BinaryEncoding
	// AllowNonFiniteFloats preserves NaN and infinities for a sink whose
	// floating-point columns can represent them.
	AllowNonFiniteFloats bool
	// Location, when set, converts a time with a UTC offset, such as an
	// Oracle TIMESTAMP WITH TIME ZONE, to its wall clock in Location: the
	// sink time zone, in which the applier writes times.
	Location *time.Location
	// ExactNumbers makes a number that TiDB would round an error: a decimal
	// with more fractional digits than the target column keeps, or a JSON
	// number with more digits than a double.
	ExactNumbers bool
	// Rounded, when set, makes ExactNumbers round a decimal with more
	// fractional digits than its target column keeps instead of failing,
	// and count it: the numbers of a source that TiDB cannot always hold, as
	// an unconstrained Oracle NUMBER of 1/3, are kept as closely as TiDB can,
	// and reported. Integer digits beyond the target column still fail.
	Rounded *RoundCounter
	// RoundColumns, when non-nil, limits Rounded to these target columns.
	// Keys are case-insensitive SCHEMA.TABLE.COLUMN names. This lets a source
	// mark only columns whose declared type cannot be represented exactly,
	// while ExactNumbers remains strict for every other column.
	RoundColumns map[string]struct{}
}

// RoundCounter counts, by column, the numbers that were rounded to the scale
// of their target column (Converter.Rounded). It logs the first of each
// column, and then every count that is a power of two.
type RoundCounter struct {
	mu     sync.Mutex
	counts map[string]int64
}

// NewRoundCounter returns an empty counter.
func NewRoundCounter() *RoundCounter {
	return &RoundCounter{counts: map[string]int64{}}
}

// Add counts a value of a column that was rounded to its target type.
func (r *RoundCounter) Add(column, value, targetType string) {
	r.mu.Lock()
	r.counts[column]++
	n := r.counts[column]
	r.mu.Unlock()
	if n&(n-1) == 0 {
		log.Warn("external source rounded a number with more fractional digits than its target column keeps",
			zap.String("column", column), zap.String("targetType", targetType), zap.String("value", shortValue(value)),
			zap.Int64("rounded", n))
	}
}

// Counts returns the numbers rounded so far, by column; nil when none was.
func (r *RoundCounter) Counts() map[string]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.counts) == 0 {
		return nil
	}
	out := make(map[string]int64, len(r.counts))
	for column, n := range r.counts {
		out[column] = n
	}
	return out
}

// NewConverter creates a converter.
func NewConverter(binary BinaryEncoding) *Converter {
	if binary == "" {
		binary = BinaryBase64
	}
	return &Converter{Binary: binary}
}

// Datum converts one source column value to a datum of the target column.
func (c *Converter) Datum(col *model.ColumnInfo, v Column) (types.Datum, error) {
	return c.TableDatum("", col, v)
}

// TableDatum is Datum for a column of the target table named table, which
// names the column in the counts of Rounded.
func (c *Converter) TableDatum(table string, col *model.ColumnInfo, v Column) (types.Datum, error) {
	if v.Null {
		if mysql.HasNotNullFlag(col.GetFlag()) {
			return types.Datum{}, errors.ErrExternalSourceConvertValue.GenWithStackByArgs(
				fmt.Sprintf("column %s: source value is NULL but the target column is NOT NULL", col.Name.O))
		}
		return types.NewDatum(nil), nil
	}
	ft := &col.FieldType
	if c.Location != nil && (ft.GetType() == mysql.TypeDatetime || ft.GetType() == mysql.TypeTimestamp) {
		if t, ok := offsetTime(v.Value); ok {
			v.Value = t.In(c.Location).Format("2006-01-02 15:04:05.999999999")
		}
	}
	if v.Bits && ft.GetType() != mysql.TypeBit && len(v.Value) <= 8 {
		// the number of the bits, for a target that holds BIT as a number
		var n uint64
		for i := 0; i < len(v.Value); i++ {
			n = n<<8 | uint64(v.Value[i])
		}
		v.Value, v.Bits = strconv.FormatUint(n, 10), false
	}
	switch ft.GetType() {
	case mysql.TypeDate, mysql.TypeDatetime, mysql.TypeTimestamp:
		text := NormalizeSourceTime(v.Value)
		if losesTimePrecision(text, ft.GetType(), ft.GetDecimal()) {
			return types.Datum{}, errors.ErrExternalSourceConvertValue.GenWithStackByArgs(
				fmt.Sprintf("column %s: %s has more precision than %s keeps", col.Name.O, v.Value, ft.String()))
		}
		t, err := types.ParseTime(types.StrictContext, text, ft.GetType(), ft.GetDecimal())
		if err != nil {
			return types.Datum{}, errors.WrapError(errors.ErrExternalSourceConvertValue, err,
				fmt.Sprintf("column %s: parse time", col.Name.O))
		}
		return types.NewTimeDatum(t), nil
	case mysql.TypeFloat:
		// TiDB compares the double nearest to the text with the largest
		// float, and so rejects the shortest text of the largest float.
		if ft.GetDecimal() == types.UnspecifiedLength && !mysql.HasUnsignedFlag(ft.GetFlag()) {
			f, err := strconv.ParseFloat(strings.TrimSpace(v.Value), 32)
			if err != nil || !c.AllowNonFiniteFloats && (math.IsNaN(f) || math.IsInf(f, 0)) {
				return types.Datum{}, errors.ErrExternalSourceConvertValue.GenWithStackByArgs(
					fmt.Sprintf("column %s: %s is not a value of %s", col.Name.O, shortValue(v.Value), ft.String()))
			}
			return types.NewFloat32Datum(float32(f)), nil
		}
	case mysql.TypeDouble:
		if c.AllowNonFiniteFloats {
			f, err := strconv.ParseFloat(strings.TrimSpace(v.Value), 64)
			if err == nil && (math.IsNaN(f) || math.IsInf(f, 0)) {
				return types.NewFloat64Datum(f), nil
			}
		}
	case mysql.TypeNewDecimal:
		if !decimalText(v.Value) {
			return types.Datum{}, errors.ErrExternalSourceConvertValue.GenWithStackByArgs(
				fmt.Sprintf("column %s: %s is not numeric text for %s; correct the source column mapping or use a text target column; rounding cannot convert business text",
					col.Name.O, shortValue(v.Value), ft.String()))
		}
		if c.ExactNumbers && LosesDecimalDigits(v.Value, ft.GetDecimal()) {
			if c.Rounded == nil || !c.AllowsRounding(table, col.Name.O) {
				return types.Datum{}, errors.ErrExternalSourceConvertValue.GenWithStackByArgs(
					fmt.Sprintf("column %s: %s has more digits than %s keeps; map the column to a type that holds it, "+
						"or set round_numbers in the mapping to round such numbers to the scale of their target column",
						col.Name.O, shortValue(v.Value), ft.String()))
			}
			name := col.Name.O
			if table != "" {
				name = table + "." + name
			}
			c.Rounded.Add(name, v.Value, ft.String())
		}
	case mysql.TypeDuration:
		d, _, err := types.ParseDuration(types.StrictContext, strings.TrimSpace(v.Value), ft.GetDecimal())
		if err != nil {
			return types.Datum{}, errors.WrapError(errors.ErrExternalSourceConvertValue, err,
				fmt.Sprintf("column %s: parse duration", col.Name.O))
		}
		return types.NewDurationDatum(d), nil
	case mysql.TypeBit:
		b := []byte(v.Value)
		// Raw and Bits values are their bytes; others are encoded.
		if !v.Raw && !v.Bits {
			var err error
			if b, err = c.decodeBinary(v.Value); err != nil {
				return types.Datum{}, errors.WrapError(errors.ErrExternalSourceConvertValue, err,
					fmt.Sprintf("column %s: decode %s BIT value", col.Name.O, c.Binary))
			}
		}
		bits := ft.GetFlen()
		if bits <= 0 {
			bits = 1
		}
		// The bytes of a number, such as the eight that PostgreSQL
		// sends, may lead with zeros.
		for len(b) > 1 && b[0] == 0 {
			b = b[1:]
		}
		bytes := (bits + 7) / 8
		if len(b) > bytes || len(b) == bytes && bits%8 != 0 && b[0]>>uint(bits%8) != 0 {
			return types.Datum{}, errors.ErrExternalSourceConvertValue.GenWithStackByArgs(
				fmt.Sprintf("column %s: BIT value exceeds %d bits", col.Name.O, bits))
		}
		padded := make([]byte, bytes)
		copy(padded[bytes-len(b):], b)
		return types.NewMysqlBitDatum(types.BinaryLiteral(padded)), nil
	case mysql.TypeString, mysql.TypeVarString, mysql.TypeVarchar,
		mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeBlob:
		if isBinaryColumn(col) {
			b := []byte(v.Value)
			if !v.Raw {
				var err error
				if b, err = c.decodeBinary(v.Value); err != nil {
					return types.Datum{}, errors.WrapError(errors.ErrExternalSourceConvertValue, err,
						fmt.Sprintf("column %s: decode %s binary value", col.Name.O, c.Binary))
				}
			}
			if limit := ft.GetFlen(); limit > 0 && len(b) > limit {
				return types.Datum{}, errors.ErrExternalSourceConvertValue.GenWithStackByArgs(
					fmt.Sprintf("column %s: %d bytes exceed the target length %d", col.Name.O, len(b), limit))
			}
			return types.NewBytesDatum(b), nil
		}
	}
	src := types.NewStringDatum(v.Value)
	d, err := src.ConvertTo(types.StrictContext, ft)
	if err != nil {
		return types.Datum{}, errors.WrapError(errors.ErrExternalSourceConvertValue, err,
			fmt.Sprintf("column %s: convert to %s", col.Name.O, ft.String()))
	}
	if c.ExactNumbers && ft.GetType() == mysql.TypeJSON {
		if n, ok := changedJSONNumber(v.Value); ok {
			return types.Datum{}, errors.ErrExternalSourceConvertValue.GenWithStackByArgs(
				fmt.Sprintf("column %s: the JSON number %s has more digits than TiDB keeps", col.Name.O, shortValue(n)))
		}
	}
	return d, nil
}

// decimalText validates syntax without float conversion or precision limits.
// MyDecimal reports both malformed suffixes and excess digits as truncation;
// only the latter may be treated as an explicitly allowed rounding operation.
func decimalText(value string) bool {
	s := strings.TrimSpace(value)
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		i++
	}
	digits := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
		digits++
	}
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
			digits++
		}
	}
	if digits == 0 {
		return false
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		start := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	return i == len(s)
}

// AllowsRounding reports whether Rounded applies to a target column.
func (c *Converter) AllowsRounding(table, column string) bool {
	if c.RoundColumns == nil {
		return true
	}
	_, ok := c.RoundColumns[strings.ToUpper(strings.TrimSpace(table)+"."+strings.TrimSpace(column))]
	return ok
}

// shortValue shortens a value for an error message.
func shortValue(v string) string {
	if len(v) > 100 {
		return v[:100] + "..."
	}
	return v
}

// LosesDecimalDigits reports whether a decimal has digits that a DECIMAL
// with frac fractional digits drops: TiDB would round them without an
// error.
func LosesDecimalDigits(text string, frac int) bool {
	var d, rounded types.MyDecimal
	if err := d.FromString([]byte(strings.TrimSpace(text))); err != nil {
		// Digits beyond what a decimal holds are dropped; other malformed
		// values fail their conversion.
		return err == types.ErrTruncated
	}
	if err := d.Round(&rounded, frac, types.ModeHalfUp); err != nil {
		return false
	}
	return rounded.Compare(&d) != 0
}

// changedJSONNumber returns the first number of a valid JSON document that
// TiDB does not keep: it holds a number as a 64-bit integer, or else as the
// nearest double, which must print as the same number.
func changedJSONNumber(doc string) (string, bool) {
	inString := false
	for i := 0; i < len(doc); i++ {
		c := doc[i]
		switch {
		case inString:
			if c == '\\' {
				i++
			} else if c == '"' {
				inString = false
			}
		case c == '"':
			inString = true
		case c == '-' || (c >= '0' && c <= '9'):
			j := i + 1
			for j < len(doc) && strings.IndexByte("0123456789+-.eE", doc[j]) >= 0 {
				j++
			}
			if n := doc[i:j]; !keepsJSONNumber(n) {
				return n, true
			}
			i = j - 1
		}
	}
	return "", false
}

func keepsJSONNumber(n string) bool {
	if _, err := strconv.ParseInt(n, 10, 64); err == nil {
		return true
	}
	if _, err := strconv.ParseUint(n, 10, 64); err == nil {
		return true
	}
	f, err := strconv.ParseFloat(n, 64)
	if err != nil {
		return false
	}
	return sameDecimal(n, strconv.FormatFloat(f, 'g', -1, 64))
}

// sameDecimal reports whether two decimal numbers, with or without an
// exponent, have the same value.
func sameDecimal(a, b string) bool {
	an, ad, ae, aok := decimalDigits(a)
	bn, bd, be, bok := decimalDigits(b)
	return aok && bok && an == bn && ad == bd && ae == be
}

// decimalDigits returns a decimal number as its sign, its digits without
// leading and trailing zeros, and the power of ten of the last digit; zero
// has no digits and no sign.
func decimalDigits(n string) (neg bool, digits string, exp int, ok bool) {
	neg = strings.HasPrefix(n, "-")
	n = strings.TrimPrefix(n, "-")
	mantissa, power, hasPower := strings.Cut(strings.ToLower(n), "e")
	whole, frac, _ := strings.Cut(mantissa, ".")
	digits = strings.TrimLeft(whole+frac, "0")
	exp = -len(frac)
	if hasPower {
		p, err := strconv.Atoi(power)
		if err != nil {
			return false, "", 0, false
		}
		exp += p
	}
	trimmed := strings.TrimRight(digits, "0")
	exp += len(digits) - len(trimmed)
	if trimmed == "" {
		return false, "", 0, true
	}
	return neg, trimmed, exp, true
}

func (c *Converter) decodeBinary(value string) ([]byte, error) {
	switch c.Binary {
	case BinaryRaw:
		return []byte(value), nil
	case BinaryHex:
		return hex.DecodeString(strings.TrimSpace(value))
	default:
		return base64.StdEncoding.DecodeString(strings.TrimSpace(value))
	}
}

func isBinaryColumn(col *model.ColumnInfo) bool {
	return col.GetCharset() == charset.CharsetBin
}

// losesTimePrecision reports whether a normalized time has digits that the
// target type drops: fractional seconds beyond fsp, or a time of day in a
// DATE. TiDB would round them without an error.
func losesTimePrecision(text string, tp byte, fsp int) bool {
	_, clock, ok := strings.Cut(text, " ")
	if !ok {
		return false
	}
	clock, _, _ = strings.Cut(clock, " ") // a time zone follows a space
	whole, frac, _ := strings.Cut(clock, ".")
	if tp == mysql.TypeDate {
		return strings.Trim(strings.ReplaceAll(whole, ":", ""), "0") != "" || strings.Trim(frac, "0") != ""
	}
	return len(frac) > fsp && strings.Trim(frac[fsp:], "0") != ""
}

// offsetTime parses a time with a UTC offset, such as an Oracle TIMESTAMP
// WITH TIME ZONE in the session format 2026-10-06 01:02:03.500000000 +08:00.
func offsetTime(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if len(s) < 25 || (s[len(s)-6] != '+' && s[len(s)-6] != '-') || s[len(s)-3] != ':' {
		return time.Time{}, false
	}
	t, err := time.Parse("2006-01-02 15:04:05.999999999 -07:00", s)
	if err != nil {
		if t, err = time.Parse("2006-01-02 15:04:05 -07:00", s); err != nil {
			return time.Time{}, false
		}
	}
	return t, true
}

// NormalizeSourceTime converts GoldenGate style timestamps
// ("2026-09-24:04:03:40.962300000") to the MySQL literal form
// ("2026-09-24 04:03:40.962300000"). Other layouts pass through unchanged.
func NormalizeSourceTime(value string) string {
	s := strings.TrimSpace(value)
	if len(s) > 10 && s[4] == '-' && s[7] == '-' && s[10] == ':' {
		return s[:10] + " " + s[11:]
	}
	if len(s) > 10 && s[10] == 'T' {
		return s[:10] + " " + s[11:]
	}
	return s
}

// TextColumn reports whether a target column holds text: a character
// string type of a character set other than binary. It keeps a source value
// as its text, such as a time with digits or an offset a TiDB time drops.
func TextColumn(col *model.ColumnInfo) bool {
	return types.IsString(col.GetType()) && col.GetCharset() != charset.CharsetBin
}
