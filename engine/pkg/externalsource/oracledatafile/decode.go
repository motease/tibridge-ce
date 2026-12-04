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

package oracledatafile

import (
	"encoding/hex"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/encoding/simplifiedchinese"
)

// Values are written as the SQL snapshot of the LogMiner source reads them
// (oraclelogminer.SelectExpr): a NUMBER as TO_CHAR(n, 'TM9') writes it up to
// 64 characters (no 0 before the decimal point; longer ones TM9 writes in
// scientific notation, this as a plain decimal of the same value), DATE as YYYY-MM-DD HH24:MI:SS, TIMESTAMP with 9 fractional
// digits, RAW as upper-case hex, binary floats as their shortest exact text
// and Inf, -Inf, Nan as Oracle's TO_CHAR, text as UTF-8.

type kind int

const (
	kindNumber kind = iota + 1
	kindDate
	kindTimestamp
	kindBinaryDouble
	kindBinaryFloat
	kindRaw
	kindText  // database character set
	kindNText // national character set
	kindCLOB
	kindNCLOB
	kindBLOB
	kindTimestampTZ  // TIMESTAMP WITH TIME ZONE: 11 timestamp bytes + 2 offset bytes
	kindTimestampLTZ // TIMESTAMP WITH LOCAL TIME ZONE: 11 timestamp bytes in UTC
	kindRowID        // ROWID: 10 bytes
	kindXMLType      // XMLTYPE: a LOB-backed document, read at commit
	kindBFILE        // BFILE: a locator to a file outside the database
	kindUROWID       // UROWID: a logical row id, read at commit
)

var timestampType = regexp.MustCompile(`^TIMESTAMP(\(\d\))?$`)

// kindOf returns the kind of an Oracle data type as ALL_TAB_COLS names it, or
// 0 for a type the parser does not read (TIMESTAMP WITH TIME ZONE, INTERVAL,
// LONG, ROWID, user-defined types, ...).
func kindOf(dataType string) kind {
	switch t := strings.ToUpper(strings.TrimSpace(dataType)); {
	case t == "NUMBER" || t == "FLOAT":
		return kindNumber
	case t == "DATE":
		return kindDate
	case timestampType.MatchString(t):
		return kindTimestamp
	case t == "BINARY_DOUBLE":
		return kindBinaryDouble
	case t == "BINARY_FLOAT":
		return kindBinaryFloat
	case t == "RAW":
		return kindRaw
	case t == "CHAR" || t == "VARCHAR2":
		return kindText
	case t == "NCHAR" || t == "NVARCHAR2":
		return kindNText
	case t == "CLOB":
		return kindCLOB
	case t == "NCLOB":
		return kindNCLOB
	case t == "BLOB":
		return kindBLOB
	case strings.HasPrefix(t, "TIMESTAMP") && strings.HasSuffix(t, "WITH LOCAL TIME ZONE"):
		return kindTimestampLTZ
	case strings.HasPrefix(t, "TIMESTAMP") && strings.HasSuffix(t, "WITH TIME ZONE"):
		return kindTimestampTZ
	case t == "ROWID":
		return kindRowID
	case t == "XMLTYPE":
		return kindXMLType
	case t == "BFILE":
		return kindBFILE
	case t == "UROWID":
		return kindUROWID
	case t == "LONG":
		// a legacy inline text column: its redo value is the text, as a
		// VARCHAR2 of the database character set.
		return kindText
	}
	return 0
}

// Supported reports whether the parser reads columns of an Oracle data type.
func Supported(dataType string) bool { return kindOf(dataType) != 0 }

func (k kind) lob() bool {
	return k == kindCLOB || k == kindNCLOB || k == kindBLOB || k == kindXMLType || k == kindBFILE || k == kindUROWID
}

// decodeNumber decodes an Oracle NUMBER: an exponent byte, then base-100
// digits. Positive: exponent byte 0xC1+e, digit d stored as d+1. Negative:
// exponent byte 0x3E-e, digit d stored as 101-d, ended by 102 when shorter
// than 21 bytes. Zero is 0x80.
func decodeNumber(b []byte) (string, error) {
	if len(b) == 0 {
		return "", fmt.Errorf("empty NUMBER")
	}
	if len(b) == 1 && b[0] == 0x80 {
		return "0", nil
	}
	neg := b[0]&0x80 == 0
	digits := b[1:]
	var exp int
	if neg {
		exp = int((^b[0])&0x7f) - 65
		if n := len(digits); n > 0 && digits[n-1] == 102 {
			digits = digits[:n-1]
		}
	} else {
		exp = int(b[0]&0x7f) - 65
	}
	pairs := make([]byte, 0, 2*len(digits))
	for _, d := range digits {
		v := int(d) - 1
		if neg {
			v = 101 - int(d)
		}
		if v < 0 || v > 99 {
			return "", fmt.Errorf("bad NUMBER digit %d in %x", d, b)
		}
		pairs = append(pairs, byte('0'+v/10), byte('0'+v%10))
	}
	intLen := 2 * (exp + 1) // digits before the decimal point
	var ip, fp string
	switch {
	case intLen <= 0:
		ip, fp = "0", strings.Repeat("0", -intLen)+string(pairs)
	case intLen >= len(pairs):
		ip = string(pairs) + strings.Repeat("0", intLen-len(pairs))
	default:
		ip, fp = string(pairs[:intLen]), string(pairs[intLen:])
	}
	// TO_CHAR(n, 'TM9') writes no 0 before the decimal point: .5, -.5
	ip = strings.TrimLeft(ip, "0")
	fp = strings.TrimRight(fp, "0")
	if ip == "" && fp == "" {
		ip = "0"
	}
	var sb strings.Builder
	if neg {
		sb.WriteByte('-')
	}
	sb.WriteString(ip)
	if fp != "" {
		sb.WriteByte('.')
		sb.WriteString(fp)
	}
	return sb.String(), nil
}

// decodeDate decodes DATE (7 bytes: century+100, year+100, month, day,
// hour+1, minute+1, second+1) and TIMESTAMP (the same, then 4 bytes of
// nanoseconds, big-endian, left out when 0).
func decodeDate(b []byte, timestamp bool) (string, error) {
	if len(b) != 7 && len(b) != 11 {
		return "", fmt.Errorf("bad DATE/TIMESTAMP length %d", len(b))
	}
	year := (int(b[0])-100)*100 + int(b[1]) - 100
	s := fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", year, b[2], b[3], int(b[4])-1, int(b[5])-1, int(b[6])-1)
	if !timestamp {
		return s, nil
	}
	var ns uint32
	if len(b) == 11 {
		ns = be32(b[7:])
	}
	return fmt.Sprintf("%s.%09d", s, ns), nil
}

// decodeTimestampTZ decodes TIMESTAMP WITH TIME ZONE (13 bytes: the 11 of a
// TIMESTAMP, then a signed hour and a minute biased by 60), as the session
// NLS_TIMESTAMP_TZ_FORMAT writes it: the wall clock and its offset TZH:TZM.
func decodeTimestampTZ(b []byte) (string, error) {
	if len(b) != 13 {
		return "", fmt.Errorf("bad TIMESTAMP WITH TIME ZONE length %d", len(b))
	}
	s, err := decodeDate(b[:11], true)
	if err != nil {
		return "", err
	}
	tzh := int(int8(b[11]))
	tzm := int(b[12]) - 60
	offset := tzh * 60
	if tzh >= 0 {
		offset += tzm
	} else {
		offset -= tzm
	}
	sign := "+"
	if offset < 0 {
		sign = "-"
		offset = -offset
	}
	return fmt.Sprintf("%s %s%02d:%02d", s, sign, offset/60, offset%60), nil
}

// decodeTimestampLTZ decodes TIMESTAMP WITH LOCAL TIME ZONE (11 bytes, the
// instant in UTC) as the wall clock of the session time zone, as the online
// dictionary writes it.
func (d *decoder) decodeTimestampLTZ(b []byte) (string, error) {
	s, err := decodeDate(b, true)
	if err != nil {
		return "", err
	}
	t, err := time.ParseInLocation("2006-01-02 15:04:05.999999999", s, time.UTC)
	if err != nil {
		return "", err
	}
	t = t.In(d.location)
	return fmt.Sprintf("%s.%09d", t.Format("2006-01-02 15:04:05"), t.Nanosecond()), nil
}

// decodeRowID decodes a physical ROWID (10 bytes) as ROWIDTOCHAR writes it.
func decodeRowID(b []byte) (string, error) {
	if len(b) != 10 {
		return "", fmt.Errorf("bad ROWID length %d", len(b))
	}
	return ROWID(be32(b), RID{DBA: be32(b[4:]), Slot: be16(b[8:])}), nil
}

// decodeBinary undoes the sortable encoding of an IEEE float: positive values
// have the sign bit set, negative ones are bit-inverted.
func decodeBinary(b []byte, bits int) (string, error) {
	if len(b) != bits/8 {
		return "", fmt.Errorf("bad BINARY_%s length %d", map[int]string{32: "FLOAT", 64: "DOUBLE"}[bits], len(b))
	}
	c := append([]byte{}, b...)
	if c[0]&0x80 != 0 {
		c[0] ^= 0x80
	} else {
		for i := range c {
			c[i] = ^c[i]
		}
	}
	var f float64
	if bits == 32 {
		f = float64(math.Float32frombits(be32(c)))
	} else {
		f = math.Float64frombits(uint64(be32(c))<<32 | uint64(be32(c[4:])))
	}
	switch {
	case math.IsNaN(f):
		return "Nan", nil
	case math.IsInf(f, 1):
		return "Inf", nil
	case math.IsInf(f, -1):
		return "-Inf", nil
	}
	return strconv.FormatFloat(f, 'g', -1, bits), nil
}

func decodeUTF16(b []byte) (string, error) {
	if len(b)%2 != 0 {
		return "", fmt.Errorf("odd AL16UTF16 length %d", len(b))
	}
	u := make([]uint16, len(b)/2)
	for i := range u {
		u[i] = be16(b[2*i:])
	}
	return string(utf16.Decode(u)), nil
}

// textDecoder returns the decoder of a character set into UTF-8.
func textDecoder(cs string) (func([]byte) (string, error), error) {
	var enc encoding.Encoding
	switch strings.ToUpper(cs) {
	case "AL32UTF8", "UTF8", "US7ASCII":
		return func(b []byte) (string, error) { return string(b), nil }, nil
	case "AL16UTF16":
		return decodeUTF16, nil
	case "ZHS16GBK":
		enc = simplifiedchinese.GBK
	case "ZHS32GB18030":
		enc = simplifiedchinese.GB18030
	case "WE8MSWIN1252":
		enc = charmap.Windows1252
	case "WE8ISO8859P1":
		enc = charmap.ISO8859_1
	default:
		return nil, fmt.Errorf("character set %s is not supported", cs)
	}
	return func(b []byte) (string, error) {
		// a Decoder carries state: one per call, values decode concurrently
		out, err := enc.NewDecoder().Bytes(b)
		if err != nil {
			return "", fmt.Errorf("%s: %v", cs, err)
		}
		return string(out), nil
	}, nil
}

// decoder turns column bytes into the text of a value.
type decoder struct {
	text, ntext func([]byte) (string, error)
	// location is the session time zone, to which a TIMESTAMP WITH LOCAL
	// TIME ZONE, stored in UTC, is converted; time.Local when nil.
	location *time.Location
}

func newDecoder(charset, ncharset string, location *time.Location) (*decoder, error) {
	if charset == "" {
		charset = "AL32UTF8"
	}
	if ncharset == "" {
		ncharset = "AL16UTF16"
	}
	text, err := textDecoder(charset)
	if err != nil {
		return nil, err
	}
	ntext, err := textDecoder(ncharset)
	if err != nil {
		return nil, err
	}
	if location == nil {
		location = time.Local
	}
	return &decoder{text: text, ntext: ntext, location: location}, nil
}

// ValueDecoder decodes the stored bytes of column values, as the datafiles
// and the redo hold them, into the text of the values: a NUMBER in TM9
// notation, a DATE as YYYY-MM-DD HH24:MI:SS, a TIMESTAMP with FF9, a RAW in
// hexadecimal, text in its character set. LogMiner without a dictionary writes
// values that way, as HEXTORAW of their bytes.
type ValueDecoder struct{ d *decoder }

// NewValueDecoder decodes text in the database character set charset and the
// national character set ncharset (AL32UTF8 and AL16UTF16 when empty), and a
// TIMESTAMP WITH LOCAL TIME ZONE in the session time zone location (time.Local
// when nil).
func NewValueDecoder(charset, ncharset string, location *time.Location) (*ValueDecoder, error) {
	d, err := newDecoder(charset, ncharset, location)
	if err != nil {
		return nil, err
	}
	return &ValueDecoder{d: d}, nil
}

// IsLOB reports whether an Oracle data type is CLOB, NCLOB or BLOB.
func IsLOB(dataType string) bool { return kindOf(dataType).lob() }

// Decode decodes the bytes of a value of a data type as ALL_TAB_COLS names
// it, other than a LOB.
func (v *ValueDecoder) Decode(dataType string, b []byte) (string, error) {
	k := kindOf(dataType)
	if k == 0 || k.lob() {
		return "", fmt.Errorf("values of type %s are not decoded", dataType)
	}
	return v.d.scalar(k, b)
}

// scalar decodes a column of a kind other than a LOB.
func (d *decoder) scalar(k kind, b []byte) (string, error) {
	switch k {
	case kindNumber:
		return decodeNumber(b)
	case kindDate:
		return decodeDate(b, false)
	case kindTimestamp:
		return decodeDate(b, true)
	case kindBinaryDouble:
		return decodeBinary(b, 64)
	case kindBinaryFloat:
		return decodeBinary(b, 32)
	case kindRaw:
		return strings.ToUpper(hex.EncodeToString(b)), nil
	case kindTimestampTZ:
		return decodeTimestampTZ(b)
	case kindTimestampLTZ:
		return d.decodeTimestampLTZ(b)
	case kindRowID:
		return decodeRowID(b)
	case kindText:
		return d.text(b)
	case kindNText:
		return d.ntext(b)
	}
	return "", fmt.Errorf("kind %d is not a scalar", k)
}
