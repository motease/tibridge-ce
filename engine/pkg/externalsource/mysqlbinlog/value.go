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

package mysqlbinlog

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/tidb/pkg/types"
	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/encoding/japanese"
	"golang.org/x/text/encoding/korean"
	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/encoding/traditionalchinese"
	"golang.org/x/text/encoding/unicode"
	"golang.org/x/text/encoding/unicode/utf32"
)

// Values reach the applier as text in the form the TiDB converter parses,
// the same for a row of the snapshot and for the binlog: integers and
// decimals in decimal digits, floating point numbers in the shortest form
// that reads back exactly, dates and times as MySQL writes them (TIMESTAMP in
// the target time zone), text in UTF-8, and binary strings, BIT, and GEOMETRY
// as their bytes.

// charsetDecoders decode the character sets that are not UTF-8 to UTF-8. The
// snapshot reads text in utf8mb4, which the server converts to; the binlog
// carries the bytes of the column character set.
var charsetDecoders = map[string]encoding.Encoding{
	"latin1":   charmap.Windows1252,
	"latin2":   charmap.ISO8859_2,
	"latin5":   charmap.ISO8859_9,
	"latin7":   charmap.ISO8859_13,
	"greek":    charmap.ISO8859_7,
	"hebrew":   charmap.ISO8859_8,
	"cp1250":   charmap.Windows1250,
	"cp1251":   charmap.Windows1251,
	"cp1256":   charmap.Windows1256,
	"cp1257":   charmap.Windows1257,
	"cp850":    charmap.CodePage850,
	"cp852":    charmap.CodePage852,
	"cp866":    charmap.CodePage866,
	"koi8r":    charmap.KOI8R,
	"koi8u":    charmap.KOI8U,
	"macroman": charmap.Macintosh,
	"tis620":   charmap.Windows874,
	"gb2312":   simplifiedchinese.GBK,
	"gbk":      simplifiedchinese.GBK,
	"gb18030":  simplifiedchinese.GB18030,
	"big5":     traditionalchinese.Big5,
	"sjis":     japanese.ShiftJIS,
	"cp932":    japanese.ShiftJIS,
	"ujis":     japanese.EUCJP,
	"eucjpms":  japanese.EUCJP,
	"euckr":    korean.EUCKR,
	"ucs2":     unicode.UTF16(unicode.BigEndian, unicode.IgnoreBOM),
	"utf16":    unicode.UTF16(unicode.BigEndian, unicode.IgnoreBOM),
	"utf16le":  unicode.UTF16(unicode.LittleEndian, unicode.IgnoreBOM),
	"utf32":    utf32.UTF32(utf32.BigEndian, utf32.IgnoreBOM),
}

// textDecoder returns the decoder of a character set to UTF-8; nil keeps the
// bytes as they are.
func textDecoder(charset string) (func(string) (string, error), error) {
	switch charset {
	case "utf8mb4", "utf8mb3", "utf8", "ascii", "binary":
		return nil, nil
	}
	enc, ok := charsetDecoders[charset]
	if !ok {
		return nil, errUnsupported(fmt.Sprintf("character set %s is not supported", charset))
	}
	return func(s string) (string, error) { return enc.NewDecoder().String(s) }, nil
}

// tableDecoder converts the rows of a binlog table map.
type tableDecoder struct {
	table *Table
	cols  []binlogColumn
}

// binlogColumn is one column of a table map.
type binlogColumn struct {
	name     string
	typ      byte
	unsigned bool
	key      bool
	// binary strings keep their bytes; BINARY(N) values, which the binlog
	// stores without their trailing 0x00, are padded to N bytes again.
	binary bool
	pad    int
	// bits is the width of BIT(M).
	bits int
	// fsp is the number of fractional second digits of TIME(fsp).
	fsp int
	// members are the members of ENUM and SET.
	members []string
	decode  func(string) (string, error)
}

// newTableDecoder describes the columns of a table map. The names come from
// the table map itself, which carries them with binlog_row_metadata=FULL, so
// a row is read with the definition the table had when it was written; with
// tracked, from the tracked definition t of a server that has no such
// metadata.
func newTableDecoder(t *Table, tm *replication.TableMapEvent, charsets map[uint64]string, tracked bool) (*tableDecoder, error) {
	if tracked {
		return newTrackedDecoder(t, tm)
	}
	names := tm.ColumnNameString()
	if len(names) != int(tm.ColumnCount) {
		return nil, errUnsupported(fmt.Sprintf(
			"the binlog table map of %s has no column names; the source must set binlog_row_metadata=FULL", t))
	}
	unsigned, err := unsignedColumns(tm)
	if err != nil {
		return nil, errUnsupported(fmt.Sprintf("the binlog table map of %s: %v", t, err))
	}
	collations := tm.CollationMap()
	enumSet := tm.EnumSetCollationMap()
	enums := tm.EnumStrValueMap()
	sets := tm.SetStrValueMap()
	d := &tableDecoder{table: t, cols: make([]binlogColumn, len(names))}
	for _, i := range tm.PrimaryKey {
		if int(i) < len(d.cols) {
			d.cols[i].key = true
		}
	}
	for i, name := range names {
		c := &d.cols[i]
		c.name = name
		c.typ = realType(tm, i)
		c.unsigned = unsigned[i]
		meta := tm.ColumnMeta[i]
		var (
			collation uint64
			ok        bool
		)
		switch c.typ {
		case gomysql.MYSQL_TYPE_ENUM, gomysql.MYSQL_TYPE_SET:
			if c.typ == gomysql.MYSQL_TYPE_ENUM {
				c.members, ok = enums[i]
			} else {
				c.members, ok = sets[i]
			}
			if !ok {
				return nil, errUnsupported(fmt.Sprintf(
					"the binlog table map of %s has no members of column %s; the source must set binlog_row_metadata=FULL", t, name))
			}
			collation = enumSet[i]
			if dec, err := decoderOf(collation, charsets); err != nil {
				return nil, errUnsupported(fmt.Sprintf("column %s of %s: %v", name, t, err))
			} else if dec != nil {
				for j, m := range c.members {
					if c.members[j], err = dec(m); err != nil {
						return nil, errUnsupported(fmt.Sprintf("column %s of %s: %v", name, t, err))
					}
				}
			}
		case gomysql.MYSQL_TYPE_BIT:
			c.bits = int(meta>>8)*8 + int(meta&0xFF)
		case gomysql.MYSQL_TYPE_TIME2:
			c.fsp = int(meta)
		case gomysql.MYSQL_TYPE_GEOMETRY, gomysql.MYSQL_TYPE_VECTOR:
			c.binary = true
		case gomysql.MYSQL_TYPE_STRING, gomysql.MYSQL_TYPE_VARCHAR, gomysql.MYSQL_TYPE_VAR_STRING, gomysql.MYSQL_TYPE_BLOB:
			if collation, ok = collations[i]; !ok {
				return nil, errUnsupported(fmt.Sprintf(
					"the binlog table map of %s has no collation of column %s; the source must set binlog_row_metadata=FULL", t, name))
			}
			if charsets[collation] == "binary" {
				c.binary = true
				if c.typ == gomysql.MYSQL_TYPE_STRING {
					c.pad = stringLength(meta)
				}
				break
			}
			dec, err := decoderOf(collation, charsets)
			if err != nil {
				return nil, errUnsupported(fmt.Sprintf("column %s of %s: %v", name, t, err))
			}
			c.decode = dec
		}
	}
	return d, nil
}

// newTrackedDecoder describes the columns of a table map from the tracked
// definition of its table, which must write the column types of the table
// map: a table that changed in a way the capture did not follow stops it.
func newTrackedDecoder(t *Table, tm *replication.TableMapEvent) (*tableDecoder, error) {
	mismatch := func(what string) error {
		return errSchema(fmt.Sprintf("the binlog table map of %s does not match its tracked definition: %s; "+
			"delete the checkpoint and restart to take a new snapshot", t, what))
	}
	if len(t.Columns) != int(tm.ColumnCount) {
		return nil, mismatch(fmt.Sprintf("%d columns in the binlog, %d tracked", tm.ColumnCount, len(t.Columns)))
	}
	d := &tableDecoder{table: t, cols: make([]binlogColumn, len(t.Columns))}
	for i := range t.Columns {
		tc := &t.Columns[i]
		c := &d.cols[i]
		c.name, c.typ, c.key, c.unsigned = tc.Name, realType(tm, i), tc.PrimaryKey, tc.unsigned()
		if !writesType(tc.DataType, c.typ) {
			return nil, mismatch(fmt.Sprintf("column %s is %s, the binlog writes type %d", tc.Name, tc.DataType, c.typ))
		}
		meta := tm.ColumnMeta[i]
		switch c.typ {
		case gomysql.MYSQL_TYPE_ENUM, gomysql.MYSQL_TYPE_SET:
			// information_schema and DDL give the members in UTF-8
			m, err := members(tc.ColumnType)
			if err != nil {
				return nil, mismatch(fmt.Sprintf("column %s: %v", tc.Name, err))
			}
			c.members = m
		case gomysql.MYSQL_TYPE_BIT:
			c.bits = int(meta>>8)*8 + int(meta&0xFF)
		case gomysql.MYSQL_TYPE_TIME2:
			c.fsp = int(meta)
		case gomysql.MYSQL_TYPE_GEOMETRY, gomysql.MYSQL_TYPE_VECTOR:
			c.binary = true
		case gomysql.MYSQL_TYPE_STRING, gomysql.MYSQL_TYPE_VARCHAR, gomysql.MYSQL_TYPE_VAR_STRING, gomysql.MYSQL_TYPE_BLOB:
			if tc.Charset == "" || tc.Charset == "binary" {
				c.binary = true
				if c.typ == gomysql.MYSQL_TYPE_STRING {
					c.pad = stringLength(meta)
				}
				break
			}
			dec, err := textDecoder(tc.Charset)
			if err != nil {
				return nil, errUnsupported(fmt.Sprintf("column %s of %s: %v", tc.Name, t, err))
			}
			c.decode = dec
		}
	}
	return d, nil
}

func decoderOf(collation uint64, charsets map[uint64]string) (func(string) (string, error), error) {
	charset, ok := charsets[collation]
	if !ok {
		return nil, fmt.Errorf("unknown collation id %d", collation)
	}
	return textDecoder(charset)
}

// unsignedColumns reads the signedness bitmap of a table map. The server
// gives every numeric column a bit, YEAR included, which the UnsignedMap of
// go-mysql leaves out, so that it shifts the flags of later columns.
func unsignedColumns(tm *replication.TableMapEvent) (map[int]bool, error) {
	unsigned := make(map[int]bool)
	bit := 0
	for i := 0; i < int(tm.ColumnCount); i++ {
		switch tm.ColumnType[i] {
		case gomysql.MYSQL_TYPE_TINY, gomysql.MYSQL_TYPE_SHORT, gomysql.MYSQL_TYPE_INT24, gomysql.MYSQL_TYPE_LONG,
			gomysql.MYSQL_TYPE_LONGLONG, gomysql.MYSQL_TYPE_NEWDECIMAL, gomysql.MYSQL_TYPE_FLOAT,
			gomysql.MYSQL_TYPE_DOUBLE, gomysql.MYSQL_TYPE_YEAR:
			if bit/8 < len(tm.SignednessBitmap) {
				unsigned[i] = tm.SignednessBitmap[bit/8]&(0x80>>(bit%8)) != 0
			}
			bit++
		}
	}
	if len(tm.SignednessBitmap) != (bit+7)/8 {
		return nil, fmt.Errorf("the signedness bitmap has %d bytes for %d numeric columns", len(tm.SignednessBitmap), bit)
	}
	return unsigned, nil
}

// realType is the type of column i, with ENUM and SET, which the binlog writes
// as STRING, told apart.
func realType(tm *replication.TableMapEvent, i int) byte {
	typ := tm.ColumnType[i]
	if typ == gomysql.MYSQL_TYPE_STRING {
		if real := byte(tm.ColumnMeta[i] >> 8); real == gomysql.MYSQL_TYPE_ENUM || real == gomysql.MYSQL_TYPE_SET {
			return real
		}
	}
	return typ
}

// stringLength is the length in bytes of a STRING column (CHAR, BINARY) from
// its table map metadata.
func stringLength(meta uint16) int {
	if meta < 256 {
		return int(meta)
	}
	b0, b1 := uint8(meta>>8), uint8(meta&0xFF)
	if b0&0x30 != 0x30 {
		return int(uint16(b1) | uint16((b0&0x30)^0x30)<<4)
	}
	return int(b1)
}

// row converts a binlog row image.
func (d *tableDecoder) row(values []any) ([]externalsource.Column, error) {
	if len(values) != len(d.cols) {
		return nil, errUnsupported(fmt.Sprintf("a binlog row of %s has %d values for %d columns", d.table, len(values), len(d.cols)))
	}
	cols := make([]externalsource.Column, len(values))
	for i, v := range values {
		c := &d.cols[i]
		cols[i].Name, cols[i].Key = c.name, c.key
		if v == nil {
			cols[i].Null = true
			continue
		}
		text, err := c.text(v)
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceConvertValue, err, fmt.Sprintf("%s.%s", d.table, c.name))
		}
		cols[i].Value, cols[i].Bits = text, c.typ == gomysql.MYSQL_TYPE_BIT
	}
	return cols, nil
}

func (c *binlogColumn) text(v any) (string, error) {
	switch v := v.(type) {
	case int8:
		return c.integer(int64(v), uint64(uint8(v))), nil
	case int16:
		return c.integer(int64(v), uint64(uint16(v))), nil
	case int32:
		if c.typ == gomysql.MYSQL_TYPE_INT24 {
			return c.integer(int64(v), uint64(uint32(v)&0xFFFFFF)), nil
		}
		return c.integer(int64(v), uint64(uint32(v))), nil
	case int64:
		switch c.typ {
		case gomysql.MYSQL_TYPE_ENUM:
			if v == 0 {
				// the empty error value of an invalid member
				return "", nil
			}
			if v < 0 || int(v) > len(c.members) {
				return "", fmt.Errorf("ENUM index %d out of %d members", v, len(c.members))
			}
			return c.members[v-1], nil
		case gomysql.MYSQL_TYPE_SET:
			var picked []string
			for i, m := range c.members {
				if v&(1<<uint(i)) != 0 {
					picked = append(picked, m)
				}
			}
			return strings.Join(picked, ","), nil
		case gomysql.MYSQL_TYPE_BIT:
			return bitBytes(uint64(v), c.bits), nil
		}
		return c.integer(v, uint64(v)), nil
	case int:
		// YEAR; 0 is the year 0000, which "0" would not read back as
		return fmt.Sprintf("%04d", v), nil
	case float32:
		return strconv.FormatFloat(float64(v), 'g', -1, 32), nil
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64), nil
	case string:
		return c.str(v)
	case []byte:
		return c.str(string(v))
	default:
		// for example a partial JSON update of binlog_row_value_options
		return "", fmt.Errorf("unsupported binlog value %T", v)
	}
}

func (c *binlogColumn) integer(signed int64, unsigned uint64) string {
	if c.unsigned {
		return strconv.FormatUint(unsigned, 10)
	}
	return strconv.FormatInt(signed, 10)
}

func (c *binlogColumn) str(s string) (string, error) {
	switch {
	case c.typ == gomysql.MYSQL_TYPE_JSON && s == "":
		// an empty document, from a NULL inserted into a NOT NULL column
		// in a non-strict SQL mode, reads as the JSON null literal
		return "null", nil
	case c.typ == gomysql.MYSQL_TYPE_JSON:
		return canonicalJSON(s), nil
	case c.typ == gomysql.MYSQL_TYPE_TIME2:
		return timeDigits(s, c.fsp), nil
	case c.pad > len(s):
		return s + strings.Repeat("\x00", c.pad-len(s)), nil
	case c.decode != nil:
		return c.decode(s)
	}
	// go-mysql may hand out strings that share its event buffers
	return strings.Clone(s), nil
}

// bitBytes is a BIT(M) value as big endian bytes, as the server sends it.
func bitBytes(v uint64, bits int) string {
	n := (bits + 7) / 8
	if n < 1 {
		n = 1
	}
	b := make([]byte, n)
	for i := n - 1; i >= 0; i-- {
		b[i] = byte(v)
		v >>= 8
	}
	return string(b)
}

// timestampLayouts are the layouts of TIMESTAMP values by fractional digits.
var timestampLayouts = [7]string{
	"2006-01-02 15:04:05",
	"2006-01-02 15:04:05.0",
	"2006-01-02 15:04:05.00",
	"2006-01-02 15:04:05.000",
	"2006-01-02 15:04:05.0000",
	"2006-01-02 15:04:05.00000",
	"2006-01-02 15:04:05.000000",
}

// SnapshotValue converts a non-NULL value that the snapshot read with the
// binary protocol, in a session of time zone UTC, like the binlog decoding
// does, with TIMESTAMP values in loc.
func SnapshotValue(c *Column, v any, loc *time.Location) (string, error) {
	switch v := v.(type) {
	case int64:
		if c.DataType == "year" {
			return fmt.Sprintf("%04d", v), nil
		}
		return strconv.FormatInt(v, 10), nil
	case uint64:
		return strconv.FormatUint(v, 10), nil
	case float32:
		return strconv.FormatFloat(float64(v), 'g', -1, 32), nil
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64), nil
	case []byte:
		switch c.DataType {
		case "timestamp":
			return utcToLocation(string(v), loc)
		case "json":
			return canonicalJSON(string(v)), nil
		}
		return string(v), nil
	default:
		return "", fmt.Errorf("unsupported value %T", v)
	}
}

// canonicalJSON is the text of a JSON document as TiDB writes it, so that a
// target that keeps JSON as text holds the same text for a row of the
// snapshot, which MySQL formats, and of the binlog, which go-mysql
// formats compactly.
func canonicalJSON(s string) string {
	j, err := types.ParseBinaryJSONFromString(s)
	if err != nil {
		return s
	}
	return j.String()
}

// timeDigits writes the fraction of a TIME(fsp) value with fsp digits, as
// MySQL writes it; go-mysql leaves out a zero fraction.
func timeDigits(s string, fsp int) string {
	if fsp <= 0 {
		return s
	}
	whole, frac, _ := strings.Cut(s, ".")
	if len(frac) > fsp {
		frac = frac[:fsp]
	}
	return whole + "." + frac + strings.Repeat("0", fsp-len(frac))
}

// utcToLocation converts a TIMESTAMP value read in UTC to loc.
func utcToLocation(s string, loc *time.Location) (string, error) {
	if loc == time.UTC || strings.HasPrefix(s, "0000-00-00") {
		return s, nil
	}
	digits := 0
	if _, frac, ok := strings.Cut(s, "."); ok {
		digits = len(frac)
	}
	if digits >= len(timestampLayouts) {
		return "", fmt.Errorf("invalid TIMESTAMP value %q", s)
	}
	t, err := time.ParseInLocation(timestampLayouts[digits], s, time.UTC)
	if err != nil {
		return "", err
	}
	return t.In(loc).Format(timestampLayouts[digits]), nil
}
