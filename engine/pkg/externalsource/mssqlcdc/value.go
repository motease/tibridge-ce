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

package mssqlcdc

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
)

// Value is the text of a value the driver read, in the form the TiDB
// converter parses. Time values with a nonzero 100ns digit are rejected by
// this microsecond conversion. ExactValue retains it for existing text mappings.
// datetimeoffset values are converted to loc, the time zone of the target
// sessions. Binary values hold their raw bytes.
func Value(c *Column, v any, loc *time.Location) (string, error) {
	switch v := v.(type) {
	case int64:
		return strconv.FormatInt(v, 10), nil
	case bool:
		if v {
			return "1", nil
		}
		return "0", nil
	case float64:
		if c.DataType == "real" {
			return strconv.FormatFloat(v, 'g', -1, 32), nil
		}
		return strconv.FormatFloat(v, 'g', -1, 64), nil
	case time.Time:
		if c.CutsTime() && v.Nanosecond()%1000 != 0 {
			text, _ := ExactValue(c, v, loc)
			return "", errors.ErrExternalSourcePrecisionLoss.GenWithStackByArgs(fmt.Sprintf(
				"column %s (%s): value %q has more than six fractional digits; manual confirmation required before changing the target mapping",
				c.Name, TypeText(*c), text))
		}
		return timeText(c, v, loc, min(int(c.Scale), 6)), nil
	case string:
		return v, nil
	case []byte:
		switch c.DataType {
		case "uniqueidentifier":
			return uuidText(v)
		case "decimal", "numeric", "money", "smallmoney":
			// the driver sends the decimal digits as text
			return string(v), nil
		}
		return string(v), nil
	default:
		return "", fmt.Errorf("unsupported value %T", v)
	}
}

// ExactValue is Value, except that time values keep every fraction digit
// and datetimeoffset values their UTC offset (OffsetTime): the text a target
// column of a text type holds.
func ExactValue(c *Column, v any, loc *time.Location) (string, error) {
	if t, ok := v.(time.Time); ok {
		if c.DataType == "datetimeoffset" {
			return OffsetTime(c, t), nil
		}
		return ExactTime(c, t, loc), nil
	}
	return Value(c, v, loc)
}

// timeLayouts index by the fraction digits kept.
var timeLayouts = [8]string{
	"2006-01-02 15:04:05",
	"2006-01-02 15:04:05.0",
	"2006-01-02 15:04:05.00",
	"2006-01-02 15:04:05.000",
	"2006-01-02 15:04:05.0000",
	"2006-01-02 15:04:05.00000",
	"2006-01-02 15:04:05.000000",
	"2006-01-02 15:04:05.0000000",
}

// ExactTime is the text of a time value with every source fraction digit.
func ExactTime(c *Column, t time.Time, loc *time.Location) string {
	return timeText(c, t, loc, min(int(c.Scale), len(timeLayouts)-1))
}

// OffsetTime is the text of a datetimeoffset value with every fraction digit
// and its UTC offset, as "2006-01-02 15:04:05.1234567 +05:45": Value writes
// it as the time in the time zone of the target sessions, without the
// offset.
func OffsetTime(c *Column, t time.Time) string {
	return t.Format(timeLayouts[min(int(c.Scale), len(timeLayouts)-1)] + " -07:00")
}

func timeText(c *Column, t time.Time, loc *time.Location, digits int) string {
	switch c.DataType {
	case "date":
		return t.Format("2006-01-02")
	case "datetimeoffset":
		if loc == nil {
			loc = time.UTC
		}
		t = t.In(loc)
	}
	// Format truncates the fraction to its digits; sys.columns scales
	// datetime as 3 and smalldatetime as 0.
	s := t.Format(timeLayouts[digits])
	if c.DataType == "time" {
		return s[len("2006-01-02 "):]
	}
	return s
}

// uuidText formats the 16 bytes of a uniqueidentifier as SQL Server prints
// it: the first three groups are little-endian on the wire.
func uuidText(b []byte) (string, error) {
	if len(b) != 16 {
		return "", fmt.Errorf("uniqueidentifier value of %d bytes, not 16", len(b))
	}
	var u [16]byte
	u[0], u[1], u[2], u[3] = b[3], b[2], b[1], b[0]
	u[4], u[5] = b[5], b[4]
	u[6], u[7] = b[7], b[6]
	copy(u[8:], b[8:])
	h := hex.EncodeToString(u[:])
	return strings.ToUpper(h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]), nil
}

// rawText is a chunk key value as the row carries it: binary values keep
// their bytes and time values every fraction digit, so that resuming after
// the value never reads a row twice forever.
func rawText(c *Column, v any, loc *time.Location) (string, error) {
	switch v := v.(type) {
	case []byte:
		if c.Binary() {
			return string(v), nil
		}
	case time.Time:
		digits := min(int(c.Scale), len(timeLayouts)-1)
		s := v.Format(timeLayouts[digits])
		if c.DataType == "time" {
			return s[len("2006-01-02 "):], nil
		}
		if c.DataType == "date" {
			return s[:len("2006-01-02")], nil
		}
		return s, nil
	}
	return Value(c, v, loc)
}
