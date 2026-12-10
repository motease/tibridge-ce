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

package oracleschema

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/ir"
)

// IRType returns the logical type of the column as the capture writes its
// values; ok is false for the types the capture cannot stream. It follows
// TiDBType, without the limits of TiDB types: a NUMBER without precision
// stays an unconstrained number.
func IRType(c Column) (ir.Type, bool) {
	t := strings.ToUpper(strings.TrimSpace(c.DataType))
	typ := ir.Type{SourceName: TypeText(c)}
	switch {
	case t == "NUMBER" || t == "DECIMAL" || t == "NUMERIC":
		switch {
		case c.Precision < 0 && c.Scale < 0:
			typ.Kind = ir.KindDecimal
		case c.Precision < 0:
			typ.Kind, typ.Precision, typ.Scale = ir.KindDecimal, 38, int(max(c.Scale, 0))
		case c.Scale <= 0 && c.Precision-c.Scale <= 9:
			typ.Kind, typ.Bits = ir.KindInt, 32
		case c.Scale <= 0 && c.Precision-c.Scale <= 18:
			typ.Kind, typ.Bits = ir.KindInt, 64
		case c.Scale < 0:
			typ.Kind, typ.Precision = ir.KindDecimal, int(c.Precision-c.Scale)
		default:
			typ.Kind, typ.Precision, typ.Scale = ir.KindDecimal, int(max(c.Precision, c.Scale)), int(c.Scale)
		}
	case t == "INT" || t == "INTEGER":
		typ.Kind, typ.Bits = ir.KindInt, 32
	case t == "BIGINT":
		typ.Kind, typ.Bits = ir.KindInt, 64
	case t == "SMALLINT":
		typ.Kind, typ.Bits = ir.KindInt, 16
	case t == "TINYINT":
		typ.Kind, typ.Bits = ir.KindInt, 8
	case t == "DOUBLE" || t == "BINARY_DOUBLE":
		typ.Kind = ir.KindFloat64
	case t == "REAL" || t == "BINARY_FLOAT":
		typ.Kind = ir.KindFloat32
	case t == "BIT":
		// A Dameng BIT is a boolean, 0 or 1.
		typ.Kind = ir.KindBool
	case t == "FLOAT":
		if c.Precision >= 1 && c.Precision <= 49 {
			typ.Kind = ir.KindFloat64
		} else {
			typ.Kind = ir.KindDecimal
		}
	case t == "DATE":
		typ.Kind = ir.KindTimestamp
	case t == "DATETIME":
		// Dameng's TIMESTAMP, whose scale holds its fraction digits
		typ.Kind, typ.FracDigits = ir.KindTimestamp, int(min(max(c.Scale, 0), 6))
	case timestampRE.MatchString(t):
		fsp := c.Scale
		if m := timestampRE.FindStringSubmatch(t); m[2] != "" {
			fsp, _ = strconv.ParseInt(m[2], 10, 64)
		}
		if fsp < 0 {
			fsp = 6
		}
		typ.Kind, typ.FracDigits = ir.KindTimestamp, int(min(fsp, 6))
	case PreserveZonedTimestamp(t):
		typ.Kind = ir.KindString
	case zonedRE.MatchString(t):
		typ.Kind, typ.FracDigits = ir.KindTimestampTZ, int(min(zonedFsp(c, t), 6))
	case UTCZonedTimestamp(t):
		typ.Kind, typ.FracDigits = ir.KindTimestampTZ, int(timestampFsp(c, t))
	case strings.HasPrefix(t, "TIMESTAMP") && strings.Contains(t, "LOCAL TIME ZONE"):
		typ.Kind, typ.FracDigits = ir.KindTimestamp, int(min(timestampFsp(c, t), 6))
	case t == "ROWID":
		typ.Kind, typ.Length = ir.KindString, 18
	case t == "UROWID", t == "XMLTYPE", t == "SYS.XMLTYPE", t == "BFILE", t == "LONG":
		typ.Kind = ir.KindString
	case t == "VARCHAR2", t == "NVARCHAR2", t == "VARCHAR", t == "NVARCHAR":
		typ.Kind, typ.Length = ir.KindString, int(charLength(c))
	case t == "CHAR", t == "NCHAR":
		typ.Kind, typ.Length, typ.Fixed = ir.KindString, int(charLength(c)), true
	case t == "RAW", t == "BINARY", t == "VARBINARY":
		typ.Kind, typ.Length = ir.KindBytes, int(max(c.DataLength, 1))
	case strings.HasPrefix(t, "INTERVAL"):
		// Oracle's text of the interval
		typ.Kind, typ.Length = ir.KindString, 64
	case t == "TEXT", t == "CLOB", t == "NCLOB":
		typ.Kind = ir.KindString
	case t == "BLOB":
		typ.Kind = ir.KindBytes
	default:
		return typ, false
	}
	return typ, true
}

// fspRE finds the fraction digits of TIMESTAMP(n) WITH [LOCAL] TIME ZONE.
var fspRE = regexp.MustCompile(`^TIMESTAMP\((\d)\)`)

// IRTypeYashan returns the logical type of a YashanDB column, as
// TiDBTypeYashan does for TiDB: a BIT(n) is a bit string, both
// timestamp-with-time-zone variants keep their instant, and XMLTYPE is its
// document text.
func IRTypeYashan(c Column) (ir.Type, bool) {
	t := strings.ToUpper(strings.TrimSpace(c.DataType))
	typ := ir.Type{SourceName: TypeText(c)}
	switch {
	case t == "XMLTYPE" || t == "XML":
		typ.Kind = ir.KindString
	case strings.HasPrefix(t, "TIMESTAMP") && strings.HasSuffix(t, "TIME ZONE"):
		fsp := c.Scale
		if m := fspRE.FindStringSubmatch(t); m != nil {
			fsp, _ = strconv.ParseInt(m[1], 10, 64)
		}
		if fsp < 0 {
			fsp = 6
		}
		typ.Kind, typ.FracDigits = ir.KindTimestampTZ, int(min(fsp, 6))
	case t == "BIT":
		if c.DataLength < 0 || c.DataLength > 64 {
			return typ, false
		}
		typ.Kind, typ.Length = ir.KindBit, int(max(c.DataLength, 1))
	case t == "BOOLEAN":
		typ.Kind = ir.KindBool
	case t == "TIME":
		typ.Kind, typ.FracDigits = ir.KindTime, 6
	case t == "JSON":
		typ.Kind = ir.KindJSON
	default:
		return IRType(c)
	}
	return typ, true
}
