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
	"github.com/pingcap/ticdc/pkg/ir"
)

// IRType returns the logical type of the column as the capture writes its
// values (times at most to the microsecond, instants as wall clocks of the
// sink time zone); ok is false for types it does not replicate.
func IRType(c Column) (ir.Type, bool) {
	typ := ir.Type{SourceName: TypeText(c)}
	chars := int(c.MaxLength)
	if chars > 0 && (c.DataType == "nchar" || c.DataType == "nvarchar") {
		chars /= 2
	}
	if chars < 0 {
		chars = 0
	}
	scale := int(min(c.Scale, 6))
	switch c.DataType {
	case "tinyint":
		typ.Kind, typ.Bits, typ.Unsigned = ir.KindInt, 8, true
	case "smallint":
		typ.Kind, typ.Bits = ir.KindInt, 16
	case "int":
		typ.Kind, typ.Bits = ir.KindInt, 32
	case "bigint":
		typ.Kind, typ.Bits = ir.KindInt, 64
	case "bit":
		typ.Kind = ir.KindBool
	case "decimal", "numeric":
		typ.Kind, typ.Precision, typ.Scale = ir.KindDecimal, int(c.Precision), int(c.Scale)
	case "money":
		typ.Kind, typ.Precision, typ.Scale = ir.KindDecimal, 19, 4
	case "smallmoney":
		typ.Kind, typ.Precision, typ.Scale = ir.KindDecimal, 10, 4
	case "float":
		typ.Kind = ir.KindFloat64
	case "real":
		typ.Kind = ir.KindFloat32
	case "date":
		typ.Kind = ir.KindDate
	case "smalldatetime":
		typ.Kind = ir.KindTimestamp
	case "datetime":
		typ.Kind, typ.FracDigits = ir.KindTimestamp, 3
	case "datetime2":
		typ.Kind, typ.FracDigits = ir.KindTimestamp, scale
	case "datetimeoffset":
		typ.Kind, typ.FracDigits = ir.KindTimestampTZ, scale
	case "time":
		typ.Kind, typ.FracDigits = ir.KindTime, scale
	case "char", "nchar":
		typ.Kind, typ.Length, typ.Fixed = ir.KindString, chars, true
	case "varchar", "nvarchar":
		typ.Kind, typ.Length = ir.KindString, chars
	case "text", "ntext", "xml":
		typ.Kind = ir.KindString
	case "binary":
		typ.Kind, typ.Length, typ.Fixed = ir.KindBytes, chars, true
	case "varbinary", "image":
		typ.Kind, typ.Length = ir.KindBytes, chars
	case "timestamp", "rowversion":
		typ.Kind, typ.Length = ir.KindBytes, 8
	case "uniqueidentifier":
		typ.Kind = ir.KindUUID
	default:
		return typ, false
	}
	return typ, true
}
