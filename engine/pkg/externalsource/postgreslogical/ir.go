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

package postgreslogical

import (
	"github.com/pingcap/ticdc/pkg/ir"
)

// IRType returns the logical type of the column as the capture writes its
// values; ok is false for types it does not replicate. It follows TiDBType,
// without the limits of TiDB types: numerics of any precision, uuid and
// interval keep their kinds.
func IRType(c Column) (ir.Type, bool) {
	typ := ir.Type{SourceName: c.Type}
	frac := func() int {
		if c.Mod < 0 || c.Mod > 6 {
			return 6
		}
		return int(c.Mod)
	}
	length := func() int {
		if c.Mod < 4 {
			return 0
		}
		return int(c.Mod - 4)
	}
	switch {
	case c.LargeObject:
		typ.Kind = ir.KindBytes
		return typ, true
	case c.Category == 'A':
		typ.Kind = ir.KindString
		return typ, true
	case c.Kind == 'e':
		typ.Kind, typ.Length = ir.KindString, 255
		return typ, true
	}
	switch c.OID {
	case oidBool:
		typ.Kind = ir.KindBool
	case oidInt2:
		typ.Kind, typ.Bits = ir.KindInt, 16
	case oidInt4:
		typ.Kind, typ.Bits = ir.KindInt, 32
	case oidInt8:
		typ.Kind, typ.Bits = ir.KindInt, 64
	case oidOID:
		typ.Kind, typ.Bits, typ.Unsigned = ir.KindInt, 32, true
	case oidNumeric:
		typ.Kind = ir.KindDecimal
		if c.Mod >= 4 {
			typ.Precision, typ.Scale = int((c.Mod-4)>>16&0xffff), int((((c.Mod-4)&0x7ff)^1024)-1024)
		}
	case oidFloat4:
		typ.Kind = ir.KindFloat32
	case oidFloat8:
		typ.Kind = ir.KindFloat64
	case oidBpchar:
		typ.Kind, typ.Length, typ.Fixed = ir.KindString, length(), true
	case oidVarchar:
		typ.Kind, typ.Length = ir.KindString, length()
	case oidText, oidXML:
		typ.Kind = ir.KindString
	case oidName:
		typ.Kind, typ.Length = ir.KindString, 64
	case oidBytea:
		typ.Kind = ir.KindBytes
	case oidDate:
		typ.Kind = ir.KindDate
	case oidTimestamp:
		typ.Kind, typ.FracDigits = ir.KindTimestamp, frac()
	case oidTimestamptz:
		typ.Kind, typ.FracDigits = ir.KindTimestampTZ, frac()
	case oidTime:
		typ.Kind, typ.FracDigits = ir.KindTime, frac()
	case oidTimetz:
		typ.Kind, typ.Length = ir.KindString, 32
	case oidInterval:
		typ.Kind, typ.FracDigits = ir.KindInterval, frac()
	case oidUUID:
		typ.Kind = ir.KindUUID
	case oidJSON, oidJSONB:
		typ.Kind = ir.KindJSON
	case oidInet, oidCidr:
		typ.Kind, typ.Length = ir.KindString, 43
	case oidMacaddr:
		typ.Kind, typ.Length = ir.KindString, 17
	case oidMacaddr8:
		typ.Kind, typ.Length = ir.KindString, 23
	case oidMoney:
		typ.Kind, typ.Length = ir.KindString, 32
	case oidBit, oidVarbit:
		// the capture writes the bits as a string of 0 and 1
		typ.Kind = ir.KindString
		if c.Mod > 0 {
			typ.Length = int(c.Mod)
		}
	default:
		return typ, false
	}
	return typ, true
}
