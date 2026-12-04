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

package ir

import (
	"strconv"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

// FromTiDB maps a TiDB column type to its logical type.
func FromTiDB(ft *types.FieldType) Type {
	t := Type{SourceName: ft.InfoSchemaStr()}
	unsigned := mysql.HasUnsignedFlag(ft.GetFlag())
	switch ft.GetType() {
	case mysql.TypeTiny:
		t.Kind, t.Bits, t.Unsigned = KindInt, 8, unsigned
		t.Bool = ft.GetFlen() == 1 && !unsigned
	case mysql.TypeShort:
		t.Kind, t.Bits, t.Unsigned = KindInt, 16, unsigned
	case mysql.TypeInt24:
		t.Kind, t.Bits, t.Unsigned = KindInt, 24, unsigned
	case mysql.TypeLong:
		t.Kind, t.Bits, t.Unsigned = KindInt, 32, unsigned
	case mysql.TypeLonglong:
		t.Kind, t.Bits, t.Unsigned = KindInt, 64, unsigned
	case mysql.TypeYear:
		t.Kind = KindYear
	case mysql.TypeFloat:
		t.Kind = KindFloat32
	case mysql.TypeDouble:
		t.Kind = KindFloat64
	case mysql.TypeNewDecimal:
		t.Kind, t.Precision, t.Scale = KindDecimal, ft.GetFlen(), ft.GetDecimal()
		if t.Scale < 0 {
			t.Scale = 0
		}
	case mysql.TypeDate, mysql.TypeNewDate:
		t.Kind = KindDate
	case mysql.TypeDatetime:
		t.Kind, t.FracDigits = KindTimestamp, fsp(ft)
	case mysql.TypeTimestamp:
		t.Kind, t.FracDigits = KindTimestampTZ, fsp(ft)
	case mysql.TypeDuration:
		t.Kind, t.FracDigits = KindTime, fsp(ft)
	case mysql.TypeBit:
		t.Kind, t.Length = KindBit, ft.GetFlen()
	case mysql.TypeEnum:
		t.Kind, t.Values = KindEnum, ft.GetElems()
	case mysql.TypeSet:
		t.Kind, t.Values = KindSet, ft.GetElems()
	case mysql.TypeJSON:
		t.Kind = KindJSON
	case mysql.TypeTiDBVectorFloat32:
		t.Kind = KindVector
	case mysql.TypeString, mysql.TypeVarchar, mysql.TypeVarString:
		t.Length = ft.GetFlen()
		t.Fixed = ft.GetType() == mysql.TypeString
		if t.Length < 0 {
			t.Length = 0
		}
		if isBinary(ft) {
			t.Kind = KindBytes
		} else {
			t.Kind = KindString
		}
	case mysql.TypeTinyBlob, mysql.TypeBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
		// TEXT and BLOB lengths are byte limits; leave them unbounded.
		if isBinary(ft) {
			t.Kind = KindBytes
		} else {
			t.Kind = KindString
		}
	default:
		t.Kind = KindUnknown
	}
	return t
}

func fsp(ft *types.FieldType) int {
	if d := ft.GetDecimal(); d > 0 {
		return d
	}
	return 0
}

// isBinary follows common.ExtractColVal: string data without a character
// set is binary.
func isBinary(ft *types.FieldType) bool {
	return ft.GetCharset() == "" || ft.GetCharset() == charset.CharsetBin
}

// FromTiDBTable maps a TiDB table to an ir table. It returns the offsets in
// cols of the columns it keeps, the columns TiCDC sees: virtual generated
// columns hold no value in a row change and are left out.
func FromTiDBTable(schema, name string, cols []*model.ColumnInfo, handleKey []int64) (Table, []int) {
	t := Table{Schema: schema, Name: name}
	offsets := make([]int, 0, len(cols))
	pos := make(map[int64]int, len(cols))
	for i, col := range cols {
		if col == nil || col.IsVirtualGenerated() {
			continue
		}
		pos[col.ID] = len(t.Columns)
		t.Columns = append(t.Columns, Column{
			Name:      col.Name.O,
			Type:      FromTiDB(&col.FieldType),
			Nullable:  !mysql.HasNotNullFlag(col.GetFlag()),
			Generated: col.IsGenerated(),
		})
		offsets = append(offsets, i)
	}
	for _, id := range handleKey {
		if p, ok := pos[id]; ok {
			t.HandleKey = append(t.HandleKey, p)
		}
	}
	return t, offsets
}

// TiDBValue reads column idx of a TiDB row as a canonical value.
func TiDBValue(row *chunk.Row, idx int, ft *types.FieldType) Value {
	if row.IsNull(idx) {
		return NullValue
	}
	switch ft.GetType() {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
		if mysql.HasUnsignedFlag(ft.GetFlag()) {
			return TextValue(strconv.FormatUint(row.GetUint64(idx), 10))
		}
		return TextValue(strconv.FormatInt(row.GetInt64(idx), 10))
	case mysql.TypeYear:
		return TextValue(strconv.FormatInt(row.GetInt64(idx), 10))
	case mysql.TypeFloat:
		return TextValue(strconv.FormatFloat(float64(row.GetFloat32(idx)), 'g', -1, 32))
	case mysql.TypeDouble:
		return TextValue(strconv.FormatFloat(row.GetFloat64(idx), 'g', -1, 64))
	case mysql.TypeNewDecimal:
		d := row.GetMyDecimal(idx)
		if d == nil {
			return NullValue
		}
		return TextValue(d.String())
	case mysql.TypeDate, mysql.TypeNewDate, mysql.TypeDatetime, mysql.TypeTimestamp:
		return TextValue(row.GetTime(idx).String())
	case mysql.TypeDuration:
		return TextValue(row.GetDuration(idx, ft.GetDecimal()).String())
	case mysql.TypeBit:
		d := row.GetDatum(idx, ft)
		v, err := d.GetBinaryLiteral().ToInt(types.DefaultStmtNoWarningContext)
		if err != nil {
			// A BIT column is at most 64 bits wide, so this cannot fail.
			return BytesValue(d.GetBinaryLiteral())
		}
		return TextValue(strconv.FormatUint(v, 10))
	case mysql.TypeEnum:
		return TextValue(row.GetEnum(idx).Name)
	case mysql.TypeSet:
		return TextValue(row.GetSet(idx).Name)
	case mysql.TypeJSON:
		return TextValue(row.GetJSON(idx).String())
	case mysql.TypeTiDBVectorFloat32:
		return TextValue(row.GetVectorFloat32(idx).String())
	case mysql.TypeString, mysql.TypeVarchar, mysql.TypeVarString,
		mysql.TypeTinyBlob, mysql.TypeBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
		b := row.GetBytes(idx)
		if isBinary(ft) {
			if b == nil {
				b = []byte{}
			}
			return BytesValue(b)
		}
		return TextValue(string(b))
	default:
		d := row.GetDatum(idx, ft)
		s, err := d.ToString()
		if err != nil {
			return BytesValue(d.GetBytes())
		}
		return TextValue(s)
	}
}
