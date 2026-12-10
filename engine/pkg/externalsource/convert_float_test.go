// Copyright 2026 TenSafe, Inc.

package externalsource

import (
	"math"
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestConverterNonFiniteFloats(t *testing.T) {
	for _, typ := range []byte{mysql.TypeFloat, mysql.TypeDouble} {
		col := &model.ColumnInfo{FieldType: *types.NewFieldType(typ)}
		conv := &Converter{AllowNonFiniteFloats: true}
		nan, err := conv.Datum(col, Column{Value: "Nan"})
		require.NoError(t, err)
		require.True(t, math.IsNaN(nan.GetFloat64()))
		for _, tc := range []struct {
			value string
			sign  int
		}{
			{"Inf", 1},
			{"-Inf", -1},
			{"Infinity", 1},
			{"-Infinity", -1},
		} {
			got, err := conv.Datum(col, Column{Value: tc.value})
			require.NoError(t, err)
			require.True(t, math.IsInf(got.GetFloat64(), tc.sign), tc.value)
		}
		finite, err := conv.Datum(col, Column{Value: "1.25"})
		require.NoError(t, err)
		require.Equal(t, 1.25, finite.GetFloat64())
		nullValue, err := conv.Datum(col, Column{Null: true})
		require.NoError(t, err)
		require.True(t, nullValue.IsNull())
		_, err = conv.Datum(col, Column{Value: "1e999"})
		require.Error(t, err)

		conv.AllowNonFiniteFloats = false
		_, err = conv.Datum(col, Column{Value: "Nan"})
		require.Error(t, err)
	}
}
