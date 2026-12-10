// Copyright 2026 TenSafe, Inc.

package oracle

import (
	"strings"
	"testing"

	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/stretchr/testify/require"
)

func TestBindOracleNumberPrecision(t *testing.T) {
	d := NewStrict()
	col := &sqltarget.TargetColumn{Name: "AMOUNT", TypeName: "NUMBER", Type: ir.Type{Kind: ir.KindDecimal}}
	for _, value := range []string{
		"12345678901234567890123456789012345678",
		"-000123.450000", "000.0", ".01", "9.8E125", "1e-130",
		"123" + strings.Repeat("0", 100),
	} {
		out, err := d.Bind(ir.Type{Kind: ir.KindDecimal}, ir.TextValue(value), col)
		require.NoError(t, err, value)
		require.Equal(t, value, out)
	}
	for _, value := range []string{
		"123456789012345678901234567890123456789012345678901234567890",
		"0.12345678901234567890123456789012345678901234567890123456789",
		"1E126", "-1E-131", "1e2147483648", "1.2.3",
	} {
		out, err := d.Bind(ir.Type{Kind: ir.KindDecimal}, ir.TextValue(value), col)
		require.Nil(t, out)
		require.ErrorContains(t, err, "AMOUNT")
		require.ErrorContains(t, err, "manual confirmation required")
	}
	out, err := d.Bind(ir.Type{Kind: ir.KindBool}, ir.TextValue("true"), col)
	require.NoError(t, err)
	require.Equal(t, "1", out)
	out, err = d.Bind(ir.Type{Kind: ir.KindDecimal}, ir.NullValue, col)
	require.NoError(t, err)
	require.Nil(t, out)
}
