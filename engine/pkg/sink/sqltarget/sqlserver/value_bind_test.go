// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqlserver

import (
	"database/sql"
	"strings"
	"testing"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/stretchr/testify/require"
)

func TestSQLServerBindChecksTargetStorage(t *testing.T) {
	dialect := New()
	text := ir.Type{Kind: ir.KindString, Length: 2}
	lossless := &sqltarget.TargetColumn{
		Type: text, TypeName: "varchar(2)",
		Collation: "SQL_Latin1_General_CP1_CI_AS", CodePage: 1252,
	}
	value, err := dialect.Bind(text, ir.TextValue("é€"), lossless)
	require.NoError(t, err)
	require.Equal(t, mssql.NVarCharMax("é€"), value)
	require.Equal(t, "CAST(@p1 COLLATE SQL_Latin1_General_CP1_CI_AS AS varchar(2))", dialect.ValueExpr(lossless, "@p1"))
	value, err = dialect.BindText(text, ir.TextValue("é€"), lossless)
	require.NoError(t, err)
	require.Equal(t, "é€", value)
	_, err = dialect.Bind(text, ir.TextValue("中"), lossless)
	require.ErrorContains(t, err, "code page 1252")
	_, err = dialect.BindText(text, ir.TextValue("abc"), lossless)
	require.ErrorContains(t, err, "greater than the declared width 2")

	unicode := &sqltarget.TargetColumn{
		Type: text, TypeName: "nvarchar(2)", Collation: "Latin1_General_100_CI_AS_SC", CollationVersion: 2,
	}
	value, err = dialect.Bind(text, ir.TextValue("😀"), unicode)
	require.NoError(t, err)
	require.Equal(t, mssql.NVarCharMax("😀"), value)
	_, err = dialect.Bind(text, ir.TextValue("😀A"), unicode)
	require.ErrorContains(t, err, "3 UTF-16 code units")

	unicode.Collation, unicode.CollationVersion = "Chinese_PRC_CI_AS", 0
	_, err = dialect.Bind(text, ir.TextValue("😀"), unicode)
	require.ErrorContains(t, err, "Chinese_PRC_CI_AS")
	err = errors.WrapError(errors.ErrSQLTargetConvertValue, err, "table app.text column value")
	require.Equal(t, externalsource.Fatal, externalsource.Classify(err))

	wide := &sqltarget.TargetColumn{
		Type: ir.Type{Kind: ir.KindString, Length: 80}, TypeName: "nvarchar(80)",
		Collation: "Latin1_General_100_CI_AS_SC", CollationVersion: 2,
	}
	supplementary := strings.Repeat("😀", 40)
	value, err = dialect.Bind(text, ir.TextValue(supplementary), wide)
	require.NoError(t, err)
	require.Equal(t, mssql.NVarCharMax(supplementary), value)
	_, err = dialect.Bind(text, ir.TextValue(supplementary+"a"), wide)
	require.ErrorContains(t, err, "81 UTF-16 code units")

	bytes := ir.Type{Kind: ir.KindBytes, Length: 2}
	variable := &sqltarget.TargetColumn{Type: bytes, TypeName: "varbinary(2)"}
	value, err = dialect.Bind(bytes, ir.BytesValue(nil), variable)
	require.NoError(t, err)
	require.Equal(t, mssql.NVarCharMax(""), value)
	value, err = dialect.Bind(bytes, ir.NullValue, variable)
	require.NoError(t, err)
	require.Equal(t, sql.NullString{}, value)
	_, err = dialect.Bind(bytes, ir.BytesValue([]byte{0, 1, 2}), variable)
	require.ErrorContains(t, err, "greater than the declared width 2")
	fixed := &sqltarget.TargetColumn{Type: ir.Type{Kind: ir.KindBytes, Length: 2, Fixed: true}, TypeName: "binary(2)"}
	value, err = dialect.Bind(bytes, ir.BytesValue([]byte{0, 0xff}), fixed)
	require.NoError(t, err)
	require.Equal(t, mssql.NVarCharMax("00ff"), value)
	_, err = dialect.Bind(bytes, ir.BytesValue([]byte{0xff}), fixed)
	require.ErrorContains(t, err, "requires exactly 2 bytes")
}
