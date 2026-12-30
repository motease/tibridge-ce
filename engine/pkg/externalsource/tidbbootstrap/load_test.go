// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// TiBridge CE contributions by TenSafe.

package tidbbootstrap

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/stretchr/testify/require"
)

func TestSnapshotEventUsesNativeSourceTypes(t *testing.T) {
	model, err := externalsource.TableInfoFromCreateSQL(
		"CREATE TABLE orders (id bigint primary key, amount decimal(20,4), content varbinary(8))", 1)
	require.NoError(t, err)
	info := common.WrapTableInfo("app", model).CloneWithRouting("public", "orders_copy")
	tbl := &mysqlbinlog.Table{Schema: "app", Name: "orders", Key: []int{0}, Columns: []mysqlbinlog.Column{
		{Name: "id"}, {Name: "amount"}, {Name: "content"},
	}}
	require.NoError(t, sourceShape(tbl, info, false))
	converter := externalsource.NewConverter(externalsource.BinaryRaw)
	converter.ExactNumbers = true
	base := externalsource.RowChange{SourceTable: "app.orders", Op: externalsource.OpInsert, After: []externalsource.Column{
		{Name: "id", Value: "9007199254740993", Key: true},
		{Name: "amount", Value: "1234567890123456.0001"},
		{Name: "content", Value: string([]byte{0xff, 0}), Raw: true},
	}}
	event, err := snapshotEvent(converter, info, []externalsource.RowChange{base}, 123, false)
	require.NoError(t, err)
	require.Equal(t, int32(1), event.Len())
	require.Equal(t, uint64(123), uint64(event.GetCommitTs()))
	require.Equal(t, "orders_copy", event.TableInfo.GetTargetTableName())
	row, ok := event.GetNextRow()
	require.True(t, ok)
	cols := info.GetColumns()
	require.Equal(t, "9007199254740993", ir.TiDBValue(&row.Row, 0, &cols[0].FieldType).Text)
	require.Equal(t, "1234567890123456.0001", ir.TiDBValue(&row.Row, 1, &cols[1].FieldType).Text)
	require.Equal(t, []byte{0xff, 0}, ir.TiDBValue(&row.Row, 2, &cols[2].FieldType).Bytes)
	base.After[2].Value = ""
	_, err = snapshotEvent(converter, info, []externalsource.RowChange{base}, 123, true)
	require.ErrorContains(t, err, "Oracle target cannot preserve an empty non-NULL value")
}
