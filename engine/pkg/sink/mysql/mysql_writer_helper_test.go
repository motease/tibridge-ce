// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysql

import (
	"strings"
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestCompositeBatchKeyWithEmbeddedNUL(t *testing.T) {
	text := types.NewFieldType(mysql.TypeVarchar)
	text.SetCharset("utf8mb4")
	text.SetCollate("utf8mb4_general_ci")
	raw := types.NewFieldType(mysql.TypeVarchar)
	raw.SetCharset("binary")
	raw.SetCollate("binary")
	info := common.WrapTableInfo("app", &model.TableInfo{
		ID: 1, Name: ast.NewCIStr("links"),
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("label"), FieldType: *text},
			{ID: 2, Name: ast.NewCIStr("code"), FieldType: *raw, Offset: 1},
		},
		Indices: []*model.IndexInfo{{
			ID: 1, Name: ast.NewCIStr("PRIMARY"), Primary: true, Unique: true, State: model.StatePublic,
			Columns: []*model.IndexColumn{{Name: ast.NewCIStr("label")}, {Name: ast.NewCIStr("code"), Offset: 1}},
		}},
	})
	insert := func(label, code string, ts uint64) *event.DMLEvent {
		ev := event.NewDMLEvent(common.NewDispatcherID(), 1, ts-1, ts, info)
		data := chunk.NewChunkWithCapacity(info.GetFieldSlice(), 1)
		data.AppendString(0, label)
		data.AppendBytes(1, []byte(code))
		ev.Length, ev.RowTypes = 1, []common.RowType{common.RowTypeInsert}
		ev.SetRows(data)
		return ev
	}
	key := func(ev *event.DMLEvent) []byte {
		row := ev.Rows.GetRow(0)
		_, k := genKeyAndHash(&row, info)
		return k
	}
	// Both tuples used to encode as a\x00b\x00c\x00. The normal batch path
	// treated two distinct inserts as a duplicate, or dropped the first
	// insert when the second event was a delete.
	a, b := insert("a\x00b", "c", 10), insert("a", "b\x00c", 20)
	require.NotEqual(t, key(a), key(b))
	require.Equal(t, key(b), key(insert("A", "b\x00c", 30)))
	require.NotEqual(t, key(b), key(insert("a", "B\x00c", 30)))
	require.NotEqual(t, key(insert("", "\x00", 30)), key(insert("\x00", "", 30)))
	long := strings.Repeat("表", 50)
	require.NotEqual(t, key(insert(long+"\x00", "x", 30)), key(insert(long, "\x00x", 30)))

	w := &Writer{}
	for _, kind := range []common.RowType{common.RowTypeInsert, common.RowTypeDelete} {
		b.RowTypes[0] = kind
		changes, commits, err := w.buildRowChangesForUnSafeBatch([]*event.DMLEvent{a, b}, info)
		require.NoError(t, err)
		require.Len(t, changes, 2)
		require.Equal(t, []uint64{10, 20}, commits)
	}
}
