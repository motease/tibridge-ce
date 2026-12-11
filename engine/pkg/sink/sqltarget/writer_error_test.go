// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqltarget

import (
	"fmt"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	mssql "github.com/microsoft/go-mssqldb"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

type rejectWriteDialect struct{ Dialect }

func (rejectWriteDialect) Bind(ir.Type, ir.Value, *TargetColumn) (any, error) { return int64(1), nil }
func (rejectWriteDialect) MaxParams() int                                     { return 100 }
func (rejectWriteDialect) MaxRows() int                                       { return 100 }
func (rejectWriteDialect) UpsertSQL(*TargetTable, []int, []int, int) string   { return "INSERT test" }
func (rejectWriteDialect) ClassifyWriteError(error, *TargetTable) (string, error) {
	return "", mssql.Error{Number: 2628, Message: "SQL Server error 2628: String or binary data would be truncated."}
}

func TestDMLExecutionFailureKeepsPhaseOfItsOwnEvent(t *testing.T) {
	ft := types.NewFieldType(mysql.TypeLonglong)
	info := common.WrapTableInfo("app", &model.TableInfo{
		ID: 1, Name: ast.NewCIStr("source"),
		Columns: []*model.ColumnInfo{{ID: 1, Name: ast.NewCIStr("id"), FieldType: *ft}},
	})
	lastSnapshot := commonEvent.NewDMLEvent(common.NewDispatcherID(), 1, 1, 2, info)
	lastSnapshot.ExternalSnapshot = true
	lastSnapshot.Length, lastSnapshot.RowTypes = 1, []common.RowType{common.RowTypeInsert}
	rows := chunk.NewChunkWithCapacity(info.GetFieldSlice(), 1)
	rows.AppendInt64(0, 1)
	lastSnapshot.SetRows(rows)
	followingEvent := commonEvent.NewDMLEvent(common.NewDispatcherID(), 1, 2, 3, info)
	cache := newPlanCache(false)
	cache.plans[planKey{tableID: 1, updateTS: info.GetUpdateTS()}] = &tablePlan{
		target: &TargetTable{Schema: "replica", Name: "text", Columns: []TargetColumn{{Name: "id"}}},
		cols:   []planColumn{{ft: ft}}, dstCols: []int{0}, dstKey: []int{0},
	}
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	const rowValue = "synthetic-row-value"
	mock.ExpectExec("INSERT test").WithArgs(int64(1)).
		WillReturnError(mssql.Error{Number: 2628, Message: "String or binary data would be truncated. Truncated value: '" + rowValue + "'."})
	mock.ExpectRollback()
	w := &Writer{ctx: t.Context(), db: db, plans: cache, dialect: rejectWriteDialect{}}
	stmts, _, _, err := w.prepare([]*commonEvent.DMLEvent{lastSnapshot, followingEvent}, false)
	require.NoError(t, err)
	err = w.execTxn(stmts)
	var failure *TargetWriteError
	require.ErrorAs(t, err, &failure)
	require.True(t, failure.Snapshot)
	require.Equal(t, "replica", failure.Schema)
	require.Equal(t, "text", failure.Table)
	require.Empty(t, failure.Column)
	require.ErrorIs(t, err, errors.ErrSQLTargetInvalidConfig)
	var driverError mssql.Error
	require.ErrorAs(t, err, &driverError)
	require.EqualValues(t, 2628, driverError.Number)
	require.NotContains(t, err.Error(), rowValue)
	require.NotContains(t, fmt.Sprintf("%+v", err), rowValue)
	require.NoError(t, mock.ExpectationsWereMet())
}
