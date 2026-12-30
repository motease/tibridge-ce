// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysql

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestNativeDMLSafeModeUpdate(t *testing.T) {
	for _, name := range []string{"mysql", "tidb"} {
		t.Run(name, func(t *testing.T) {
			metrics.StartNativeDML(t.TempDir())
			defer metrics.StopNativeDML(true)
			registry := prometheus.NewRegistry()
			metrics.InitMetrics(registry)
			id := common.NewChangeFeedIDWithName(name, "")
			stats := metrics.NewStatistics(id, common.DefaultKeyspaceID, "TxnSink")
			defer stats.Close()
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			cfg := &Config{SafeMode: true, IsTiDB: name == "tidb", DMLMaxRetry: 1}
			w := NewWriter(t.Context(), 0, db, cfg, id, stats, nil)
			defer w.Close()
			pk := types.NewFieldType(mysql.TypeLong)
			pk.SetFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
			info := common.WrapTableInfo("app", &model.TableInfo{
				ID: 1, Name: ast.NewCIStr("orders"), PKIsHandle: true,
				Columns: []*model.ColumnInfo{
					{ID: 1, Name: ast.NewCIStr("id"), FieldType: *pk, State: model.StatePublic},
					{ID: 2, Name: ast.NewCIStr("amount"), FieldType: *types.NewFieldType(mysql.TypeLong), Offset: 1, State: model.StatePublic},
				},
			})
			flush := func() error {
				ev := event.NewDMLEvent(common.NewDispatcherID(), 1, 10, 11, info)
				data := chunk.NewChunkWithCapacity(info.GetFieldSlice(), 2)
				for _, value := range []int64{5, 6} {
					data.AppendInt64(0, 42)
					data.AppendInt64(1, value)
				}
				ev.Length, ev.RowTypes = 1, []common.RowType{common.RowTypeUpdate, common.RowTypeUpdate}
				ev.SetRows(data)
				return w.Flush([]*event.DMLEvent{ev})
			}
			// A dry-run update is simulated. The real update issues two SQL
			// statements but must only count as one logical update.
			cfg.DryRun = true
			require.NoError(t, flush())
			cfg.DryRun = false
			mock.ExpectBegin()
			mock.ExpectExec("DELETE FROM").WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec("REPLACE INTO").WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()
			require.NoError(t, flush())
			require.NoError(t, mock.ExpectationsWereMet())
			families, err := registry.Gather()
			require.NoError(t, err)
			counts := map[string]float64{}
			for _, family := range families {
				if family.GetName() != "ticdc_sink_table_dml_rows_total" {
					continue
				}
				for _, m := range family.Metric {
					for _, l := range m.Label {
						if l.GetName() == "operation" {
							counts[l.GetValue()] = m.GetCounter().GetValue()
						}
					}
				}
			}
			require.Equal(t, map[string]float64{"insert": 0, "update": 1, "delete": 0}, counts)
		})
	}
}
