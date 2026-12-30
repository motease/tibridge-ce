// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package metrics

import (
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func nativeTestBatch() []*event.DMLEvent {
	return []*event.DMLEvent{
		{
			TableInfo: &common.TableInfo{TableName: common.TableName{
				Schema: "Sales", Table: "order.items", TargetSchema: "public", TargetTable: "order_copy",
			}},
			Length: 3, ApproximateSize: 42,
			RowTypes: []common.RowType{common.RowTypeInsert, common.RowTypeUpdate, common.RowTypeUpdate, common.RowTypeDelete},
		},
		{
			TableInfo: &common.TableInfo{TableName: common.TableName{Schema: "Sales.order", Table: "items"}},
			Length:    1, ApproximateSize: 11, RowTypes: []common.RowType{common.RowTypeInsert},
		},
	}
}

func TestNativeDMLMetrics(t *testing.T) {
	c := new(nativeDMLCollector)
	id := common.NewChangeFeedIDWithName("web-test", "")
	require.Nil(t, c.acquire(id), "CLI writers should not create native metrics")
	c.start(t.TempDir())
	defer c.shutdown(true)
	stats := &Statistics{native: c.acquire(id)}
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(c)
	check := func(active, bytes float64, expected map[string]float64) {
		t.Helper()
		fams, err := reg.Gather()
		require.NoError(t, err)
		found := make(map[string]float64)
		for _, family := range fams {
			for _, m := range family.Metric {
				l := make(map[string]string)
				for _, label := range m.Label {
					l[label.GetName()] = label.GetValue()
				}
				require.Equal(t, "default", l["namespace"])
				require.Equal(t, "web-test", l["changefeed"])
				require.Equal(t, strconv.FormatUint(id.ID().Low, 10), l["gid_low"])
				require.Equal(t, strconv.FormatUint(id.ID().High, 10), l["gid_high"])
				require.Equal(t, strconv.FormatInt(stats.native.state.Epoch, 10), l["epoch"])
				switch family.GetName() {
				case "ticdc_sink_table_dml_active":
					require.Equal(t, active, m.GetGauge().GetValue())
				case "ticdc_sink_table_dml_partial":
					require.Zero(t, m.GetGauge().GetValue())
				case "ticdc_sink_table_dml_bytes_total":
					require.Equal(t, bytes, m.GetCounter().GetValue())
				case "ticdc_sink_table_dml_rows_total":
					found[l["schema"]+"/"+l["table"]+"/"+l["operation"]] = m.GetCounter().GetValue()
				default:
					t.Fatalf("unexpected metrics family %s", family.GetName())
				}
			}
		}
		if len(expected) == 0 {
			require.Len(t, fams, 3)
		} else {
			require.Len(t, fams, 4)
		}
		require.Equal(t, expected, found)
	}
	check(1, 0, map[string]float64{})
	batch := nativeTestBatch()
	stats.RecordNativeDML(batch)
	batch[0].ExternalSnapshot = true
	stats.RecordNativeDML(batch[:1])
	expected := map[string]float64{
		"Sales/order.items/insert": 1, "Sales/order.items/update": 1, "Sales/order.items/delete": 1,
		"Sales.order/items/insert": 1, "Sales.order/items/update": 0, "Sales.order/items/delete": 0,
	}
	check(1, 53, expected)
	stats.native.release()
	check(0, 53, expected)
}

func TestNativeDMLResumeAndRestart(t *testing.T) {
	dir := t.TempDir()
	c := new(nativeDMLCollector)
	id := common.NewChangeFeedIDWithName("web-test", "")
	c.start(dir)
	defer c.shutdown(true)
	stats := &Statistics{native: c.acquire(id)}
	epoch := stats.native.state.Epoch
	batch := nativeTestBatch()
	verify := func(n uint64, active, partial bool) {
		t.Helper()
		s, ok := stats.native.snapshot(false)
		require.True(t, ok)
		require.Equal(t, epoch, s.Epoch)
		require.Equal(t, active, s.Active)
		require.Equal(t, partial, s.Partial)
		require.Equal(t, uint64(53)*n, s.Bytes)
		require.ElementsMatch(t, []nativeCounts{
			{nativeTable{"Sales", "order.items"}, n, n, n},
			{nativeTable{"Sales.order", "items"}, n, 0, 0},
		}, s.Tables)
	}

	stats.RecordNativeDML(batch)
	stats.native.release()
	verify(1, false, false)
	stats.native = c.acquire(id)
	stats.RecordNativeDML(batch)
	verify(2, true, false)
	c.shutdown(true)
	c.start(dir)
	stats.native = c.acquire(id)
	verify(2, true, false)
	stats.RecordNativeDML(batch)
	verify(3, true, false)
	c.shutdown(false)
	c.start(dir)
	stats.native = c.acquire(id)
	verify(3, true, true)
	// Recreating a feed under its old display name must not inherit totals.
	replacement := c.acquire(common.NewChangeFeedIDWithName("web-test", ""))
	c.remove(id)
	require.FileExists(t, replacement.path)
	require.NoFileExists(t, stats.native.path)
	s, ok := replacement.snapshot(false)
	require.True(t, ok)
	require.Zero(t, s.Bytes)
	require.False(t, s.Partial)
	require.Empty(t, s.Tables)
}

func TestNativeDMLConcurrentWriters(t *testing.T) {
	c := new(nativeDMLCollector)
	c.start(t.TempDir())
	defer c.shutdown(true)
	id := common.NewChangeFeedIDWithName("web-test", "")
	stats := &Statistics{native: c.acquire(id)}
	batch := nativeTestBatch()
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				stats.RecordNativeDML(batch)
			}
		}()
	}
	for range 100 {
		s, ok := stats.native.snapshot(false)
		require.True(t, ok)
		for _, table := range s.Tables {
			require.Equal(t, s.Bytes, table.Insert*53)
		}
	}
	wg.Wait()
	s, ok := stats.native.snapshot(false)
	require.True(t, ok)
	require.Equal(t, uint64(53*400), s.Bytes)
}

func TestNativeDMLDamagedSnapshot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tibridge-dml")
	id := common.NewChangeFeedIDWithName("web-test", "")
	require.NoError(t, os.Mkdir(path, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(path, nativeDMLFilename(id)), []byte("{"), 0600))
	c := new(nativeDMLCollector)
	c.start(dir)
	defer c.shutdown(true)
	stats := &Statistics{native: c.acquire(id)}
	stats.RecordNativeDML(nativeTestBatch())
	s, ok := stats.native.snapshot(false)
	require.True(t, ok)
	require.True(t, s.Partial)
	require.Equal(t, uint64(53), s.Bytes)
}
