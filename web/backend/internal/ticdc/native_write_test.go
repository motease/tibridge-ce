// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNativeWrites(t *testing.T) {
	const labels = `namespace="default",changefeed="web-test",epoch="1700000000000000000",gid_low="14",gid_high="15"`
	const legacy = `process_start_time_seconds 1.73e+09
ticdc_sink_dml_event_count{namespace="default",changefeed="web-test"} 4
ticdc_sink_write_bytes_total{namespace="default",changefeed="web-test",type="TxnSink"} 6.54e+02
ticdc_sink_write_bytes_total{namespace="default",changefeed="web-test",type="Other"} 10000
`
	header := func(active, bytes int) string {
		return fmt.Sprintf("%s{%s} %d\n%s{%s} 0\n%s{%s} %d\n", nativeDMLActive, labels, active, nativeDMLPartial, labels, nativeDMLBytes, labels, bytes)
	}
	rows := func(name string, ins, upd, del int) string {
		line := func(op string, n int) string {
			return fmt.Sprintf("%s{%s,operation=%q,schema=\"sales\",table=%q} %d\n", nativeDMLRows, labels, op, name, n)
		}
		return line("insert", ins) + line("update", upd) + line("delete", del)
	}
	gen := nativeGeneration{Low: 14, High: 15}
	t.Run("strict scoped series", func(t *testing.T) {
		parse := func(data string) (nativeObservation, bool) {
			m, err := parseNativeWrites(strings.NewReader(data), map[string]nativeGeneration{"web-test": gen})
			v, ok := m["web-test"]
			return v, err == nil && ok
		}
		if v, ok := parse(legacy); !ok || !v.Legacy || v.Counts.Rows != 4 || v.Counts.Bytes != 654 {
			t.Fatalf("legacy: %+v", v)
		}
		const name = "U,}\n\"\\T"
		precise := header(1, 500) + rows(name, 3, 1, 1)
		if v, ok := parse(legacy + precise); !ok || v.Legacy || v.Counts.Rows != 5 || v.Counts.Bytes != 500 || v.Counts.Tables["sales."+name].Insert != 3 {
			t.Fatalf("mixed: %+v", v)
		}
		for _, invalid := range []string{
			legacy + strings.ReplaceAll(precise, `gid_high="15"`, `gid_high="17"`),
			legacy + strings.ReplaceAll(precise, "default", "another") + header(1, 1) + header(1, 1),
			strings.ReplaceAll(precise, "default", "another"),
			strings.Replace(precise, "1700000000000000000", "1800000000000000000", 1),
			strings.Replace(precise, " 500", " NaN", 1),
			strings.Replace(precise, " 500", " 1.25", 1),
			strings.Replace(precise, " 500", " 9007199254740993", 1),
			precise[:strings.LastIndex(precise, nativeDMLRows)],
			precise + rows(name, 3, 1, 1),
			precise + nativeDMLRows + `{changefeed="truncated`,
		} {
			if v, ok := parse(invalid); ok {
				t.Fatalf("accepted invalid series %+v", v)
			}
		}
	})
	t.Run("counter reset and freshness", func(t *testing.T) {
		l := nativeWriteLedger{}
		task := Task{State: "running", LastStartedAt: "first"}
		at := time.Now().UTC()
		sample := func(epoch string, rows int64, offset time.Duration) error {
			return l.observe(task, nativeObservation{Epoch: epoch, Active: true, Counts: nativeTotals{Rows: rows, Bytes: rows * 10}}, at.Add(offset))
		}
		if err := sample("100", 3, 0); err != nil || l.RowsPerSecond != nil {
			t.Fatal(err)
		}
		if err := sample("100", 13, 5*time.Second); err != nil || l.RowsPerSecond == nil || *l.RowsPerSecond != 2 || *l.BytesPerSecond != 20 {
			t.Fatalf("rates %+v", l)
		}
		if err := sample("100", 4, 6*time.Second); err == nil || l.totals().Rows != 13 {
			t.Fatal("counter rollback accepted")
		}
		task.LastStartedAt = "second"
		if err := sample("100", 16, 7*time.Second); err != nil || l.RowsPerSecond != nil {
			t.Fatal("rate across pause", err)
		}
		if err := sample("110", 2, 10*time.Second); err != nil || l.RowsPerSecond != nil || l.totals().Rows != 18 || !l.Partial {
			t.Fatal("reset not accounted for", err)
		}
		if err := sample("110", 2, 11*time.Second); err != nil || l.totals().Rows != 18 || l.RowsPerSecond == nil || *l.RowsPerSecond != 0 {
			t.Fatal("duplicate sample", err)
		}
		if err := sample("100", 32, 12*time.Second); err == nil || l.totals().Rows != 18 {
			t.Fatal("accepted retired epoch")
		}
	})
	t.Run("combined workers and non-log history", func(t *testing.T) {
		rate := 2.0
		a := &NativeWrites{Rows: 3, Bytes: int64Pointer(200), RowsPerSecond: &rate, SampledAt: "2026-12-30T10:10:00Z"}
		b := &NativeWrites{Rows: 2, Bytes: int64Pointer(100), RowsPerSecond: &rate, SampledAt: "2026-12-30T10:10:05Z"}
		a.setOperations(nativeOperations{Insert: 2, Update: 1})
		b.setOperations(nativeOperations{Insert: 1, Delete: 1})
		stats := TaskStatistics{NativeWrites: a, IncrementalSyncedRows: int64Pointer(3)}
		stats.include(TaskStatistics{NativeWrites: b, IncrementalSyncedRows: int64Pointer(2)})
		stage := StageProgress{NativeWrites: a, ChangeWritten: int64Pointer(3)}
		stage.include(StageProgress{NativeWrites: b, ChangeWritten: int64Pointer(2)})
		for _, total := range []*NativeWrites{stats.NativeWrites, stage.NativeWrites} {
			if total.Rows != 5 || *total.Bytes != 300 || *total.InsertedRows != 3 || *total.UpdatedRows != 1 || *total.DeletedRows != 1 || total.Partial || total.SampledAt != a.SampledAt {
				t.Fatalf("combined: %+v", total)
			}
			tv := TaskTelemetry{State: "running", NativeWrites: total, Processes: map[string]TaskProcessMetric{"table": {Up: true}}}
			if rate := incrementalWriteRate(tv); rate == nil || *rate != 4 || telemetryThroughput(tv) != 4 {
				t.Fatal("no rate without log phase")
			}
			tv.State = "paused"
			if incrementalWriteRate(tv) != nil || telemetryThroughput(tv) != 0 {
				t.Fatal("paused sample contributed to current rate")
			}
		}
		if missing := combineNativeWrites(nil, a); !missing.Partial || missing.RowsPerSecond != nil || missing.Rows != 3 || a.Partial || a.RowsPerSecond == nil {
			t.Fatal("partial group affected parent sample")
		}
		if combineNativeWrites(nil, nil) != nil {
			t.Fatal("unrelated replication acquired a native counter")
		}
	})
	for _, engine := range []string{"tidb", "mysql", "postgres", "oracle", "mssql"} {
		t.Run(engine, func(t *testing.T) {
			var body atomic.Value
			var reads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/metrics":
					reads.Add(1)
					_, _ = io.WriteString(w, body.Load().(string))
				case "/api/v2/captures":
					_, _ = io.WriteString(w, `{"total":1}`)
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			task := nativeBootstrapTestTask()
			task.TargetEngine, task.TiDBCDCAddress = engine, server.URL
			task.ID, task.Name, task.State, task.LastStartedAt = "counter", "counter", "running", "run1"
			task.PID = os.Getpid()
			task.Objects = append(task.Objects, Object{Kind: "table", Source: "sales.other", TargetSchema: "public", TargetTable: "renamed"})
			task.Incremental = &IncrementalStart{Mode: "current", Identity: "tidb:11", Resolved: "123", BaselineConfirmed: true}
			store := newTestStore(t)
			if err := os.Mkdir(store.path(task.ID, ""), 0700); err != nil {
				t.Fatal(err)
			}
			store.tasks[task.ID] = &task
			state := nativeState{FeedID: task.TiDBChangefeedID, StartTS: 123, ClusterID: 11, Fingerprint: nativeFingerprint(task), Generation: &gen, IncrementalBound: true}
			bind := func() {
				t.Helper()
				if err := writeNativeState(store.path(task.ID, "tidb-native.json"), state); err != nil {
					t.Fatal(err)
				}
			}
			bind()
			ctx := context.Background()
			c := &Controller{store: store}
			if store.nativeWrites(task).total != nil {
				t.Fatal("fabricated an initial zero")
			}
			check := func(n, b int64) TaskStatistics {
				t.Helper()
				before := reads.Load()
				stats, err := c.CachedStatistics(task.ID)
				if err != nil || stats.NativeWrites == nil || stats.NativeWrites.Rows != n || *stats.NativeWrites.Bytes != b || *stats.IncrementalSyncedRows != n || stats.NativeWrites.Partial || stats.NativeWrites.Stale {
					t.Fatalf("statistics: %+v: %v", stats.NativeWrites, err)
				}
				stage := taskStageProgress(task, c.taskLogStatistics(task), nil, state)
				if stage.NativeWrites == nil || *stage.ChangeWritten != n {
					t.Fatalf("stage %+v", stage)
				}
				telemetry, err := c.taskTelemetry(ctx, task.ID, false)
				if err != nil || telemetry.NativeWrites == nil || telemetry.NativeWrites.Rows != n {
					t.Fatalf("telemetry: %+v: %v", telemetry.NativeWrites, err)
				}
				if reads.Load() != before {
					t.Fatal("display caused a remote scrape")
				}
				return stats
			}
			body.Store(header(1, 0))
			c.sampleNativeWrites(ctx)
			if stats := check(0, 0); stats.Objects[1].NativeWrites == nil || *stats.Objects[1].NativeWrites.InsertedRows != 0 {
				t.Fatal("unused table missing")
			}
			body.Store(header(1, 500) + rows("orders", 2, 2, 1))
			c.sampleNativeWrites(ctx)
			stats := check(5, 500)
			if a, b := stats.Objects[0].NativeWrites, stats.Objects[1].NativeWrites; *a.InsertedRows != 2 || *a.UpdatedRows != 2 || *a.DeletedRows != 1 || *b.DeletedRows != 0 || *stats.Objects[0].IncrementalSyncedRows != 5 {
				t.Fatalf("objects: %+v %+v", a, b)
			}
			task.State = "paused"
			if v := store.nativeWrites(task).total; !v.Stale || v.RowsPerSecond != nil {
				t.Fatal("prematurely confirmed the final pause count")
			}
			body.Store(header(0, 700) + rows("orders", 2, 2, 1) + rows("other", 1, 1, 0))
			c.sampleNativeWrites(ctx)
			stats = check(7, 700)
			if stats.NativeWrites.RowsPerSecond != nil || stats.Objects[1].NativeWrites.Rows != 2 {
				t.Fatal("pause lost final sample")
			}
			c = &Controller{store: store}
			check(7, 700)
			task.State, task.LastStartedAt = "running", "run2"
			if !store.nativeWrites(task).total.Stale {
				t.Fatal("old sample was treated as live after resume")
			}
			body.Store(header(1, 800) + rows("orders", 2, 2, 1) + rows("other", 1, 1, 1))
			c.sampleNativeWrites(ctx)
			c.sampleNativeWrites(ctx)
			check(8, 800)
			state.Generation = &nativeGeneration{Low: 16, High: 15}
			bind()
			c.sampleNativeWrites(ctx)
			if store.nativeWrites(task).total != nil {
				t.Fatal("reused deleted generation")
			}
			const base = `{"feed_id":"web-test","start_ts":123,"native_generation":{"low":16,"high":15},"rows":4,"bytes":654,"sampled_at":"2026-12-30T10:10:00Z"}`
			// If the previous capture restarted, its retained metrics establish a floor.
			floor := strings.Replace(base, `"rows":4`, `"rows":4,"partial":true`, 1)
			if err := os.WriteFile(store.path(task.ID, nativeLegacyWritesFile), []byte(floor), 0600); err != nil {
				t.Fatal(err)
			}
			id, _ := store.nativeWriteIdentity(task)
			if _, _, partial, err := store.nativeLegacyBase(task.ID, id); err != nil || !partial {
				t.Fatalf("lost legacy coverage flag: %v", err)
			}
			if err := os.WriteFile(store.path(task.ID, nativeLegacyWritesFile), []byte(base), 0600); err != nil {
				t.Fatal(err)
			}
			body.Store(strings.ReplaceAll(header(1, 100)+rows("orders", 0, 1, 0), `gid_low="14"`, `gid_low="16"`))
			c.sampleNativeWrites(ctx)
			c.sampleNativeWrites(ctx)
			stats = check(5, 754)
			if !stats.NativeWrites.TablePartial || !stats.Objects[0].NativeWrites.Partial || stats.Objects[0].NativeWrites.Rows != 1 || *stats.NativeWrites.UpdatedRows != 1 {
				t.Fatalf("legacy attribution: %+v", stats.NativeWrites)
			}
			task.ResyncPending = true
			if store.nativeWrites(task).total != nil {
				t.Fatal("reused generation after request for new baseline")
			}

			// A fresh full + incremental task must keep its snapshot writes
			// separate from DML and ignore the older generation's sidecar.
			task.ResyncPending, task.Incremental = false, nil
			state.IncrementalBound, state.Complete, state.SnapshotRows = false, true, 2500
			state.Generation = &nativeGeneration{Low: 17, High: 15}
			state.Fingerprint = nativeFingerprint(task)
			bind()
			body.Store(strings.ReplaceAll(header(1, 100)+rows("orders", 0, 0, 1), `gid_low="14"`, `gid_low="17"`))
			c.sampleNativeWrites(ctx)
			check(1, 100)
			logs := c.taskLogStatistics(task)
			logs.snapshotWritten["table"] = 2500
			stage := taskStageProgress(task, logs, nil, state)
			if *stage.SnapshotWritten != 2500 || *stage.ChangeWritten != 1 {
				t.Fatal("mixed snapshot and DML counts")
			}

			// This binding predates the earliest known counter, with no
			// matching import. Zero thus cannot indicate a complete history.
			state.Generation = &nativeGeneration{Low: 18, High: 15}
			bind()
			old := time.Unix(1700000000, 0).Add(-time.Hour)
			if err := os.Chtimes(store.path(task.ID, "tidb-native.json"), old, old); err != nil {
				t.Fatal(err)
			}
			body.Store(strings.ReplaceAll(header(1, 0), `gid_low="14"`, `gid_low="18"`))
			c.sampleNativeWrites(ctx)
			if v := store.nativeWrites(task).total; v == nil || !v.Partial || v.Rows != 0 {
				t.Fatal("unknown history was reported as an exact zero")
			}
			task.Engine = "mysql"
			if store.nativeWrites(task).total != nil {
				t.Fatal("non-native source acquired a TiCDC counter")
			}
		})
	}
}
