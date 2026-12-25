// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestCachedStatisticsAfterTargetCreation(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("target_creation")
	task.Objects = []Object{{Source: "supply_monitor_8850.periods", Kind: "table", TargetSchema: "supply_monitor", TargetTable: "periods"}}
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	const line = "[2026/12/16 12:01:00.123 +08:00] [INFO] [\"created a target table\"] [source=supply_monitor_8850.periods] [table=`supply_monitor`.`periods`]\n"
	if err := os.WriteFile(s.path(task.ID, "table.log"), []byte(line), 0600); err != nil {
		t.Fatal(err)
	}
	c := &Controller{store: s, statistics: make(map[string]TaskStatistics)}
	const before = "2026-12-16T04:00:00Z"
	const after = "2026-12-16T04:02:00Z"
	const missing = "Error 1146: Table 'supply_monitor.periods' doesn't exist"
	const targetError = "目标库: " + missing
	const sourceError = "源库: Error 1146: Table 'supply_monitor_8850.periods' doesn't exist"
	for _, tc := range []struct {
		name, at, failedAt, message, want, status string
	}{
		{"before creation", before, before, targetError, "", "pending"},
		{"legacy prefix", before, "", "TiDB: " + missing, "", "pending"},
		{"both endpoints", before, before, sourceError + "；" + targetError, sourceError, "error"},
		{"permission denied", before, before, "目标库: Error 1142: denied", "目标库: Error 1142: denied", "error"},
		{"after creation", after, "", targetError, targetError, "error"},
		{"queued count after creation", before, after, targetError, targetError, "error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failedAt, _ := time.Parse(time.RFC3339, tc.failedAt)
			c.statistics[task.ID] = TaskStatistics{TaskID: task.ID, CollectedAt: tc.at, Status: "error",
				Objects: []ObjectStatistics{{Source: task.Objects[0].Source, Kind: "table", Target: "supply_monitor.periods",
					SourceRows: int64Pointer(11), Error: tc.message, Status: "error", targetErrorAt: failedAt}}}
			got, err := c.CachedStatistics(task.ID)
			if err != nil {
				t.Fatal(err)
			}
			item := got.Objects[0]
			if item.Error != tc.want || item.Status != tc.status || got.Status != tc.status {
				t.Fatalf("task status %s, object %+v", got.Status, item)
			}
			if item.SourceRows == nil || *item.SourceRows != 11 || item.TargetRows != nil || item.DifferenceRows != nil {
				t.Fatalf("unexpected counts: %+v", item)
			}
		})
	}
}

func TestResyncWaitsForProgressPoll(t *testing.T) {
	s := newTestStore(t)
	task, err := s.create(newTestTask("resync_poll"))
	if err != nil {
		t.Fatal(err)
	}
	c := &Controller{store: s}
	log := s.path(task.ID, "table.log")
	line := "[INFO] [\"mysql snapshot copied a table\"] [table=db.t] [rows=7]\n"
	if err := os.WriteFile(log, []byte(line), 0600); err != nil {
		t.Fatal(err)
	}

	// A poll is about to rebuild the missing ledger from the old log.
	s.writeCountersMu.Lock()
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		done <- s.clearResyncLogs(task)
	}()
	<-started
	select {
	case err := <-done:
		s.writeCountersMu.Unlock()
		t.Fatalf("reset finished during the poll: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	old := c.readWriteCounterLedger(task, "table")
	s.writeCountersMu.Unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if old.FullObjects["DB.T"] != 7 {
		t.Fatalf("poll lost old snapshot evidence: %v", old.FullObjects)
	}
	for range 2 {
		progress := taskStageProgress(task, c.taskLogStatistics(task), nil, nativeState{})
		if progress.Copied != 0 || progress.Results["db.t"].State != "pending" {
			t.Fatalf("reset retained old progress: %+v", progress)
		}
	}
}

func TestLegacySnapshotCompletionSurvivesCounterRebuild(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("legacy_snapshot")
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	const old = `{"event_version":4,"offset":67649992,"reliable":false,"reported":true,"snapshot":8471845,"change":2021848,"full_objects":{"DB.T":100,"DB.OTHER":0}}`
	const live = `{"since":"2026-12-12T01:00:00Z","at":"2026-12-12T01:01:00Z","objects":[{"Schema":"db","Table":"t","full":0,"incremental":3069216}]}`
	for name, content := range map[string]string{
		"table-write-counters.json": old, "table-committed-write-counters.json": live, "table.log": "[INFO] [\"mysql binlog streaming started\"]\n",
	} {
		if err := os.WriteFile(s.path(task.ID, name), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	c := &Controller{store: s}
	for range 2 {
		stats := c.taskLogStatistics(task)
		if stats.fullRows["DB.T"] != 100 || len(stats.fullRows) != 2 || stats.incrementalRows["table"] != 3069216 {
			t.Fatalf("lost completion evidence or merged unrelated counters: %+v", stats)
		}
		p := taskStageProgress(task, stats, nil, nativeState{}, Checkpoint{Kind: "table", PositionFile: "3409e6e8-c175-11ef-9520-00155d002abe/binlog.000051", PositionOffset: 718325442, CommitSeq: 17})
		if p.Prepared != 2 || p.Copied != 2 || p.SnapshotWritten != nil || !p.SnapshotHistoryMissing {
			t.Fatalf("historic snapshot progress: %+v", p)
		}
	}
}

func TestCommittedWriteCountersUseTheirOwnEpoch(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("committed_counters")
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.path(task.ID, "table.log"), []byte(
		"[INFO] [\"mysql applier started\"] [resumePosition=checkpoint]\n"+
			"[INFO] [\"external source applier progress\"] [totalSnapshotRowsWritten=100] [totalChangeRowsWritten=20]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	const since = "2026-12-09T16:00:00Z"
	data := `{"since":"2026-12-09T16:00:00Z","at":"2026-12-09T16:01:00Z","objects":[{"Schema":"db","Table":"t","full":3,"incremental":9}]}`
	if err := os.WriteFile(s.path(task.ID, "table-committed-write-counters.json"), []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	c := &Controller{store: s}
	got, err := c.CachedStatistics(task.ID)
	if err != nil || got.WriteCountSince != since || got.WriteCountersPartial || got.FullSyncedRows == nil ||
		got.IncrementalSyncedRows == nil || *got.FullSyncedRows != 3 || *got.IncrementalSyncedRows != 9 {
		t.Fatalf("expected only the committed epoch, got %+v, %v", got, err)
	}
	if got.Objects[1].IncrementalSyncedRows == nil || *got.Objects[1].IncrementalSyncedRows != 0 {
		t.Fatalf("expected precise zero for an untouched object, got %+v", got.Objects[1])
	}
	progress := taskStageProgress(task, c.taskLogStatistics(task), nil, nativeState{})
	if progress.WriteCountSince != since || progress.WriteCountersPartial || progress.ChangeWritten == nil || *progress.ChangeWritten != 9 {
		t.Fatalf("expected the same committed sample in task progress: %+v", progress)
	}
}

func TestObjectWriteCountersBackfillAndResume(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("object_counters")
	task.Objects = append(task.Objects, Object{Source: "db.empty", Kind: "table", TargetSchema: "db", TargetTable: "empty"})
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	const start = "[INFO] [\"mysql applier started\"] [resumePosition=checkpoint]\n"
	progress := func(full, change int, byObject string) string {
		return fmt.Sprintf("[INFO] [\"external source applier progress\"] [totalSnapshotRowsWritten=%d] [totalChangeRowsWritten=%d] [totalWrittenByObject=%q]\n", full, change, byObject)
	}
	initial := start + progress(6, 3, `{"db.t":{"s":4,"c":2},"db.other":{"s":2,"c":1}}`)
	path := s.path(task.ID, "table.log")
	if err := os.WriteFile(path, []byte(initial), 0600); err != nil {
		t.Fatal(err)
	}
	// An upgraded server already has a task ledger, but its prior version
	// has consumed the same log without attributing writes to objects.
	log, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	offset := int64(len(initial))
	legacy := writeCounterLedger{
		CounterVersion: 1, EventVersion: 4, Reliable: true, Started: true, Reported: true,
		Offset: offset, Anchor: counterAnchor(log, offset), Snapshot: 6, Change: 3, LastSnapshot: 6, LastChange: 3,
	}
	log.Close()
	raw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.path(task.ID, "table-write-counters.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	c := &Controller{store: s}
	get := func() TaskStatistics {
		t.Helper()
		stats, err := c.CachedStatistics(task.ID)
		if err != nil {
			t.Fatal(err)
		}
		return stats
	}
	check := func(got ObjectStatistics, full, changes int64, partial bool) {
		t.Helper()
		if got.FullSyncedRows == nil || got.IncrementalSyncedRows == nil ||
			*got.FullSyncedRows != full || *got.IncrementalSyncedRows != changes || got.WriteCountersPartial != partial {
			t.Errorf("%s: expected %d/%d partial=%t, got %+v", got.Target, full, changes, partial, got)
		}
	}
	before := get()
	check(before.Objects[0], 4, 2, false)
	check(before.Objects[1], 2, 1, false)
	check(before.Objects[2], 0, 0, false)
	report := progress(0, 7, `{"db.t":{"s":0,"c":7}}`)
	if err := os.WriteFile(path, []byte(initial+start+report+report), 0600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		after := get()
		check(after.Objects[0], 4, 9, true)
		check(after.Objects[1], 2, 1, true)
		if after.Objects[2].IncrementalSyncedRows != nil || *after.FullSyncedRows != 6 || *after.IncrementalSyncedRows != 10 {
			t.Fatalf("counted an unknown object or counted a task report twice: %+v", after)
		}
	}
}

func TestWriteCountersContinueAfterUnexpectedRestart(t *testing.T) {
	for _, engine := range []string{"oracle", "postgres", "mysql"} {
		t.Run(engine, func(t *testing.T) {
			s := newTestStore(t)
			task := newTestTask("counter_" + engine)
			if _, err := s.create(task); err != nil {
				t.Fatal(err)
			}
			task.Engine, task.State = engine, "running"
			path := s.path(task.ID, "table.log")
			start := fmt.Sprintf("[INFO] [\"%s applier started\"] [resumePosition=checkpoint]\n", engine)
			progress := func(full, change int) string {
				return fmt.Sprintf("[INFO] [\"external source applier progress\"] [totalSnapshotRowsWritten=%d] [totalChangeRowsWritten=%d]\n", full, change)
			}
			log := start + progress(120, 25)
			check := func(c *Controller, full, change int64, partial bool) {
				t.Helper()
				got := c.refreshLogCounters(task, TaskStatistics{})
				if got.FullSyncedRows == nil || got.IncrementalSyncedRows == nil ||
					*got.FullSyncedRows != full || *got.IncrementalSyncedRows != change || got.WriteCountersPartial != partial {
					t.Fatalf("expected observed %d/%d partial=%t, got %+v", full, change, partial, got)
				}
			}
			appendLog := func(record string) {
				t.Helper()
				f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.WriteString(record); err != nil {
					f.Close()
					t.Fatal(err)
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
			}
			c := &Controller{store: s}
			appendLog(log)
			check(c, 120, 25, false)

			// A killed worker has no final counter report before the next start.
			appendLog(start)
			check(c, 120, 25, true)
			appendLog(progress(0, 40))
			check(c, 120, 65, true)
			summary := c.StatisticsSummary()
			if summary.FullSyncedRows == nil || summary.IncrementalSyncedRows == nil ||
				*summary.FullSyncedRows != 120 || *summary.IncrementalSyncedRows != 65 || !summary.WriteCountersPartial {
				t.Fatalf("summary should include the lower bound: %+v", summary)
			}
			appendLog(progress(0, 15) + progress(0, 45))
			check(c, 120, 70, true)
			check(&Controller{store: s}, 120, 70, true)
		})
	}
}

func TestWriteCountersRebuildWithoutDoubleCounting(t *testing.T) {
	c := &Controller{store: newTestStore(t)}
	task := newTestTask("counter_rebuild")
	if _, err := c.store.create(task); err != nil {
		t.Fatal(err)
	}
	logPath := c.store.path(task.ID, "table.log")
	ledgerPath := c.store.path(task.ID, "table-write-counters.json")
	const start = "[INFO] [\"mysql applier started\"] [resumePosition=checkpoint]\n"
	const progress = "[INFO] [\"external source applier progress\"] [totalSnapshotRowsWritten=100] [totalChangeRowsWritten=20]\n"
	if err := os.WriteFile(ledgerPath, []byte(`{"event_version":4,"reliable":false,"reported":true,"snapshot":500,"change":200}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(logPath, []byte(start+progress), 0600); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		got := c.readWriteCounterLedger(task, "table")
		if got.Snapshot != 100 || got.Change != 20 || got.Reliable || !got.Reported || got.CounterVersion != writeCounterVersion {
			t.Fatalf("read %d: expected only the retained log as a lower bound: %+v", i, got)
		}
		if i == 0 {
			// Simulate rotation preserving the same counter report in a new log.
			if err := os.WriteFile(logPath, []byte("[INFO] new log\n"+start+progress), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestCountHyphenatedMySQLRelations(t *testing.T) {
	for _, engine := range []string{"tidb", "mysql"} {
		t.Run(engine, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx := context.Background()
			task := Task{Engine: "mysql", TargetEngine: engine}
			object := Object{Source: "body-cam.market_info", TargetSchema: "reporting-db", TargetTable: "market-info"}

			mock.ExpectQuery("SELECT COUNT(*) FROM `body-cam`.`market_info`").
				WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(11))
			if count, err := countSourceObject(ctx, db, task, object); err != nil || count != 11 {
				t.Fatalf("source count = %d, err = %v", count, err)
			}
			mock.ExpectQuery("SELECT COUNT(*) FROM `reporting-db`.`market-info`").
				WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(10))
			if count, err := countTargetObject(ctx, db, task, object); err != nil || count != 10 {
				t.Fatalf("target count = %d, err = %v", count, err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
