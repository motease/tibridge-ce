// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestLiveJoinRecovery(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("orders")
	task.Engine = "postgres"
	task.Source.Database = "src"
	task.Objects[0].Source = "src.public.orders"
	task.Objects[1].Source = "src.public.customers"
	w := task
	w.ID = "add_0123456789abcdef01234567"
	w.parentID = task.ID
	w.Objects = task.Objects[1:]
	task.Objects = task.Objects[:1]
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	worker, err := s.create(w)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.update(task.ID, func(p *Task) error { p.Compare = "different"; return nil }); err != nil {
		t.Fatal(err)
	}
	c := &Controller{store: s}
	dir := filepath.Join(s.joinRoot(task.ID), worker.ID)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	cmd := &exec.Cmd{}
	if err := s.attachLiveJoin(worker, cmd); err != nil || len(cmd.Env) != 2 {
		t.Fatalf("missing join scope: %v %v", cmd.Env, err)
	}
	worker.PGOrderedCommit = true
	if err := s.attachLiveJoin(worker, cmd); err != nil || len(cmd.Env) != 0 {
		t.Fatal("ordered worker inherited join scope")
	}
	if err := os.WriteFile(filepath.Join(dir, "joined"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.create(newTestTask("healthy")); err != nil {
		t.Fatal(err)
	}
	controller, err := NewController("/bin/sh", s.dir, "")
	if err != nil {
		t.Fatal(err)
	}
	defer controller.Close()
	for _, id := range []string{task.ID, w.ID} {
		blocked, ok := controller.store.get(id)
		if !ok || blocked.State != "failed" || blocked.AutoResume || blocked.Error == "" {
			t.Fatal("missing quarantine", id)
		}
		if _, err := controller.runner.reserveStart(id); err == nil {
			t.Fatal("unsafe restart", id)
		}
		if _, err := controller.runner.resyncCandidate(id); err == nil {
			t.Fatal("unsafe resync", id)
		}
	}
	if healthy, ok := controller.store.get("healthy"); !ok || healthy.joinRecoveryError != "" {
		t.Fatal("unrelated task unavailable")
	}
	if err := c.recoverJoins(); err == nil {
		t.Fatal("invalid join should not retire worker")
	}
	b, _ := json.Marshal(map[string]any{"rule": w.Objects[0], "end": 100, "oid": 30})
	if err := os.WriteFile(filepath.Join(dir, "joined"), b, 0600); err != nil {
		t.Fatal(err)
	}
	sample := `{"since":"2026-01-01T00:00:00Z","at":"2026-01-01T00:00:01Z","objects":[{"schema":"db","table":"other","full":9,"incremental":4}]}`
	if err := os.WriteFile(s.path(w.ID, "table-committed-write-counters.json"), []byte(sample), 0600); err != nil {
		t.Fatal(err)
	}
	// Reload after repair, preserving the state from before quarantine.
	s, err = newStore(s.dir)
	if err != nil {
		t.Fatal(err)
	}
	c.store = s
	parent, workers, _ := s.groupSnapshot(task.ID)
	calls := 0
	count, err := readStableGroup(s, parent, workers, func(p Task, members []Task) (int, error) {
		calls++
		if calls == 1 {
			if err := c.recoverJoins(); err != nil {
				t.Fatal(err)
			}
			return 0, os.ErrNotExist
		}
		return len(p.Objects) + len(members), nil
	})
	if err != nil || count != 2 || calls != 2 {
		t.Fatalf("handoff read: %d objects, %d reads: %v", count, calls, err)
	}
	s, err = newStore(s.dir)
	if err != nil {
		t.Fatal(err)
	}
	c.store = s
	if err := c.recoverJoins(); err != nil {
		t.Fatal(err)
	}
	p, _ := s.get(task.ID)
	if len(p.Objects) != 2 || len(p.merged) != 1 || len(s.list()) != 2 || len(p.LastCompareObjects) != 1 {
		t.Fatalf("bad recovery: %+v", p.merged)
	}
	if err := s.commitJoin(w, p.merged[0], dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "history", "source.pwd")); !os.IsNotExist(err) {
		t.Fatal("archived worker credentials")
	}
	stats := c.taskLogStatistics(p)
	if stats.snapshotWritten["table"] != 9 || stats.incrementalRows["table"] != 4 {
		t.Fatalf("lost worker counts %+v", p.merged)
	}
	b, _ = json.Marshal(p)
	if strings.Contains(string(b), w.ID) {
		t.Fatal("worker identity exposed in API")
	}
	if err := os.Remove(filepath.Join(dir, "joined")); err != nil {
		t.Fatal(err)
	}
	if err := s.attachLiveJoin(p, cmd); err == nil {
		t.Fatal("resumed without replay boundary")
	}
}

func TestManagedJoinPreservesExistingTarget(t *testing.T) {
	parent := Task{Engine: "oracle", TargetTableMode: TargetTableModeManaged, TargetTableDDL: "CREATE TABLE dst.a (id INT PRIMARY KEY)", Objects: []Object{
		{Kind: "table", Source: "APP.A", TargetSchema: "dst", TargetTable: "a"},
		{Kind: "table", Source: "APP.B", TargetSchema: "dst", TargetTable: "b"},
	}, existingTargets: []string{"dst.b"}, merged: []mergedTable{{Source: "APP.B"}}}
	if !compatibleJoinMode(parent, Task{TargetTableMode: TargetTableModeExisting}) || compatibleJoinMode(parent, Task{TargetTableMode: TargetTableModeAuto}) {
		t.Fatal("unsafe mode compatibility")
	}
	data, err := captureMapping(parent, "table")
	if err != nil || strings.Contains(string(data), "APP.B") || !strings.Contains(string(data), "APP.A") {
		t.Fatal(string(data), err)
	}
	parent.merged = nil // after clearing all old checkpoints and handoff records
	data, err = captureMapping(parent, "table")
	if err != nil || !strings.Contains(string(data), "APP.B") {
		t.Fatal("missing new baseline table", err)
	}
	keep, drop := (resyncGroup{members: []Task{parent}}).splitTargets(resyncTargets(parent))
	if len(keep) != 1 || keep[0].table != "b" || len(drop) != 1 || drop[0].table != "a" {
		t.Fatal(keep, drop)
	}
}

// Both clone variants must see exactly one copy of the new table regardless
// of which side of the handoff their snapshot observes.
func TestLiveJoinConcurrentClone(t *testing.T) {
	s := newTestStore(t)
	c := &Controller{store: s}
	parent := newTestTask("original")
	w := parent
	w.ID, w.parentID = "add_0123456789abcdef01234567", parent.ID
	w.Objects = parent.Objects[1:]
	parent.Objects = parent.Objects[:1]
	if _, err := s.create(parent); err != nil {
		t.Fatal(err)
	}
	if _, err := s.create(w); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(s.joinRoot(parent.ID), w.ID)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	before, workers, ok := s.groupSnapshot(parent.ID)
	if !ok || len(workers) != 1 {
		t.Fatal("missing worker before handoff")
	}
	start := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		<-start
		done <- s.commitJoin(w, mergedTable{ID: w.ID, Source: w.Objects[0].Source, Target: "db.other", End: 100}, dir)
	}()
	close(start)
	copy, err := c.CloneTask(parent.ID, CloneTaskConfig{ID: "copy_orders", Name: "copy", TargetSchema: "archive"})
	if joinErr := <-done; joinErr != nil {
		t.Fatal(joinErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	testCopy, err := c.CloneTestTask(parent.ID, TestCloneConfig{ID: "test_orders", Name: "test", TargetSchema: "scratch"})
	if err != nil {
		t.Fatal(err)
	}
	after, remaining, ok := s.groupSnapshot(parent.ID)
	if !ok || len(remaining) != 0 {
		t.Fatal("worker remained after handoff")
	}
	for _, snapshot := range []Task{withTableWorkers(before, workers), copy, testCopy, after} {
		if len(snapshot.Objects) != 2 || snapshot.Objects[0].Source != "db.t" || snapshot.Objects[1].Source != "db.other" {
			t.Fatalf("inconsistent clone: %+v", snapshot.Objects)
		}
	}
}

func TestLiveJoinObjectIsolation(t *testing.T) {
	s := newTestStore(t)
	p := newTestTask("isolated")
	p.Engine = "oracle"
	p.Source.Service = "TEST"
	p.ObjectFailurePolicy = "isolate"
	w := p
	w.ID, w.parentID, w.ObjectFailurePolicy = "add_0123456789abcdef01234567", p.ID, "stop"
	w.Objects = p.Objects[1:]
	p.Objects = p.Objects[:1]
	parent, err := s.create(p)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := s.create(w)
	if err != nil {
		t.Fatal(err)
	}
	cmd := &exec.Cmd{}
	if err = s.attachLiveJoin(parent, cmd); err != nil || len(cmd.Env) != 1 {
		t.Fatal(cmd.Env, err)
	}
	if err = s.attachLiveJoin(worker, cmd); err != nil || len(cmd.Env) != 2 {
		t.Fatal(cmd.Env, err)
	}
	dir := filepath.Join(s.joinRoot(p.ID), worker.ID)
	if err = os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	receipt, _ := json.Marshal(map[string]any{"engine": "oracle", "instance": "DB.OTHER", "rule": worker.Objects[0], "position": map[string]any{"file": "scn", "offset": 100}, "end": uint64(100<<16 | 65535)})
	if err = os.WriteFile(filepath.Join(dir, "joined"), receipt, 0600); err != nil {
		t.Fatal(err)
	}
	if err = (&Controller{store: s}).recoverJoins(); err != nil {
		t.Fatal(err)
	}
	parent, _ = s.get(p.ID)
	parent.State = "running"
	raw, err := captureMapping(parent, "table")
	if err != nil || strings.Contains(string(raw), worker.Objects[0].Source) || len(parent.Objects) != 2 {
		t.Fatal(string(raw), err)
	}
	doc := objectStateDocument{Version: 1, Capability: objectIsolationCapability, Identity: "test", Objects: []ObjectRuntime{{Source: parent.Objects[0].Source, Cohort: "base", WorkerPID: 108, State: "running", Stage: "stream"}}}
	data, _ := json.Marshal(doc)
	if err = os.WriteFile(s.path(p.ID, "table-objects.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	report := objectRuntimeReport(s, parent)
	if report.Error != "" || report.Running != 1 || report.Initializing != 1 || report.Objects[1].WorkerPID != 0 {
		t.Fatalf("%+v", report)
	}
	doc.Objects = append(doc.Objects, ObjectRuntime{Source: worker.Objects[0].Source, JoinID: worker.ID, State: "failed", Stage: "target", Reason: "missing target"})
	write := func() {
		t.Helper()
		data, _ = json.Marshal(doc)
		if err = os.WriteFile(s.path(p.ID, "table-objects.json"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write()
	report = objectRuntimeReport(s, parent)
	if report.Error != "" || report.Running != 1 || report.Failed != 1 || report.Objects[1].Reason != "missing target" || report.Objects[1].JoinID != "" {
		t.Fatalf("lost joined failure: %+v", report)
	}
	if err = s.update(p.ID, func(task *Task) error { task.State = "running"; return nil }); err != nil {
		t.Fatal(err)
	}
	c := &Controller{store: s, runner: newRunner(s, "")}
	c.runner.processes[p.ID] = map[string]*exec.Cmd{"table": {Process: &os.Process{Pid: os.Getpid()}}}
	for i := 0; i < 2; i++ {
		if err = c.RetryObject(p.ID, ObjectRetryRequest{Source: worker.Objects[0].Source}); err != nil {
			t.Fatal(err)
		}
	}
	var retries []objectRetryRecord
	if err = readObjectJSON(s.path(p.ID, "table-object-retries.json"), &retries); err != nil || len(retries) != 1 || retries[0].Source != worker.Objects[0].Source {
		t.Fatal("expected one retry for joined table", retries, err)
	}
	doc.RetryIDs = []string{retries[0].ID}
	// A request already holding the old parent mapping may see the new ledger.
	p.State = "running"
	early := objectRuntimeReport(s, p)
	if early.Error != "" || early.Running != 1 || len(early.Objects) != 1 {
		t.Fatalf("in-flight handoff: %+v", early)
	}
	doc.Objects[1].Cohort = "0123456789abcdef01234567"
	doc.Objects[1].State = "running"
	doc.Objects[1].WorkerPID = 209
	write()
	report = objectRuntimeReport(s, parent)
	if report.Running != 2 || report.Objects[1].RetryPending || report.Objects[1].WorkerPID != 209 || report.Objects[0].WorkerPID != 108 {
		t.Fatalf("wrong retry PID: %+v", report)
	}
	doc.Objects[1].JoinID = "add_ffffffffffffffffffffffff"
	write()
	if _, err = readObjectState(s, parent, "table"); err == nil {
		t.Fatal("mismatched receipt accepted")
	}
}

func TestLiveJoinIsolationProgress(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("progress")
	task.Engine, task.Source.Service, task.ObjectFailurePolicy = "oracle", "TEST", "isolate"
	v, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	v.State = "running"
	a, b := v.Objects[0].Source, v.Objects[1].Source
	doc := objectStateDocument{Version: 1, Identity: "x", Capability: objectIsolationCapability, Objects: []ObjectRuntime{
		{Source: a, State: "failed", Stage: "snapshot", Cohort: "base", Reason: "precision"},
		{Source: b, State: "running", Stage: "stream", Cohort: "base", WorkerPID: 42}}}
	ledger := writeCounterLedger{FullObjects: map[string]int64{a: 294, b: 294}, Reliable: true}
	write := func(path string, data any) {
		t.Helper()
		raw, err := json.Marshal(data)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(s.path(v.ID, path), raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("table-write-counters.json", ledger)
	c := &Controller{store: s}
	for _, tc := range []struct {
		state, stage, want string
		copied             int
	}{
		{"failed", "snapshot", "failed", 1}, {"initializing", "snapshot", "copying", 1}, {"running", "stream", "copied", 2},
	} {
		doc.Objects[0].State, doc.Objects[0].Stage = tc.state, tc.stage
		doc.Objects[0].Resnapshot = tc.state != "failed"
		write("table-objects.json", doc)
		stats := c.taskLogStatistics(v)
		if _, recorded := stats.fullRows[canonicalObjectName(v, a)]; recorded != (tc.state == "running") {
			t.Fatalf("stale snapshot counter for %s", tc.state)
		}
		p := taskStageProgress(v, stats, nil, nativeState{})
		if p.Copied != tc.copied || p.Results[a].State != tc.want || p.Results[b].State != "copied" || tc.state == "failed" && p.Results[a].Reason != "precision" {
			t.Fatalf("state %s: %+v", tc.state, p)
		}
	}
}

func TestLiveJoinArchiveConflict(t *testing.T) {
	s := newTestStore(t)
	parent := newTestTask("parent")
	worker := parent
	worker.ID = "add_0123456789abcdef01234567"
	worker.parentID = parent.ID
	worker.Objects = worker.Objects[1:]
	parent.Objects = parent.Objects[:1]
	p, err := s.create(parent)
	if err != nil {
		t.Fatal(err)
	}
	w, err := s.create(worker)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(s.joinRoot(p.ID), w.ID)
	if err := os.MkdirAll(filepath.Join(dir, "history", "occupied"), 0700); err != nil {
		t.Fatal(err)
	}
	m := mergedTable{ID: w.ID, Source: w.Objects[0].Source, Target: "db.other", End: 100, Released: true}
	rec, _ := json.Marshal(map[string]any{"engine": "mysql", "instance": m.Source, "rule": w.Objects[0], "position": map[string]any{"file": "binlog", "offset": 100}, "end": m.End})
	if err := os.WriteFile(filepath.Join(dir, "joined"), rec, 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.commitJoin(w, m, dir); err != nil {
		t.Fatal(err)
	}
	p, _ = s.get(p.ID)
	if len(s.tableWorkers(p.ID)) != 0 {
		t.Fatal("worker remained active")
	}
	if _, err := os.Stat(s.path(w.ID, "task.json")); !os.IsNotExist(err) {
		t.Fatal("worker still discoverable", err)
	}
	for _, name := range []string{"source.pwd", "target.pwd"} {
		if _, err := os.Stat(filepath.Join(dir, "retired", name)); !os.IsNotExist(err) {
			t.Fatal("retained credentials", err)
		}
	}
	if err := (&runner{store: s}).clearSourceState(p); err != nil {
		t.Fatal(err)
	}
	if err := s.update(p.ID, func(t *Task) error { t.merged = nil; return nil }); err != nil {
		t.Fatal(err)
	}
	s, err = newStore(s.dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := (&Controller{store: s}).recoverJoins(); err != nil {
		t.Fatal(err)
	}
	p, workers, _ := s.groupSnapshot(p.ID)
	if len(p.Objects) != 2 || len(workers) > 0 {
		t.Errorf("worker reappears after reset and restart: parent tables=%d logical tables=%d", len(p.Objects), len(withTableWorkers(p, workers).Objects))
	}
}

func TestLiveJoinProgressDeadline(t *testing.T) {
	s := newTestStore(t)
	parent := newTestTask("progress")
	worker := parent
	worker.ID, worker.parentID = "add_0123456789abcdef01234567", parent.ID
	worker.Objects, parent.Objects = parent.Objects[1:], parent.Objects[:1]
	for _, task := range []Task{parent, worker} {
		if _, err := s.create(task); err != nil {
			t.Fatal(err)
		}
	}
	c := &Controller{store: s}
	p, workers, _ := s.groupSnapshot(parent.ID)
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	result, err := readStableGroup(s, p, workers, func(task Task, members []Task) (map[string]interface{}, error) {
		if len(members) > 0 {
			dir := filepath.Join(s.joinRoot(parent.ID), worker.ID)
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
			m := mergedTable{ID: worker.ID, Source: worker.Objects[0].Source, Target: "db.other", End: 12}
			if err := s.commitJoin(worker, m, dir); err != nil {
				t.Fatal(err)
			}
			return nil, os.ErrNotExist
		}
		return c.groupProgress(ctx, task, members)
	})
	if err != nil || result["stages"].(StageProgress).Objects != 2 || !strings.Contains(result["checkpoint_error"].(string), "超时") {
		t.Fatalf("local progress lost on retry: %v %v", result, err)
	}
	cancelled, stop := context.WithCancel(context.Background())
	stop()
	if _, err := c.Progress(cancelled, parent.ID); err != context.Canceled {
		t.Fatalf("ignored cancellation: %v", err)
	}
}

func TestLiveJoinPostgresCapacity(t *testing.T) {
	if !CommunityEdition {
		t.Skip("CE consistent snapshots")
	}
	task := newTestTask("pg")
	task.Engine = "postgres"
	task.Source.Database = "db"
	task.Objects = task.Objects[:1]
	task.Objects[0].Source = "db.public.orders"
	task.Objects[0].Key = nil
	for _, tc := range []struct {
		name, file string
		capacity   int
		want       bool
	}{
		{"first", "", 2, false}, {"room", "", 3, true}, {"resume", "lsn", 2, true}, {"retry", "snapshot", 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, m, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			m.ExpectQuery("SELECT current_setting.*max_replication_slots").WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(tc.capacity))
			m.ExpectQuery("SELECT slot_name").WillReturnRows(sqlmock.NewRows([]string{"slot_name"}).AddRow("unrelated").AddRow(postgresCaptureName(task.ID, "table")))
			m.ExpectQuery("SELECT current_setting.*max_wal_senders").WillReturnRows(sqlmock.NewRows([]string{"max", "used"}).AddRow(12, 1))
			task.pgStreaming = postgresTableStreaming([]Checkpoint{{Kind: "table", PositionFile: tc.file, PositionOffset: 100}})
			checks := postgresTaskReplicationCapacityChecks(context.Background(), db, task)
			if checks[0].OK != tc.want || !checks[1].OK {
				t.Fatalf("capacity: %+v", checks)
			}
			if err := m.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
