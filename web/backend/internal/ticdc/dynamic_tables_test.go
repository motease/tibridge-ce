// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func dynamicController(t *testing.T) (*Controller, Task, Object) {
	t.Helper()
	s := newTestStore(t)
	script := filepath.Join(t.TempDir(), "fake-cdc")
	if err := os.WriteFile(script, []byte("#!/bin/sh\n[ \"$4\" = --help ] && exit 0\n[ \"$3\" = sync-cmp ] && exit 0\ntrap 'exit 0' INT TERM\nwhile :; do sleep 0.1; done\n"), 0700); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, script)
	r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	r.preflightTask = func(context.Context, Task) (Preflight, error) { return Preflight{}, nil }
	t.Cleanup(r.shutdownAll)
	c := &Controller{store: s, runner: r}
	task := newTestTask("sales")
	object := task.Objects[1]
	task.Objects = task.Objects[:1]
	if _, err := c.Create(task); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(task.ID); err != nil {
		t.Fatal(err)
	}
	original, _ := c.Get(task.ID)
	return c, original, object
}

func waitDynamicState(t *testing.T, c *Controller, id, state string) {
	t.Helper()
	for i := 0; i < 250; i++ {
		task, _ := c.Get(id)
		if task.State == state && len(task.AddedTables) == 1 && task.AddedTables[0].State == state {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("group did not reach %s: %+v", state, c.store.list())
}

func TestDynamicTableLifecycle(t *testing.T) {
	c, parent, o := dynamicController(t)
	if err := c.AddTable(parent.ID, o); err != nil {
		t.Fatal(err)
	}
	got, _ := c.Get(parent.ID)
	if got.PID != parent.PID || len(got.Objects) != 1 || !got.CanAddTable || len(got.AddedTables) != 1 || got.AddedTables[0].State != "running" {
		t.Fatalf("parent changed: %+v", got)
	}
	child := c.store.tableWorkers(parent.ID)[0]
	if _, ok := c.Get(child.ID); ok || len(c.List()) != 1 || c.TaskPage(TaskListQuery{}).Total != 1 || c.TaskSummary().Total != 1 || len(c.TaskOptions()) != 1 {
		t.Fatal("worker leaked into task list")
	}
	if child.PID == parent.PID || child.ID == parent.ID || child.Objects[0].Source != o.Source || len(child.Objects) != 1 {
		t.Fatalf("bad worker: %+v", child)
	}
	for _, job := range []Task{parent, child} {
		mapping, err := os.ReadFile(c.store.path(job.ID, "tables.json"))
		if err != nil || !strings.Contains(string(mapping), job.Objects[0].Source) || strings.Contains(string(mapping), o.Source) != (job.ID == child.ID) {
			t.Fatalf("mapping %s %s: %v", job.ID, mapping, err)
		}
		args := strings.Join(c.runner.processes[job.ID]["table"].Args, " ")
		if !strings.Contains(args, "--applier-name "+job.ID+"_table") || !strings.Contains(args, "--mysql-consistent-snapshot") || !strings.Contains(args, "--source-id mysql:"+job.ID+":table") {
			t.Fatal(args)
		}
	}
	if err := c.Delete(parent.ID); err == nil {
		t.Fatal("deleted running group")
	}
	if err := c.Pause(parent.ID); err != nil {
		t.Fatal(err)
	}
	waitDynamicState(t, c, parent.ID, "paused")
	reverse := Task{ID: "reverse", ReverseOf: parent.ID, Engine: "tidb", TargetEngine: parent.Engine,
		Source: parent.Target, Target: parent.Source, Objects: parent.Objects, ReverseGeneration: reverseGeneration(parent)}
	if _, err := c.ResolveIncremental(t.Context(), Task{ReverseOf: parent.ID, Incremental: &IncrementalStart{}}); err == nil || !strings.Contains(err.Error(), "新增表") {
		t.Fatalf("partial reverse preview after pause: %v", err)
	}
	if err := c.runner.requireDirectionAvailable(reverse); err == nil {
		t.Fatal("partial reverse mapping after pause")
	}
	if err := c.Resume(parent.ID); err != nil {
		t.Fatal(err)
	}
	waitDynamicState(t, c, parent.ID, "running")
	if workers := c.store.tableWorkers(parent.ID); len(workers) != 1 || workers[0].ID != child.ID {
		t.Fatal("changed checkpoint identity")
	}
	c.runner.shutdownAll()
	reopened, err := newStore(c.store.dir)
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(reopened, c.runner.cdc)
	r.findTaskProcesses = c.runner.findTaskProcesses
	r.preflightTask = c.runner.preflightTask
	t.Cleanup(r.shutdownAll)
	c = &Controller{store: reopened, runner: r}
	r.resumeInterrupted()
	waitDynamicState(t, c, parent.ID, "running")
	if err := c.Stop(parent.ID); err != nil {
		t.Fatal(err)
	}
	waitDynamicState(t, c, parent.ID, "stopped")
	if err := c.Delete(parent.ID); err != nil {
		t.Fatal(err)
	}
	if len(c.store.list()) != 0 {
		t.Fatal("orphaned worker")
	}
}

func TestDynamicTableFailure(t *testing.T) {
	c, parent, o := dynamicController(t)
	okPreflight := c.runner.preflightTask
	c.runner.preflightTask = func(context.Context, Task) (Preflight, error) {
		return Preflight{}, errors.New("missing permission source-secret")
	}
	if err := c.AddTable(parent.ID, o); err == nil {
		t.Fatal("missing preflight error")
	}
	got, _ := c.Get(parent.ID)
	if got.State != "running" || got.PID != parent.PID || len(got.AddedTables) != 1 || !got.AddedTables[0].CanDiscard || strings.Contains(got.AddedTables[0].Error, "source-secret") || c.TaskSummary().Failed != 1 {
		t.Fatalf("failure not isolated: %+v", got)
	}
	if err := c.ManageAddedTable(parent.ID, o.Source, true); err != nil {
		t.Fatal(err)
	}
	if err := c.AddTable(parent.ID, o); err == nil {
		t.Fatal("preflight skipped")
	}
	child := c.store.tableWorkers(parent.ID)[0]
	c.runner.preflightTask = okPreflight
	if err := c.ManageAddedTable(parent.ID, o.Source, false); err != nil {
		t.Fatal(err)
	}
	waitDynamicState(t, c, parent.ID, "running")
	if err := c.ManageAddedTable(parent.ID, o.Source, true); err == nil {
		t.Fatal("discarded started worker")
	}
	if current, _ := c.store.get(child.ID); current.State != "running" {
		t.Fatal("retry lost identity")
	}
}

func TestDynamicTableGuards(t *testing.T) {
	c, parent, o := dynamicController(t)
	for _, invalid := range []Object{
		{Kind: "table", Source: "DB.T", TargetSchema: "db", TargetTable: "new"},
		{Kind: "table", Source: "db.new", TargetSchema: "DB", TargetTable: "T"},
		{Kind: "view", Source: "db.new", TargetSchema: "db", TargetTable: "new"},
		{Kind: "table", Source: "db.new", TargetSchema: "tidb_cdc", TargetTable: "external_source_checkpoint"},
	} {
		if err := c.AddTable(parent.ID, invalid); err == nil {
			t.Fatalf("accepted %+v", invalid)
		}
	}
	if len(c.store.list()) != 1 {
		t.Fatal("rejected object persisted")
	}
	for _, state := range []string{"stopped", "paused", "failed", "starting", "interrupted"} {
		p := parent
		p.State = state
		if canAddTable(p) {
			t.Fatal(state)
		}
	}
	p := parent
	p.Incremental = &IncrementalStart{}
	if canAddTable(p) {
		t.Fatal("incremental-only tasks must not start a new snapshot")
	}
	p = parent
	p.ReverseOf = "forward"
	if canAddTable(p) {
		t.Fatal("reverse tasks must preserve the verified baseline")
	}
	p = parent
	p.CaptureMode = CaptureModeSnapshot
	if canAddTable(p) {
		t.Fatal("snapshot-only admission")
	}
	started, release := make(chan struct{}), make(chan struct{})
	c.runner.preflightTask = func(context.Context, Task) (Preflight, error) { close(started); <-release; return Preflight{}, nil }
	done := make(chan error, 1)
	go func() { done <- c.AddTable(parent.ID, o) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("preflight timeout")
	}
	duplicate := c.AddTable(parent.ID, o)
	stop := c.Stop(parent.ID)
	close(release)
	if err := <-done; err != nil || duplicate == nil || stop == nil {
		t.Fatalf("concurrent admission %v/%v/%v", err, duplicate, stop)
	}
	if err := c.AddTable(parent.ID, o); err == nil {
		t.Fatal("accepted duplicate")
	}
}

func TestDynamicTableProgress(t *testing.T) {
	task := newTestTask("live")
	log := "[postgres applier started] [resumePosition=snapshot:11]\n[postgres logical replication started]\n"
	for _, sample := range []struct {
		line, phase string
		rows        int64
	}{
		{"", "snapshot", 0},
		{"[postgres snapshot progress] [rowsRead=260]", "snapshot", 260},
		{"[external source applier progress] [checkpointPosition=snapshot-consistent:11] [writtenSnapshotRows=200] [writtenChangeRows=0]", "snapshot", 260},
		{"[postgres snapshot checkpoint persisted, replaying buffered WAL before live replication]", "incremental", 0},
	} {
		log += sample.line + "\n"
		phase, rows := addedTableProgress(task, log)
		if phase != sample.phase || rows != sample.rows {
			t.Fatalf("got %s %d after %q", phase, rows, sample.line)
		}
	}
}

func TestDynamicTableDisplay(t *testing.T) {
	c, parent, added := dynamicController(t)
	if err := c.AddTable(parent.ID, added); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	worker := c.store.tableWorkers(parent.ID)[0]
	metrics := c.LocalTaskTelemetry(ctx)
	if len(metrics) != 1 || metrics[0].TaskID != parent.ID || len(metrics[0].Processes) != 2 ||
		!metrics[0].Processes["table"].Up || !metrics[0].Processes[added.Source].Up {
		t.Fatalf("expected two processes under one task: %+v", metrics)
	}
	c.statistics = make(map[string]TaskStatistics)
	for i, task := range []Task{parent, worker} {
		rows := int64Pointer([]int64{105, 50005}[i])
		o := task.Objects[0]
		c.statistics[task.ID] = TaskStatistics{TaskID: task.ID, SourceRows: rows, TargetRows: rows,
			Objects: []ObjectStatistics{{Source: o.Source, Kind: o.Kind, Target: o.TargetSchema + "." + o.TargetTable,
				SourceRows: rows, TargetRows: rows, DifferenceRows: int64Pointer(0)}}}
	}
	stats, err := c.DisplayStatistics(ctx, parent.ID, false)
	if err != nil || len(stats.Objects) != 2 || stats.Objects[1].Source != added.Source ||
		*stats.SourceRows != 50110 || *stats.TargetRows != 50110 || *stats.DifferenceRows != 0 {
		t.Fatalf("combined sample: %+v, %v", stats, err)
	}
	base, err := c.CachedStatistics(parent.ID)
	if err != nil || len(base.Objects) != 1 || *base.SourceRows != 105 {
		t.Fatalf("display modified parent sample: %+v, %v", base, err)
	}
	delete(c.statistics, worker.ID)
	stats, err = c.DisplayStatistics(ctx, parent.ID, false)
	if err != nil || stats.SourceRows != nil || *stats.Objects[0].SourceRows != 105 || len(stats.Objects) != 2 {
		t.Fatalf("partial sample: %+v, %v", stats, err)
	}
	stage := func(source string, rows int64) StageProgress {
		return StageProgress{Objects: 1, Prepared: 1, Copied: 1, SnapshotWritten: int64Pointer(rows), ChangeWritten: int64Pointer(5),
			Results: map[string]ObjectSyncResult{source: {State: "copied"}}}
	}
	total := stage(parent.Objects[0].Source, 100)
	total.include(stage(added.Source, 50000))
	if total.Objects != 2 || total.Prepared != 2 || total.Copied != 2 || len(total.Results) != 2 ||
		*total.SnapshotWritten != 50100 || *total.ChangeWritten != 10 || total.WriteCountersPartial {
		t.Fatalf("combined stages: %+v", total)
	}
}

func TestDynamicTableCompareClone(t *testing.T) {
	c, parent, added := dynamicController(t)
	if err := c.AddTable(parent.ID, added); err != nil {
		t.Fatal(err)
	}
	filters := map[string][]CompareFilter{added.Source: {{Column: "id", Op: "ge", Values: []string{"10"}}}}
	if _, err := c.UpdateCompareSchedule(parent.ID, CompareScheduleConfig{CompareFilters: &filters}); err != nil {
		t.Fatal(err)
	}
	wait := func(status string, want ...string) {
		t.Helper()
		for i := 0; i < 300; i++ {
			c.runner.mu.Lock()
			busy := c.runner.comparing[parent.ID]
			c.runner.mu.Unlock()
			if busy {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			task, _ := c.Get(parent.ID)
			if task.Compare != status || len(task.LastCompareObjects) != len(want) {
				t.Fatalf("comparison = %s, refs = %+v", task.Compare, task.LastCompareObjects)
			}
			mapping, err := os.ReadFile(c.store.path(parent.ID, "compare-tables.json"))
			if err != nil {
				t.Fatal(err)
			}
			for i, source := range want {
				if task.LastCompareObjects[i].Source != source || !strings.Contains(string(mapping), source) {
					t.Fatalf("missing %s: %s", source, mapping)
				}
			}
			return
		}
		t.Fatal("compare timeout")
	}
	if err := c.runner.compareWithTrigger(parent.ID, "scheduled", false, nil); err != nil {
		t.Fatal(err)
	}
	wait("equal", parent.Objects[0].Source, added.Source)
	if err := c.CompareSelected(parent.ID, compareObjectRefs([]Object{added})); err != nil {
		t.Fatal(err)
	}
	wait("equal", added.Source)
	if err := c.store.update(parent.ID, func(t *Task) error { t.Compare = "different"; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := c.Repair(parent.ID); err != nil {
		t.Fatal(err)
	}
	wait("repaired", added.Source)
	if err := c.store.update(parent.ID, func(t *Task) error {
		t.Compare = "different"
		t.LastCompareObjects = nil
		t.LastCompareSelection = nil
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Repair(parent.ID); err != nil {
		t.Fatal(err)
	}
	wait("repaired", parent.Objects[0].Source)
	copy, err := c.CloneTask(parent.ID, CloneTaskConfig{ID: "sales_copy", Name: "copy", TargetSchema: "archive"})
	if err != nil {
		t.Fatal(err)
	}
	if len(copy.Objects) != 2 || copy.Objects[1].Source != added.Source || copy.Objects[1].TargetSchema != "archive" ||
		len(copy.CompareFilters[added.Source]) != 1 || len(copy.AddedTables) != 0 || copy.State != "stopped" || copy.LastCompareSelection != nil {
		t.Fatalf("invalid clone: %+v", copy)
	}
	testCopy, err := c.CloneTestTask(parent.ID, TestCloneConfig{ID: "sales_test", Name: "test", TargetSchema: "scratch"})
	if err != nil || len(testCopy.Objects) != 2 || testCopy.Objects[1].TargetSchema != "scratch" {
		t.Fatalf("invalid test clone: %+v %v", testCopy, err)
	}
	current, _ := c.store.get(parent.ID)
	if len(current.Objects) != 1 || current.PID != parent.PID {
		t.Fatal("original worker changed")
	}
}

func TestDynamicTableResync(t *testing.T) {
	c, parent, added := dynamicController(t)
	if err := c.AddTable(parent.ID, added); err != nil {
		t.Fatal(err)
	}
	if err := c.Pause(parent.ID); err != nil {
		t.Fatal(err)
	}
	waitDynamicState(t, c, parent.ID, "paused")
	worker := c.store.tableWorkers(parent.ID)[0]
	for _, id := range []string{parent.ID, worker.ID} {
		if err := c.store.update(id, func(task *Task) error { task.TargetTableMode = TargetTableModeExisting; return nil }); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(c.store.path(id, "table-committed-write-counters.json"), []byte("{}"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	plan, err := c.PrepareResync(parent.ID)
	if err != nil || strings.Join(plan.TargetObjects, ",") != "db.other,db.t" {
		t.Fatalf("plan: %+v, %v", plan, err)
	}
	if err := c.store.update(worker.ID, func(t *Task) error { t.State = "stopped"; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := c.Resync(parent.ID, ResyncRequest{Challenge: plan.Challenge, ConfirmationText: plan.ConfirmationText}); err == nil || !strings.Contains(err.Error(), "已变化") {
		t.Fatalf("accepted stale confirmation: %v", err)
	}
	reset := func(failure error) error {
		group, err := c.runner.resyncGroup(parent.ID)
		if err != nil {
			t.Fatal(err)
		}
		return c.runner.fullResync(context.Background(), parent.ID, group.fingerprint(), resyncTargets(group.combined), nil, func(ctx context.Context, task Task) error {
			if len(task.Objects) != 2 {
				t.Fatal("incomplete reset")
			}
			for _, m := range group.members {
				member, _ := c.store.get(m.ID)
				if !member.ResyncPending || member.State != "resetting" {
					t.Fatal("missing reset intent")
				}
			}
			return failure
		})
	}
	failure := errors.New("checkpoint cleanup failed")
	if err := reset(failure); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if err := c.Start(parent.ID); err == nil {
		t.Fatal("resumed partially reset group")
	}
	if err := reset(nil); err != nil {
		t.Fatal(err)
	}
	if err := c.resumeTableWorkers(c.store.tableWorkers(parent.ID)); err != nil {
		t.Fatal(err)
	}
	waitDynamicState(t, c, parent.ID, "running")
	for _, id := range []string{parent.ID, worker.ID} {
		member, _ := c.store.get(id)
		if member.ResyncPending || len(member.Objects) != 1 {
			t.Fatal("invalid worker after reset")
		}
		if _, err := os.Stat(c.store.path(id, "table-committed-write-counters.json")); !os.IsNotExist(err) {
			t.Fatal("stale counters")
		}
	}
}
