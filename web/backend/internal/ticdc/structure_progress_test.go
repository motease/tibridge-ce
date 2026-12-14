// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const twoStructureErrors = `[CDC:ErrExternalSourceInvalidConfig]external source invalid config: [initial_structure_failed] [{"object":"db.one","reason":"missing column id"},{"object":"db.three","reason":"invalid key [b,a]"}]`

func TestPrecisionLossStopsAutomaticRestart(t *testing.T) {
	const reason = `the initial snapshot is incomplete: [CDC:ErrSQLTargetConvertValue] table dst.t: [CDC:ErrExternalSourcePrecisionLoss] column value; manual confirmation required`
	line := fmt.Sprintf("[ERROR] [\"applier exited with error\"] [error=%q]", reason)
	if got := taskCorrectionFromLog(line); got != reason {
		t.Fatalf("got correction %q, want %q", got, reason)
	}
	r := &runner{}
	if r.restartDue(Task{State: "failed", AutoResume: true, KeepAlive: true, LastExitReason: reason}) {
		t.Fatal("precision loss must wait for manual correction")
	}
}

func TestSQLServerCollationStopsAutomaticRestart(t *testing.T) {
	const reason = "the initial snapshot is incomplete: [CDC:ErrSQLTargetConvertValue] table replica.text column national_variable: [CDC:ErrSQLTargetInvalidConfig] SQL Server target collation does not support supplementary characters for nvarchar(40)"
	line := fmt.Sprintf("[ERROR] [\"applier exited with error\"] [error=%q]", reason)
	if got := taskCorrectionFromLog(line); got != reason {
		t.Fatalf("got correction %q, want %q", got, reason)
	}
	r := &runner{}
	if r.restartDue(Task{State: "failed", AutoResume: true, KeepAlive: true, LastExitReason: reason}) {
		t.Fatal("incompatible target collation must wait for manual correction")
	}
}

func TestMySQLDDLStopsAutomaticRestart(t *testing.T) {
	const reason = "[manual_recovery_required] [CDC:ErrExternalSourceSchemaDrift] DDL changed a fixed MySQL captured table app.orders at binlog.000003:1234"
	line := fmt.Sprintf("[ERROR] [\"applier exited with error\"] [error=%q]", reason)
	if got := taskCorrectionFromLog(line); got != reason {
		t.Fatalf("got correction %q, want %q", got, reason)
	}
	r := &runner{}
	if r.restartDue(Task{State: "failed", AutoResume: true, KeepAlive: true, LastExitReason: reason}) {
		t.Fatal("source DDL must wait for manual correction")
	}
}

func TestStructureFailuresStopRunner(t *testing.T) {
	if os.Getenv("TIBRIDGE_TEST_STRUCTURE_CHILD") == "1" {
		fmt.Fprintln(os.Stderr, twoStructureErrors)
		os.Exit(1)
	}
	s := newTestStore(t)
	task := newTestTask("schema_failure")
	task.Objects = task.Objects[:1]
	current, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "")
	r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	cmd := exec.Command(os.Args[0], "-test.run=^TestStructureFailuresStopRunner$")
	cmd.Env = append(os.Environ(), "TIBRIDGE_TEST_STRUCTURE_CHILD=1")
	file, err := os.Create(s.path(current.ID, "table.log"))
	if err != nil {
		t.Fatal(err)
	}
	writer := &redactingLog{file: file}
	cmd.Stdout, cmd.Stderr = writer, writer
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	r.processes[current.ID] = map[string]*exec.Cmd{"table": cmd}
	r.wait(current.ID, "table", cmd)
	current, _ = s.get(current.ID)
	want := "结构同步失败（2 项）\ndb.one：missing column id\ndb.three：invalid key [b,a]"
	if current.State != "failed" || current.AutoResume || current.NextRestartAt != "" || r.restartDue(current) || current.Error != want {
		t.Fatalf("after exit: %+v", current)
	}
	escaped := fmt.Sprintf("[ERROR] [\"applier exited with error\"] [error=%q]", twoStructureErrors)
	if got := taskCorrectionFromLog(escaped); got != want {
		t.Fatal(got)
	}
	if got := taskCorrectionFromLog(escaped + "\n" + workerLaunchMarker + "\nconnection reset"); got != "" {
		t.Fatalf("previous attempt leaked: %q", got)
	}
}

func TestMySQLStageProgressUsesDurableBaseline(t *testing.T) {
	task := newTestTask("mysql_stage")
	task.State, task.LastStartedAt = "running", "2026-12-12T01:00:00Z"
	point := Checkpoint{Kind: "table", PositionFile: "gtid/3409e6e8-c175-11ef-9520-00155d002abe/binlog.000051", PositionOffset: 718325442, CommitSeq: 17}
	stats := taskLogStats{snapshotWritten: map[string]int64{"table": 0}}
	progress := taskStageProgress(task, stats, nil, nativeState{}, point)
	if progress.Copied != len(task.Objects) || progress.Prepared != len(task.Objects) || progress.Results["db.t"].State != "copied" || !progress.SnapshotHistoryMissing {
		t.Fatalf("incremental baseline: %+v", progress)
	}
	baseline := point
	baseline.PositionFile = "snapshot-consistent/3409e6e8-c175-11ef-9520-00155d002abe/binlog.000051/aabb/0/"
	for _, cp := range []Checkpoint{{}, baseline} {
		if p := taskStageProgress(task, stats, nil, nativeState{}, cp); p.Copied != 0 || p.SnapshotHistoryMissing {
			t.Fatalf("incomplete baseline: %+v", p)
		}
	}
	active := map[string]SyncProgress{"table": {Phase: "snapshot", Table: "db.t", RecordedAt: "2026-12-12T01:00:01Z"}}
	if p := taskStageProgress(task, stats, active, nativeState{}, point); p.Copied != 0 || p.Results["db.t"].State != "copying" {
		t.Fatalf("active snapshot should not use the older checkpoint: %+v", p)
	}
	stats.fullRows = map[string]int64{"DB.T": 0, "DB.OTHER": 0}
	if p := taskStageProgress(task, stats, nil, nativeState{}, point); p.SnapshotWritten == nil || *p.SnapshotWritten != 0 || p.SnapshotHistoryMissing {
		t.Fatalf("recorded empty snapshot: %+v", p)
	}
	stats.fullRows = nil
	task.ResyncPending = true
	if p := taskStageProgress(task, stats, nil, nativeState{}, point); p.Copied != 0 {
		t.Fatalf("resync cannot use a retired baseline: %+v", p)
	}
}

func TestStructureProgressUsesCurrentPass(t *testing.T) {
	task := newTestTask("live_structure")
	task.Objects = []Object{{Kind: "table", Source: "db.one"}, {Kind: "table", Source: "db.two"}, {Kind: "table", Source: "db.three"}}
	task.LastStartedAt = "2026-12-01T08:00:00Z"
	state := writeCounterLedger{}
	state.observeEvents(task, "table", `[2026/12/01 16:00:02.000 +08:00] [INFO] ["initial structure progress"] [operation=prepare] [source=db.three] [checked=2] [failed=1] [total=3]`)
	stats := taskLogStats{structure: map[string]*StructureRun{"table": state.Structure}}
	p := taskStageProgress(task, stats, nil, nativeState{})
	if len(p.Structure) != 1 || p.Structure[0].Current != "db.three" || p.Prepared != 1 || p.Copied != 0 || p.ChangeWritten != nil {
		t.Fatalf("%+v", p)
	}
	task.LastStartedAt = "2026-12-01T08:03:00Z"
	if p := taskStageProgress(task, stats, nil, nativeState{}); len(p.Structure) != 0 || p.Prepared != 0 {
		t.Fatalf("stale: %+v", p)
	}
	state.observeEvents(task, "table", workerLaunchMarker)
	if state.Structure != nil {
		t.Fatal("stale progress after new worker start")
	}
	if needsTaskCorrection("connection reset") || strings.Contains(structureFailureSummary([]structureFailure{{"t", "x"}}), engineStructureFailure) {
		t.Fatal("incorrect retry classification or raw marker")
	}
}

func TestRemoveTableAfterStructureFailure(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("remove_failed_table")
	task.Objects = []Object{
		{Kind: "table", Source: "db.keep", TargetSchema: "dst", TargetTable: "kept", Columns: map[string]string{"id": "pk"}},
		{Kind: "table", Source: "db.spatial", TargetSchema: "dst", TargetTable: "spatial"},
		{Kind: "table", Source: "db.extra", TargetSchema: "dst", TargetTable: "extra"},
	}
	task.CompareFilters = map[string][]CompareFilter{"db.spatial": {{Column: "id", Op: "eq", Values: []string{"1"}}}}
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	if err := s.update(task.ID, func(t *Task) error {
		t.State = "failed"
		t.LastStartedAt = "2026-12-01T06:00:00Z"
		t.Error = structureFailureTitle + "1 项）"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.path(task.ID, "tables.json"), []byte("previous worker mapping"), 0600); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "unused")
	r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	var points []Checkpoint
	r.objectEditCheckpoints = func(context.Context, Task, string) ([]Checkpoint, error) { return points, nil }
	edit := func(source string) (Task, error) {
		return r.updateObjects(context.Background(), task.ID, TaskObjectsConfig{RemoveSource: source})
	}
	points = []Checkpoint{{}}
	if _, err := edit("db.spatial"); err == nil || !strings.Contains(err.Error(), "持久化同步检查点") {
		t.Fatal(err)
	}
	points = nil
	if _, err := r.updateObjects(context.Background(), task.ID, TaskObjectsConfig{Objects: task.Objects[:1]}); err == nil {
		t.Fatal("full mapping edit accepted")
	}
	updated, err := edit("db.spatial")
	if err != nil {
		t.Fatal(err)
	}
	if len(updated.Objects) != 2 || !reflect.DeepEqual(updated.Objects[0], cloneObjects(task.Objects)[0]) || len(updated.CompareFilters) != 0 || updated.State != "stopped" || updated.AutoResume {
		t.Fatalf("after removal: %+v", updated)
	}
	if _, err = edit("db.extra"); err != nil {
		t.Fatal(err)
	}
	if _, err = edit("db.keep"); err == nil {
		t.Fatal("removed final object")
	}
	// The normal start path regenerates the Engine mapping from the persisted task.
	reopened, err := newStore(s.dir)
	if err != nil {
		t.Fatal(err)
	}
	current, _ := reopened.get(task.ID)
	payload, err := mapping(current, "table")
	if err != nil {
		t.Fatal(err)
	}
	var cfg struct {
		Tables []Object `json:"tables"`
	}
	if err = json.Unmarshal(payload, &cfg); err != nil || len(cfg.Tables) != 1 || cfg.Tables[0].Source != "db.keep" || cfg.Tables[0].Columns["id"] != "pk" {
		t.Fatalf("restart mapping: %s, %v", payload, err)
	}
}

func TestObjectDDLProgressSeparatesFailuresAndWarnings(t *testing.T) {
	task := newTestTask("ddl")
	task.Objects = []Object{{Kind: "table", Source: "db.warn"}, {Kind: "table", Source: "db.bad"}, {Kind: "table", Source: "db.wait"}}
	ledger := writeCounterLedger{Prepared: map[string]bool{}}
	line := `[WARN] ["initial structure warning"] [source=DB.WARN] [reason="跳过唯一索引 uk[a]：缺少列"]`
	for _, s := range []string{line, line, `[WARN] ["initial structure warning"] [source=db.warn] [reason="跳过 CHECK ck"]`, `[INFO] ["validated initial target structure"] [source=db.warn]`, `[ERROR] ["initial structure object failed"] [source=db.bad] [reason="wrong key [a,b]"]`} {
		ledger.observeEvents(task, "table", s)
	}
	raw, err := json.Marshal(ledger)
	if err != nil {
		t.Fatal(err)
	}
	var saved writeCounterLedger
	if err = json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	p := taskStageProgress(task, taskLogStats{objectDDL: saved.ObjectDDL}, nil, nativeState{})
	if w := p.Results["db.warn"]; w.State != "prepared" || len(w.Warnings) != 2 || !slices.Contains(w.Warnings, "跳过唯一索引 uk[a]：缺少列") || !slices.Contains(w.Warnings, "跳过 CHECK ck") {
		t.Fatal(w)
	}
	if f := p.Results["db.bad"]; f.State != "failed" || f.Reason != "wrong key [a,b]" {
		t.Fatal(f)
	}
	if p.Results["db.wait"].State != "pending" {
		t.Fatal(p)
	}
	ledger.observeEvents(task, "table", workerLaunchMarker)
	if ledger.ObjectDDL["db.bad"].Failure != "" || len(ledger.ObjectDDL["db.warn"].Warnings) != 2 {
		t.Fatal("resume lost the DDL report or reused a previous failure")
	}
	ledger.observeEvents(task, "table", `[INFO] ["initial structure inventory start"] [source=db.warn]`)
	if p := taskStageProgress(task, taskLogStats{objectDDL: ledger.ObjectDDL}, nil, nativeState{}); len(p.Results["db.warn"].Warnings) != 0 {
		t.Fatal("fresh inventory kept previous warnings")
	}
}
