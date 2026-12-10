// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestStartGuardBlocksManualAndAutomaticStartsBeforeSourceAccess(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("license_guard")
	task.TestOnly = true
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/not-needed/cdc")
	denied := errors.New("license quota exceeded")
	r.startGuard = func() error { return denied }
	r.preflightTask = func(context.Context, Task) (Preflight, error) {
		t.Fatal("denied task accessed source preflight")
		return Preflight{}, nil
	}
	for _, automatic := range []bool{false, true} {
		if err := r.startAttempt(task.ID, automatic); !errors.Is(err, denied) {
			t.Fatalf("automatic=%v: %v", automatic, err)
		}
	}
	if exists, err := r.taskHasStartArtifacts(task.ID); err != nil || exists {
		t.Fatalf("denied start created artifacts: exists=%v err=%v", exists, err)
	}
}

func TestOrdinarySnapshotTaskRoutes(t *testing.T) {
	if !CommunityEdition {
		t.Skip("CE ordinary-table command")
	}
	for _, engine := range []string{"oracle", "mysql", "postgres", "mssql", "tidb"} {
		t.Run(engine, func(t *testing.T) {
			store := newTestStore(t)
			task := newTestTask("snapshot_" + engine)
			task.Engine, task.CaptureMode = engine, CaptureModeSnapshot
			task.SnapshotConcurrency = 8
			task.Objects = task.Objects[:1]
			task.Source.Database, task.Source.Service = "db", "orcl"
			if engine == "postgres" {
				task.Objects[0].Source = "db.public.t"
			}
			task.TargetEngine, task.Target.Database, task.TargetTableMode = "postgres", "db", TargetTableModeAuto
			created, err := store.create(task)
			if err != nil {
				t.Fatal(err)
			}
			r := newRunner(store, "/unused-cdc")
			cmd, err := r.command(created, "table", "sync")
			if err != nil {
				t.Fatal(err)
			}
			args := strings.Join(cmd.Args, " ")
			workers := "--snapshot-concurrency 8"
			if engine == "postgres" {
				workers = "--pg-snapshot-workers 8"
			}
			if !created.FullSyncOnly || !strings.Contains(args, workers) || !strings.Contains(args, "source "+snapshotDriver(engine)+" snapshot ") ||
				!strings.Contains(args, "--create-target-tables") || strings.Contains(args, "--wm-poll") ||
				strings.Contains(args, "tidb-worker") || created.TiDBChangefeedID != "" {
				t.Fatalf("unexpected snapshot route: %s", args)
			}
			created.TargetTableMode = TargetTableModeExisting
			cmd, err = r.command(created, "table", "sync")
			if err != nil || strings.Contains(strings.Join(cmd.Args, " "), "--create-target-tables") {
				t.Fatalf("existing target command: %v, %v", cmd, err)
			}
		})
	}
}

func TestSnapshotOnlyCleanExitCompletesTask(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("snapshot_clean_exit")
	task.TargetEngine, task.Target.Database = "postgres", "postgres"
	task.CaptureMode = CaptureModeSnapshot
	task.Objects = task.Objects[:1]
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/usr/bin/true")
	r.preflightTask = func(context.Context, Task) (Preflight, error) { return Preflight{}, nil }
	r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	if err := r.start(created.ID); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		current, _ := s.get(created.ID)
		if current.State == "completed" {
			if current.AutoResume || current.KeepAlive || current.Error != "" || current.LastExitReason != "全量同步完成" {
				t.Fatalf("invalid completed state: %+v", current)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	current, _ := s.get(created.ID)
	t.Fatalf("snapshot-only task did not complete: %+v", current)
}

func TestStopCancelsPendingRecoveryWithoutProcess(t *testing.T) {
	for _, state := range []string{"failed", "interrupted"} {
		t.Run(state, func(t *testing.T) {
			s := newTestStore(t)
			task, err := s.create(newTestTask("stop_pending_" + state))
			if err != nil {
				t.Fatal(err)
			}
			err = s.update(task.ID, func(current *Task) error {
				current.State, current.AutoResume, current.KeepAlive = state, true, true
				current.NextRestartAt = time.Now().Add(time.Minute).UTC().Format(time.RFC3339)
				current.LastExitReason = "historical redo failure"
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			r := newRunner(s, "unused-cdc")
			if err := r.stop(task.ID); err != nil {
				t.Fatal(err)
			}
			current, _ := s.get(task.ID)
			if current.State != "stopped" || current.AutoResume || current.NextRestartAt != "" || r.restartDue(current) {
				t.Fatalf("restart remains scheduled after stop: %+v", current)
			}
			if current.LastExitReason != "historical redo failure" {
				t.Fatal("stop erased failure evidence")
			}
		})
	}
}

func TestCompareOutcomeUsesExitStatus(t *testing.T) {
	status := func(code string) error {
		return exec.Command("/bin/sh", "-c", "exit "+code).Run()
	}
	for _, tc := range []struct {
		name, output string
		err          error
		want         string
	}{
		{"equal", "db.t: equal, 4 rows", nil, "equal"},
		{"different", "db.t: DIFFERENT, 1 rows missing", status("1"), "different"},
		{"changing", "db.t: CHANGING, no confirmed differences", status("1"), "changing"},
		{"partial repair", "db.t: REPAIRED 100000 rows missing in TiDB: wrote 100000 rows; stopped at 100000 differences, run again", status("1"), "different"},
		{"comparison error", "db.t: ERROR connection refused", status("2"), "failed: connection refused"},
		{"early connection error", "watermark-diff: dial tcp 127.0.0.1:11521: connect: connection refused", status("2"), "failed: dial tcp 127.0.0.1:11521: connect: connection refused"},
		{"target memory quota", "db.v: ERROR [mysql:8175] Your query has been cancelled due to exceeding the allowed memory limit", status("2"), "failed: 目标内存配额超限"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := compareOutcome([]byte(tc.output), tc.err)
			if !strings.HasPrefix(got, tc.want) {
				t.Fatalf("got %q, want prefix %q", got, tc.want)
			}
		})
	}
}

func TestKeepAliveDefersRestartDuringCompare(t *testing.T) {
	store := newTestStore(t)
	task := newTestTask("restart_during_compare")
	task.State, task.Error = "failed", "target unavailable"
	task.KeepAlive, task.AutoResume = true, true
	created, err := store.create(task)
	if err != nil {
		t.Fatal(err)
	}
	runner := newRunner(store, "/missing/cdc")
	runner.comparing[created.ID] = true

	runner.queueRestart(created.ID)
	if runner.restarting[created.ID] {
		t.Fatal("restart was queued while comparison was running")
	}
	runner.recordRestartFailure(created.ID, errTaskCompareInProgress)
	current, _ := store.get(created.ID)
	if current.Error != "target unavailable" || current.RestartStreak != 0 {
		t.Fatalf("deferred restart was recorded as a failure: %+v", current)
	}
}

func TestCompareLogShowsLifecycleAndHeartbeat(t *testing.T) {
	s := newTestStore(t)
	binary := filepath.Join(t.TempDir(), "fake-cdc")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nsleep 0.05\nprintf '%s\\n' 'mysql-diff: progress phase=comparing tables=0/1 chunks=1/2 source-rows=100 target-rows=99 written=0 deleted=0'\nprintf '%s\\n' 'db.t: equal, 100 rows'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	task := newTestTask("compare_progress_log")
	task.Objects = task.Objects[:1]
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, binary)
	r.compareHeartbeat = 5 * time.Millisecond
	if err := r.compare(created.ID); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		current, _ := s.get(created.ID)
		if current.Compare == "equal" {
			output, err := os.ReadFile(s.path(created.ID, "compare-table.log"))
			if err != nil {
				t.Fatal(err)
			}
			text := string(output)
			for _, want := range []string{"数据校验开始", "数据校验仍在运行", "数据校验完成", "phase=comparing"} {
				if !strings.Contains(text, want) {
					t.Fatalf("comparison log does not contain %q:\n%s", want, text)
				}
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("comparison did not complete")
}

func TestSelectedCompareUsesIsolatedMappingAndPersistsRepairScope(t *testing.T) {
	s := newTestStore(t)
	argsFile := filepath.Join(t.TempDir(), "args")
	t.Setenv("COMPARE_ARGS_FILE", argsFile)
	binary := filepath.Join(t.TempDir(), "fake-cdc")
	program := "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$COMPARE_ARGS_FILE\"\nprintf '%s\\n' 'db.other: equal, 1 rows'\n"
	if err := os.WriteFile(binary, []byte(program), 0700); err != nil {
		t.Fatal(err)
	}
	created, err := s.create(newTestTask("selected_compare"))
	if err != nil {
		t.Fatal(err)
	}
	originalMapping := []byte("capture mapping must remain unchanged")
	if err := os.WriteFile(s.path(created.ID, "tables.json"), originalMapping, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(s.path(created.ID, "diff-table"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s.path(created.ID, "diff-table"), "stale.sql"), []byte("stale"), 0600); err != nil {
		t.Fatal(err)
	}

	r := newRunner(s, binary)
	selected := []CompareObjectRef{{Source: "db.other", Kind: "table"}}
	if err := r.compareSelected(created.ID, selected); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		current, _ := s.get(created.ID)
		if current.Compare == "equal" {
			if current.CompareTotalKinds != 1 || len(current.LastCompareObjects) != 1 || current.LastCompareObjects[0] != selected[0] {
				t.Fatalf("selected scope was not persisted: %+v", current)
			}
			if current.LastFullComparedAt != "" {
				t.Fatalf("partial comparison was recorded as a full-task baseline: %s", current.LastFullComparedAt)
			}
			mappingData, readErr := os.ReadFile(s.path(created.ID, "compare-tables.json"))
			if readErr != nil || !strings.Contains(string(mappingData), "db.other") || strings.Contains(string(mappingData), "db.t") {
				t.Fatalf("selected mapping: %s (%v)", mappingData, readErr)
			}
			captureMapping, readErr := os.ReadFile(s.path(created.ID, "tables.json"))
			if readErr != nil || string(captureMapping) != string(originalMapping) {
				t.Fatalf("capture mapping changed: %q (%v)", captureMapping, readErr)
			}
			args, readErr := os.ReadFile(argsFile)
			if readErr != nil || !strings.Contains(string(args), "compare-tables.json") {
				t.Fatalf("compare command did not use isolated mapping: %s (%v)", args, readErr)
			}
			if _, statErr := os.Stat(filepath.Join(s.path(created.ID, "diff-table"), "stale.sql")); !os.IsNotExist(statErr) {
				t.Fatalf("stale unselected diff remains: %v", statErr)
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	current, _ := s.get(created.ID)
	if current.Compare != "equal" {
		t.Fatalf("selected comparison did not complete: %+v", current)
	}

	if err := s.update(created.ID, func(task *Task) error {
		task.Compare, task.State = "different", "stopped"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.repair(created.ID); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		current, _ = s.get(created.ID)
		if current.Compare == "repaired" && current.LastCompareTrigger == "repair" {
			if len(current.LastCompareObjects) != 1 || current.LastCompareObjects[0] != selected[0] {
				t.Fatalf("repair widened selected scope: %+v", current.LastCompareObjects)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("selected repair did not complete: %+v", current)
}

func TestSelectedCompareRejectsEmptyUnknownAndDuplicateObjects(t *testing.T) {
	task := newTestTask("selection_validation")
	for _, tc := range []struct {
		name string
		refs []CompareObjectRef
	}{
		{"empty", []CompareObjectRef{}},
		{"unknown", []CompareObjectRef{{Source: "db.missing", Kind: "table"}}},
		{"wrong kind", []CompareObjectRef{{Source: "db.v", Kind: "table"}}},
		{"duplicate", []CompareObjectRef{{Source: "db.t", Kind: "table"}, {Source: "db.t", Kind: "table"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := selectCompareObjects(task, tc.refs); err == nil {
				t.Fatal("invalid compare selection was accepted")
			}
		})
	}
}

func TestCompareScheduleRunsBaselineAndTracksNextRun(t *testing.T) {
	s := newTestStore(t)
	binary := filepath.Join(t.TempDir(), "fake-cdc")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf '%s\\n' 'db.t: equal, 1 rows'\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	task := newTestTask("scheduled_compare")
	task.Objects = task.Objects[:1]
	task.CompareIntervalMinutes = 5
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	if created.NextCompareAt == "" {
		t.Fatal("new scheduled task has no baseline due time")
	}
	due, err := time.Parse(time.RFC3339, created.NextCompareAt)
	if err != nil || time.Until(due) < 4*time.Minute {
		t.Fatalf("new scheduled task should wait for its first interval: task=%+v err=%v", created, err)
	}
	if err := s.update(task.ID, func(current *Task) error {
		current.State = "running"
		current.NextCompareAt = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, binary)
	r.reconcileEvery = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.schedule(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		current, _ := s.get(task.ID)
		if current.Compare == "equal" && current.LastCompareTrigger == "scheduled" && current.LastComparedAt != "" {
			last, lastErr := time.Parse(time.RFC3339, current.LastComparedAt)
			next, nextErr := time.Parse(time.RFC3339, current.NextCompareAt)
			if lastErr != nil || nextErr != nil || !next.After(last) {
				t.Fatalf("invalid compare schedule timestamps: %+v", current)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	current, _ := s.get(task.ID)
	t.Fatalf("scheduled baseline did not complete: %+v", current)
}

func TestRepairRequiresDifferenceAndPassesFix(t *testing.T) {
	s := newTestStore(t)
	argsFile := filepath.Join(t.TempDir(), "repair-args.txt")
	t.Setenv("REPAIR_ARGS_FILE", argsFile)
	binary := filepath.Join(t.TempDir(), "fake-cdc")
	program := "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$REPAIR_ARGS_FILE\"\nprintf '%s\\n' 'db.t: equal, 1 rows'\n"
	if err := os.WriteFile(binary, []byte(program), 0700); err != nil {
		t.Fatal(err)
	}
	task := newTestTask("repair_difference")
	task.Objects = task.Objects[:1]
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, binary)
	if err := r.repair(created.ID); err == nil || !strings.Contains(err.Error(), "最近一次校验") {
		t.Fatalf("repair without confirmed difference: %v", err)
	}
	if err := s.update(created.ID, func(current *Task) error {
		current.Compare = "different"
		current.State = "failed"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.repair(created.ID); err == nil || !strings.Contains(err.Error(), "运行中、已暂停、已停止或全量已完成") {
		t.Fatalf("repair in unsupported state: %v", err)
	}
	if err := s.update(created.ID, func(current *Task) error {
		current.State = "stopped"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.repair(created.ID); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		current, _ := s.get(created.ID)
		if current.Compare == "repaired" && current.LastCompareTrigger == "repair" {
			args, readErr := os.ReadFile(argsFile)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if !strings.Contains(string(args), "--fix") {
				t.Fatalf("repair command did not include --fix:\n%s", args)
			}
			for _, tuned := range []string{"--chunk-rows\n10000", "--recheck\n0"} {
				if !strings.Contains(string(args), tuned) {
					t.Fatalf("repair command did not include %q:\n%s", tuned, args)
				}
			}
			if current.State != "stopped" {
				t.Fatalf("repair changed sync task state: %+v", current)
			}
			if err := r.compareSelected(created.ID, compareObjectRefs(current.Objects)); err != nil {
				t.Fatal(err)
			}
			recheckDeadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(recheckDeadline) {
				rechecked, _ := s.get(created.ID)
				if rechecked.Compare == "equal" {
					if rechecked.LastCompareTrigger != "recheck" {
						t.Fatalf("manual check after repair has trigger %q", rechecked.LastCompareTrigger)
					}
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			t.Fatal("manual recheck after repair did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
	current, _ := s.get(created.ID)
	t.Fatalf("repair did not finish: %+v", current)
}

func TestRepairKeepsRunningProcess(t *testing.T) {
	for _, failRepair := range []bool{false, true} {
		name := "success"
		if failRepair {
			name = "failure"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			binary := filepath.Join(dir, "fake-cdc")
			outcome := "printf '%s\\n' 'db.t: equal, 1 rows'; exit 0"
			if failRepair {
				outcome = "printf '%s\\n' 'repair failed'; exit 2"
			}
			program := "#!/bin/sh\ncase \" $* \" in\n  *\" sync-cmp \"*) sleep 0.15; " + outcome + ";;\nesac\ntrap 'exit 0' INT TERM\nwhile :; do sleep 0.05; done\n"
			if err := os.WriteFile(binary, []byte(program), 0700); err != nil {
				t.Fatal(err)
			}
			s := newTestStore(t)
			r := newRunner(s, binary)
			r.preflightTask = func(context.Context, Task) (Preflight, error) {
				return Preflight{Checks: []Check{{Name: "fake", OK: true, Detail: "ok"}}}, nil
			}
			task := newTestTask("repair_live")
			task.Objects = task.Objects[:1]
			if _, err := s.create(task); err != nil {
				t.Fatal(err)
			}
			if err := r.start(task.ID); err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = r.stop(task.ID)
				deadline := time.Now().Add(2 * time.Second)
				for time.Now().Before(deadline) {
					current, _ := s.get(task.ID)
					if current.State == "stopped" && len(current.PIDs) == 0 {
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
			}()
			if err := s.update(task.ID, func(current *Task) error {
				current.Compare = "different"
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			before, _ := s.get(task.ID)
			if err := r.repair(task.ID); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				current, _ := s.get(task.ID)
				if current.State != "running" || current.PID != before.PID || current.PIDs["table"] != before.PIDs["table"] ||
					current.LastStartedAt != before.LastStartedAt || current.RestartCount != before.RestartCount || current.AutoResume != before.AutoResume {
					t.Fatalf("repair changed the running capture: before=%+v after=%+v", before, current)
				}
				if current.Compare == "repaired" || strings.HasPrefix(current.Compare, "failed:") {
					if strings.HasPrefix(current.Compare, "failed:") != failRepair || current.LastCompareTrigger != "repair" {
						t.Fatalf("unexpected repair result: %+v", current)
					}
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			t.Fatal("repair did not finish")
		})
	}
}

func TestRepairStreamsProgressAndLogsWhileRunning(t *testing.T) {
	s := newTestStore(t)
	binary := filepath.Join(t.TempDir(), "fake-cdc")
	program := "#!/bin/sh\nprintf '%s\\n' 'repair started'\nsleep 0.3\nprintf '%s\\n' 'db.t: equal, 1 rows'\n"
	if err := os.WriteFile(binary, []byte(program), 0700); err != nil {
		t.Fatal(err)
	}
	task := newTestTask("repair_streaming")
	task.Objects = task.Objects[:1]
	task.State = "stopped"
	task.Compare = "different"
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, binary)
	if err := r.repair(created.ID); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		current, _ := s.get(created.ID)
		logData, _ := os.ReadFile(s.path(created.ID, "compare-table.log"))
		if current.Compare == "repairing" && current.CompareCurrentKind == "table" && current.CompareTotalKinds == 1 && strings.Contains(string(logData), "repair started") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	current, _ := s.get(created.ID)
	logData, _ := os.ReadFile(s.path(created.ID, "compare-table.log"))
	if current.Compare != "repairing" || current.CompareCurrentKind != "table" || current.CompareCompletedKinds != 0 || !strings.Contains(string(logData), "repair started") {
		t.Fatalf("repair progress/log not visible while running: task=%+v log=%q", current, logData)
	}

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		current, _ = s.get(created.ID)
		if current.Compare == "repaired" {
			if current.CompareCurrentKind != "" || current.CompareCompletedKinds != 1 {
				t.Fatalf("unexpected completed progress: %+v", current)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("repair did not complete: %+v", current)
}

func TestUpdateCompareScheduleValidatesAndPersists(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("compare_schedule_config")
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/bin/true")
	if _, err := r.updateCompareSchedule(task.ID, CompareScheduleConfig{IntervalMinutes: 1}); err == nil {
		t.Fatal("accepted compare interval below five minutes")
	}
	updated, err := r.updateCompareSchedule(task.ID, CompareScheduleConfig{IntervalMinutes: 60})
	if err != nil || updated.CompareIntervalMinutes != 60 || updated.NextCompareAt == "" {
		t.Fatalf("schedule not enabled: task=%+v err=%v", updated, err)
	}
	due, err := time.Parse(time.RFC3339, updated.NextCompareAt)
	if err != nil || time.Until(due) < 59*time.Minute {
		t.Fatalf("newly enabled schedule did not wait for its first interval: task=%+v err=%v", updated, err)
	}
	updated, err = r.updateCompareSchedule(task.ID, CompareScheduleConfig{IntervalMinutes: 1440, DailyTime: "02:30"})
	if err != nil || updated.CompareDailyTime != "02:30" || updated.NextCompareAt == "" {
		t.Fatalf("daily schedule not enabled: task=%+v err=%v", updated, err)
	}
	if _, err := r.updateCompareSchedule(task.ID, CompareScheduleConfig{IntervalMinutes: 1440, DailyTime: "25:00"}); err == nil {
		t.Fatal("accepted invalid daily schedule time")
	}
	updated, err = r.updateCompareSchedule(task.ID, CompareScheduleConfig{IntervalMinutes: 0})
	if err != nil || updated.CompareIntervalMinutes != 0 || updated.CompareDailyTime != "" || updated.NextCompareAt != "" {
		t.Fatalf("schedule not disabled: task=%+v err=%v", updated, err)
	}
}

func TestNextCompareTimestampUsesFixedLocalDailyTime(t *testing.T) {
	location := time.FixedZone("UTC+8", 8*60*60)
	previous := time.Local
	time.Local = location
	defer func() { time.Local = previous }()

	before := time.Date(2026, 9, 30, 1, 0, 0, 0, location)
	due, err := time.Parse(time.RFC3339, nextCompareTimestamp(before, 1440, "02:30"))
	if err != nil || due.In(location).Format("2006-01-02 15:04") != "2026-09-30 02:30" {
		t.Fatalf("daily time before deadline: due=%v err=%v", due, err)
	}
	after := time.Date(2026, 9, 30, 3, 0, 0, 0, location)
	due, err = time.Parse(time.RFC3339, nextCompareTimestamp(after, 1440, "02:30"))
	if err != nil || due.In(location).Format("2006-01-02 15:04") != "2026-10-01 02:30" {
		t.Fatalf("daily time after deadline: due=%v err=%v", due, err)
	}
}

func TestInterruptedTaskChecksEveryPID(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("resume_test")
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	if err := s.update(task.ID, func(t *Task) error {
		t.State = "interrupted"
		t.PIDs = map[string]int{"table": 99999999, "view": os.Getpid()}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/bin/true")
	if err := r.start(task.ID); err == nil || !strings.Contains(err.Error(), "仍在运行") {
		t.Fatalf("expected live PID to prevent duplicate resume, got %v", err)
	}
}

func TestOracleCommandsUseLogMinerAndPDBService(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("oracle_commands")
	task.Engine = "oracle"
	task.Source = Endpoint{Address: "192.0.2.1:1521", Service: "MTCDB", PDB: "MTPDB", PDBService: "MTPDB.example.com", User: "C##TICDC", Password: "source-secret"}
	task.Objects[0].Source = "MTPDB.APP.T"
	kinds := []string{"table"}
	if CommunityEdition {
		task.Objects = task.Objects[:1]
	} else {
		task.Objects[1].Source = "MTPDB.APP.V"
		kinds = append(kinds, "view")
	}
	duty, delay, lag, continuous := 0.25, 0.75, 7.5, false
	task.LogMinerDuty, task.LogMinerMaxDelaySec = &duty, &delay
	task.LogMinerLagSec, task.LogMinerContinuous = &lag, &continuous
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, refreshBudgetTestBinary(t))
	for _, kind := range kinds {
		cmd, err := r.command(task, kind, "sync")
		if err != nil {
			t.Fatal(err)
		}
		args := strings.Join(cmd.Args, " ")
		dictionary := "none"
		if CommunityEdition && kind == "table" {
			dictionary = "online"
		}
		for _, required := range []string{"--source logminer", "--oracle-service MTCDB", "--oracle-pdb MTPDB", "--logminer-dictionary " + dictionary, "--logminer-duty 0.25", "--logminer-max-delay 750ms", "--logminer-lag 7.5s", "--logminer-continuous=false"} {
			if !strings.Contains(args, required) {
				t.Fatalf("%s command lacks %q: %s", kind, required, args)
			}
		}
	}
}

func TestCommittedWriteCounterArgsUseFirstStartOnlyForNewTask(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires a shell fixture")
	}
	binary := filepath.Join(t.TempDir(), "cdc")
	const help = "#!/bin/sh\nprintf '%s\\n' '  -committed-write-counters-file string' '  -committed-write-counters-since string'\n"
	if err := os.WriteFile(binary, []byte(help), 0700); err != nil {
		t.Fatal(err)
	}
	s := newTestStore(t)
	r := newRunner(s, binary)
	task := newTestTask("committed_start")
	task.FirstStartedAt = "2026-12-09T08:39:15Z"
	args := r.committedWriteCounterArgs(task, "table", task.Engine, "sync")
	if len(args) != 4 || args[1] != s.path(task.ID, "table-committed-write-counters.json") ||
		args[2] != "--committed-write-counters-since" || args[3] != task.FirstStartedAt {
		t.Fatalf("first launch did not carry its timestamp: %v", args)
	}
	task.LastStartedAt = task.FirstStartedAt
	if args := r.committedWriteCounterArgs(task, "table", task.Engine, "sync"); len(args) != 2 {
		t.Fatalf("resume should reuse the durable timestamp: %v", args)
	}
}

func TestValidatePerformanceConfig(t *testing.T) {
	task := newTestTask("performance_validation")
	normalizePerformanceConfig(&task)
	if err := validatePerformanceConfig(task); err != nil {
		t.Fatal(err)
	}
	if task.LogMinerDuty == nil || *task.LogMinerDuty != 0.1 || task.LogMinerMaxDelaySec == nil || *task.LogMinerMaxDelaySec != 5 || task.LogMinerLagSec == nil || *task.LogMinerLagSec != 5 || task.LogMinerContinuous == nil || !*task.LogMinerContinuous {
		t.Fatalf("incorrect Oracle capture defaults: %+v", task)
	}
	disabled := false

	task.LogMinerContinuous = &disabled
	normalizePerformanceConfig(&task)
	if *task.LogMinerContinuous {
		t.Fatal("explicitly disabled continuous mining settings were replaced by defaults")
	}
	for name, mutate := range map[string]func(*Task){
		"zero capture duty":  func(task *Task) { value := 0.0; task.LogMinerDuty = &value },
		"large capture duty": func(task *Task) { value := 1.01; task.LogMinerDuty = &value },
		"zero capture delay": func(task *Task) { value := 0.0; task.LogMinerMaxDelaySec = &value },
		"zero capture lag":   func(task *Task) { value := 0.0; task.LogMinerLagSec = &value },
		"public pprof":       func(task *Task) { task.PprofKind, task.PprofAddr = "table", "0.0.0.0:6060" },
		"missing process": func(task *Task) {
			task.Objects = nil
			task.PprofKind, task.PprofAddr = "table", "127.0.0.1:6060"
		},
	} {
		t.Run(name, func(t *testing.T) {
			invalid := task
			mutate(&invalid)
			if err := validatePerformanceConfig(invalid); err == nil {
				t.Fatalf("invalid config accepted: %+v", invalid)
			}
		})
	}
}

func TestOracleCapturePerformanceUpdatePersistsForNextStart(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("oracle_capture_performance")
	task.Engine = "oracle"
	task.Source = Endpoint{Address: "192.0.2.1:1521", Service: "MTCDB", User: "C##TICDC", Password: "source-secret"}
	task.Objects[0].Source = "APP.T"
	task.Objects[1].Source = "APP.V"
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, refreshBudgetTestBinary(t))
	duty, delay, lag, continuous := 0.35, 1.5, 8.0, false

	updated, err := r.updatePerformance(task.ID, PerformanceConfig{

		LogMinerDuty: &duty, LogMinerMaxDelaySec: &delay, LogMinerLagSec: &lag, LogMinerContinuous: &continuous,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.LogMinerDuty == nil || *updated.LogMinerDuty != duty || updated.LogMinerMaxDelaySec == nil || *updated.LogMinerMaxDelaySec != delay || updated.LogMinerLagSec == nil || *updated.LogMinerLagSec != lag || updated.LogMinerContinuous == nil || *updated.LogMinerContinuous {
		t.Fatalf("capture settings were not saved: %+v", updated)
	}
	for _, kind := range kinds(task) {
		command, err := r.command(updated, kind, "sync")
		if err != nil {
			t.Fatal(err)
		}
		args := strings.Join(command.Args, " ")
		for _, flag := range []string{"--logminer-duty 0.35", "--logminer-max-delay 1.5s", "--logminer-lag 8s", "--logminer-continuous=false"} {
			if !strings.Contains(args, flag) {
				t.Fatalf("%s command lacks saved %q: %s", kind, flag, args)
			}
		}
	}
}

func TestCommandsApplySnapshotSpeedProfiles(t *testing.T) {
	tests := []struct {
		name string
		want []string
	}{
		{"low", []string{"--txn-split-rows 64", "--snapshot-batch-pause 250ms", "--snapshot-object-pause 2s", "--max-inflight-bytes 67108864"}},
		{"medium", []string{"--txn-split-rows 128", "--snapshot-batch-pause 75ms", "--snapshot-object-pause 500ms", "--max-inflight-bytes 134217728"}},
		{"high", []string{"--txn-split-rows 256", "--snapshot-batch-pause 0s", "--snapshot-object-pause 0s", "--max-inflight-bytes 268435456"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStore(t)
			task := newTestTask("snapshot_" + tc.name)
			task.SnapshotSpeed = tc.name
			if _, err := s.create(task); err != nil {
				t.Fatal(err)
			}
			cmd, err := newRunner(s, "/bin/true").command(task, "table", "sync")
			if err != nil {
				t.Fatal(err)
			}
			args := strings.Join(cmd.Args, " ")
			for _, want := range tc.want {
				if !strings.Contains(args, want) {
					t.Fatalf("%s profile lacks %q: %s", tc.name, want, args)
				}
			}
		})
	}
}

func TestOrdinaryTableSnapshotCommandInCE(t *testing.T) {
	for _, tt := range []struct{ engine, source, flag string }{
		{"mysql", "db.orders", "--mysql-consistent-snapshot"},
		{"postgres", "db.public.orders", "--pg-consistent-snapshot"},
	} {
		t.Run(tt.engine, func(t *testing.T) {
			s := newTestStore(t)
			task := newTestTask("ordinary_" + tt.engine)
			task.Engine = tt.engine
			task.Source.Database = "db"
			task.Objects = task.Objects[:1]
			task.Objects[0].Source = tt.source
			created, err := s.create(task)
			if err != nil {
				t.Fatal(err)
			}
			cmd, err := newRunner(s, "/bin/true").command(created, "table", "sync")
			if err != nil {
				t.Fatal(err)
			}
			if created.SnapshotConcurrency != 1 {
				t.Fatalf("omitted concurrency defaulted to %d", created.SnapshotConcurrency)
			}
			if strings.Contains(strings.Join(cmd.Args, " "), tt.flag) != CommunityEdition {
				t.Fatalf("unexpected %s availability in edition (CE=%v)", tt.flag, CommunityEdition)
			}
			for _, n := range []int{2, 4, 8} {
				updated, err := newRunner(s, "/unused-cdc").updateSnapshotSpeed(task.ID, SnapshotSpeedConfig{Speed: "medium", Concurrency: &n})
				if err != nil || updated.SnapshotConcurrency != n {
					t.Fatalf("save %d readers: %v", n, err)
				}
				cmd, err := newRunner(s, "/unused-cdc").command(updated, "table", "sync")
				if err != nil {
					t.Fatal(err)
				}
				args := strings.Join(cmd.Args, " ")
				prefix := strings.TrimSuffix(tt.flag, "-consistent-snapshot")
				if !strings.Contains(args, tt.flag) || !strings.Contains(args, prefix+"-snapshot-workers "+strconv.Itoa(n)) || strings.Contains(args, "--snapshot-concurrency") {
					t.Fatalf("incorrect readers for %s: %s", tt.engine, args)
				}
			}
		})
	}

	if CommunityEdition {
		t.Run("unsupported Oracle datafile task", func(t *testing.T) {
			// A restored task can carry datafile configuration from the full edition.
			// No capability probe, child process, or directory read is needed to reject it.
			task := Task{Engine: "oracle", Datafile: &DatafileSnapshot{Dir: "/not-an-export"}}
			var r runner
			for _, operation := range []string{"sync", "sync-cmp"} {
				cmd, err := r.command(task, "table", operation)
				if cmd != nil || err == nil || !strings.Contains(err.Error(), "Oracle 物理数据文件任务") {
					t.Fatalf("%s restored datafile task: %v, %v", operation, cmd, err)
				}
			}
			if _, err := r.defaultTaskPreflight(context.Background(), task); err == nil || !strings.Contains(err.Error(), "Oracle 物理数据文件任务") {
				t.Fatalf("preflight restored datafile task: %v", err)
			}
		})
	}
}

func TestCommandsApplySnapshotConcurrency(t *testing.T) {
	for _, engine := range []string{"oracle", "mssql"} {
		t.Run(engine, func(t *testing.T) {
			s := newTestStore(t)
			task := newTestTask("snapshot_concurrency_" + engine)
			task.Engine = engine
			task.SnapshotConcurrency = 4
			if engine == "oracle" {
				task.Source = Endpoint{Address: "127.0.0.1:1521", Service: "ORCL", User: "capture", Password: "source-secret"}
			} else {
				task.Source.Database = "app"
				task.Objects = []Object{{Source: "dbo.orders", Kind: "table", TargetSchema: "app", TargetTable: "orders", Key: []string{"id"}}}
			}
			created, err := s.create(task)
			if err != nil {
				t.Fatal(err)
			}
			r := newRunner(s, refreshBudgetTestBinary(t))
			for _, kind := range kinds(task) {
				cmd, err := r.command(created, kind, "sync")
				if err != nil {
					t.Fatal(err)
				}
				if args := strings.Join(cmd.Args, " "); !strings.Contains(args, "--snapshot-concurrency 4") {
					t.Fatalf("%s %s command lacks snapshot concurrency: %s", engine, kind, args)
				}
			}
		})
	}
}

func TestSinkWriteProfilesBoundConcurrency(t *testing.T) {
	tests := []struct {
		speed, workers, maxTxnRows string
	}{
		{"low", "4", "64"},
		{"medium", "8", "64"},
		{"high", "16", "128"},
	}
	for _, tc := range tests {
		t.Run(tc.speed, func(t *testing.T) {
			task := newTestTask("sink_" + tc.speed)
			task.SnapshotSpeed = tc.speed
			u, err := url.Parse(sinkURI(task, "secret"))
			if err != nil {
				t.Fatal(err)
			}
			if got := u.Query().Get("worker-count"); got != tc.workers {
				t.Fatalf("worker-count=%s, want %s", got, tc.workers)
			}
			if got := u.Query().Get("max-txn-row"); got != tc.maxTxnRows {
				t.Fatalf("max-txn-row=%s, want %s", got, tc.maxTxnRows)
			}
		})
	}
}

func TestCommandsIncludeConfiguredTiCDCAutoRecovery(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("recovery_commands")
	task.Engine = "mssql"
	task.Source.Database = "app"
	task.Objects = []Object{{Source: "dbo.orders", Kind: "table", TargetSchema: "app", TargetTable: "orders", Key: []string{"id"}}}
	task.ErrorStuckMinutes = 30
	task.SchemaRecovery = "follow"
	task.SchemaRecoveryTarget = "overwrite"
	task.MSSQLRetireOwnedCDC = true
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/bin/true")
	cmd, err := r.command(task, "table", "sync")
	if err != nil {
		t.Fatal(err)
	}
	args := strings.Join(cmd.Args, " ")
	for _, required := range []string{"--error-stuck-duration 30m", "--schema-recovery follow", "--schema-recovery-target overwrite", "--mssql-retire-owned-cdc", "--mssql-added-columns follow"} {
		if !strings.Contains(args, required) {
			t.Fatalf("recovery command lacks %q: %s", required, args)
		}
	}
	if strings.Contains(args, "--schema-recovery-fallback") {
		t.Fatalf("fallback passed although disabled: %s", args)
	}
	// The fallback needs an engine that knows the flag.
	task.SchemaRecoveryFallback = 30
	if _, err := r.command(task, "table", "sync"); err == nil || !strings.Contains(err.Error(), "兜底") {
		t.Fatalf("fallback on an old engine returned %v", err)
	}
	dir := t.TempDir()
	binary := filepath.Join(dir, "fake-cdc")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf '%s\\n' 'schema-recovery schema-recovery-target schema-recovery-fallback'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	cmd, err = newRunner(s, binary).command(task, "table", "sync")
	if err != nil {
		t.Fatal(err)
	}
	if args := strings.Join(cmd.Args, " "); !strings.Contains(args, "--schema-recovery-fallback 30m") {
		t.Fatalf("recovery command lacks the fallback: %s", args)
	}
}

func TestMSSQLAddedColumnsStopOnlyAffectsTableSync(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("mssql_added_columns")
	task.Engine = "mssql"
	task.Source.Database = "app"
	task.MSSQLAddedColumns = "stop"
	task.Objects = []Object{
		{Source: "dbo.orders", Kind: "table", TargetSchema: "app", TargetTable: "orders", Key: []string{"id"}},
	}
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/bin/true")
	for _, tc := range []struct {
		kind string
		want bool
	}{{"table", true}} {
		cmd, err := r.command(task, tc.kind, "sync")
		if err != nil {
			t.Fatal(err)
		}
		args := strings.Join(cmd.Args, " ")
		if strings.Contains(args, "--mssql-retire-owned-cdc") {
			t.Fatalf("%s process must leave CDC retirement to the platform by default", tc.kind)
		}
		got := strings.Contains(args, "--mssql-added-columns stop")
		if got != tc.want {
			t.Fatalf("%s has added-columns=%v, want %v", tc.kind, got, tc.want)
		}
	}
}

func TestRecoveryConfigRequiresStoppedTaskAndDedicatedSchema(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("recovery_config")
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/bin/true")
	updated, err := r.updateRecovery(task.ID, RecoveryConfig{SnapshotSpeed: "low", SchemaRecovery: "follow", SchemaRecoveryTarget: "overwrite", ErrorStuckMinutes: 0})
	if err != nil || updated.SnapshotSpeed != "low" || updated.SchemaRecovery != "follow" || updated.SchemaRecoveryTarget != "overwrite" || updated.ErrorStuckMinutes != 0 {
		t.Fatalf("valid recovery config rejected: task=%+v err=%v", updated, err)
	}
	updated, err = r.updateRecovery(task.ID, RecoveryConfig{SchemaRecovery: "follow", SchemaRecoveryTarget: "archive", SchemaRecoveryFallback: 30})
	if err != nil || updated.SchemaRecoveryFallback != 30 {
		t.Fatalf("fallback recovery config rejected: task=%+v err=%v", updated, err)
	}
	if _, err := r.updateRecovery(task.ID, RecoveryConfig{SchemaRecovery: "off", SchemaRecoveryTarget: "archive", SchemaRecoveryFallback: 30}); err == nil || !strings.Contains(err.Error(), "兜底") {
		t.Fatalf("fallback without follow returned %v", err)
	}
	if _, err := r.updateRecovery(task.ID, RecoveryConfig{SchemaRecovery: "follow", SchemaRecoveryTarget: "archive", SchemaRecoveryFallback: 3}); err == nil || !strings.Contains(err.Error(), "5-1440") {
		t.Fatalf("too short fallback returned %v", err)
	}
	updated, err = r.updateRecovery(task.ID, RecoveryConfig{SchemaRecovery: "off", SchemaRecoveryTarget: "archive"})
	if err != nil || updated.SnapshotSpeed != "low" || updated.SchemaRecoveryFallback != 0 {
		t.Fatalf("legacy recovery update changed snapshot speed: task=%+v err=%v", updated, err)
	}
	if err := s.update(task.ID, func(current *Task) error { current.State = "running"; return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := r.updateRecovery(task.ID, RecoveryConfig{SchemaRecovery: "off"}); err == nil || !strings.Contains(err.Error(), "暂停或停止") {
		t.Fatalf("running recovery config update returned %v", err)
	}

	invalid := newTestTask("recovery_schema")
	invalid.SchemaRecovery = "follow"
	invalid.Objects[1].TargetSchema = "other"
	if err := validateTask(&invalid); err == nil || !strings.Contains(err.Error(), "同一个专用") {
		t.Fatalf("cross-schema recovery config returned %v", err)
	}
	invalid = newTestTask("recovery_mssql")
	invalid.MSSQLRetireOwnedCDC = true
	if err := validateTask(&invalid); err == nil || !strings.Contains(err.Error(), "SQL Server") {
		t.Fatalf("invalid CDC retirement returned %v", err)
	}
	invalid = newTestTask("recovery_target")
	invalid.SchemaRecoveryTarget = "drop"
	if err := validateTask(&invalid); err == nil || !strings.Contains(err.Error(), "archive 或 overwrite") {
		t.Fatalf("invalid target recovery mode returned %v", err)
	}
	invalid = newTestTask("snapshot_speed")
	invalid.SnapshotSpeed = "unlimited"
	if err := validateTask(&invalid); err == nil || !strings.Contains(err.Error(), "low、medium 或 high") {
		t.Fatalf("invalid snapshot speed returned %v", err)
	}
	invalid = newTestTask("snapshot_concurrency")
	invalid.Objects = invalid.Objects[:1]
	invalid.SnapshotConcurrency = 3
	if err := validateTask(&invalid); err == nil || !strings.Contains(err.Error(), "1、2、4 或 8") {
		t.Fatalf("invalid snapshot concurrency returned %v", err)
	}
	invalid.SnapshotConcurrency = 2
	if err := validateTask(&invalid); err != nil {
		t.Fatalf("valid snapshot concurrency returned %v", err)
	}
}

func TestSnapshotSpeedCanChangeWithoutRestart(t *testing.T) {
	s := newTestStore(t)
	binary := filepath.Join(t.TempDir(), "fake-cdc")
	program := "#!/bin/sh\ncase \" $* \" in *--help*) echo runtime-policy-file runtime-policy-status-file; exit 0;; esac\ntrap 'exit 0' INT TERM\nwhile :; do sleep 1; done\n"
	if err := os.WriteFile(binary, []byte(program), 0700); err != nil {
		t.Fatal(err)
	}
	task := newTestTask("live_snapshot_speed")
	task.Objects = task.Objects[:1]
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, binary)
	r.preflightTask = func(context.Context, Task) (Preflight, error) { return Preflight{}, nil }
	if err := r.start(task.ID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.shutdownAll)
	before, _ := s.get(task.ID)
	acknowledgeRuntimeTest(t, s, before, "table")
	updated, err := r.updateSnapshotSpeed(task.ID, SnapshotSpeedConfig{Speed: "low"})
	if err != nil {
		t.Fatal(err)
	}
	if updated.State != "running" || updated.SnapshotSpeed != "low" || len(updated.PIDs) != 1 || updated.PIDs["table"] != before.PIDs["table"] {
		t.Fatalf("running task did not resume with low speed: %+v", updated)
	}
	r.mu.Lock()
	cmd := r.processes[task.ID]["table"]
	r.mu.Unlock()
	if cmd == nil || !strings.Contains(strings.Join(cmd.Args, " "), "--snapshot-batch-pause 75ms") {
		t.Fatalf("existing process launch arguments changed: %+v", cmd)
	}
	if err := r.stop(task.ID); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		current, _ := s.get(task.ID)
		if current.State == "stopped" && len(current.PIDs) == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	current, _ := s.get(task.ID)
	t.Fatalf("task did not stop after speed test: %+v", current)
}

func TestSnapshotConcurrencyChangeRequiresStoppedTask(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("live_snapshot_concurrency")
	task.Engine = "mssql"
	task.Source.Database = "app"
	task.Objects = []Object{{Source: "dbo.orders", Kind: "table", TargetSchema: "app", TargetTable: "orders", Key: []string{"id"}}}
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.update(task.ID, func(current *Task) error {
		current.State = "running"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	concurrency := 4
	if _, err := newRunner(s, "/bin/true").updateSnapshotSpeed(task.ID, SnapshotSpeedConfig{Speed: created.SnapshotSpeed, Concurrency: &concurrency}); err == nil || !strings.Contains(err.Error(), "重新全量同步") {
		t.Fatalf("running concurrency update returned %v", err)
	}
	current, _ := s.get(task.ID)
	if current.SnapshotConcurrency != 1 {
		t.Fatalf("rejected concurrency update changed task: %+v", current)
	}
}

func TestSnapshotSpeedDoesNotRepeatPreflight(t *testing.T) {
	s := newTestStore(t)
	binary := filepath.Join(t.TempDir(), "fake-cdc")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\ncase \" $* \" in *--help*) echo runtime-policy-file runtime-policy-status-file; exit 0;; esac\ntrap 'exit 0' INT TERM\nwhile :; do sleep 1; done\n"), 0700); err != nil {
		t.Fatal(err)
	}
	task := newTestTask("speed_cancel_recovery")
	task.Objects = task.Objects[:1]
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, binary)
	calls := 0
	r.preflightTask = func(context.Context, Task) (Preflight, error) {
		calls++
		if calls == 2 {
			return Preflight{}, errors.New("ORA-01013: user requested cancel of current operation")
		}
		return Preflight{}, nil
	}
	if err := r.start(task.ID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.shutdownAll)
	before, _ := s.get(task.ID)
	acknowledgeRuntimeTest(t, s, before, "table")
	if _, err := r.updateSnapshotSpeed(task.ID, SnapshotSpeedConfig{Speed: "low"}); err != nil {
		t.Fatal(err)
	}
	current, _ := s.get(task.ID)
	if calls != 1 || current.State != "running" || current.SnapshotSpeed != "low" || current.PIDs["table"] != before.PIDs["table"] {
		t.Fatal("speed update repeated preflight or restarted task")
	}
}

func TestValidateOracleTaskAcceptsCommonUserSchema(t *testing.T) {
	task := newTestTask("oracle_common_schema")
	task.Engine = "oracle"
	task.Source = Endpoint{Address: "192.0.2.1:1521", Service: "MTCDB", PDB: "MTPDB", User: "C##TICDC", Password: "source-secret"}
	task.Objects = []Object{{Source: "MTPDB.C##TICDC.LOAD_EVENTS", Kind: "table", TargetSchema: "load", TargetTable: "events"}}
	if err := validateTask(&task); err != nil {
		t.Fatalf("common-user schema rejected: %v", err)
	}
	task.Objects[0].Source = "MTPDB.C##TICDC.LOAD_EVENTS;DROP"
	if err := validateTask(&task); err == nil {
		t.Fatal("accepted unsafe common-user object")
	}
}

func TestChaosProxyConfigurationIsTestOnlyAndLoopback(t *testing.T) {
	task := newTestTask("proxy_validation")
	task.ChaosProxies = map[string]string{"source": "http://127.0.0.1:19123"}
	if err := validateTask(&task); err == nil {
		t.Fatal("production task accepted a chaos proxy")
	}
	task.TestOnly = true
	if err := validateTask(&task); err != nil {
		t.Fatalf("safe test proxy rejected: %s", err)
	}
	task.ChaosProxies["source"] = "http://192.0.2.10:19123"
	if err := validateTask(&task); err == nil {
		t.Fatal("non-loopback chaos control URL was accepted")
	}
}

func TestRunnerShutdownAndStartupResumeInterruptedTask(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "fake-cdc")
	content := "#!/bin/sh\ntrap 'exit 0' INT TERM\nwhile :; do sleep 1; done\n"
	if err := os.WriteFile(script, []byte(content), 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := newStore(filepath.Join(dir, "data"))
	if err != nil {
		t.Fatal(err)
	}
	first := newRunner(store, script)
	first.preflightTask = func(context.Context, Task) (Preflight, error) {
		return Preflight{Checks: []Check{{Name: "fake", OK: true, Detail: "ok"}}}, nil
	}
	task := newTestTask("automatic_resume")
	task.Objects = task.Objects[:1]
	if _, err := store.create(task); err != nil {
		t.Fatal(err)
	}
	if err := first.start(task.ID); err != nil {
		t.Fatal(err)
	}
	first.shutdownAll()
	stopped, _ := store.get(task.ID)
	if stopped.State != "interrupted" || len(stopped.PIDs) != 0 {
		t.Fatalf("shutdown did not preserve resumable state: %+v", stopped)
	}

	second := newRunner(store, script)
	second.preflightTask = first.preflightTask
	second.resumeInterrupted()
	resumed, _ := store.get(task.ID)
	if resumed.State != "running" || len(resumed.PIDs) == 0 {
		t.Fatalf("startup did not resume interrupted task: %+v", resumed)
	}
	if err := second.stop(task.ID); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		current, _ := store.get(task.ID)
		if current.State == "stopped" && len(current.PIDs) == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("resumed task did not stop")
}

func TestKeepAliveRestartsUnexpectedExit(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "fake-cdc")
	content := "#!/bin/sh\nif [ \"$4\" = \"--help\" ]; then exit 0; fi\nmarker=\"$0.started\"\nif [ ! -f \"$marker\" ]; then touch \"$marker\"; exit 7; fi\ntrap 'exit 0' INT TERM\nwhile :; do sleep 0.1; done\n"
	if err := os.WriteFile(script, []byte(content), 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := newStore(filepath.Join(dir, "data"))
	if err != nil {
		t.Fatal(err)
	}
	runner := newRunner(store, script)
	runner.reconcileEvery, runner.restartBase, runner.restartMax = 10*time.Millisecond, 20*time.Millisecond, 50*time.Millisecond
	runner.preflightTask = func(context.Context, Task) (Preflight, error) {
		return Preflight{Checks: []Check{{Name: "fake", OK: true, Detail: "ok"}}}, nil
	}
	task := newTestTask("keepalive_restart")
	task.Objects = task.Objects[:1]
	if _, err := store.create(task); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); runner.schedule(ctx) }()
	if err := runner.start(task.ID); err != nil {
		cancel()
		<-done
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		current, _ := store.get(task.ID)
		if current.State == "running" && current.RestartCount == 1 && len(current.PIDs) == 1 {
			cancel()
			<-done
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	current, _ := store.get(task.ID)
	t.Fatalf("keep-alive did not restore the task: %+v", current)
}

func TestManualPauseStaysPausedUntilResume(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "fake-cdc")
	content := "#!/bin/sh\ntrap 'exit 0' INT TERM\nwhile :; do sleep 0.1; done\n"
	if err := os.WriteFile(script, []byte(content), 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := newStore(filepath.Join(dir, "data"))
	if err != nil {
		t.Fatal(err)
	}
	runner := newRunner(store, script)
	runner.reconcileEvery, runner.restartBase = 10*time.Millisecond, 10*time.Millisecond
	runner.preflightTask = func(context.Context, Task) (Preflight, error) {
		return Preflight{Checks: []Check{{Name: "fake", OK: true, Detail: "ok"}}}, nil
	}
	task := newTestTask("manual_pause")
	task.Objects = task.Objects[:1]
	if _, err := store.create(task); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); runner.schedule(ctx) }()
	defer func() { cancel(); <-done }()
	if err := runner.start(task.ID); err != nil {
		t.Fatal(err)
	}
	if err := runner.pause(task.ID); err != nil {
		t.Fatal(err)
	}
	if err := runner.pause(task.ID); err != nil {
		t.Fatalf("repeated pause was not idempotent: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		current, _ := store.get(task.ID)
		if current.State == "paused" && len(current.PIDs) == 0 {
			time.Sleep(80 * time.Millisecond)
			stillPaused, _ := store.get(task.ID)
			if stillPaused.State != "paused" || stillPaused.AutoResume {
				t.Fatalf("manual pause was overridden by keep-alive: %+v", stillPaused)
			}
			if err := runner.start(task.ID); err != nil {
				t.Fatal(err)
			}
			resumed, _ := store.get(task.ID)
			if resumed.State != "running" || !resumed.AutoResume || len(resumed.PIDs) != 1 {
				t.Fatalf("manual resume did not restore supervision: %+v", resumed)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	current, _ := store.get(task.ID)
	t.Fatalf("task did not pause: %+v", current)
}

func TestConcurrentStartCreatesOneManagedProcess(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "fake-cdc")
	content := "#!/bin/sh\ntrap 'exit 0' INT TERM\nwhile :; do sleep 0.1; done\n"
	if err := os.WriteFile(script, []byte(content), 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := newStore(filepath.Join(dir, "data"))
	if err != nil {
		t.Fatal(err)
	}
	runner := newRunner(store, script)
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	runner.preflightTask = func(context.Context, Task) (Preflight, error) {
		once.Do(func() { close(entered) })
		<-release
		return Preflight{Checks: []Check{{Name: "fake", OK: true, Detail: "ok"}}}, nil
	}
	task := newTestTask("concurrent_start")
	task.Objects = task.Objects[:1]
	if _, err := store.create(task); err != nil {
		t.Fatal(err)
	}
	const callers = 12
	errorsSeen := make(chan error, callers)
	for index := 0; index < callers; index++ {
		go func() { errorsSeen <- runner.start(task.ID) }()
	}
	<-entered
	time.Sleep(30 * time.Millisecond)
	close(release)
	for index := 0; index < callers; index++ {
		if err := <-errorsSeen; err != nil {
			t.Fatalf("idempotent start returned an error: %v", err)
		}
	}
	current, _ := store.get(task.ID)
	if current.State != "running" || len(current.PIDs) != 1 || len(runner.processes[task.ID]) != 1 {
		t.Fatalf("concurrent start created duplicate or missing processes: %+v managed=%d", current, len(runner.processes[task.ID]))
	}
	if err := runner.stop(task.ID); err != nil {
		t.Fatal(err)
	}
	if err := runner.stop(task.ID); err != nil {
		t.Fatalf("repeated stop was not idempotent: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		stopped, _ := store.get(task.ID)
		if stopped.State == "stopped" && len(stopped.PIDs) == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("concurrently started task did not stop cleanly")
}

func TestDeleteRequiresStoppedTaskAndRemovesTaskData(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("delete_task")
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/bin/true")
	if err := s.update(task.ID, func(current *Task) error {
		current.State = "running"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.delete(task.ID); err == nil || !strings.Contains(err.Error(), "运行中的任务不能删除") {
		t.Fatalf("running task deletion returned %v", err)
	}
	if err := s.update(task.ID, func(current *Task) error {
		current.State = "stopped"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	taskDir := s.path(task.ID, "")
	if err := r.delete(task.ID); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.get(task.ID); ok {
		t.Fatal("deleted task remains in store")
	}
	if _, err := os.Stat(taskDir); !os.IsNotExist(err) {
		t.Fatalf("task data directory still exists: %v", err)
	}
}

func TestOracleMappingIncludesSupportedColumnOptions(t *testing.T) {
	value := true
	task := newTestTask("mapping_options")
	task.ExactNumbers = &value
	task.Objects = []Object{{
		Source: "APP.TOTALS", Kind: "table", TargetSchema: "app", TargetTable: "totals",
		Key: []string{"CUSTOMER_ID"}, Columns: map[string]string{"CUSTOMER_ID": "customer_id"},
		IgnoreColumns: []string{"INTERNAL_NOTE"}, ColumnTypes: map[string]string{"TOTAL": "DECIMAL(16,2)"},
	}}
	data, err := mapping(task, "table")
	if err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{`"exact_numbers": true`, `"columns"`, `"ignore_columns"`, `"column_types"`, `"DECIMAL(16,2)"`} {
		if !strings.Contains(string(data), fragment) {
			t.Fatalf("mapping lacks %s: %s", fragment, data)
		}
	}
	if err := validateTask(&task); err != nil {
		t.Fatal(err)
	}
	task.Objects[0].ColumnTypes["TOTAL"] = "VARCHAR(10); DROP TABLE x"
	if err := validateTask(&task); err == nil {
		t.Fatal("accepted SQL-bearing column type")
	}
}

func TestOracleContainerIdentifierRejectsSQL(t *testing.T) {
	if got, err := oracleContainerIdentifier("mtPdb"); err != nil || got != `"MTPDB"` {
		t.Fatalf("unexpected safe identifier %q, %v", got, err)
	}
	if _, err := oracleContainerIdentifier(`MTPDB"; DROP USER APP`); err == nil {
		t.Fatal("expected SQL-bearing PDB name to be rejected")
	}
}

func TestOracleStartBlocksUnreachableSource(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("oracle_unreachable")
	task.Engine = "oracle"
	task.Source = Endpoint{Address: "127.0.0.1:1", Service: "MTCDB", PDB: "MTPDB", User: "C##TICDC", Password: "source-secret"}
	task.Objects[0].Source = "MTPDB.APP.T"
	task.Objects[1].Source = "MTPDB.APP.V"
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(t.TempDir(), "fake-cdc")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf '%s\\n' 'source oracle-address oracle-password-file oracle-pdb mapping create-target-tables oracle-pdb-service tidb-address tidb-password-file error-stuck-duration fix'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, binary)
	err := r.start(task.ID)
	if err == nil || !strings.Contains(err.Error(), "Oracle 启动预检失败") {
		t.Fatalf("expected preflight failure, got %v", err)
	}
	if len(r.processes[task.ID]) != 0 {
		t.Fatal("started a process despite failed preflight")
	}
}

func newTestStore(t *testing.T) *store {
	t.Helper()
	s, err := newStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func readyObjectEditorRunner(t *testing.T, taskID string) (*store, *runner) {
	t.Helper()
	store := newTestStore(t)
	if _, err := store.create(newTestTask(taskID)); err != nil {
		t.Fatal(err)
	}
	runner := newRunner(store, "/bin/true")
	runner.objectEditCheckpoints = func(context.Context, Task, string) ([]Checkpoint, error) { return nil, nil }
	runner.preflightTask = func(context.Context, Task) (Preflight, error) {
		return Preflight{Checks: []Check{{Name: "test", OK: true, Detail: "ok"}}}, nil
	}
	return store, runner
}

func TestUpdateObjectsRejectsActiveStates(t *testing.T) {
	for _, state := range []string{"starting", "running", "stopping", "pausing", "resetting"} {
		t.Run(state, func(t *testing.T) {
			store, runner := readyObjectEditorRunner(t, "edit_"+state)
			if err := store.update("edit_"+state, func(task *Task) error { task.State = state; return nil }); err != nil {
				t.Fatal(err)
			}
			_, err := runner.updateObjects(context.Background(), "edit_"+state, TaskObjectsConfig{Objects: []Object{{Source: "db.next", Kind: "table", TargetSchema: "db", TargetTable: "next"}}})
			if err == nil || !strings.Contains(err.Error(), "仅未运行且已停止") {
				t.Fatalf("state %s was not rejected: %v", state, err)
			}
		})
	}
}

func TestUpdateObjectsRejectsStartedOrCheckpointedTask(t *testing.T) {
	store, runner := readyObjectEditorRunner(t, "edit_history")
	if err := store.update("edit_history", func(task *Task) error { task.LastStartedAt = time.Now().UTC().Format(time.RFC3339); return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := runner.updateObjects(context.Background(), "edit_history", TaskObjectsConfig{Objects: newTestTask("unused").Objects}); err == nil || !strings.Contains(err.Error(), "曾经成功启动") {
		t.Fatalf("started task was not rejected: %v", err)
	}

	store, runner = readyObjectEditorRunner(t, "edit_legacy_history")
	if err := os.WriteFile(store.path("edit_legacy_history", "table.log"), []byte("legacy run"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := runner.updateObjects(context.Background(), "edit_legacy_history", TaskObjectsConfig{Objects: newTestTask("unused").Objects}); err == nil || !strings.Contains(err.Error(), "历史启动痕迹") {
		t.Fatalf("legacy run evidence was not rejected: %v", err)
	}

	store, runner = readyObjectEditorRunner(t, "edit_checkpoint")
	runner.objectEditCheckpoints = func(context.Context, Task, string) ([]Checkpoint, error) {
		return []Checkpoint{{Kind: "table", CommitSeq: 1}}, nil
	}
	if _, err := runner.updateObjects(context.Background(), "edit_checkpoint", TaskObjectsConfig{Objects: newTestTask("unused").Objects}); err == nil || !strings.Contains(err.Error(), "持久化同步检查点") {
		t.Fatalf("checkpointed task was not rejected: %v", err)
	}

	store, runner = readyObjectEditorRunner(t, "edit_unknown")
	runner.objectEditCheckpoints = func(context.Context, Task, string) ([]Checkpoint, error) {
		return nil, errors.New("target unavailable")
	}
	if _, err := runner.updateObjects(context.Background(), "edit_unknown", TaskObjectsConfig{Objects: newTestTask("unused").Objects}); err == nil || !strings.Contains(err.Error(), "无法确认") {
		t.Fatalf("unknown checkpoint state was not rejected: %v", err)
	}
	_ = store
}

func TestUpdateObjectsRejectsInvalidMappings(t *testing.T) {
	_, runner := readyObjectEditorRunner(t, "edit_invalid")
	cases := []struct {
		name    string
		objects []Object
		message string
	}{
		{"empty", nil, "至少选择"},
		{"duplicate target", []Object{{Source: "db.a", Kind: "table", TargetSchema: "DB", TargetTable: "same"}, {Source: "db.b", Kind: "table", TargetSchema: "db", TargetTable: "SAME"}}, "重复目标表"},
		{"view key", []Object{{Source: "db.v", Kind: "view", TargetSchema: "db", TargetTable: "v"}}, "仅支持普通表"},
		{"invalid target", []Object{{Source: "db.a", Kind: "table", TargetSchema: "bad.name", TargetTable: "a"}}, "无效目标表"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, err := runner.updateObjects(context.Background(), "edit_invalid", TaskObjectsConfig{Objects: test.objects})
			if err == nil || !strings.Contains(err.Error(), test.message) {
				t.Fatalf("got %v, want error containing %q", err, test.message)
			}
		})
	}
}

func TestCreateAndUpdateRejectOracleCaptureControlTable(t *testing.T) {
	controlObject := Object{Source: "mtpdb.c##tidts_cdc.log_mining_flush", Kind: "table", TargetSchema: "target", TargetTable: "flush"}
	newOracleTask := func(id string, objects []Object) Task {
		return Task{
			ID: id, Name: id, Engine: "oracle",
			Source:  Endpoint{Address: "127.0.0.1:1521", Service: "ORCL", PDB: "MTPDB", User: "C##TIDTS_CDC", Password: "source-secret"},
			Target:  Endpoint{Address: "127.0.0.1:4000", User: "root", Password: "target-secret"},
			Objects: objects,
		}
	}

	store := newTestStore(t)
	if _, err := store.create(newOracleTask("create_control", []Object{controlObject})); err == nil || !strings.Contains(err.Error(), "捕获账号内部控制表不能同步，请从任务对象移除") {
		t.Fatalf("create error = %v, want capture control table rejection", err)
	}
	if _, err := os.Stat(store.path("create_control", "task.json")); !os.IsNotExist(err) {
		t.Fatalf("rejected task was persisted: %v", err)
	}

	valid := newOracleTask("edit_control", []Object{{Source: "MTPDB.BUSINESS.ORDERS", Kind: "table", TargetSchema: "target", TargetTable: "orders"}})
	if _, err := store.create(valid); err != nil {
		t.Fatal(err)
	}
	runner := newRunner(store, "/bin/true")
	runner.objectEditCheckpoints = func(context.Context, Task, string) ([]Checkpoint, error) { return nil, nil }
	runner.preflightTask = func(context.Context, Task) (Preflight, error) { return Preflight{}, nil }
	if _, err := runner.updateObjects(context.Background(), valid.ID, TaskObjectsConfig{Objects: []Object{controlObject}}); err == nil || !strings.Contains(err.Error(), "捕获账号内部控制表不能同步，请从任务对象移除") {
		t.Fatalf("update error = %v, want capture control table rejection", err)
	}
	current, _ := store.get(valid.ID)
	if len(current.Objects) != 1 || current.Objects[0].Source != "MTPDB.BUSINESS.ORDERS" {
		t.Fatalf("rejected update changed persisted objects: %+v", current.Objects)
	}

	if err := store.update(valid.ID, func(legacy *Task) error {
		legacy.Objects = []Object{controlObject}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	removed, err := runner.updateObjects(context.Background(), valid.ID, TaskObjectsConfig{Objects: valid.Objects})
	if err != nil {
		t.Fatalf("legacy task could not remove the control table: %v", err)
	}
	if len(removed.Objects) != 1 || removed.Objects[0].Source != "MTPDB.BUSINESS.ORDERS" {
		t.Fatalf("legacy control table was not removed: %+v", removed.Objects)
	}
}

func TestUpdateObjectsDefersSourcePreflightUntilStart(t *testing.T) {
	store, runner := readyObjectEditorRunner(t, "edit_preflight")
	runner.preflightTask = func(context.Context, Task) (Preflight, error) {
		t.Fatal("saving unstarted objects must not run source preflight")
		return Preflight{Checks: []Check{{Name: "源对象", Detail: "对象不存在"}}}, nil
	}
	candidate := []Object{{Source: "db.next", Kind: "table", TargetSchema: "db", TargetTable: "next"}}
	if _, err := runner.updateObjects(context.Background(), "edit_preflight", TaskObjectsConfig{Objects: candidate}); err != nil {
		t.Fatalf("save objects: %v", err)
	}
	current, _ := store.get("edit_preflight")
	if current.Objects[0].Source != "db.next" || len(current.Objects) != 1 {
		t.Fatalf("valid objects were not persisted: %+v", current.Objects)
	}
}

func TestUpdateObjectsPersistsOnlyObjects(t *testing.T) {
	store, runner := readyObjectEditorRunner(t, "edit_success")
	candidate := []Object{{
		Source: "db.other", Kind: "table", TargetSchema: "target", TargetTable: "renamed", Key: []string{"id"},
		Columns: map[string]string{"name": "display_name"}, IgnoreColumns: []string{"obsolete"}, ColumnTypes: map[string]string{"id": "BIGINT"},
	}}
	updated, err := runner.updateObjects(context.Background(), "edit_success", TaskObjectsConfig{Objects: candidate})
	if err != nil {
		t.Fatal(err)
	}
	if updated.State != "stopped" || updated.LastStartedAt != "" || len(updated.Objects) != 1 || updated.Objects[0].TargetTable != "renamed" || updated.Objects[0].Columns["name"] != "display_name" {
		t.Fatalf("unexpected updated task: %+v", updated)
	}
	if len(runner.processes[updated.ID]) != 0 {
		t.Fatal("object update started a sync process")
	}
	onDisk, _ := store.get(updated.ID)
	if len(onDisk.Objects) != 1 || onDisk.Objects[0].ColumnTypes["id"] != "BIGINT" {
		t.Fatalf("objects were not persisted: %+v", onDisk.Objects)
	}
}

func newTestTask(id string) Task {
	return Task{
		ID: id, Name: id, Engine: "mysql",
		Source: Endpoint{Address: "127.0.0.1:3306", User: "root", Password: "source-secret"},
		Target: Endpoint{Address: "127.0.0.1:4000", User: "root", Password: "target-secret"},
		Objects: []Object{
			{Source: "db.t", Kind: "table", TargetSchema: "db", TargetTable: "t"},
			{Source: "db.other", Kind: "table", TargetSchema: "db", TargetTable: "other"},
		},
	}
}

func TestRepairCompletedFullOnlyTask(t *testing.T) {
	s := newTestStore(t)
	binary := filepath.Join(t.TempDir(), "fake-cdc")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf '%s\\n' 'db.v: equal, 1 rows'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	task := newTestTask("repair_completed")
	task.Objects = task.Objects[1:]
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	// a task that fell back to a full copy ends completed, with no process
	if err := s.update(created.ID, func(current *Task) error {
		current.State, current.Compare, current.FullSyncOnly = "completed", "different", true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, binary)
	r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	if err := r.repair(created.ID); err != nil {
		t.Fatalf("a completed task cannot be repaired: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		current, _ := s.get(created.ID)
		if current.Compare == "repaired" && current.LastCompareTrigger == "repair" {
			if current.State != "completed" || current.AutoResume || len(current.PIDs) != 0 {
				t.Fatalf("repair changed the completed task: %+v", current)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	current, _ := s.get(created.ID)
	t.Fatalf("repair did not finish: %+v", current)
}

func datafileTestTask(id string) Task {
	task := newTestTask(id)
	task.Engine = "oracle"
	task.Source = Endpoint{Address: "192.0.2.1:1521", Service: "ORCLCDB", PDB: "ORCLPDB1", User: "C##TICDC", Password: "source-secret"}
	task.Objects = []Object{
		{Source: "ORCLPDB1.LAB.T1", Kind: "table", TargetSchema: "lab", TargetTable: "t1"},
		{Source: "ORCLPDB1.lab.wide", Kind: "table", TargetSchema: "lab", TargetTable: "wide"},
		{Source: "ORCLPDB1.LAB.V_JOIN", Kind: "view", TargetSchema: "lab", TargetTable: "v_join", Key: []string{"ID"}},
	}
	task.ObjectFailurePolicy = "stop"
	return task
}

func argumentValue(args []string, flag string) string {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == flag {
			return args[i+1]
		}
	}
	return ""
}

func refreshBudgetTestBinary(t *testing.T) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("command fixtures require a POSIX shell")
	}
	binary := filepath.Join(t.TempDir(), "cdc")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\necho view-refresh-budget view-catch-up-budget view-target-cache-bytes view-capture wm-handoff\n"), 0700); err != nil {
		t.Fatal(err)
	}
	return binary
}
