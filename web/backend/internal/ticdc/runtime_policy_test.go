// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func acknowledgeRuntimeTest(t *testing.T, s *store, task Task, kind string) {
	t.Helper()
	v := runtimePolicyFor(task)
	ack := RuntimePolicyAck{PID: task.PIDs[kind], AppliedRevision: v.Revision, RequestedRevision: v.Revision}
	raw, err := json.Marshal(ack)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.path(task.ID, kind+"-runtime-policy.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestRuntimePolicyPreservesOffAndLegacyQuarantine(t *testing.T) {
	for _, mode := range []string{"off", "legacy", "auto"} {
		for _, populated := range []bool{false, true} {
			s := newTestStore(t)
			task := newTestTask("quarantine")
			task.Engine, task.Source.Service, task.SelfHealMode = "oracle", "ORCL", mode
			if _, err := s.create(task); err != nil {
				t.Fatal(err)
			}
			dir := s.path(task.ID, "row-errors")
			if populated {
				if err := os.MkdirAll(dir, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "errors.json"), []byte("retained"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			r := newRunner(s, fakeSliceRowsCDC(t, "runtime-policy-file runtime-policy-status-file"))
			cmd := exec.Command("/bin/true", "--row-error-dir", dir)
			if mode == "auto" && populated {
				// The real auto command omits this flag before attaching policy.
				cmd = exec.Command("/bin/true")
			}
			err := r.attachRuntimePolicy(task, "view", cmd)
			if mode == "auto" && populated {
				if err == nil {
					t.Fatal("auto discarded existing quarantine")
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			retained := strings.Contains(strings.Join(cmd.Args, " "), "--row-error-dir")
			if retained != (mode != "auto") {
				t.Fatalf("mode=%s retained=%v", mode, retained)
			}
			if !strings.Contains(strings.Join(cmd.Args, " "), "--runtime-policy-file") {
				t.Fatal("quarantine lost live scheduling")
			}
		}
	}
}

func TestRuntimePolicyEmptyQuarantineJournals(t *testing.T) {
	for _, tc := range []struct {
		name    string
		files   map[string]string
		allowed bool
	}{
		{"empty journal", map[string]string{"view/rows.jsonl": "", "view/summary.json": `{"journal_version":1,"segment":1,"count":0,"sources":{},"tail_sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}`}, true},
		{"empty legacy journal", map[string]string{"view/rows.jsonl": "", "view/summary.json": `{"count":0,"sources":{}}`}, true},
		{"corrupt boundary", map[string]string{"view/rows.jsonl": "", "view/summary.json": `{"journal_version":1,"segment":1,"count":0,"sources":{},"tail_sha256":"changed"}`}, false},
		{"unfinished empty creation", map[string]string{"view/rows.jsonl": ""}, true},
		{"unindexed row", map[string]string{"view/rows.jsonl": "{\"row\":1}\n", "view/summary.json": `{"count":0}`}, false},
		{"archived row", map[string]string{"view/rows.jsonl": "", "view/rows-000001.jsonl": "retained\n"}, false},
		{"missing saved rows", map[string]string{"view/rows.jsonl": "", "view/summary.json": `{"count":1}`}, false},
		{"saved offset", map[string]string{"view/summary.json": `{"count":0,"offset":20}`}, false},
		{"source count", map[string]string{"view/summary.json": `{"count":0,"sources":{"APP.V":1}}`}, false},
		{"corrupt summary", map[string]string{"view/summary.json": "{"}, false},
		{"missing summary count", map[string]string{"view/summary.json": `{}`}, false},
		{"unknown file", map[string]string{"view/unknown": ""}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for name, data := range tc.files {
				path := filepath.Join(dir, name)
				if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err := checkEmptyRowQuarantine(dir); (err == nil) != tc.allowed {
				t.Fatalf("allowed=%v, got %v", tc.allowed, err)
			}
			for name, data := range tc.files {
				got, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil || string(got) != data {
					t.Fatalf("admission changed retained journal %s: %v", name, err)
				}
			}
		})
	}
	dir := t.TempDir()
	if err := os.Symlink(t.TempDir(), filepath.Join(dir, "view")); err != nil {
		t.Fatal(err)
	}
	if err := checkEmptyRowQuarantine(dir); err == nil {
		t.Fatal("quarantine symlink was accepted without verifying its contents")
	}
}

func TestTiDBRunningSpeedUsesNativeConfiguration(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("native_speed")
	task.Engine, task.SnapshotSpeed = "tidb", "low"
	task.TiDBCDCAddress, task.TiDBPDAddress = "http://127.0.0.1:8300", "http://127.0.0.1:2379"
	task.Objects = []Object{{Kind: "table", Source: "app.t", TargetSchema: "app", TargetTable: "t"}}
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	if err := s.update(task.ID, func(v *Task) error { v.State = "running"; v.PIDs = map[string]int{"table": 123}; return nil }); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/bin/false")
	updated, err := r.updateSnapshotSpeed(task.ID, SnapshotSpeedConfig{Speed: "high"})
	if err != nil {
		t.Fatal(err)
	}
	if updated.SnapshotSpeed != "high" || updated.State != "running" || updated.PIDs["table"] != 123 || updated.RuntimePolicy != nil {
		t.Fatalf("native speed changed lifecycle: %+v", updated)
	}
}

func TestRejectedRuntimeRepairDoesNotPersistOrStopCDC(t *testing.T) {
	for _, quarantine := range []bool{false, true} {
		s := newTestStore(t)
		task := newTestTask("reject_auto")
		task.Engine, task.Source.Service, task.SelfHealMode = "oracle", "ORCL", "off"
		if _, err := s.create(task); err != nil {
			t.Fatal(err)
		}
		initial := runtimePolicyFor(task)
		if err := s.update(task.ID, func(v *Task) error {
			v.State = "running"
			v.PIDs = map[string]int{"table": 123}
			v.RuntimePolicy = &initial
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		ack, _ := json.Marshal(RuntimePolicyAck{PID: 123, AppliedRevision: 1, RowQuarantine: quarantine})
		if err := os.WriteFile(s.path(task.ID, "table-runtime-policy.json"), ack, 0600); err != nil {
			t.Fatal(err)
		}
		// An old engine cannot prove object admission. Reject before saving.
		r := newRunner(s, fakeSliceRowsCDC(t, "runtime-policy-file runtime-policy-status-file"))
		next := initial
		next.Policy.SelfHealMode = "auto"
		if _, err := r.updateRuntimePolicy(task.ID, next); err == nil {
			t.Fatal("unsupported live repair accepted")
		}
		current, _ := s.get(task.ID)
		if current.State != "running" || current.PIDs["table"] != 123 || *current.RuntimePolicy != initial || current.SelfHealMode != "off" {
			t.Fatal("rejected admission changed the running task")
		}
	}
}

func TestRuntimeRepairAdmissionDoesNotBlockLifecycleOrOverwriteNewPolicy(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("racing_admission")
	task.Engine, task.Source.Service, task.SelfHealMode = "oracle", "ORCL", "off"
	task.Objects = []Object{{Kind: "table", Source: "APP.T", TargetSchema: "app", TargetTable: "t"}}
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	initial := runtimePolicyFor(task)
	if err := s.update(task.ID, func(v *Task) error {
		v.State, v.PIDs, v.RuntimePolicy = "running", map[string]int{"table": 123}, &initial
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	task, _ = s.get(task.ID)
	acknowledgeRuntimeTest(t, s, task, "table")
	fake := fakeSliceRowsCDC(t, "")
	dir := filepath.Dir(fake)
	release := filepath.Join(dir, "release")
	defer os.WriteFile(release, nil, 0600)
	script := `#!/bin/sh
case " $* " in
  *" --help "*|*" -h "*) echo 'self-heal-preflight self-heal-mode fixed SCN fingerprints self-heal-interval'; exit 0;;
esac
for arg in "$@"; do
  if [ "$arg" = "--log-file" ]; then echo 'probe uses live log'; exit 1; fi
done
dir=$(dirname "$0")
touch "$dir/ready"
while [ ! -f "$dir/release" ]; do sleep 0.02; done
`
	if err := os.WriteFile(fake, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, fake)
	next := initial
	next.Policy.SelfHealMode = "auto"
	done := make(chan error, 1)
	go func() { _, err := r.updateRuntimePolicy(task.ID, next); done <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(dir, "ready")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("admission probe did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// A concurrent speed edit must finish while the metadata probe is waiting.
	edit := initial
	edit.Policy.SnapshotSpeed = "high"
	updated := make(chan error, 1)
	go func() { _, err := r.updateRuntimePolicy(task.ID, edit); updated <- err }()
	select {
	case err := <-updated:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("metadata probe held the lifecycle lock")
	}
	if err := os.WriteFile(release, nil, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "已变化") {
			t.Fatalf("stale admission accepted: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("admission did not finish")
	}
	current, _ := s.get(task.ID)
	if current.RuntimePolicy.Revision != 2 || current.SnapshotSpeed != "high" || current.SelfHealMode != "off" || current.PIDs["table"] != 123 {
		t.Fatal("admission overwrote the newer policy or changed the running task")
	}
}

func TestRuntimePolicyPersistsAcrossBackendAndEngineRestart(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("live_policy")
	task.Engine, task.Source.Service, task.SelfHealMode = "oracle", "ORCL", "off"
	task.Objects = []Object{{Kind: "table", Source: "APP.T", TargetSchema: "app", TargetTable: "t"}}
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	initial := runtimePolicyFor(created)
	if err := s.update(task.ID, func(current *Task) error {
		current.State = "running"
		current.PIDs = map[string]int{"table": 12345}
		current.RuntimePolicy = &initial
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	ack := RuntimePolicyAck{PID: 12345, AppliedRevision: initial.Revision, RequestedRevision: initial.Revision}
	ack.ViewClocks = []ViewClockStatus{{View: "APP.V", State: "reading", ReadSCN: "100", FullFloorMS: 21600000}}
	raw, _ := json.Marshal(ack)
	if err := os.WriteFile(s.path(task.ID, "table-runtime-policy.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, fakeSliceRowsCDC(t, "runtime-policy-file runtime-policy-status-file self-heal-preflight self-heal-mode fixed SCN fingerprints self-heal-interval"))
	changed := initial
	changed.Policy.SnapshotSpeed = "high"
	changed.Policy.SelfHealMode = "auto"
	changed.Policy.SelfHealIntervalMS = 2000
	changed.Policy.ViewCatchUpCooldownMS = 120000
	report, err := r.updateRuntimePolicy(task.ID, changed)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Ready || report.Applied || report.Desired.Revision != 2 {
		t.Fatalf("accepted must wait for engine acknowledgment: %+v", report)
	}
	if clock := report.Processes["table"].ViewClocks; len(clock) != 1 || clock[0].ReadSCN != "100" || clock[0].LastAppliedAt != "" {
		t.Fatalf("lost engine clock observation: %+v", clock)
	}
	current, _ := s.get(task.ID)
	if current.State != "running" || current.PIDs["table"] != 12345 || current.RestartCount != 0 {
		t.Fatal("live update restarted task")
	}
	if _, err := r.updateRuntimePolicy(task.ID, changed); err == nil {
		t.Fatal("stale editor overwrote newer policy")
	}
	bad := report.Desired
	bad.Policy.ViewRefreshDuty = 3
	if _, err := r.updateRuntimePolicy(task.ID, bad); err == nil {
		t.Fatal("invalid policy accepted")
	}
	again, err := newStore(s.dir)
	if err != nil {
		t.Fatal(err)
	}
	restored, _ := again.get(task.ID)
	if !reflect.DeepEqual(*restored.RuntimePolicy, report.Desired) {
		t.Fatal("backend restart lost saved exact policy")
	}
	cmd := exec.Command("/bin/true", "source", "oracle", "sync")
	r2 := newRunner(again, r.cdc)
	if err := r2.attachRuntimePolicy(restored, "table", cmd); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(cmd.Args, " "), "--runtime-policy-file") {
		t.Fatal(cmd.Args)
	}
	data, err := os.ReadFile(s.path(task.ID, "runtime-policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	var disk RuntimePolicyFile
	if err := json.Unmarshal(data, &disk); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(disk, report.Desired) {
		t.Fatal("engine relaunch reverted to CLI defaults")
	}
	oldRunner := newRunner(again, "/bin/true")
	if err := oldRunner.attachRuntimePolicy(restored, "table", exec.Command("/bin/true")); err == nil {
		t.Fatal("old engine silently discarded persisted policy")
	}
	// The old PID's acknowledgment cannot acknowledge the restarted process.
	restored.PIDs = map[string]int{"table": 23456}
	if r2.runtimePolicyReport(restored).Ready {
		t.Fatal("stale PID acknowledged new process")
	}
	if err := again.update(task.ID, func(current *Task) error { current.State = "paused"; current.PIDs = nil; return nil }); err != nil {
		t.Fatal(err)
	}
	off := "off"
	updated, err := r2.updateRecovery(task.ID, RecoveryConfig{SchemaRecovery: "off", SelfHealMode: &off})
	if err != nil {
		t.Fatal(err)
	}
	if updated.RuntimePolicy.Policy.SelfHealMode != "off" || updated.RuntimePolicy.Policy.ViewCatchUpCooldownMS != 120000 || updated.RuntimePolicy.Policy.SelfHealIntervalMS != 2000 {
		t.Fatal("stopped editor lost custom thresholds or did not update saved policy")
	}
}

func TestRuntimeSpeedDoesNotFallBackToRestart(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("old_speed")
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	if err := s.update(task.ID, func(current *Task) error {
		current.State = "running"
		current.PIDs = map[string]int{"table": 12345}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/bin/true")
	if _, err := r.updateSnapshotSpeed(task.ID, SnapshotSpeedConfig{Speed: "high"}); err == nil || !strings.Contains(err.Error(), "热更新通道") {
		t.Fatalf("unexpected fallback: %v", err)
	}
	current, _ := s.get(task.ID)
	if current.State != "running" || current.PIDs["table"] != 12345 {
		t.Fatal("unsupported live speed stopped task")
	}
}

func TestRuntimePolicyRejectsUnsupportedSchedulingAndWaitsForAllProcesses(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("policy_caps")
	_, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.update(task.ID, func(current *Task) error {
		current.State = "running"
		current.PIDs = map[string]int{"table": 123, "view": 124}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	task, _ = s.get(task.ID)
	acknowledgeRuntimeTest(t, s, task, "table")
	r := newRunner(s, "/bin/true")
	if r.runtimePolicyReport(task).Ready {
		t.Fatal("one process acknowledged the whole task")
	}
	acknowledgeRuntimeTest(t, s, task, "view")
	report := r.runtimePolicyReport(task)
	if !report.Ready || !report.Applied {
		t.Fatal(report)
	}
	update := report.Desired
	update.Policy.LogMinerDuty = .5
	if _, err := r.updateRuntimePolicy(task.ID, update); err == nil {
		t.Fatal("non-Oracle task accepted LogMiner policy")
	}
	current, _ := s.get(task.ID)
	if runtimePolicyFor(current) != report.Desired {
		t.Fatal("unsupported change was persisted")
	}
}
