// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestStopWorkerFixture(t *testing.T) {
	if os.Getenv("TIBRIDGE_TEST_STOP_WORKER") == "" {
		t.Skip("child process only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if os.Getenv("TIBRIDGE_TEST_STOP_WORKER") == "cooperative" {
		watchWorkerStop(ctx, cancel)
	} else if runtime.GOOS != "windows" {
		signal.Ignore(os.Interrupt, syscall.SIGTERM)
	}
	if err := os.WriteFile(os.Getenv("TIBRIDGE_TEST_READY"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	<-ctx.Done()
}

func TestStopResultRecovery(t *testing.T) {
	t.Run("legacy inventory failure and interrupted kill", func(t *testing.T) {
		task := Task{State: "failed", Error: "暂停未完成：无法核实旧采集进程是否退出，请检查本机进程查询权限后重试", StopRequestedAt: "2026-12-29T01:49:00Z"}
		restoreManualStop(&task)
		if !task.StopResult.requiresCheck() || task.StopResult.Method != "abnormal" || task.StopResult.Reason != "exit_unverified" {
			t.Fatalf("upgrade lost inventory failure: %+v", task.StopResult)
		}
		task.State = "pausing"
		task.StopResult = &StopResult{Method: "forced", CheckpointStatus: "pending", Reason: "unobserved"}
		restoreManualStop(&task)
		if task.State != "failed" || task.AutoResume || task.StopResult.Method != "forced" || task.StopResult.Reason != "exit_unverified" {
			t.Fatalf("restart lost kill evidence: %+v", task.StopResult)
		}
	})
	t.Run("forced resume requires same durable boundary", func(t *testing.T) {
		s := newTestStore(t)
		task, err := s.create(newTestTask("resume_probe"))
		if err != nil {
			t.Fatal(err)
		}
		r := newRunner(s, "unused")
		r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
		controller := &Controller{store: s, runner: r}
		valid := Checkpoint{Kind: "table", PositionFile: "462f69f4-4c2d-11f0-8d59-0242ac180002/binlog.000018", PositionOffset: 128, CommitSeq: 25, UpdatedAt: "2026-12-29T01:51:19Z"}
		var points []Checkpoint
		r.stopCheckpoints = func(ctx context.Context, current Task) ([]Checkpoint, error) {
			if !r.mu.TryLock() {
				t.Fatal("database read held the runner lock")
			}
			r.mu.Unlock()
			return points, nil
		}
		initial := r.confirmStop(task, "forced", true)
		if initial.Reason != "missing" {
			t.Fatalf("deleted checkpoint accepted: %+v", initial)
		}
		if err := s.update(task.ID, func(cur *Task) error {
			cur.StopResult, cur.State, cur.AutoResume = initial, "paused", false
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := r.start(task.ID); !errors.Is(err, errForcedCheckpoint) {
			t.Fatalf("missing checkpoint allowed: %v", err)
		}
		damaged := valid
		damaged.PositionFile = "scn"
		points = []Checkpoint{damaged}
		if res, err := controller.VerifyStop(task.ID); err != nil || res.Reason != "invalid" || len(res.Points) != 0 {
			t.Fatalf("malformed checkpoint verified: %+v %v", res, err)
		}
		if err := r.start(task.ID); !errors.Is(err, errForcedCheckpoint) {
			t.Fatalf("damaged checkpoint allowed: %v", err)
		}
		points = []Checkpoint{valid}
		if res, err := controller.VerifyStop(task.ID); err != nil || res.CheckpointStatus != "confirmed" {
			t.Fatalf("restored checkpoint rejected: %+v %v", res, err)
		}
		points = nil
		if err := r.start(task.ID); !errors.Is(err, errForcedCheckpoint) {
			t.Fatalf("deleted after verification: %v", err)
		}
		task, _ = s.get(task.ID)
		if task.State != "paused" || task.StopResult.Reason != "missing" || len(task.StopResult.ExpectedPoints) != 1 || len(task.StopResult.Points) != 0 {
			t.Fatalf("lost recovery reference: %+v", task.StopResult)
		}
		for _, move := range []func(*Checkpoint){
			func(c *Checkpoint) { c.PositionOffset++ },
			func(c *Checkpoint) { c.PositionOffset-- },
			func(c *Checkpoint) { c.CommitSeq++ },
		} {
			points = []Checkpoint{valid}
			move(&points[0])
			if res, err := controller.VerifyStop(task.ID); err != nil || res.Reason != "invalid" || len(res.ExpectedPoints) != 1 || len(res.Points) != 0 {
				t.Fatalf("modified checkpoint accepted: %+v %v", res, err)
			}
		}
		points = []Checkpoint{valid}
		points[0].UpdatedAt = "2026-12-29T02:00:00Z"
		if res, err := controller.VerifyStop(task.ID); err != nil || res.CheckpointStatus != "confirmed" || len(res.ExpectedPoints) != 0 {
			t.Fatalf("restored checkpoint rejected: %+v %v", res, err)
		}
		task, _ = s.get(task.ID)
		if err := r.recheckForcedStop(task); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("bound incremental checkpoints", func(t *testing.T) {
		const id = "462f69f4-4c2d-11f0-8d59-0242ac180002"
		for _, tc := range []struct {
			engine, identity, start, file string
			offset, seq                   uint64
			want                          bool
		}{
			{"mysql", "mysql:" + id, "binlog.000018:42", id + "/binlog.000018", 42, 0, true},
			{"mysql", "mysql:" + id, "binlog.000018:42", id + "/binlog.000019", 4, 20, true},
			{"mysql", "mysql:" + id, "binlog.000018:42", id + "/binlog.000018", 41, 10, false},
			{"mysql", "mysql:" + id, "binlog.000018:42", id + "/binlog.000017", 72, 10, false},
			{"mysql", "mysql:" + id, "binlog.000018:42", id + "/binlog.000018", 0, 10, false},
			{"mysql", "mysql:" + id, "binlog.000018:42", id + "/binlog.000018", 1 << 32, 10, false},
			{"mysql", "mysql:" + id, "binlog.000018:42", id + "~s1:" + strings.Repeat("a", 64) + "/binlog.000018", 1<<32 + 12, 10, true},
			{"mysql", "mysql:" + id, "binlog.000018:42", id + "~s1:bad/binlog.000018", 1<<32 + 12, 10, false},
			{"mysql", "mysql:" + id, "binlog.000018:42", "", 42, 10, false},
			{"mysql", "mysql:" + id, "binlog.000018:42", "corrupt", 42, 10, false},
			{"mysql", "mysql:" + id, "binlog.000018:42", "562f69f4-4c2d-11f0-8d59-0242ac180002/binlog.000018", 42, 10, false},
			{"mssql", "mssql:db:" + id, "000000250000031f0003", id + "/000000250000031f0003", 0, 0, true},
			{"mssql", "mssql:db:" + id, "000000250000031f0003", id + "/000000250000031f0003", 1, 0, false},
			{"postgres", "postgres:sys:oid:slot", "0/80", "lsn", 128, 128, true},
			{"postgres", "postgres:sys:oid:slot", "0/80", "lsn", 127, 127, false},
			{"postgres", "postgres:sys:oid:slot", "0/80", "lsn", 128, 129, false},
			{"oracle", "oracle:db:reset", "100", "scn", 50, 100<<16 | 65535, true},
			{"oracle", "oracle:db:reset", "100", "scn", 101, 100<<16 | 65535, true},
			{"oracle", "oracle:db:reset", "100", "scn", 102, 100<<16 | 65535, false},
			{"tidb", "tidb:1", "123", "tso", 123, 0, true},
			{"tidb", "tidb:1", "123", "tso", 0, 0, false},
		} {
			task := Task{Engine: tc.engine, Incremental: &IncrementalStart{Identity: tc.identity, Resolved: tc.start}}
			if got := validStoppedPosition(task, Checkpoint{PositionFile: tc.file, PositionOffset: tc.offset, CommitSeq: tc.seq}); got != tc.want {
				t.Errorf("%+v got %v", tc, got)
			}
		}
	})
	t.Run("isolated cohort coverage", func(t *testing.T) {
		s := newTestStore(t)
		task, err := s.create(newTestTask("stop_isolated"))
		if err != nil {
			t.Fatal(err)
		}
		task.ObjectFailurePolicy = "isolate"
		task.LastStartedAt = "2026-12-29T01:49:00Z"
		r := newRunner(s, "unused")
		doc := objectStateDocument{Version: 1, Capability: objectIsolationCapability, Identity: "mapped", UpdatedAt: "2026-12-29T01:53:00Z"}
		for _, o := range task.Objects {
			doc.Objects = append(doc.Objects, ObjectRuntime{Source: o.Source, Cohort: "base", State: "paused"})
		}
		save := func() {
			data, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(s.path(task.ID, "table-objects.json"), data, 0600); err != nil {
				t.Fatal(err)
			}
		}
		save()
		points := []Checkpoint{{ApplierName: task.ID + "_table.oi.base"}}
		if !r.stopPointsComplete(task, points) {
			t.Fatal("shared checkpoint rejected")
		}
		doc.Objects[1].Cohort = "1234567890abcdef12345678"
		save()
		if r.stopPointsComplete(task, points) {
			t.Fatal("incomplete retry cohort accepted")
		}
		points = append(points, Checkpoint{ApplierName: task.ID + "_table.oi." + doc.Objects[1].Cohort})
		if !r.stopPointsComplete(task, points) {
			t.Fatal("complete cohort set rejected")
		}
		doc.Objects[0].State = "failed"
		save()
		if r.stopPointsComplete(task, points) {
			t.Fatal("failed cohort member accepted")
		}
	})
	s := newTestStore(t)
	for _, state := range []string{"pausing", "stopping", "paused"} {
		task, err := s.create(newTestTask("recover_" + state))
		if err != nil {
			t.Fatal(err)
		}
		err = s.update(task.ID, func(cur *Task) error {
			cur.State = state
			cur.LastStartedAt = "2026-12-29T01:46:00Z"
			cur.StopRequestedAt = "2026-12-29T01:53:00Z"
			cur.AutoResume = state != "paused"
			if state == "paused" {
				cur.LastExitReason = "暂停时table同步进程 110 秒内未退出，已强制结束；断点已保存，恢复后从断点续传"
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	reloaded, err := newStore(s.dir)
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(reloaded, "unused")
	r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	c := &Controller{store: reloaded, runner: r}
	for _, state := range []string{"pausing", "stopping", "paused"} {
		task, ok := reloaded.get("recover_" + state)
		if !ok || task.AutoResume || r.restartDue(task) || task.StopResult == nil || task.StopResult.CheckpointStatus != "pending" || strings.Contains(task.LastExitReason, "断点已保存") {
			t.Fatalf("unsafe restart: %+v", task.StopResult)
		}
		if state != "paused" {
			if task.State != "failed" {
				t.Fatalf("service restart automatically resumed %s", state)
			}
			if _, err := c.VerifyStop(task.ID); err == nil {
				t.Fatal("unverified process treated as stopped")
			}
			if err := r.stop(task.ID); err != nil {
				t.Fatal(err)
			}
		}
		r.stopCheckpoints = func(_ context.Context, current Task) ([]Checkpoint, error) {
			if _, err := r.reserveStart(current.ID); !errors.Is(err, errTaskStartInProgress) {
				t.Fatalf("concurrent start allowed: %v", err)
			}
			return []Checkpoint{{Kind: "table", PositionFile: "462f69f4-4c2d-11f0-8d59-0242ac180002/mysql-bin.001", PositionOffset: 42, UpdatedAt: "2026-12-29T01:51:19Z"}}, nil
		}
		result, err := c.VerifyStop(task.ID)
		if err != nil || result.CheckpointStatus != "confirmed" || result.Points[0].Position != "462f69f4-4c2d-11f0-8d59-0242ac180002/mysql-bin.001:42" {
			t.Fatalf("recheck: %+v, %v", result, err)
		}
		if _, err := c.VerifyStop(task.ID); err == nil {
			t.Fatal("rewrote confirmed evidence")
		}
	}
}

func TestStopResultAfterExit(t *testing.T) {
	for _, tc := range []struct{ mode, checkpoint, method string }{
		{"forced_missing", "pending", "forced"}, {"forced_confirmed", "confirmed", "forced"},
		{"forced_transient_inventory", "confirmed", "forced"}, {"forced_inventory", "pending", "forced"},
		{"forced_read_error", "pending", "forced"}, {"cooperative", "confirmed", "graceful"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			if runtime.GOOS != "windows" && tc.mode == "cooperative" {
				t.Skip("Windows stop file")
			}
			s := newTestStore(t)
			task := newTestTask("stop_probe")
			task.Engine, task.Source.Service = "oracle", "orcl"
			task.Objects = task.Objects[:1]
			task.StopResult = &StopResult{CheckpointStatus: "confirmed"}
			task, err := s.create(task)
			if err != nil {
				t.Fatal(err)
			}
			if task.StopResult != nil {
				t.Fatal("new task trusted supplied stop evidence")
			}
			r := newRunner(s, "unused")
			r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
			cmd := exec.Command(os.Args[0], "-test.run=^TestStopWorkerFixture$")
			ready := s.path(task.ID, "ready")
			cmd.Env = append(os.Environ(), "TIBRIDGE_TEST_STOP_WORKER="+tc.mode, "TIBRIDGE_TEST_READY="+ready)
			attachWorkerStop(cmd, s.path(task.ID, ""))
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer cmd.Process.Kill()
			deadline := time.Now().Add(5 * time.Second)
			for {
				if _, err := os.Stat(ready); err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("worker did not start")
				}
				time.Sleep(5 * time.Millisecond)
			}
			r.processes[task.ID] = map[string]*exec.Cmd{"table": cmd}
			r.stopTermAfter, r.stopKillAfter = 100*time.Millisecond, 30*time.Millisecond
			if tc.mode == "cooperative" {
				r.stopTermAfter = 5 * time.Second
			}
			r.stopCheckpoints = func(_ context.Context, _ Task) ([]Checkpoint, error) {
				if cmd.ProcessState == nil {
					t.Fatal("checkpoint probed before wait")
				}
				if !r.mu.TryLock() {
					t.Fatal("checkpoint probe blocks unrelated tasks")
				}
				r.mu.Unlock()
				switch tc.mode {
				case "forced_read_error":
					return nil, errors.New("secret database error")
				case "forced_missing":
					return nil, nil
				}
				return []Checkpoint{{Kind: "table", PositionFile: "scn", PositionOffset: 105215470, UpdatedAt: "2026-12-29T01:49:35Z"}}, nil
			}
			if err := s.update(task.ID, func(cur *Task) error { cur.State = "running"; cur.PID = cmd.Process.Pid; return nil }); err != nil {
				t.Fatal(err)
			}
			if err := r.pause(task.ID); err != nil {
				t.Fatal(err)
			}
			scans := 0
			if strings.HasSuffix(tc.mode, "inventory") {
				r.findTaskProcesses = func(Task) ([]taskProcess, error) {
					scans++
					if scans == 1 || tc.mode == "forced_inventory" {
						return nil, errors.New("secret process arguments")
					}
					return nil, nil
				}
			}
			r.wait(task.ID, "table", cmd)
			got, _ := s.get(task.ID)
			if strings.HasSuffix(tc.mode, "inventory") && scans != 2 {
				t.Fatalf("inventory scans = %d", scans)
			}
			if tc.mode == "forced_inventory" {
				if got.State != "failed" || got.AutoResume || strings.Contains(got.Error, "secret") || got.StopResult == nil || got.StopResult.Method != "forced" || got.StopResult.Reason != "exit_unverified" || len(got.StopResult.ExpectedPoints) != 1 || len(got.StopResult.Points) != 0 {
					t.Fatalf("lost stop evidence: %s %+v", got.State, got.StopResult)
				}
				if err := r.stop(task.ID); err == nil {
					t.Fatal("persistent inventory failure cleared")
				}
				r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
				if err := r.stop(task.ID); err != nil {
					t.Fatal(err)
				}
				if _, err := r.reserveStart(task.ID); !errors.Is(err, errUnverifiedExit) {
					t.Fatalf("repeated stop bypass: %v", err)
				}
				c := &Controller{store: s, runner: r}
				read := r.stopCheckpoints
				r.stopCheckpoints = func(context.Context, Task) ([]Checkpoint, error) { return nil, nil }
				if p, err := c.VerifyStop(task.ID); err != nil || !p.RequireVerification || p.Reason != "missing" || len(p.ExpectedPoints) != 1 {
					t.Fatalf("lost required verification: %+v %v", p, err)
				}
				r.stopCheckpoints = read
				if p, err := c.VerifyStop(task.ID); err != nil || p.CheckpointStatus != "confirmed" || p.Method != "forced" || p.Operation != "stop" {
					t.Fatalf("recheck failed: %+v %v", p, err)
				}
				return
			}
			if got.State != "paused" || got.StopResult == nil || got.StopResult.Method != tc.method || got.StopResult.CheckpointStatus != tc.checkpoint ||
				strings.Contains(got.LastExitReason, "断点已保存") || strings.Contains(got.LastExitReason, "secret") {
				t.Fatalf("stop result: state=%s reason=%s result=%+v", got.State, got.LastExitReason, got.StopResult)
			}
			if p := workerStopPath(cmd); p != "" {
				if _, err := os.Stat(p); !os.IsNotExist(err) {
					t.Fatalf("worker marker left at %s", p)
				}
			}
			if tc.checkpoint == "confirmed" && (len(got.StopResult.Points) != 1 || got.StopResult.Points[0].Position != "scn:105215470") {
				t.Fatalf("missing position: %+v", got.StopResult)
			}
			if tc.mode == "forced_read_error" {
				if _, err := r.reserveStart(task.ID); err == nil || !strings.Contains(err.Error(), "重新核实断点") {
					t.Fatalf("unverified resume: %v", err)
				}
				controller := &Controller{store: s, runner: r}
				if p, err := controller.VerifyStop(task.ID); err != nil || p.Reason != "read_failed" || len(p.Points) != 0 {
					t.Fatalf("failed recheck: %+v %v", p, err)
				}
				r.stopCheckpoints = func(context.Context, Task) ([]Checkpoint, error) {
					return []Checkpoint{{Kind: "table", PositionFile: "scn", PositionOffset: 71, UpdatedAt: "2026-12-29T01:51:19Z"}}, nil
				}
				if p, err := controller.VerifyStop(task.ID); err != nil || p.CheckpointStatus != "confirmed" || p.Method != "forced" {
					t.Fatalf("recovered recheck: %+v %v", p, err)
				}
				if _, err := r.reserveStart(task.ID); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestStopResultNativeFeed(t *testing.T) {
	s := newTestStore(t)
	base := nativeBootstrapTestTask()
	base.ID, base.Name = "native_stop_probe", "native stop probe"
	base.Source.Password, base.Target.Password = "test-source", "test-target"
	var feed nativeFeed
	var mu sync.Mutex
	var pauseCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/pause") {
			pauseCalls++
			feed.State = "stopped"
		}
		_ = json.NewEncoder(w).Encode(feed)
	}))
	defer server.Close()
	base.TiDBCDCAddress = server.URL
	task, err := s.create(base)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	feed = nativeFeed{ID: task.TiDBChangefeedID, State: "stopped", UpstreamID: 321, StartTS: 412, CheckpointTS: 471468422756564999,
		Generation: nativeGeneration{Low: 14, High: 15}, SinkURI: nativeBootstrapSinkURL(task, "masked").String()}
	feed.Config.Filter.Rules = nativeRules(task)
	feed.Config.Sink.Dispatchers = []nativeDispatcher{{Matcher: []string{"sales.orders"}, TargetSchema: "public", TargetTable: "orders"}}
	mu.Unlock()
	state := nativeState{FeedID: feed.ID, Fingerprint: nativeFingerprint(task), ClusterID: 321, StartTS: 412, SnapshotTS: 412, Complete: true, Generation: &feed.Generation,
		SinkIdentity: nativeSinkIdentity(nativeBootstrapSinkURL(task, ""))}
	if err := writeNativeState(s.path(task.ID, "tidb-native.json"), state); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "unused")
	res := r.confirmStop(task, "forced", true)
	if res.CheckpointStatus != "confirmed" || len(res.Points) != 1 || res.Points[0].Position != "tso:471468422756564999" {
		t.Fatalf("native checkpoint: %+v", res)
	}
	task.Incremental = &IncrementalStart{Mode: "position", Position: "412", Resolved: "412", Identity: "tidb:321", BaselineConfirmed: true}
	state.Fingerprint = nativeFingerprint(task)
	state.SnapshotTS, state.Complete, state.IncrementalBound = 0, false, true
	if err := writeNativeState(s.path(task.ID, "tidb-native.json"), state); err != nil {
		t.Fatal(err)
	}
	if res := r.confirmStop(task, "graceful", false); res.CheckpointStatus != "confirmed" || res.Operation != "stop" {
		t.Fatalf("incremental feed: %+v", res)
	}
	mu.Lock()
	feed.State = "normal"
	mu.Unlock()
	if res := r.confirmStop(task, "forced", true); res.CheckpointStatus != "pending" {
		t.Fatal("running feed certified")
	}
	pauseBoundFeed(context.Background(), task, s.path(task.ID, "tidb-native.json"))
	mu.Lock()
	if pauseCalls != 1 || feed.State != "stopped" {
		mu.Unlock()
		t.Fatal("bound generation did not receive early pause")
	}
	feed.State = "normal"
	feed.Generation.Low++
	mu.Unlock()
	pauseBoundFeed(context.Background(), task, s.path(task.ID, "tidb-native.json"))
	mu.Lock()
	if pauseCalls != 1 {
		mu.Unlock()
		t.Fatal("replacement feed received pause")
	}
	feed.State = "stopped"
	mu.Unlock()
	if res := r.confirmStop(task, "forced", true); res.CheckpointStatus != "pending" {
		t.Fatal("replacement feed certified")
	}
}
