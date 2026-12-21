// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
)

func TestLiveJoinNativeRoutes(t *testing.T) {
	for _, target := range []string{"tidb", "mysql", "postgres", "mssql", "oracle"} {
		t.Run(target, func(t *testing.T) {
			s := newTestStore(t)
			parent := newTestTask("parent")
			parent.Engine = "tidb"
			parent.TargetEngine = target
			parent.Target.Database = "sink"
			parent.Target.Service = "sink"
			parent.Target.Password = ""
			parent.Source.Password = ""
			parent.PID = os.Getpid()
			parent.State = "running"
			parent.Objects = parent.Objects[:1]
			var tso atomic.Uint64
			var feed nativeFeed
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/api/v2/changefeeds/child" {
					t.Errorf("unexpected native operation %s %s", r.Method, r.URL.Path)
				}
				f := feed
				f.CheckpointTS = tso.Load()
				_ = json.NewEncoder(w).Encode(f)
			}))
			defer server.Close()
			parent.TiDBCDCAddress = server.URL
			worker := parent
			worker.ID = "add_0123456789abcdef01234567"
			worker.parentID = parent.ID
			worker.TiDBChangefeedID = "child"
			worker.Objects = []Object{{Source: "db.customer", Kind: "table", TargetSchema: "db", TargetTable: "customer"}}
			worker.PIDs = map[string]int{"table": worker.PID}
			root := s.joinRoot(parent.ID)
			dir := filepath.Join(root, worker.ID)
			for _, d := range []string{dir, s.path(worker.ID, "")} {
				if err := os.MkdirAll(d, 0700); err != nil {
					t.Fatal(err)
				}
			}
			s.tasks[worker.ID] = &worker
			s.tasks[parent.ID] = &parent
			if err := s.saveLocked(&worker); err != nil {
				t.Fatal(err)
			}
			feed = nativeFeed{ID: "child", State: "normal", StartTS: 10, UpstreamID: 7, Generation: nativeGeneration{Low: 2}, SinkURI: targetSinkURL(worker).String()}
			feed.Config.Filter.Rules = nativeRules(worker)
			state := nativeState{ClusterID: 7, FeedID: "child", StartTS: 10, SnapshotTS: 15, Generation: &feed.Generation, Fingerprint: nativeFingerprint(worker)}
			t.Setenv("TIBRIDGE_JOIN_WORKER", worker.ID)
			if nativeHandoff(root, worker) {
				t.Fatal("claimed before ready")
			}
			watches := nativeWatches{}
			poll := func(frontier uint64) {
				if err := writeNativeState(s.path(worker.ID, "tidb-native.json"), state); err != nil {
					t.Fatal(err)
				}
				watches.poll(context.Background(), newNativeHTTP(server.URL), root, parent, state, frontier)
			}
			tso.Store(100)
			poll(20)
			if nativeHandoff(root, worker) {
				t.Fatal("claimed before snapshot")
			}
			state.Complete = true
			tso.Store(19)
			poll(20)
			if nativeHandoff(root, worker) {
				t.Fatal("claimed behind original")
			}
			tso.Store(20)
			poll(23)
			pid := worker.PID
			if !nativeHandoff(root, worker) || !nativeOwner(dir, parent.PID, pid) {
				t.Fatal("missing handoff")
			}
			runner := newRunner(s, "/bin/true")
			if !runner.acceptNativeMonitor(worker, pid) || !nativeAttached(worker) {
				t.Fatal("monitor did not take ownership")
			}
			if err := writeNativeState(s.path(parent.ID, "tidb-native.json"), state); err != nil {
				t.Fatal(err)
			}
			runner.checkNativeMonitor(worker)
			if !nativeAttached(worker) {
				t.Fatal("healthy watch detached")
			}
			for _, fault := range []string{"missing", "corrupt", "cluster", "claim"} {
				path := s.path(worker.ID, "tidb-native.json")
				switch fault {
				case "missing":
					if err := os.Remove(path); err != nil {
						t.Fatal(err)
					}
				case "corrupt":
					if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
						t.Fatal(err)
					}
				case "cluster":
					bad := state
					bad.ClusterID++
					if err := writeNativeState(path, bad); err != nil {
						t.Fatal(err)
					}
				case "claim":
					if err := os.Remove(filepath.Join(dir, "native.claim")); err != nil {
						t.Fatal(err)
					}
				}
				runner.checkNativeMonitor(worker)
				if worker.State != "failed" || worker.AutoResume || !runner.monitorClaimed(worker) || parent.State != "running" {
					t.Fatal("lost watch not isolated", fault)
				}
				if err := writeNativeState(path, state); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "native.claim"), []byte(strconv.Itoa(parent.PID)+"/"+strconv.Itoa(pid)), 0600); err != nil {
					t.Fatal(err)
				}
				if err := s.update(worker.ID, func(w *Task) error { w.State = "running"; w.Error = ""; return nil }); err != nil {
					t.Fatal(err)
				}
			}
			if nativeOwner(dir, parent.PID, pid+1) {
				t.Fatal("wrong process accepted")
			}
			if err := os.WriteFile(filepath.Join(dir, "native.failed"), []byte(strconv.Itoa(pid)), 0600); err != nil {
				t.Fatal(err)
			}
			runner.checkNativeMonitor(worker)
			if worker.State != "failed" || !worker.AutoResume || parent.State != "running" {
				t.Fatal("failed worker affected original")
			}
		})
	}
}

func TestLiveJoinNativeStop(t *testing.T) {
	for _, tc := range []struct {
		name, state                         string
		pause, unreachable, missing, detach bool
	}{
		{name: "failed", state: "failed"},
		{name: "interrupted", state: "interrupted", pause: true},
		{name: "unreachable", state: "failed", unreachable: true},
		{name: "missing-state", state: "failed", missing: true},
		{name: "parent-exit", state: "running", detach: true},
		{name: "parent-exit-after-monitor-failure", state: "failed", detach: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStore(t)
			r := newRunner(s, "/bin/true")
			r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
			c := &Controller{store: s, runner: r}
			p := newTestTask("parent")
			p.Engine, p.TargetEngine, p.State = "tidb", "tidb", "stopped"
			p.Source.Password, p.Target.Password = "", ""
			if tc.pause {
				p.State = "paused"
			}
			w := p
			p.Objects = p.Objects[:1]
			w.ID, w.parentID, w.State, w.TiDBChangefeedID = "add_0123456789abcdef01234567", p.ID, "running", "child"
			w.Objects = w.Objects[1:]
			feed := nativeFeed{ID: "child", State: "normal", StartTS: 10, UpstreamID: 7, Generation: nativeGeneration{Low: 2}, SinkURI: targetSinkURL(w).String()}
			feed.Config.Filter.Rules = nativeRules(w)
			var gets, pauses atomic.Int32
			var lockBlocked atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
				if !r.mu.TryLock() {
					lockBlocked.Store(true)
				} else {
					r.mu.Unlock()
				}
				switch req.Method + " " + req.URL.Path {
				case "GET /api/v2/changefeeds/child":
					gets.Add(1)
					if tc.unreachable {
						out.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					f := feed
					if pauses.Load() > 0 {
						f.State = "stopped"
					}
					_ = json.NewEncoder(out).Encode(f)
				case "POST /api/v2/changefeeds/child/pause":
					pauses.Add(1)
				default:
					t.Errorf("unexpected request: %s %s", req.Method, req.URL.Path)
				}
			}))
			defer server.Close()
			p.TiDBCDCAddress, w.TiDBCDCAddress = server.URL, server.URL
			dir := filepath.Join(s.joinRoot(p.ID), w.ID)
			for _, path := range []string{dir, s.path(w.ID, "")} {
				if err := os.MkdirAll(path, 0700); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(dir, "native.claim"), []byte("1/2"), 0600); err != nil {
				t.Fatal(err)
			}
			if !tc.missing {
				state := nativeState{Complete: true, FeedID: "child", ClusterID: 7, StartTS: 10, Generation: &feed.Generation, Fingerprint: nativeFingerprint(w)}
				if err := writeNativeState(s.path(w.ID, "tidb-native.json"), state); err != nil {
					t.Fatal(err)
				}
			}
			if tc.state == "interrupted" {
				w.State, w.AutoResume = "interrupted", true
			}
			s.tasks[p.ID], s.tasks[w.ID] = &p, &w
			if tc.state == "failed" {
				if err := os.WriteFile(filepath.Join(dir, "native.failed"), []byte("2"), 0600); err != nil {
					t.Fatal(err)
				}
				r.checkNativeMonitor(w)
				if w.State != "failed" {
					t.Fatal("missing monitor failure")
				}
			}
			var err error
			switch {
			case tc.detach:
				r.mu.Lock()
				r.stopping[p.ID] = true
				r.detachNativeMonitors(p)
				r.mu.Unlock()
			case tc.pause:
				err = c.Pause(p.ID)
			default:
				err = c.Stop(p.ID)
			}
			if lockBlocked.Load() || w.AutoResume || len(r.preflight) > 0 || len(r.nativePauses) > 0 {
				t.Fatal("runner locked during HTTP or stale restart/reservation")
			}
			if tc.unreachable || tc.missing {
				if err == nil || w.State != "failed" || pauses.Load() != 0 || tc.unreachable && gets.Load() == 0 {
					t.Fatalf("unconfirmed pause: state=%s, err=%v", w.State, err)
				}
				return
			}
			if err != nil || pauses.Load() != 1 || gets.Load() < 2 || w.State != p.State {
				t.Fatalf("state=%s, GET=%d POST=%d, err=%v", w.State, gets.Load(), pauses.Load(), err)
			}
		})
	}
}
