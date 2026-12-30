// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestRollbackSequence(t *testing.T) {
	target := Task{TargetEngine: "oracle", Objects: []Object{{TargetSchema: "APP", TargetTable: "ORDERS"}}}
	for _, tt := range []struct {
		name, last, reserved string
		cache, dependencies  int
		safe, proposal       bool
	}{
		{"collision", "100002", "", 0, 0, false, true},
		{"clear", "100003", "", 0, 0, true, false},
		{"reserved", "100003", "100999", 0, 0, false, false},
		{"cached", "100999", "", 20, 0, false, false},
		{"dependency", "100999", "", 0, 1, false, false},
		{"exceeds column precision", "10000000000", "", 0, 0, false, false},
		{"range", "1000000000000000000000000001", "", 0, 0, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			in := RollbackRequest{Bindings: []RollbackBinding{{Table: "App.orders", Column: "id", Sequence: "app.order_seq", ReservedThrough: tt.reserved}}}
			if err := normalizeRollbackBindings(target, &in); err != nil {
				t.Fatal(err)
			}
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.ExpectQuery("SELECT COUNT.*ALL_CONSTRAINTS").WithArgs("APP", "ORDERS", "ID").WillReturnRows(sqlmock.NewRows([]string{"count", "precision"}).AddRow(1, 10))
			mock.ExpectQuery("SELECT TO_CHAR.*ALL_SEQUENCES").WithArgs("APP", "ORDER_SEQ").WillReturnRows(sqlmock.NewRows([]string{"last", "step", "limit", "cache", "cycle", "dependencies"}).AddRow(tt.last, "1", "999999999999999999999999999", tt.cache, "N", tt.dependencies))
			mock.ExpectQuery("SELECT TO_CHAR.*MAX.*ORDERS").WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow("100002"))
			report := RollbackReport{Ready: true}
			inspectRollbackSequence(context.Background(), db, target, in.Bindings[0], &report)
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
			if report.Ready != tt.safe || len(report.Checks) != 1 || strings.Contains(report.Checks[0].SQL, "NEXTVAL") != tt.proposal {
				t.Fatalf("unexpected sequence result: %+v", report)
			}
		})
	}
	for _, binding := range []RollbackBinding{
		{Table: "APP.ORDERS", Column: "ID", Sequence: "X.SEQ'; DELETE"},
		{Table: "APP.OTHER", Column: "ID", Sequence: "APP.ORDER_SEQ"},
		{Table: "APP.ORDERS", Column: "ID", Sequence: "APP.ORDER_SEQ", ReservedThrough: "1e9"},
	} {
		if normalizeRollbackBindings(target, &RollbackRequest{Bindings: []RollbackBinding{binding}}) == nil {
			t.Fatalf("accepted invalid binding: %+v", binding)
		}
	}
}

func TestRollbackRequiresFreshFullCompare(t *testing.T) {
	task := rollbackComparedTask()
	const fence = 471468410330939403
	if !rollbackComparison(task, fence) {
		t.Fatal("fresh full comparison rejected")
	}
	for _, change := range []func(*Task){
		func(x *Task) { x.LastCompareScope = CompareScopeQuick },
		func(x *Task) { x.LastCompareSelection = &CompareSelection{From: "2026-01-01"} },
		func(x *Task) { x.LastCompareObjects = []CompareObjectRef{{Source: "only_one"}} },
		func(x *Task) { x.Compare = "different" },
		func(x *Task) { x.CompareStartedAt = x.StopRequestedAt },
		func(x *Task) { x.StopRequestedAt = "" },
	} {
		candidate := task
		change(&candidate)
		if rollbackComparison(candidate, fence) {
			t.Fatalf("unsafe compare accepted: %+v", candidate)
		}
	}
}

func rollbackComparedTask() Task {
	task := nativeBootstrapTestTask()
	task.ID, task.ReverseOf, task.State = "rev", "forward", "paused"
	task.LastStartedAt = "2026-12-29T01:53:51Z"
	task.StopRequestedAt = "2026-12-29T01:55:04Z"
	task.CompareStartedAt = "2026-12-29T01:56:01Z"
	task.LastComparedAt = "2026-12-29T01:56:20Z"
	task.LastFullComparedAt = task.LastComparedAt
	task.Compare, task.LastCompareScope, task.LastCompareSelection = "equal", CompareScopeFull, &CompareSelection{}
	task.Incremental = &IncrementalStart{Mode: "position", Position: "471468400553230378", Resolved: "471468400553230378", Identity: "tidb:321", BaselineConfirmed: true}
	return task
}

func TestRollbackCheckNativeFeedAndConfirmations(t *testing.T) {
	store := newTestStore(t)
	task := rollbackComparedTask()
	peer := Task{ID: task.ReverseOf, Engine: "postgres", TargetEngine: "tidb", Source: task.Target, Target: task.Source,
		State: "paused", LastStartedAt: "2026-12-29T01:40:00Z", Objects: []Object{{Kind: "table", Source: "sales.public.orders", TargetSchema: "sales", TargetTable: "orders"}}}
	task.ReverseGeneration = reverseGeneration(peer)
	task.TiDBChangefeedID = nativeFeedID(store.path(task.ID, "task.json"))
	feed := nativeFeed{ID: task.TiDBChangefeedID, State: "stopped", UpstreamID: 321, StartTS: 471468400553230378, CheckpointTS: 471468422756564999,
		Generation: nativeGeneration{Low: 14, High: 15}, SinkURI: nativeBootstrapSinkURL(task, "masked").String()}
	feed.Config.Filter.Rules = nativeRules(task)
	feed.Config.Sink.Dispatchers = nativeDispatchers(task)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("rollback check wrote to API: %s", r.Method)
		}
		_ = json.NewEncoder(w).Encode(feed)
	}))
	defer server.Close()
	task.TiDBCDCAddress = server.URL
	native := nativeState{IncrementalBound: true, FeedID: feed.ID, Fingerprint: nativeFingerprint(task), ClusterID: 321, StartTS: feed.StartTS, Generation: &feed.Generation, SinkIdentity: nativeSinkIdentity(nativeBootstrapSinkURL(task, ""))}
	if err := os.Mkdir(store.path(task.ID, ""), 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeNativeState(store.path(task.ID, "tidb-native.json"), native); err != nil {
		t.Fatal(err)
	}
	store.tasks[task.ID], store.tasks[peer.ID] = &task, &peer
	c := Controller{store: store, runner: newRunner(store, "unused")}
	c.runner.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	in := RollbackRequest{StopTS: "471468410330939403", WritesIsolated: true, ExternalVerified: true, AllocatorsReviewed: true}
	check := func(expect bool) {
		t.Helper()
		p, err := c.RollbackCheck(context.Background(), task.ID, in)
		if err != nil || p.Ready != expect {
			t.Fatalf("ready=%t want %t err=%v checks=%+v", p.Ready, expect, err, p.Checks)
		}
	}
	check(true)
	if p, err := c.RollbackCheck(context.Background(), task.ID, RollbackRequest{Load: true}); err != nil || p.Ready || len(p.Checks) > 0 {
		t.Fatalf("loading registration reused a prior authorization: %+v, %v", p, err)
	}
	ctx := context.Background()
	if _, err := c.RollbackCheck(ctx, task.ID, RollbackRequest{CaptureFence: true, WritesIsolated: true}); err == nil {
		t.Fatal("read fence from a paused task")
	}
	task.State = "running"
	if _, err := c.RollbackCheck(ctx, task.ID, RollbackRequest{CaptureFence: true}); err == nil {
		t.Fatal("read fence before write isolation")
	}
	if _, err := c.RollbackCheck(ctx, task.ID, RollbackRequest{CaptureFence: true, WritesIsolated: true}); err == nil {
		t.Fatal("read fence from stopped remote feed")
	}
	if p, err := c.recordRollbackFence(task, feed, in.StopTS, RollbackReport{}); err != nil || p.Ready || p.StopTS != in.StopTS || p.FenceAt == "" {
		t.Fatalf("fence not captured: %+v, %v", p, err)
	}
	if _, err := c.recordRollbackFence(task, feed, "471468410330939402", RollbackReport{}); err == nil {
		t.Fatal("accepted a stale concurrent fence")
	}
	task.State = "paused"
	if p, err := c.RollbackCheck(ctx, task.ID, RollbackRequest{Load: true}); err != nil || p.StopTS != in.StopTS || p.Ready {
		t.Fatal("fence must survive pause but not grant approval")
	}
	in.StopTS = "471468410330939402"
	check(false)
	in.StopTS = "471468410330939403"
	check(true)
	resumed := task
	resumed.LastStartedAt = "2026-12-29T02:00:00Z"
	if f, err := c.readRollbackFence(resumed); err != nil || f.StopTS != "" {
		t.Fatal("a restarted task inherited a stale fence")
	}
	in.ExternalVerified = false
	check(false)
	in.ExternalVerified = true
	in.StopTS = "471468422756565000"
	check(false)
	in.StopTS = "471468410330939403"
	peer.AutoResume = true
	check(false)
	peer.AutoResume = false
	peer.StopResult = &StopResult{Method: "forced", CheckpointStatus: "pending"}
	check(false)
	peer.StopResult = nil
	peer.LastStartedAt = "2026-12-29T01:57:00Z"
	check(false)
}
