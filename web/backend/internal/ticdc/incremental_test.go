// Copyright 2026 TenSafe, Inc.
package ticdc

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestIncrementalTimeAndPosition(t *testing.T) {
	at, err := incrementalTime(IncrementalStart{Mode: "time", Time: "2026-01-01 09:17:11.012"})
	if err != nil || at.UTC().Format(time.RFC3339Nano) != "2026-01-01T01:17:11.012Z" {
		t.Fatal(at, err)
	}
	for _, i := range []IncrementalStart{
		{Mode: "time", Time: "2026-02-29 01:02:03"},
		{Mode: "time", Time: "2026-03-08 02:01:00", Zone: "America/New_York"},
		{Mode: "time", Time: "2026-11-01 01:01:00", Zone: "America/New_York"},
		{Mode: "time", Time: "2026-02-01 03:04:05.1"},
		{Mode: "time", Time: "2026-02-01 03:04:05", Zone: "Local"},
		{Mode: "current", Position: "10"},
		{Mode: "position"},
		{Mode: "time", Time: "2026-02-01 03:04:05", Position: "10"},
	} {
		if _, err := incrementalTime(i); err == nil {
			t.Errorf("accepted %+v", i)
		}
	}
	for _, s := range []string{"1", "-2", "18446744073709551616", "123.05", "1e8", "4:2"} {
		if _, err := parseTSO(s); err == nil {
			t.Error(s)
		}
	}
	const pos = "473100123456789023"
	i := IncrementalStart{Mode: "position", Position: pos, Resolved: pos}
	b, _ := json.Marshal(i)
	if !strings.Contains(string(b), `"resolved":"`+pos+`"`) {
		t.Fatal(string(b))
	}
}

func TestIncrementalProofAndState(t *testing.T) {
	dir := t.TempDir()
	s := newTestStore(t)
	id := "r-tidb"
	a := Task{ID: id, Engine: "tidb", TargetEngine: "oracle", TargetTableMode: "existing", ReverseOf: "original", ReverseGeneration: "generation", TiDBChangefeedID: nativeFeedID(filepath.Join(dir, "task.json")), Incremental: &IncrementalStart{Mode: "current", Resolved: "7654321", Identity: "tidb:11"}}
	if validateIncremental(a) == nil {
		t.Fatal("accepted without baseline confirmation")
	}
	proof := previewProof(a)
	a.Incremental.BaselineConfirmed = true
	if err := validateIncremental(a); err != nil || proof != previewProof(a) {
		t.Fatal("valid confirmed point", err)
	}
	a.ReverseGeneration = "restarted"
	if proof == previewProof(a) {
		t.Fatal("old preview reused after restart")
	}
	a.ReverseOf, a.ReverseGeneration = "", ""
	a.Incremental.Proof = previewProof(a)
	a.Incremental.Resolved = "7654322"
	if err := (&Controller{store: s}).prepareIncremental(context.Background(), &a); err == nil || !strings.Contains(err.Error(), "预览") {
		t.Fatal("unverified preview accepted")
	}
	a.Incremental.Resolved = "7654321"
	state := nativeState{StartTS: 7654321, ClusterID: 11, Fingerprint: nativeFingerprint(a), FeedID: a.TiDBChangefeedID, IncrementalBound: true}
	if !nativeBootstrapStateMatches(dir, state, a) {
		t.Fatal("valid state rejected")
	}
	state.SnapshotTS = state.StartTS
	if nativeBootstrapStateMatches(dir, state, a) {
		t.Fatal("a snapshot state cannot be used by an incremental task")
	}
	state.SnapshotTS = 0
	a.Incremental.Resolved = "7654323"
	if nativeBootstrapStateMatches(dir, state, a) {
		t.Fatal("incremental start changed")
	}
	a.LastStartedAt = "started"
	if err := newRunner(s, "").checkIncrementalStart(context.Background(), a); err == nil || !strings.Contains(err.Error(), "缺失") {
		t.Fatalf("missing state must not restart CDC: %v", err)
	}
	a.TargetTableMode = TargetTableModeManaged
	if validateIncremental(a) == nil {
		t.Fatal("table creation allowed")
	}
}

func TestIncrementalDirectionReservation(t *testing.T) {
	s := newTestStore(t)
	p := newTestTask("forward")
	p.Source.Address = "db1.example:3306"
	p.Target.Address = "db2.example:4000"
	if _, err := s.create(p); err != nil {
		t.Fatal(err)
	}
	edit := func(fn func(*Task)) {
		if err := s.update(p.ID, func(x *Task) error { fn(x); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	edit(func(x *Task) { x.LastStartedAt = "started"; x.State = "paused" })
	p, _ = s.get(p.ID)
	r := newRunner(s, "")
	r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	q := Task{ID: "reverse", Name: "reverse", Engine: "tidb", TargetEngine: "mysql", Source: p.Target, Target: p.Source, ReverseOf: p.ID, ReverseGeneration: reverseGeneration(p), Objects: p.Objects, TargetTableMode: "existing", TiDBCDCAddress: "http://127.0.0.1:8300", Incremental: &IncrementalStart{Mode: "current", BaselineConfirmed: true}}
	if err := r.requireDirectionAvailable(q); err != nil {
		t.Fatal(err)
	}
	edit(func(x *Task) { x.StopResult = &StopResult{Method: "forced", CheckpointStatus: "pending"} })
	if r.requireDirectionAvailable(q) == nil {
		t.Fatal("allowed unverified forced stop")
	}
	edit(func(x *Task) { x.StopResult = nil; x.State = "running" })
	if r.requireDirectionAvailable(q) == nil {
		t.Fatal("allowed running peer")
	}
	unlinked := q
	unlinked.ReverseOf = ""
	if r.requireDirectionAvailable(unlinked) == nil {
		t.Fatal("unlinked reciprocal route bypasses guard")
	}
	edit(func(x *Task) { x.State = "paused"; x.LastStartedAt = "other" })
	if r.requireDirectionAvailable(q) == nil {
		t.Fatal("allowed stale generation")
	}
	edit(func(x *Task) { x.LastStartedAt = "started" })
	q.Source.Password, q.Target.Password = "fixture1", "fixture2"
	if _, err := s.create(q); err != nil {
		t.Fatal(err)
	}
	for _, ids := range [][]string{{q.ID, p.ID}, {p.ID, q.ID}} {
		if _, err := r.reserveStart(ids[0]); err != nil {
			t.Fatal(err)
		}
		if _, err := r.reserveStart(ids[1]); err == nil || !strings.Contains(err.Error(), "正反向") {
			t.Fatalf("simultaneous admission %v: %v", ids, err)
		}
		delete(r.preflight, ids[0])
	}
}
