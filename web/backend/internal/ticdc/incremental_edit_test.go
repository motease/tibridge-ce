// Copyright 2026 TenSafe, Inc.
package ticdc

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"go.etcd.io/bbolt"
)

func TestIncrementalEdit(t *testing.T) {
	store := newTestStore(t)
	r := newRunner(store, "")
	r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	c := Controller{store: store, runner: r}
	task := nativeBootstrapTestTask()
	task.ID, task.Name = "edit_start", "edit-start"
	task.Source.Password, task.Target.Password = "sourcepw", "targetpw"
	task.Incremental = &IncrementalStart{Mode: "current", Identity: "tidb:11", Resolved: "123", BaselineConfirmed: true}
	task, err := store.create(task)
	if err != nil {
		t.Fatal(err)
	}
	id := task.ID
	dir := store.path(id, "")
	if got, _ := c.Get(id); !got.CanEditIncrementalStart {
		t.Fatal("missing editor for never-started task")
	}
	next := IncrementalStart{Mode: "position", Position: "456", Resolved: "456", Identity: "tidb:11", ResolvedAt: "preview", GCSafePoint: "455"}
	next.Proof = editStartProof(task, next)
	if _, err := c.EditIncrementalStart(context.Background(), id, next, true); err == nil || r.preflight[id] {
		t.Fatal("unconfirmed baseline or leaked reservation")
	}
	next.BaselineConfirmed = true
	if next.Proof != editStartProof(task, next) {
		t.Fatal("baseline confirmation invalidates proof")
	}
	other := task
	other.ID = "elsewhere"
	if next.Proof == editStartProof(other, next) {
		t.Fatal("proof reused on another task")
	}
	other = task
	other.Incremental = &next
	if next.Proof == editStartProof(other, next) {
		t.Fatal("proof reused after start changed")
	}
	bad := next
	bad.Resolved = "457"
	if _, err := c.EditIncrementalStart(context.Background(), id, bad, true); err == nil || r.preflight[id] {
		t.Fatal("edited point accepted")
	}
	if err := store.update(id, func(v *Task) error {
		v.State, v.Error, v.LastStartedAt = "failed", "expired", "first attempt"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	task, _ = store.get(id)
	if _, err := editableNativeState(dir, task); err == nil {
		t.Fatal("lost checkpoint")
	}
	state := nativeState{StartTS: 123, ClusterID: 11, FeedID: task.TiDBChangefeedID, Fingerprint: nativeFingerprint(task)}
	path := filepath.Join(dir, "tidb-native.json")
	if err := writeNativeState(path, state); err != nil {
		t.Fatal(err)
	}
	if _, err := editableNativeState(dir, task); err == nil {
		t.Fatal("missing engine state")
	}
	dbPath := filepath.Join(dir, nativeBootstrapFile)
	db, err := bbolt.Open(dbPath, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*nativeState){
		func(s *nativeState) { s.IncrementalBound = true },
		func(s *nativeState) { s.Generation = &nativeGeneration{Low: 1} },
		func(s *nativeState) { s.FeedCreationPending = true },
		func(s *nativeState) { s.Fingerprint = "foreign" },
		func(s *nativeState) { s.StartTS++ },
	} {
		s := state
		change(&s)
		if err := writeNativeState(path, s); err != nil {
			t.Fatal(err)
		}
		if _, err := editableNativeState(dir, task); err == nil {
			t.Fatal("unsafe reset")
		}
	}
	if err := writeNativeState(path, state); err != nil {
		t.Fatal(err)
	}
	before, err := editableNativeState(dir, task)
	if err != nil || before == nil {
		t.Fatal("failed first admission", err)
	}
	if got, _ := c.Get(id); !got.CanEditIncrementalStart {
		t.Fatal("missing editor for empty bootstrap")
	}
	next.Proof, next.GCSafePoint = "", ""
	if err := r.commitIncrementalStart(task, next, before); err == nil {
		t.Fatal("missing reservation")
	}
	r.preflight[id] = true
	if err := r.commitIncrementalStart(task, next, before); err != nil {
		t.Fatal(err)
	}
	if err := r.commitIncrementalStart(task, next, before); err == nil {
		t.Fatal("stale commit")
	}
	delete(r.preflight, id)
	got, _ := store.get(id)
	ns, err := readNativeState(path)
	if err != nil || !nativeBootstrapStateMatches(dir, ns, got) || ns.StartTS != 456 || got.State != "stopped" || got.Error != "" || got.LastStartedAt != task.LastStartedAt || got.TiDBChangefeedID != task.TiDBChangefeedID {
		t.Fatal("inconsistent update", err)
	}
	db, err = bbolt.Open(dbPath, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bbolt.Tx) error { _, err := tx.CreateBucket([]byte("tidb-bootstrap")); return err }); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if _, err := editableNativeState(dir, got); err == nil {
		t.Fatal("non-empty state")
	}
	if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := editableNativeState(dir, got); err == nil {
		t.Fatal("corrupt state")
	}
	for _, change := range []func(*Task){
		func(v *Task) { v.Engine = "oracle" }, func(v *Task) { v.Incremental = nil },
		func(v *Task) { v.State = "paused" }, func(v *Task) { v.State = "running" },
		func(v *Task) { v.AutoResume = true }, func(v *Task) { v.StopResult = &StopResult{CheckpointStatus: "pending"} },
	} {
		v := got
		change(&v)
		if editableStartTask(v) == nil {
			t.Fatal("unsafe task")
		}
	}
}

func TestIncrementalGCRecheck(t *testing.T) {
	responses := []string{`{"gc_safe_point":471492635372552217}`, `{"gc_safe_point":471492635372552218}`, `{}`, `{"gc_safe_point":"invalid"}`}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if len(responses) == 0 {
			t.Error("unexpected request")
			return
		}
		fmt.Fprint(w, responses[0])
		responses = responses[1:]
	}))
	defer srv.Close()
	const pinned = 471492635372552218
	raw, err := verifyTiDBRetention(context.Background(), srv.URL, pinned)
	if err != nil || raw != "471492635372552217" {
		t.Fatal(raw, err)
	}
	for i := 0; i < 3; i++ {
		if _, err := verifyTiDBRetention(context.Background(), srv.URL, pinned); err == nil {
			t.Fatal("stale point or unreadable PD accepted")
		}
	}
}
