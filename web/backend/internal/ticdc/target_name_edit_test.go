// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

func TestTargetNameEdit(t *testing.T) {
	s := newTestStore(t)
	r := newRunner(s, "")
	r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	c := Controller{store: s, runner: r}
	task := nativeBootstrapTestTask()
	task.ID, task.Name = "fix_case", "fix-case"
	task.Source.Password, task.Target.Password = "sourcepw", "targetpw"
	task.Incremental = &IncrementalStart{Mode: "current", Identity: "tidb:11", Resolved: "123", BaselineConfirmed: true}
	task, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	id := task.ID
	if err := s.update(id, func(v *Task) error { v.State, v.Error = "failed", "missing"; return nil }); err != nil {
		t.Fatal(err)
	}
	task, _ = s.get(id)
	if got, _ := c.Get(id); !got.CanEditTargetNames || !c.List()[0].CanEditTargetNames {
		t.Fatal("no recovery for a failed preflight")
	}
	for _, mutate := range []func(*Task){
		func(v *Task) { v.LastStartedAt = "then" },
		func(v *Task) { v.State = "running" },
		func(v *Task) { v.Incremental = nil },
		func(v *Task) { v.ReverseOf = "parent" },
		func(v *Task) { v.AutoResume = true },
		func(v *Task) { v.Compare = "running" },
		func(v *Task) { v.StopResult = &StopResult{} },
	} {
		v := task
		mutate(&v)
		if r.canEditTargetNames(v) {
			t.Fatal("allowed unsafe edit")
		}
	}
	var edit TargetNameEdit
	if err := json.Unmarshal([]byte(`{"objects":[{"source":"sales.orders","target_schema":"public","target_table":"Orders"}]}`), &edit); err != nil {
		t.Fatal(err)
	}
	candidate, err := edit.candidate(task)
	if err != nil || candidate.Objects[0].TargetTable != "Orders" || task.Objects[0].TargetTable != "orders" {
		t.Fatal("unsafe preview", err)
	}
	proof := targetNamesProof(task, candidate.Objects)
	for _, name := range []string{"other", "ORDERS"} {
		edit.Proof = proof
		edit.Objects[0].TargetTable = name
		if _, err := c.EditTargetNames(context.Background(), id, edit, true); err == nil || r.preflight[id] {
			t.Fatal("accepted tampered edit", name)
		}
	}
	edit.Objects[0].TargetTable = "Orders"
	edit.Objects[0].Source = "sales.other"
	if _, err := edit.candidate(task); err == nil {
		t.Fatal("accepted source change")
	}
	if err := r.commitTargetNames(task, candidate, proof); err == nil {
		t.Fatal("unreserved save")
	}
	r.preflight[id] = true
	if err := r.commitTargetNames(task, candidate, proof); err != nil {
		t.Fatal(err)
	}
	saved, _ := s.get(id)
	if saved.State != "stopped" || saved.Error != "" || !reflect.DeepEqual(saved.Objects, candidate.Objects) || !reflect.DeepEqual(saved.Incremental, task.Incremental) || saved.TiDBChangefeedID != task.TiDBChangefeedID {
		t.Fatal("unexpected change")
	}
	if err := r.commitTargetNames(task, candidate, proof); err == nil {
		t.Fatal("old proof reused")
	}
	for _, side := range []string{"source", "target"} {
		if b, err := os.ReadFile(s.path(id, side+".pwd")); err != nil || string(b) != side+"pw" {
			t.Fatal("credential changed")
		}
	}
	for _, file := range []string{"tidb-native.json", nativeBootstrapFile, "table.log"} {
		if err := os.WriteFile(s.path(id, file), []byte("corrupt"), 0600); err != nil {
			t.Fatal(err)
		}
		if r.canEditTargetNames(saved) {
			t.Fatal("unverified history", file)
		}
		if err := os.Remove(s.path(id, file)); err != nil {
			t.Fatal(err)
		}
	}
}
