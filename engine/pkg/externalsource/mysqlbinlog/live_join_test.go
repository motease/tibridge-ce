// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"github.com/pingcap/ticdc/pkg/externalsource"
	"testing"
)

func TestLiveJoinBinlogRotation(t *testing.T) {
	old, added := &Table{Name: "old"}, &Table{Name: "new"}
	a := newAssembler(&Config{ServerUUID: "one"}, "mysql-bin.000009", 201, 8)
	r := externalsource.JoinReceipt{Position: StreamPosition("one", "mysql-bin.000010", 101)}
	if !a.joinCovered(r) {
		t.Fatal("covered rotation refused")
	}
	a.group = &group{}
	if a.joinCovered(r) {
		t.Fatal("midtransaction takeover")
	}
	a.group = nil
	a.joined = map[*Table]gate{added: {file: "mysql-bin.000010", pos: 101}}
	if a.copiedByWorker(old) || !a.copiedByWorker(added) {
		t.Fatal("wrong table filtered")
	}
	a.file = "mysql-bin.000010"
	a.end = 101
	if a.copiedByWorker(added) {
		t.Fatal("dropped change after handoff")
	}
	a.end++
	if a.joinCovered(r) {
		t.Fatal("worker behind")
	}
	r.Position = StreamPosition("two", a.file, 200)
	if a.joinCovered(r) {
		t.Fatal("different server accepted")
	}
}

func TestLiveJoinUnrelatedTraffic(t *testing.T) {
	a := newAssembler(&Config{ServerUUID: "one"}, "binlog.000001", 100, 0)
	a.joinFloor = map[string]gate{}
	r := externalsource.JoinReceipt{Instance: "db.new_t", Position: StreamPosition("one", a.file, 90)}
	if a.joinCovered(r) {
		t.Fatal("premature handoff")
	}
	a.end = 130
	r.Position = StreamPosition("one", a.file, 100)
	if !a.joinCovered(r) {
		t.Fatal("unrelated table traffic starved the handoff")
	}
	a.group = &group{waiting: map[string]bool{a.captured.key("db", "new_t"): true}}
	if _, err := a.finish(150); err != nil {
		t.Fatal(err)
	}
	if a.joinCovered(r) {
		t.Fatal("missed a newer change of the waiting table")
	}
}
