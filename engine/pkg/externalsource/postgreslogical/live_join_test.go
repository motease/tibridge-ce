// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgreslogical

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

func TestLiveJoinHandoffAndReplay(t *testing.T) {
	root := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	old := Table{Schema: "public", Name: "orders", OID: 1}
	added := Table{Schema: "public", Name: "customers", OID: 2}
	rule := externalsource.TableRule{Source: "db.public.customers", TargetSchema: "public", TargetTable: "customers"}
	childCfg := Config{Database: "db", Tables: []Table{added}, LiveJoin: &LiveJoin{Root: root, Worker: "add_0123456789abcdef01234567", Rule: rule}}
	child, err := newLiveStream(ctx, &childCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Database: "db", Tables: []Table{old}, LiveJoin: &LiveJoin{Root: root}}
	asm := newAssembler("db", cfg.Tables, nil, 0)
	asm.ignored = map[uint32]uint64{}
	for _, m := range []pglogrepl.Message{
		&pglogrepl.BeginMessage{FinalLSN: 119},
		&pglogrepl.RelationMessage{RelationID: 2, Namespace: added.Schema, RelationName: added.Name},
		&pglogrepl.InsertMessage{RelationID: 2},
		&pglogrepl.CommitMessage{CommitLSN: 119, TransactionEndLSN: 120},
	} {
		if _, err := asm.add(m); err != nil {
			t.Fatal(err)
		}
	}
	if asm.ignored[2] != 120 {
		t.Fatal("missing skipped commit")
	}
	installed := 0
	parent := &liveStream{config: cfg.LiveJoin, pending: map[uint32]preparedJoin{2: {rule: rule, table: added, dir: child.dir, floor: 100, install: func() { installed++ }}}, through: map[string]uint64{}}
	sink := &consistentTestSink{}
	offer := func(end uint64) {
		t.Helper()
		sink.cp.Position = lsnPosition(pglogrepl.LSN(end))
		child.next = time.Time{}
		if err := child.tick(&childCfg, &assembler{}, sink); err != nil {
			t.Fatal(err)
		}
	}
	try := func() {
		t.Helper()
		parent.next = time.Time{}
		if err := parent.tick(&cfg, asm, nil); err != nil {
			t.Fatal(err)
		}
	}
	child.lastWrite = 90
	offer(80)
	if child.ready != "" {
		t.Fatal("unflushed worker offered ownership")
	}
	offer(95)
	try()
	offer(110)
	try()
	offer(120)
	asm.txn = &openTxn{}
	try()
	if installed != 0 {
		t.Fatal("premature takeover")
	}
	asm.txn = nil
	if err := child.beforeApply(&externalsource.Txn{CommitSeq: 130}); err != nil {
		t.Fatal(err)
	}
	try()
	if installed != 0 {
		t.Fatal("withdrawn offer was accepted")
	}
	offer(130)
	try()
	try()
	if installed != 1 || !asm.relations[2].tracked || len(cfg.Tables) != 2 {
		t.Fatal("missing or duplicate installation")
	}
	if err := child.beforeApply(&externalsource.Txn{CommitSeq: 131}); !errors.Is(err, ErrJoined) {
		t.Fatal("worker can still write", err)
	}
	if _, err := newLiveStream(ctx, &childCfg, nil); !errors.Is(err, ErrJoined) {
		t.Fatal("worker restarted after handoff", err)
	}
	replay, err := newLiveStream(ctx, &cfg, newAssembler("db", cfg.Tables, nil, 0))
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	<-replay.done
	for _, l := range []*liveStream{parent, replay} {
		for _, seq := range []uint64{129, 130, 131} {
			tx := &externalsource.Txn{CommitSeq: seq, Rows: []externalsource.RowChange{{SourceTable: SourceName("db", added)}, {SourceTable: SourceName("db", old)}}}
			if err := l.beforeApply(tx); err != nil {
				t.Fatal(err)
			}
			if seq <= 130 && (len(tx.Rows) != 1 || tx.Rows[0].SourceTable != SourceName("db", old)) || seq > 130 && len(tx.Rows) != 2 {
				t.Fatalf("mixed transaction filtered incorrectly at %d", seq)
			}
		}
	}
}

func TestLiveJoinRejectsCorruptBoundary(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "add_bad")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "joined"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := newLiveStream(context.Background(), &Config{LiveJoin: &LiveJoin{Root: root}}, nil); err == nil {
		t.Fatal("resumed with unknown replay position")
	}
}

func TestBusyWorkerCheckpointFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	root := t.TempDir()
	table := Table{Schema: "public", Name: "b", OID: 2}
	rule := externalsource.TableRule{Source: "db.public.b", TargetSchema: "dst", TargetTable: "b"}
	cfg := Config{Database: "db", Tables: []Table{table}, LiveJoin: &LiveJoin{Root: root, Worker: "add_0123456789abcdef01234567", Rule: rule}}
	child, err := newLiveStream(ctx, &cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec := receipt{OID: 2, Rule: rule, End: 100}
	if err := publishReceipt(filepath.Join(child.dir, "prepared"), rec); err != nil {
		t.Fatal(err)
	}
	parent := &liveStream{config: &LiveJoin{Root: root}, pending: map[uint32]preparedJoin{2: {dir: child.dir, rule: rule, table: table, floor: 100, install: func() {}}}, through: map[string]uint64{}}
	base := Config{Database: "db"}
	asm := newAssembler("db", nil, nil, 0)
	asm.ignored = map[uint32]uint64{2: 101}
	asm.txn = &openTxn{}
	asm.relations[2] = &relation{}
	asm.firstChange = func(id uint32) error { return parent.firstChange(&base, asm, id) }
	child.lastWrite = 101
	sink := &consistentTestSink{}
	sink.cp.Position = lsnPosition(101)
	done := make(chan error, 1)
	go func() { done <- child.settle(ctx, &cfg, &assembler{}, sink) }()
	for {
		if _, err := os.Stat(filepath.Join(child.dir, "ready-101")); err == nil {
			break
		}
		select {
		case err := <-done:
			t.Fatal("no durable offer", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	rel, err := asm.change(2)
	if err != nil || rel == nil || !rel.tracked {
		t.Fatal("first post-cut row skipped", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !errors.Is(child.beforeApply(&externalsource.Txn{CommitSeq: 102}), ErrJoined) {
		t.Fatal("worker wrote after claim")
	}
}

func TestLiveJoinSlowWorkerDoesNotDelayOldRows(t *testing.T) {
	dir := t.TempDir()
	table := Table{Schema: "public", Name: "new", OID: 2}
	rule := externalsource.TableRule{Source: "db.public.new", TargetTable: "new"}
	rec := receipt{Rule: rule, OID: 2, End: 101}
	// An older or stalled worker may leave a hint with no durable offer.
	if err := publishReceipt(filepath.Join(dir, "settling"), rec); err != nil {
		t.Fatal(err)
	}
	live := &liveStream{pending: map[uint32]preparedJoin{2: {rule: rule, table: table, dir: dir, floor: 100, install: func() {}}}, through: map[string]uint64{}}
	a := newAssembler("db", nil, nil, 0)
	a.ignored = map[uint32]uint64{2: 101}
	a.relations[2] = &relation{}
	cfg := &Config{Database: "db"}
	a.firstChange = func(id uint32) error { return live.firstChange(cfg, a, id) }
	a.txn = &openTxn{rows: []externalsource.RowChange{{SourceTable: "db.public.old"}}}
	start := time.Now()
	if _, err := a.add(&pglogrepl.InsertMessage{RelationID: 2}); err != nil {
		t.Fatal(err)
	}
	v, err := a.add(&pglogrepl.CommitMessage{CommitLSN: 119, TransactionEndLSN: 120})
	if err != nil || v == nil || len(v.Rows) != 1 || v.Rows[0].SourceTable != "db.public.old" || a.ignored[2] != 120 {
		t.Fatalf("mixed transaction: %+v, %v", v, err)
	}
	if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
		t.Fatalf("old row blocked for %v", elapsed)
	}
	for _, end := range []uint64{101, 120} {
		rec.End = end
		if err := publishReceipt(filepath.Join(dir, fmt.Sprintf("ready-%d", end)), rec); err != nil {
			t.Fatal(err)
		}
		if err := live.claim(cfg, a, 2); err != nil {
			t.Fatal(err)
		}
		if a.relations[2].tracked != (end == 120) {
			t.Fatalf("wrong handoff at %d", end)
		}
	}
}
