//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"strings"
	"testing"
)

func pgOrderTask(id string) Task {
	task := newTestTask(id)
	task.Engine = "postgres"
	task.Source.Database = "db"
	task.Objects = task.Objects[:1]
	task.Objects[0].Source = "db.public.orders"
	return task
}

func TestPGOrderedCommitCommands(t *testing.T) {
	for speed, rows := range map[string]string{"low": "64", "medium": "128", "high": "256"} {
		for _, on := range []bool{false, true} {
			s := newTestStore(t)
			task := pgOrderTask("ordered_" + speed)
			task.SnapshotSpeed, task.PGOrderedCommit = speed, on
			task.SnapshotConcurrency = 2
			if _, err := s.create(task); err != nil {
				t.Fatal(err)
			}
			reloaded, err := newStore(s.dir)
			if err != nil {
				t.Fatal(err)
			}
			saved, ok := reloaded.get(task.ID)
			if !ok || saved.PGOrderedCommit != on {
				t.Fatal("ordered commit did not survive reload")
			}
			r := newRunner(reloaded, "/bin/true")
			for _, op := range []string{"sync", "sync-cmp"} {
				cmd, err := r.command(saved, "table", op)
				if err != nil {
					t.Fatal(err)
				}
				args := " " + strings.Join(cmd.Args, " ") + " "
				if op == "sync-cmp" {
					if strings.Contains(args, "--pg-ordered-commit") || strings.Contains(args, "--txn-split-") {
						t.Fatal(args)
					}
					continue
				}
				expected := rows
				flags := 0
				if on {
					expected = "0"
					flags = 1
				}
				if strings.Count(args, "--txn-split-rows") != 1 || !strings.Contains(args, " --txn-split-rows "+expected+" ") ||
					strings.Count(args, " --pg-ordered-commit ") != flags || strings.Contains(args, " --txn-split-bytes 0 ") != on ||
					strings.Count(args, "--txn-split-bytes") != flags ||
					!strings.Contains(args, " --pg-snapshot-workers 2 ") || !strings.Contains(args, " --pg-consistent-snapshot ") ||
					!strings.Contains(args, "--snapshot-batch-pause") {
					t.Fatal(args)
				}
			}
		}
	}
}

func TestPGOrderedCommitGuards(t *testing.T) {
	task := pgOrderTask("ordered")
	task.PGOrderedCommit = true
	for _, edit := range []func(*Task){
		func(t *Task) { t.Engine = "mysql" }, func(t *Task) { t.TargetEngine = "mysql" },
		func(t *Task) { t.CaptureMode = CaptureModeSnapshot }, func(t *Task) { t.FullSyncOnly = true },
		func(t *Task) { t.CaptureMode = CaptureModeWatermark }, func(t *Task) { t.SchemaRecovery = "follow" },
		func(t *Task) { t.Objects = nil }, func(t *Task) { t.Objects = append(t.Objects, t.Objects[0]) },
	} {
		bad := task
		edit(&bad)
		if err := validateTask(&bad); err == nil || !strings.Contains(err.Error(), "按源端事务顺序提交") {
			t.Fatalf("unexpected validation: %v", err)
		}
	}
	if err := baselineTransition(task, task, baselineEvidence{}); err == nil {
		t.Fatal("ordered baseline imported under a different identity")
	}
	s := newTestStore(t)
	if _, err := s.create(task); err != nil {
		t.Fatal(err)
	}
	legacy := fakeSliceRowsCDC(t, "  -txn-split-rows int\n  -txn-split-bytes int\n    see --pg-ordered-commit")
	r := newRunner(s, legacy)
	if err := r.start(task.ID); err == nil || !strings.Contains(err.Error(), "pg-ordered-commit") {
		t.Fatalf("legacy engine was not rejected early: %v", err)
	}
	if _, err := r.updateRecovery(task.ID, RecoveryConfig{SchemaRecovery: "follow"}); err == nil {
		t.Fatal("incompatible recovery policy accepted")
	}
	supported := fakeSliceRowsCDC(t, "  -pg-ordered-commit\n  -txn-split-rows int\n  -txn-split-bytes int")
	if err := checkPGOrderedCommitEngine(context.Background(), supported); err != nil {
		t.Fatal(err)
	}
}
