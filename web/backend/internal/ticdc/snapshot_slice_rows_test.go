// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func newSliceRowsTask(id string) Task {
	task := newWatermarkTask(id)
	task.Engine, task.Source.Service = "oracle", "XE"
	task.Objects[0].Source = "APP.T"
	task.SnapshotConcurrency = 4
	return task
}

func fakeSliceRowsCDC(t *testing.T, help string) string {
	t.Helper()
	fake := filepath.Join(t.TempDir(), "cdc")
	if err := os.WriteFile(fake, []byte("#!/bin/sh\necho '"+help+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return fake
}

func TestSnapshotSliceRowsArgs(t *testing.T) {
	s := newTestStore(t)
	created, err := s.create(newSliceRowsTask("wm_slice_rows"))
	if err != nil {
		t.Fatal(err)
	}
	supported := newRunner(s, fakeSliceRowsCDC(t, "  -snapshot-slice-rows int"))
	cmd, err := supported.command(created, "table", "sync")
	if err != nil {
		t.Fatal(err)
	}
	if args := strings.Join(cmd.Args, " "); strings.Contains(args, "--snapshot-slice-rows") || !strings.Contains(args, "--snapshot-concurrency 4") {
		t.Fatalf("an unset page size is passed: %s", args)
	}
	for _, rows := range []int64{0, 500} {
		created.SnapshotSliceRows = &rows
		cmd, err = supported.command(created, "table", "sync")
		if err != nil {
			t.Fatal(err)
		}
		if args := strings.Join(cmd.Args, " "); !strings.Contains(args, "--snapshot-slice-rows "+map[int64]string{0: "0", 500: "500"}[rows]) {
			t.Fatalf("page size %d missing: %s", rows, args)
		}
	}
	// An engine without the flag refuses the task instead of failing at start.
	if _, err := newRunner(s, fakeSliceRowsCDC(t, "  -snapshot-concurrency int")).command(created, "table", "sync"); err == nil || !strings.Contains(err.Error(), "全量每页行数") {
		t.Fatalf("missing flag returned %v", err)
	}
	// A serial snapshot reads no slices: nothing to page.
	created.SnapshotConcurrency = 1
	cmd, err = newRunner(s, fakeSliceRowsCDC(t, "")).command(created, "table", "sync")
	if err != nil {
		t.Fatal(err)
	}
	if args := strings.Join(cmd.Args, " "); strings.Contains(args, "--snapshot-slice-rows") {
		t.Fatalf("serial snapshot got a page size: %s", args)
	}
}

func TestValidateSnapshotSliceRows(t *testing.T) {
	rows := func(n int64) *int64 { return &n }
	ok := newSliceRowsTask("wm_slice_ok")
	ok.SnapshotSliceRows = rows(1000)
	if err := validateTask(&ok); err != nil {
		t.Fatal(err)
	}
	refused := map[string]func(*Task){
		"negative":  func(t *Task) { t.SnapshotSliceRows = rows(-1) },
		"too large": func(t *Task) { t.SnapshotSliceRows = rows(maxSnapshotSliceRows + 1) },
		"postgres": func(t *Task) {
			t.Engine, t.Source.Database, t.SnapshotConcurrency, t.SnapshotSliceRows = "postgres", "app", 1, rows(10)
			t.Objects[0].Source = "app.public.t"
		},
		"log capture": func(t *Task) { t.CaptureMode, t.Objects[0].Watermark, t.SnapshotSliceRows = "", "", rows(10) },
	}
	for name, change := range refused {
		task := newSliceRowsTask("wm_slice_bad")
		change(&task)
		if err := validateTask(&task); err == nil || !strings.Contains(err.Error(), "全量每页行数") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestSnapshotSliceRowsUpdate(t *testing.T) {
	s := newTestStore(t)
	created, err := s.create(newSliceRowsTask("wm_slice_update"))
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/bin/true")
	rows := int64(2000)
	updated, err := r.updateSnapshotSpeed(created.ID, SnapshotSpeedConfig{Speed: created.SnapshotSpeed, SliceRows: &rows})
	if err != nil || updated.SnapshotSliceRows == nil || *updated.SnapshotSliceRows != 2000 || updated.SnapshotConcurrency != 4 {
		t.Fatalf("update = %+v, %v", updated.SnapshotSliceRows, err)
	}
	reset := int64(-1)
	if updated, err = r.updateSnapshotSpeed(created.ID, SnapshotSpeedConfig{Speed: created.SnapshotSpeed, SliceRows: &reset}); err != nil || updated.SnapshotSliceRows != nil {
		t.Fatalf("reset = %+v, %v", updated.SnapshotSliceRows, err)
	}
	tooLarge := int64(maxSnapshotSliceRows + 1)
	if _, err = r.updateSnapshotSpeed(created.ID, SnapshotSpeedConfig{Speed: created.SnapshotSpeed, SliceRows: &tooLarge}); err == nil {
		t.Fatal("an out of range page size was saved")
	}
}
