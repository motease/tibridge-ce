// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"os"
	"slices"
	"testing"
	"time"
)

func TestExternalStartArguments(t *testing.T) {
	for _, tc := range []struct {
		engine, value, slot string
		args                []string
	}{
		{"oracle", "105215470", "", []string{"--start-scn", "105215470", "--oracle-after-scn"}},
		{"postgres", "0/000001ab", "business_1", []string{"--pg-slot", "business_1", "--pg-start-lsn", "0/1AB"}},
		{"mysql", "mysql-bin.000123:45678", "", []string{"--mysql-start-position", "mysql-bin.000123:45678"}},
		{"mssql", "0x00000023000001D80001", "", []string{"--mssql-start-lsn", "00000023000001d80001"}},
	} {
		p, err := nativeExternalPosition(tc.engine, tc.value)
		if err != nil {
			t.Fatal(err)
		}
		task := Task{Engine: tc.engine, Incremental: &IncrementalStart{Mode: "position", Position: tc.value, Slot: tc.slot, Resolved: p}}
		args, err := externalStartArgs(task)
		if err != nil || !slices.Equal(args, append([]string{"--snapshot", "none"}, tc.args...)) {
			t.Errorf("%s args %v, err %v", tc.engine, args, err)
		}
		task.Incremental.Resolved = ""
		if _, err := externalStartArgs(task); err == nil {
			t.Errorf("%s accepted missing resolved position", tc.engine)
		}
	}
}

func TestExternalStartRejectInvalid(t *testing.T) {
	for engine, bad := range map[string][]string{
		"oracle":   {"0", "-1", "281474976710656", "1.5", "1 OR 1=1"},
		"mysql":    {"mysql-bin.1:3", "a:4294967296", "a':4", "../binlog:42", "file:5:9"},
		"mssql":    {"00000000000000000000", "GG001122334455667788", "1122334455"},
		"postgres": {"0/0", "3/F12345678", "1/xyz", "2", "1/FFjunk"},
	} {
		for _, v := range bad {
			if _, err := nativeExternalPosition(engine, v); err == nil {
				t.Errorf("%s accepted %q", engine, v)
			}
		}
	}
	for _, slot := range []string{"", "BadSlot", "a;drop"} {
		if err := validateExternalStart(Task{Engine: "postgres", Incremental: &IncrementalStart{Mode: "current", Slot: slot}}); err == nil {
			t.Errorf("accepted slot %q", slot)
		}
	}
}

func TestExternalStartPGCommit(t *testing.T) {
	data := make([]byte, 16)
	binary.BigEndian.PutUint64(data, 0x123456789abcdef)
	binary.BigEndian.PutUint64(data[8:], 1234567)
	end, at, err := pgCommitBoundary(data)
	if err != nil || end != 0x123456789abcdef || !at.Equal(time.Date(2000, 1, 1, 0, 0, 1, 234567000, time.UTC)) {
		t.Fatalf("end=%X at=%v err=%v", end, at, err)
	}
	if _, _, err := pgCommitBoundary(data[:15]); err == nil {
		t.Error("truncated commit accepted")
	}
}

// Opt in with a JSON array of Task objects. No task is created and no
// destination connection is opened. Recheck the pinned preview as at startup.
func TestExternalStartLive(t *testing.T) {
	raw := os.Getenv("TIBRIDGE_INCREMENTAL_LIVE")
	if raw == "" {
		t.Skip("live source checks disabled")
	}
	var tasks []Task
	if err := json.Unmarshal([]byte(raw), &tasks); err != nil || len(tasks) == 0 {
		t.Fatal("TIBRIDGE_INCREMENTAL_LIVE requires a JSON array of tasks")
	}
	r := &runner{cdc: os.Getenv("TIBRIDGE_INCREMENTAL_CDC")}
	for _, task := range tasks {
		if task.Incremental == nil {
			t.Fatal("missing incremental config")
		}
		t.Run(task.Engine+"-"+task.Incremental.Mode, func(t *testing.T) {
			for range 2 {
				if err := r.resolvePoint(context.Background(), task, task.Source); err != nil {
					t.Fatal(redactDBError(err, task.Source.Password))
				}
			}
			args, err := externalStartArgs(task)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("validated %v", args)
		})
	}
}
