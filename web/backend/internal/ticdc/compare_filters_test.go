// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestCompareFiltersPersistForEveryCaptureMode(t *testing.T) {
	for _, mode := range []string{"", CaptureModeSnapshot, CaptureModeWatermark} {
		t.Run("mode="+mode, func(t *testing.T) {
			s := newTestStore(t)
			task := newTestTask("filtered")
			task.CaptureMode = mode
			created, err := s.create(task)
			if err != nil {
				t.Fatal(err)
			}
			r := newRunner(s, "/bin/true")
			filters := map[string][]CompareFilter{"db.t": {{Column: "status", Op: "eq", Values: []string{"active"}}, {Column: "created", Op: "between", Values: []string{"2026-10-01", "2026-11-01"}}}}
			updated, err := r.updateCompareSchedule(created.ID, CompareScheduleConfig{CompareFilters: &filters})
			if err != nil || !reflect.DeepEqual(updated.CompareFilters, filters) {
				t.Fatalf("filters: %+v, %v", updated.CompareFilters, err)
			}
			cmds, err := r.compareCommands(updated, "table", CompareScopeQuick)
			if err != nil || len(cmds) != 1 {
				t.Fatalf("commands: %v %v", cmds, err)
			}
			args := strings.Join(cmds[0].Args, " ")
			if !strings.Contains(args, "--compare-filters") || strings.Contains(args, "--scope keys") || strings.Contains(args, "source watermark") {
				t.Fatalf("filtered scan: %s", args)
			}
			if err := s.update(created.ID, func(current *Task) error { current.CompareFilters["db.t"][0].Values[0] = "changed"; return nil }); err != nil {
				t.Fatal(err)
			}
			if filters["db.t"][0].Values[0] != "active" {
				t.Fatal("saved filters alias request values")
			}
		})
	}
}

func TestCompareFilterValidation(t *testing.T) {
	task := newTestTask("filters")
	for _, filters := range []map[string][]CompareFilter{
		{"unknown": {{Column: "id", Op: "eq", Values: []string{"1"}}}},
		{"db.t": {{Column: "id", Op: "eq"}}},
		{"db.t": {{Column: "id", Op: "eq OR 1=1", Values: []string{"1"}}}},
		{"db.t": {{Column: "id", Op: "between", Values: []string{"1"}}}},
	} {
		if err := validateCompareFilters(task, filters); err == nil {
			t.Fatalf("accepted invalid filters: %+v", filters)
		}
		task.CompareFilters = filters
		if err := validateTask(&task); err == nil {
			t.Fatalf("task accepted invalid filters: %+v", filters)
		}
	}
}

func TestTableRepairUsesFrozenFiltersAndVerifiesWrites(t *testing.T) {
	s := newTestStore(t)
	task := newTestTask("frozen_filters")
	task.Objects = append(task.Objects[:1], Object{Source: "db.other_table", Kind: "table", TargetSchema: "dst", TargetTable: "other_table", Key: []string{"id"}})
	task.CompareFilters = map[string][]CompareFilter{
		"db.t":           {{Column: "status", Op: "eq", Values: []string{"active"}}},
		"db.other_table": {{Column: "id", Op: "ge", Values: []string{"10"}}},
	}
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	argsFile := filepath.Join(t.TempDir(), "args")
	t.Setenv("FILTER_TEST_ARGS", argsFile)
	binary := filepath.Join(t.TempDir(), "cdc")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\" >> \"$FILTER_TEST_ARGS\"\necho 'db.t: equal, 1 rows'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, binary)
	if err := r.compareSelected(created.ID, []CompareObjectRef{{Source: "db.t", Kind: "table"}}); err != nil {
		t.Fatal(err)
	}
	wait := func(state string) Task {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			current, _ := s.get(created.ID)
			if current.Compare == state {
				return current
			}
			time.Sleep(10 * time.Millisecond)
		}
		current, _ := s.get(created.ID)
		t.Fatalf("wanted %s: %+v", state, current)
		return Task{}
	}
	compared := wait("equal")
	if len(compared.LastCompareSelection.Filters) != 1 || len(compared.CompareFilters) != 2 {
		t.Fatal("selected comparison must freeze only selected filters and preserve saved filters")
	}
	if compared.LastFullComparedAt != "" {
		t.Fatal("filtered compare counted as an unfiltered baseline")
	}
	if err := s.update(created.ID, func(current *Task) error {
		current.Compare, current.State = "different", "stopped"
		current.CompareFilters = map[string][]CompareFilter{"db.t": {{Column: "id", Op: "ge", Values: []string{"100"}}}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.repair(created.ID); err != nil {
		t.Fatal(err)
	}
	repaired := wait("repaired")
	if repaired.LastCompareTrigger != "repair" {
		t.Fatal("repair result lost")
	}
	if len(repaired.LastCompareObjects) != 1 || repaired.LastCompareObjects[0].Source != "db.t" {
		t.Fatal("repair included an unselected object")
	}
	data, err := os.ReadFile(s.path(created.ID, "compare-filters-table.json"))
	if err != nil {
		t.Fatal(err)
	}
	var filters map[string][]CompareFilter
	if err := json.Unmarshal(data, &filters); err != nil {
		t.Fatal(err)
	}
	if filters["db.t"][0].Column != "status" {
		t.Fatalf("repair changed predicates: %s", data)
	}
	args, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(args), "sync-cmp") != 2 || !strings.Contains(string(args), "--fix") || strings.Contains(string(args), "--skip-repair-verification") {
		t.Fatalf("unexpected comparison or repair args: %s", args)
	}
}
