// Copyright 2026 TenSafe, Inc.
package ticdc

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReverseInternalTables(t *testing.T) {
	r := nativeBootstrapTestTask()
	f := Task{ID: "forward", Engine: "postgres", TargetEngine: "tidb", Source: r.Target, Target: r.Source, LastStartedAt: "started", State: "stopped", Objects: []Object{
		{Kind: "table", Source: "sales.public.orders", TargetSchema: "sales", TargetTable: "orders"},
		{Kind: "table", Source: "sales.public.EXTERNAL_SOURCE_CHECKPOINT", TargetSchema: "sales", TargetTable: "meta"},
	}}
	r.ReverseOf, r.ReverseGeneration = f.ID, reverseGeneration(f)
	if err := validateReverse(r, f); err != nil {
		t.Fatal(err)
	}
	f.Objects[1].Source = "sales.public.external_source_checkpoint_log"
	if validateReverse(r, f) == nil {
		t.Fatal("business table silently excluded")
	}
	f.Objects[1].TargetTable = "external_source_checkpoint"
	if validateReverse(r, f) == nil {
		t.Fatal("target rename made a business table optional")
	}
	f.Objects[1].Source = "sales.public.external_source_checkpoint"
	r.Objects = append(r.Objects, Object{Kind: "table", Source: "sales.external_source_checkpoint", TargetSchema: "public", TargetTable: "external_source_checkpoint"})
	if err := validateReverse(r, f); err != nil {
		t.Fatal(err)
	}
	r.Objects = nil
	if validateReverse(r, f) == nil {
		t.Fatal("accepted empty reverse")
	}
}

func TestIncrementalPolicy(t *testing.T) {
	task := nativeBootstrapTestTask()
	if supportsProtectedSQL(task) {
		t.Fatal("changed snapshot")
	}
	task.Incremental = &IncrementalStart{Mode: "current"}
	for _, name := range []string{"mysql", "tidb", "postgres", "mssql", "oracle"} {
		task.TargetEngine = name
		if supportsProtectedSQL(task) != (name != "mysql" && name != "tidb") {
			t.Fatal(name)
		}
	}
	task.TargetEngine = "postgres"
	for _, active := range []bool{true, false} {
		s := nativeState{ProtectedSQL: active}
		u := s.bootstrapSinkURL(task, "test")
		if u == nil || !matchingIncrementalPolicy(u, active) || matchingIncrementalPolicy(u, !active) {
			t.Fatal("policy missing or inherited by old feed")
		}
		if active {
			u.RawQuery += "&tibridge-incremental=true"
			if matchingIncrementalPolicy(u, active) {
				t.Fatal("ambiguous policy")
			}
		}
	}
}

func TestIncrementalPreflightRetention(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/pd/api/v1/gc/safepoint" || r.Method != "GET" {
			t.Error(r.Method, r.URL.Path)
		}
		fmt.Fprint(w, `{"gc_safe_point":471491748002005009}`)
	}))
	defer srv.Close()
	for _, n := range []uint64{471491748002005008, 471491748002005009, 471491748002005010} {
		if (checkTiDBRetention(context.Background(), srv.URL, n) == nil) != (n > 471491748002005009) {
			t.Fatal(n)
		}
	}
}
