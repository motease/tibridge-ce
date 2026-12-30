// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mssqlcdc

import (
	"github.com/pingcap/ticdc/pkg/externalsource"
	"testing"
)

func TestLiveJoinWindow(t *testing.T) {
	a, b := &Table{CaptureInstance: "a"}, &Table{CaptureInstance: "b"}
	from, to := LSN{9: 1}, LSN{9: 8}
	r := externalsource.JoinReceipt{Instance: "b", Position: StreamPosition("fork", to)}
	cfg := Config{DatabaseID: "fork", Tables: []*Table{a, b}, LiveJoin: &externalsource.TableJoin{Replay: []externalsource.JoinReceipt{r}}}
	if err := cfg.restoreJoined(from); err != nil {
		t.Fatal(err)
	}
	if cfg.joinFrom(a, from) != from || cfg.joinFrom(b, from) != to || cfg.joinFrom(b, to.Next()) != to.Next() {
		t.Fatal("incorrect per-table boundary")
	}
	cfg.DatabaseID = "other"
	if cfg.restoreJoined(from) == nil {
		t.Fatal("wrong database accepted")
	}
	cfg.DatabaseID = "fork"
	b.CaptureInstance = "replaced"
	if cfg.restoreJoined(from) == nil {
		t.Fatal("replaced capture accepted")
	}
}
