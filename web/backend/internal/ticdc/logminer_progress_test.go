// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"testing"
	"time"
)

func TestLogMinerProgressEvidence(t *testing.T) {
	lines := []string{
		"[2026/12/29 09:48:20.000 +08:00] oracle logminer capture started [startSCN=105187464]",
		"[2026/12/29 09:48:21.000 +08:00] oracle logminer waiting for first safe SCN [nextSCN=105187464]",
		"[2026/12/29 09:48:25.000 +08:00] oracle logminer first safe SCN available [waitForSafeSCN=4s]",
		"[2026/12/29 09:48:55.000 +08:00] oracle logminer executes contents query [startSCN=105187464] [endSCN=105218227]",
		"[2026/12/29 09:49:34.495 +08:00] oracle capture window completed [startSCN=105187464] [endSCN=105218227] [rows=310593] [readTime=14.68s] [consumeTime=24.03s] [openTransactions=2] [safeSCN=105218227]",
		"[2026/12/29 09:49:35.000 +08:00] external source applier progress [lastSinkLatency=2ms] [inflightTxns=3] [backlogRows=0]",
	}
	ck := []Checkpoint{{Kind: "table", PositionFile: "scn", PositionOffset: 105187464, CommitSeq: 105218227<<16 | 65535}}
	now := time.Date(2026, 12, 29, 1, 48, 22, 0, time.UTC)
	p := latestLogMinerProgress(lines[:2], nil, true, now)
	if p == nil || p.WaitSeconds == nil || *p.WaitSeconds != 1 || p.ConsumeSeconds != nil || p.DurableSCN != "" {
		t.Fatalf("waiting: %+v", p)
	}
	p = latestLogMinerProgress(lines, ck, true, now)
	if p == nil || *p.Rows != 310593 || *p.ReadSeconds != 14.68 || *p.ConsumeSeconds != 24.03 || *p.WaitSeconds != 4 ||
		*p.SinkSeconds != 0.002 || *p.OpenTxns != 2 || *p.InflightTxns != 3 || *p.BacklogRows != 0 ||
		p.DurableSCN != "105218227" || p.RestartSCN != "105187464" || *p.RemainingSCNs != 0 {
		t.Fatalf("completed: %+v", p)
	}
	ck[0].CommitSeq--
	p = latestLogMinerProgress(lines, ck, true, now)
	if *p.RemainingSCNs != 1 {
		t.Fatal("partial SCN treated as complete")
	}
	if got := latestLogMinerProgress(append(lines, workerLaunchMarker), ck, true, now); got != nil {
		t.Fatalf("previous run: %+v", got)
	}
	if got := latestLogMinerProgress(lines[3:], nil, false, now); got.WaitSeconds != nil || got.RemainingSCNs != nil {
		t.Fatalf("missing metrics inferred: %+v", got)
	}
}
