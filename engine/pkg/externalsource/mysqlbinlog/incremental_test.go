// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"github.com/go-mysql-org/go-mysql/replication"
	"testing"
	"time"
)

func TestBinlogTimeBoundary(t *testing.T) {
	gtid := func(commit uint64, pos uint32) *replication.BinlogEvent {
		return &replication.BinlogEvent{Header: &replication.EventHeader{Timestamp: 1, LogPos: pos, EventSize: 40}, Event: &replication.GTIDEvent{ImmediateCommitTimestamp: commit}}
	}
	rotate := &replication.BinlogEvent{Header: &replication.EventHeader{}, Event: &replication.RotateEvent{NextLogName: []byte("b.2")}}
	end := &replication.BinlogEvent{Header: &replication.EventHeader{LogPos: 220}, Event: &replication.XIDEvent{}}
	for _, tc := range []struct {
		at     int64
		second uint64
		pos    uint32
	}{
		{100, 200, 0},   // no retained predecessor
		{101, 0, 0},     // statement timestamps cannot prove commit time
		{200, 200, 120}, // include the transaction exactly on the requested timestamp
		{201, 200, 220}, // known predecessor at the captured high water
	} {
		events := make(proofEvents, 4)
		events <- gtid(100, 160)
		events <- rotate
		events <- gtid(tc.second, 160)
		events <- end
		file, pos, err := binlogTimeBoundary(t.Context(), events, "b.1", "b.2", 220, time.UnixMicro(tc.at))
		if (err == nil) != (tc.pos != 0) || pos != tc.pos || err == nil && file != "b.2" {
			t.Fatalf("at=%d, %s:%d, err=%v", tc.at, file, pos, err)
		}
	}
	if transactionBoundaryEvent("Write_rows") || transactionBoundaryEvent("Xid") || !transactionBoundaryEvent("Anonymous_Gtid") {
		t.Fatal("invalid transaction boundary")
	}
}
