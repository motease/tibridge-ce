// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
)

type proofEvents chan *replication.BinlogEvent

func (events proofEvents) GetEvent(ctx context.Context) (*replication.BinlogEvent, error) {
	select {
	case event := <-events:
		return event, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestBinlogProofTimeoutTracksContent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const idle = 30 * time.Second
		events := make(proofEvents, 1)
		ctx, stream, stop := withBinlogProofProgress(t.Context(), events, idle)
		defer stop()

		send := func(kind replication.EventType, pos uint32) {
			t.Helper()
			h := &replication.EventHeader{EventType: kind, LogPos: pos}
			if kind == replication.ROTATE_EVENT {
				h.Flags = replication.LOG_EVENT_ARTIFICIAL_F
			}
			events <- &replication.BinlogEvent{Header: h}
			if _, err := stream.GetEvent(ctx); err != nil {
				t.Fatalf("event %s at %d: %v", kind, pos, err)
			}
		}
		for i := uint32(1); i <= 5; i++ {
			time.Sleep(idle / 2)
			send(replication.WRITE_ROWS_EVENTv2, i*1024)
		}
		time.Sleep(idle / 2)
		send(replication.XID_EVENT, 0) // A physical end at exactly 4 GiB.
		lastData := time.Now()
		time.Sleep(10 * time.Second)
		send(replication.HEARTBEAT_EVENT, 5120)
		send(replication.HEARTBEAT_LOG_EVENT_V2, 5120)
		send(replication.ROTATE_EVENT, 0)
		if _, err := stream.GetEvent(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("stalled proof: got %v, want deadline exceeded", err)
		}
		if elapsed := time.Since(lastData); elapsed != idle {
			t.Fatalf("idle after last physical event: got %v, want %v", elapsed, idle)
		}
	})
}

func TestBinlogProofRespectsParentDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		parent, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		ctx, stream, stop := withBinlogProofProgress(parent, make(proofEvents), time.Minute)
		defer stop()
		if _, err := stream.GetEvent(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second {
			t.Fatalf("parent deadline: elapsed %v, err %v", time.Since(start), err)
		}
	})
}
