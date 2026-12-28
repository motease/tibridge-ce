// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
)

// Outside a write barrier, limit time without binlog content, not the time
// required to verify a whole file. The caller's own deadline still applies.
func withBinlogProofProgress(parent context.Context, src BinlogEventReader, idle time.Duration) (context.Context, BinlogEventReader, func()) {
	ctx, cancel := context.WithCancelCause(parent)
	idle = proofTimeout(idle)
	timer := time.AfterFunc(idle, func() { cancel(context.DeadlineExceeded) })
	return ctx, &proofProgressReader{src, timer, idle}, func() {
		timer.Stop()
		cancel(context.Canceled)
	}
}

type proofProgressReader struct {
	source BinlogEventReader
	timer  *time.Timer
	idle   time.Duration
}

func (r *proofProgressReader) GetEvent(ctx context.Context) (*replication.BinlogEvent, error) {
	event, err := r.source.GetEvent(ctx)
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	if err == nil && event != nil && event.Header != nil && !syntheticRotate(event.Header) {
		switch event.Header.EventType {
		case replication.HEARTBEAT_EVENT, replication.HEARTBEAT_LOG_EVENT_V2:
		default:
			// The consumer checks event size, continuity and checksum before
			// asking for more. Heartbeats and the initial rotate add no bytes.
			r.timer.Reset(r.idle)
		}
	}
	return event, err
}
