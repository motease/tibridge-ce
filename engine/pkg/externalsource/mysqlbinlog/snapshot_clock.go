// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// ClockSnapshotFactory runs before the first snapshot marker or row. The
// borrowed window pins the same data and native time as every initial reader;
// it must not be closed or used concurrently with those readers. The owner
// proves native View admission and persists its policy before returning.
// Recovering copies need explicit reconciliation, never a reset of time state.
type ClockSnapshotFactory func(context.Context, *ReadWindow, externalsource.Checkpoint, bool) (*ClockSnapshotLifecycle, error)

// ClockSnapshotLifecycle keeps target metadata/journal ownership beyond reader
// release. Complete runs only after the exact streaming completion is durable,
// before any spooled CDC is published. Close also runs after partial preparation
// or failure; both callbacks are required. Close must be idempotent.
type ClockSnapshotLifecycle struct {
	// Reconcile replaces ordinary copy when an existing clock policy survives
	// an expired initial read. It uses the current frozen reader and must commit
	// all targets before returning. The source still owns marker/completion.
	Reconcile func(context.Context, *sql.Conn, externalsource.Position) error
	Complete  func(context.Context, externalsource.Checkpoint) error
	Close     func()
}
