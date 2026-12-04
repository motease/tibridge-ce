// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package oraclelogminer

import (
	"fmt"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// The types below wrap ErrExternalSourceFeed (or, for LogOverwritten, a plain
// error) so their errors.Is identity is preserved, while reporting a distinct
// disposition that lets externalsource.Classify tell the feed sub-kinds apart.
// They follow the SchemaChangeError shape: Error, Unwrap, and Cause.

// PositionLost is a redo gap: the redo for a mined SCN is no longer available
// in online or archived logs, so the capture cannot advance without restoring
// the missing log.
type PositionLost struct{ err error }

func (e *PositionLost) Error() string                           { return e.err.Error() }
func (e *PositionLost) Unwrap() error                           { return e.err }
func (e *PositionLost) Cause() error                            { return e.err }
func (e *PositionLost) Disposition() externalsource.Disposition { return externalsource.RepairRequired }

// Undecodable is a change of a tracked table that LogMiner cannot decode.
type Undecodable struct{ err error }

func (e *Undecodable) Error() string                           { return e.err.Error() }
func (e *Undecodable) Unwrap() error                           { return e.err }
func (e *Undecodable) Cause() error                            { return e.err }
func (e *Undecodable) Disposition() externalsource.Disposition { return externalsource.RepairRequired }

// MaxTxnRowsExceeded is a transaction that changed more rows than the
// configured hard cap allows.
type MaxTxnRowsExceeded struct{ err error }

func (e *MaxTxnRowsExceeded) Error() string                           { return e.err.Error() }
func (e *MaxTxnRowsExceeded) Unwrap() error                           { return e.err }
func (e *MaxTxnRowsExceeded) Cause() error                            { return e.err }
func (e *MaxTxnRowsExceeded) Disposition() externalsource.Disposition { return externalsource.Fatal }

// SnapshotTooOld is a snapshot whose SCN is no longer readable.
type SnapshotTooOld struct{ err error }

func (e *SnapshotTooOld) Error() string { return e.err.Error() }
func (e *SnapshotTooOld) Unwrap() error { return e.err }
func (e *SnapshotTooOld) Cause() error  { return e.err }
func (e *SnapshotTooOld) Disposition() externalsource.Disposition {
	return externalsource.RepairRequired
}

// RedoUnavailable is a redo log required by the checkpoint that cannot be
// opened on the database server.
type RedoUnavailable struct{ err error }

func (e *RedoUnavailable) Error() string { return e.err.Error() }
func (e *RedoUnavailable) Unwrap() error { return e.err }
func (e *RedoUnavailable) Cause() error  { return e.err }
func (e *RedoUnavailable) Disposition() externalsource.Disposition {
	return externalsource.RepairRequired
}

// LogOverwritten is an online redo log that was written again while LogMiner
// mined it. It unwraps to a plain error, not ErrExternalSourceFeed, so it is a
// clean restart rather than a repairable feed failure.
type LogOverwritten struct{ err error }

func (e *LogOverwritten) Error() string { return e.err.Error() }
func (e *LogOverwritten) Unwrap() error { return e.err }
func (e *LogOverwritten) Cause() error  { return e.err }
func (e *LogOverwritten) Disposition() externalsource.Disposition {
	return externalsource.RestartFromCheckpoint
}

func errPositionLost(msg string) error {
	return &PositionLost{err: errors.ErrExternalSourceFeed.GenWithStackByArgs(msg)}
}

func errUndecodable(msg string) error {
	return &Undecodable{err: errors.ErrExternalSourceFeed.GenWithStackByArgs(msg)}
}

// NewUndecodable is the failure of a consumer that cannot read again the
// tables of a change LogMiner could not decode, as the capture fails itself
// without Config.SkipUndecoded.
func NewUndecodable(msg string) error { return errUndecodable(msg) }

func errMaxTxnRows(xid string, max int) error {
	return &MaxTxnRowsExceeded{err: errors.ErrExternalSourceFeed.GenWithStackByArgs(
		fmt.Sprintf("transaction %s changes more than %d tracked rows", xid, max))}
}

// windowReadFailure must never enter a View skip/repair path. Recovery replays
// from the durable checkpoint, or stops after repeated timeouts at the floor.
type windowReadFailure struct {
	err       error
	exhausted bool
}

func (e *windowReadFailure) Error() string {
	if e.exhausted {
		return "source read repeatedly timed out at the minimum capture window; checkpoint retained: " + e.err.Error()
	}
	return e.err.Error()
}
func (e *windowReadFailure) Unwrap() error { return e.err }
func (e *windowReadFailure) Cause() error  { return e.err }
func (e *windowReadFailure) Disposition() externalsource.Disposition {
	if e.exhausted {
		return externalsource.Fatal
	}
	return externalsource.RestartFromCheckpoint
}

// snapshotReadFailure is a failure of the snapshot read of an object, before
// the capture has a baseline to skip ahead from: it says nothing of a change
// the capture is at, so it never enters the View skip path.
type snapshotReadFailure struct{ err error }

func (e *snapshotReadFailure) Error() string { return e.err.Error() }
func (e *snapshotReadFailure) Unwrap() error { return e.err }
func (e *snapshotReadFailure) Cause() error  { return e.err }

// A snapshot cannot reuse batch ordinals already acknowledged at this SCN.
// The marker also stops the process supervisor from retrying this checkpoint.
func errSnapshotBatches(scn uint64) error {
	return externalsource.RecoveryRequired(errors.ErrExternalSourceFeed.GenWithStackByArgs(
		fmt.Sprintf("snapshot at SCN %d needs too many batches; checkpoint retained; snapshot sequence capacity requires recovery", scn)))
}
