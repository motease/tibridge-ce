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

package externalsource

import (
	"github.com/go-sql-driver/mysql"
	perrors "github.com/pingcap/errors"
	"github.com/pingcap/ticdc/pkg/errors"
)

// Disposition is how a pipeline failure should be handled. It turns the
// previous binary "fatal or restart" decision into a typed result, so a
// supervisor can attach a concrete recovery action (and, later, persist it)
// instead of only choosing between giving up and retrying.
type Disposition uint8

const (
	// RetryOperation retries the operation that failed without rebuilding the
	// pipeline: a lost connection, a busy target, a transient redo rewrite.
	RetryOperation Disposition = iota
	// RestartFromCheckpoint rebuilds the pipeline from the durable checkpoint.
	// Nothing needs repair; re-mining from the checkpoint is the correct move.
	RestartFromCheckpoint
	// RepairRequired needs a specific repair before the pipeline can resume:
	// resnapshot after schema drift, restore a missing redo log, retake a
	// snapshot whose SCN expired.
	RepairRequired
	// Quarantine isolates the failing range and keeps running with a recorded
	// gap. It is a deliberate, auditable downgrade, not a silent success.
	Quarantine
	// EquivalentAlreadyApplied means the target already has the effect of the
	// work; nothing further needs to run for it.
	EquivalentAlreadyApplied
	// Fatal cannot be fixed by restarting or repairing: an invalid config, a
	// value the target cannot hold, an unmapped table.
	Fatal
)

// String names the disposition for logs and the durable fault record.
func (d Disposition) String() string {
	switch d {
	case RetryOperation:
		return "retry"
	case RestartFromCheckpoint:
		return "restart"
	case RepairRequired:
		return "repair"
	case Quarantine:
		return "quarantine"
	case EquivalentAlreadyApplied:
		return "already_applied"
	case Fatal:
		return "fatal"
	}
	return "unknown"
}

// Classifier lets a typed source error report its own disposition. Classify
// honors it before the sentinel-based fallback, so the typed Oracle feed
// sub-kinds (position lost, undecodable redo, and so on) are distinguishable
// from a bare ErrExternalSourceFeed.
type Classifier interface{ Disposition() Disposition }

// RecoveryRequired preserves the underlying error code, but distinguishes a
// broken persisted invariant from a retryable checkpoint database operation.
// The stable marker also survives the CLI boundary to the process supervisor.
func RecoveryRequired(err error) error { return &recoveryRequired{err: err} }

type recoveryRequired struct{ err error }

func (e *recoveryRequired) Error() string            { return "[manual_recovery_required] " + e.err.Error() }
func (e *recoveryRequired) Unwrap() error            { return e.err }
func (e *recoveryRequired) Cause() error             { return e.err }
func (e *recoveryRequired) Disposition() Disposition { return RepairRequired }

// fatalErrors are deterministic failures that restarting cannot fix. Every
// other error, such as a lost source or target connection, restarts the
// pipeline from the durable checkpoint.
var fatalErrors = []*perrors.Error{
	errors.ErrExternalSourceInvalidConfig,
	errors.ErrExternalSourceUnmappedTable,
	errors.ErrExternalSourceSchemaDrift,
	errors.ErrExternalSourceObjectMissing,
	errors.ErrExternalSourceConvertValue,
	errors.ErrExternalSourceTargetTable,
	errors.ErrExternalSourceFeed,
	errors.ErrExternalSourceIncarnation,
}

// fatalTargetErrors are the errors of TiDB that the same rows meet again
// after a restart: a row that the target cannot hold as it is.
var fatalTargetErrors = map[uint16]string{
	1118: "row size too large",
	1264: "out of range value",
	1292: "incorrect value",
	1366: "incorrect value",
	1406: "data too long",
	3140: "invalid JSON text",
	8025: "entry too large (txn-entry-size-limit)",
}

// Classify returns the disposition of err. Order matters: a typed error's own
// disposition wins over the sentinel it wraps, so the supervisor can tell a
// position-lost failure from a corrupt-redo failure even though both unwrap to
// ErrExternalSourceFeed.
func Classify(err error) Disposition {
	if err == nil {
		return RetryOperation
	}
	if errors.Is(err, errors.ErrExternalSourcePrecisionLoss) {
		return Fatal
	}
	var c Classifier
	if errors.As(err, &c) {
		return c.Disposition()
	}
	switch {
	case errors.Is(err, errors.ErrExternalSourceInvalidConfig),
		errors.Is(err, errors.ErrSQLTargetInvalidConfig),
		errors.Is(err, errors.ErrExternalSourceUnmappedTable),
		errors.Is(err, errors.ErrExternalSourceConvertValue):
		return Fatal
	case errors.Is(err, errors.ErrExternalSourceSchemaDrift),
		errors.Is(err, errors.ErrExternalSourceObjectMissing),
		errors.Is(err, errors.ErrExternalSourceIncarnation),
		errors.Is(err, errors.ErrExternalSourceTargetTable),
		errors.Is(err, errors.ErrExternalSourceFeed):
		return RepairRequired
	case errors.Is(err, errors.ErrExternalSourceHandedOver):
		return EquivalentAlreadyApplied
	}
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		if _, fatal := fatalTargetErrors[me.Number]; fatal {
			return Fatal
		}
	}
	return RetryOperation
}

// IsFatal reports whether err must stop the applier instead of restarting it.
// It is kept as a thin wrapper over Classify for existing callers.
func IsFatal(err error) bool { return isFatalDisposition(Classify(err)) }

// isFatalDisposition reports whether a disposition stops the restart loop
// (subject to the caller's RetryFatal override).
func isFatalDisposition(d Disposition) bool {
	return d == Fatal || d == RepairRequired || d == Quarantine
}
