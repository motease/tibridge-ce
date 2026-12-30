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

// TenSafe modified this file for TiBridge Community Edition.

package app

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"net"
	"os"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/fsutil"
	"github.com/sijms/go-ora/v2/network"
)

// ObjectFailureClassifier preserves package-owned error codes at the
// initialization boundary without asking callers to parse error messages.
type ObjectFailureClassifier interface {
	ObjectFailureCode(error) string
}

// ObjectCapturePreparer checks an extension's static capture policy without
// loading mutable stream state, such as all rows of an existing target.
type ObjectCapturePreparer interface {
	PrepareObjectCapture(context.Context, *Env) error
}

func classifyObjectFailure(ext Extension, obj *isolatedObject, stage string, err error) {
	objectFailed(obj, stage, err)
	if classifier, ok := ext.(ObjectFailureClassifier); ok {
		if code := classifier.ObjectFailureCode(err); code != "" {
			obj.Code = code
		}
	}
}

// prepareIsolatedObject runs the existing safety checks on one mapping rule,
// before that rule is admitted to any streaming cohort. It never relaxes a
// key proof or writes source data; failed compilation cannot create a target.
func prepareIsolatedObject(ctx context.Context, o *Options, ext Extension, mapping *externalsource.MappingConfig, r externalsource.TableRule, target *sql.DB, hasCheckpoint bool) (string, error) {
	one := *mapping
	one.Tables = []externalsource.TableRule{r}
	router, err := externalsource.NewRouter(&one)
	if err != nil {
		return "mapping", err
	}
	source, err := o.Oracle.Open(o.Oracle.Service)
	if err != nil {
		return "catalog", err
	}
	defer source.Close()
	var refiner ExactNumberTargetColumnRefiner
	if candidate, ok := ext.(ExactNumberTargetColumnRefiner); ok {
		refiner = candidate
	}
	if batch, ok := ext.(ExactNumberTargetColumnBatchRefiner); ok {
		if err = batch.PrepareTargetColumns(ctx, o, source, one.Tables); err != nil {
			return "compile", err
		}
		defer batch.FinishTargetColumns()
	}
	objects, err := oracleCutObjects(ctx, source, o.Oracle.PDB, &one, o.BaseTablesOnly, false)
	if err != nil {
		return "catalog", err
	}
	if err = refuseCutKeys(ctx, o.target(), target, objects, &one, router, newTableSource(o, target), false); err != nil {
		return "key", err
	}
	if (o.CreateTargetTables || o.BaseTablesOnly) && !hasCheckpoint {
		if err = createTargetTables(ctx, target, source, o.Oracle.PDB, &one, router, o, refiner); err != nil {
			return "target", err
		}
	}
	rule, ok, err := router.Resolve(r.Source)
	if err != nil {
		return "mapping", err
	}
	if !ok {
		return "mapping", isolationError("cannot resolve object " + r.Source)
	}
	table, err := newTableSource(o, target).Get(ctx, rule.TargetSchema, rule.TargetTable)
	if err != nil {
		return "target", err
	}
	if table == nil {
		return "target", isolationError("missing destination for " + r.Source)
	}
	if err = rule.ValidateTargetContext(ctx, table); err != nil {
		return "target", err
	}
	env := &Env{Options: o, Oracle: source, Target: target, Mapping: &one, Router: router, NewCapture: !hasCheckpoint}
	if preparer, ok := ext.(ObjectCapturePreparer); ok {
		if err = preparer.PrepareObjectCapture(ctx, env); err != nil {
			return "setup", err
		}
	} else {
		capture, err := ext.Setup(ctx, env)
		if err != nil {
			return "setup", err
		}
		if capture.Close != nil {
			capture.Close()
		}
	}
	var row int
	readErr := target.QueryRowContext(ctx, o.target().firstRow(o.target().quote(rule.TargetSchema, rule.TargetTable))).Scan(&row)
	if readErr != nil && readErr != sql.ErrNoRows {
		return "target", errors.WrapError(errors.ErrExternalSourceTargetTable, readErr, "read object target")
	}
	// Only test emptiness here. Truncation, when explicitly requested, belongs
	// to the child's own snapshot preparation after its ledger is durable.
	if !hasCheckpoint && o.SnapshotMode == SnapshotAuto {
		if err = emptySnapshotTargets(ctx, SnapshotAuto, o.target(), target, &one, "oracle applier"); err != nil {
			return "snapshot", err
		}
	}
	return "", nil
}

func runIsolationWorker(ctx context.Context, o *Options, ext Extension) error {
	lock, err := fsutil.NewFileLock(o.MappingFile + ".worker.lock")
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "open object worker lock")
	}
	defer lock.Close()
	if err = lock.Lock(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "lock object worker")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// a worker its coordinator lost exits, even held, as a stopped one does
	ended := make(chan struct{})
	defer close(ended)
	go ExitIfStuck(ctx, ended)
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if os.Getppid() != o.ObjectWorkerParent {
					cancel()
					return
				}
			}
		}
	}()
	if o.ObjectStateFile != "" && os.Getenv("TIBRIDGE_JOIN_ROOT") != "" {
		o.detachedJoins, err = readDetachedJoins(o.ObjectStateFile)
		if err != nil {
			return err
		}
	}
	return Run(ctx, o, ext)
}

// targetConnectionLost reports whether a read of the target failed because
// its connection broke or timed out, or because a TiDB target could not
// reach its PD or TiKV in time, which a later read may not.
func targetConnectionLost(err error) bool {
	var netErr net.Error
	if errors.As(err, &netErr) || errors.Is(err, driver.ErrBadConn) || errors.Is(err, mysql.ErrInvalidConn) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var target *mysql.MySQLError
	if errors.As(err, &target) {
		switch target.Number {
		// PD server timeout, TiKV server timeout, TiKV server busy, resolve
		// lock timeout, region unavailable
		case 9001, 9002, 9003, 9004, 9005:
			return true
		}
	}
	return false
}

// Object failures are distinct from losing a shared source/target connection
// or capture login. The latter retain the existing task-level error semantics.
func sharedObjectDependencyError(err error) bool {
	var netErr net.Error
	if errors.As(err, &netErr) || errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var oracle *network.OracleError
	if errors.As(err, &oracle) {
		switch oracle.ErrCode {
		case 1017, 1045, 28000, 28001, 1033, 1034, 1089, 1090, 3113, 3114, 3135, 12170, 12514, 12541, 12545:
			return true
		}
	}
	var target *mysql.MySQLError
	if errors.As(err, &target) {
		switch target.Number {
		case 1045, 2002, 2003, 2006, 2013:
			return true
		}
	}
	return false
}
