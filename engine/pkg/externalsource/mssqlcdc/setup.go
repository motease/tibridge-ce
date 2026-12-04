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

package mssqlcdc

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

// Server describes a source server and database.
type Server struct {
	Version  string
	Edition  string
	Database string
	// DatabaseID is the recovery fork GUID of the database: a restore starts
	// a new fork, whose LSNs order other changes.
	DatabaseID string
	// CDCEnabled reports whether the database has Change Data Capture
	// enabled.
	CDCEnabled bool
}

// CheckServer checks that the server can capture changes: an edition with
// Change Data Capture. It reads the identity of the database.
func CheckServer(ctx context.Context, db *sql.DB) (_ *Server, err error) {
	defer func() { err = ClassifyError(err) }()
	s := &Server{}
	var engineEdition int
	if err := db.QueryRowContext(ctx, `SELECT CONVERT(varchar(128), SERVERPROPERTY('ProductVersion')),
 CONVERT(varchar(128), SERVERPROPERTY('Edition')), CONVERT(int, SERVERPROPERTY('EngineEdition')), DB_NAME(),
 (SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID())`).Scan(
		&s.Version, &s.Edition, &engineEdition, &s.Database, &s.CDCEnabled); err != nil {
		return nil, err
	}
	if err := checkCDCEdition(s.Version, s.Edition, engineEdition); err != nil {
		return nil, err
	}
	if err := db.QueryRowContext(ctx, `SELECT CONVERT(varchar(36), recovery_fork_guid)
 FROM sys.database_recovery_status WHERE database_id = DB_ID()`).Scan(&s.DatabaseID); err != nil {
		return nil, err
	}
	return s, nil
}

// checkCDCEdition rejects versions and editions where enabling CDC cannot
// work. EngineEdition 2 covers Standard and Web; CDC became available to
// them in SQL Server 2016 SP1 (build 13.0.4001).
func checkCDCEdition(version, edition string, engineEdition int) error {
	parts := strings.Split(version, ".")
	if len(parts) < 3 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid SQL Server ProductVersion " + version)
	}
	major, majorErr := strconv.Atoi(parts[0])
	build, buildErr := strconv.Atoi(parts[2])
	if majorErr != nil || buildErr != nil {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid SQL Server ProductVersion " + version)
	}
	if major < 10 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"SQL Server " + version + " predates Change Data Capture; SQL Server 2008 or later is required")
	}
	if engineEdition == 4 || engineEdition == 2 && (major < 13 || major == 13 && build < 4001) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"SQL Server " + version + " " + edition + " has no Change Data Capture; use Enterprise or Developer, or Standard/Web on SQL Server 2016 SP1 or later")
	}
	return nil
}

// EnableDatabase enables Change Data Capture on the database, which needs
// sysadmin; enabled already, it does nothing.
func EnableDatabase(ctx context.Context, db *sql.DB, s *Server) (err error) {
	defer func() { err = ClassifyError(err) }()
	if s.CDCEnabled {
		return nil
	}
	if _, err := db.ExecContext(ctx, "EXEC sys.sp_cdc_enable_db"); err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
			"cannot enable Change Data Capture on database "+s.Database+
				", which needs sysadmin; have a DBA run EXEC sys.sp_cdc_enable_db in it")
	}
	s.CDCEnabled = true
	log.Info("mssql applier enabled Change Data Capture on the database", zap.String("database", s.Database))
	return nil
}

// EnsureCapture binds every table to a CDC capture instance that captures
// all its replicated columns: an existing one, or, with create, a new one it
// creates, which needs db_owner. Without create, the pipeline resumes a
// checkpoint whose instances must still exist: creating one again would
// silently skip the changes since it was dropped. It returns whether it
// created any.
func EnsureCapture(ctx context.Context, db *sql.DB, tables []*Table, create bool) (created bool, err error) {
	return EnsureCaptureNamed(ctx, db, tables, create, "", "", false, false)
}

// EnsureCaptureNamed gives newly created instances an applier-specific name.
// SQL Server permits two capture instances per table. When retireOwned is
// true, the caller has durably archived its target and cleared its checkpoint;
// only an older instance named for this applier may be retired to make room.
// With partial, a resumed table that no instance captures in full is bound to
// the newest one that captures its key and some of its columns: the columns
// ADD added after it was enabled, which the source follows or leaves out.
// beside, when applier is empty, names the instance created next to the one
// instance of a table that does not capture its columns, which another
// reader, such as GoldenGate, may have enabled and still read: the free
// slot takes an instance named for this applier, and the other is left as
// it is.
func EnsureCaptureNamed(ctx context.Context, db *sql.DB, tables []*Table, create bool, applier, beside string, retireOwned, partial bool) (created bool, err error) {
	defer func() { err = ClassifyError(err) }()
	if retireOwned && applier == "" {
		return false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("retiring CDC needs an applier name")
	}
	for _, t := range tables {
		instances, err := captureInstances(ctx, db, t.ObjectID)
		if err != nil {
			return created, err
		}
		if t.CaptureInstance = matchInstance(t, instances); t.CaptureInstance != "" {
			continue
		}
		if !create {
			if partial {
				var newest *captureInstance
				for i := range instances {
					in := &instances[i]
					if captured, ok := capturedBy(t, in); ok && (newest == nil || in.startLSN.Compare(newest.startLSN) > 0) {
						newest, t.captured = in, captured
					}
				}
				if newest != nil {
					t.CaptureInstance = newest.name
					continue
				}
			}
			if len(instances) > 0 {
				return created, errSchema(fmt.Sprintf(
					"no capture instance of table %s captures its columns: the table changed after the snapshot; "+
						"delete the checkpoint to take a new one", t))
			}
			return created, errSchema(fmt.Sprintf(
				"table %s has no capture instance: Change Data Capture was disabled on it after the snapshot; "+
					"delete the checkpoint to take a new one", t))
		}
		if len(instances) >= 2 {
			old, owned := oldestOwnedCaptureInstance(applier, t.ObjectID, instances)
			if !retireOwned || !owned {
				return created, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
					"table %s has two capture instances and neither captures its columns; drop one that no other reader, "+
						"such as GoldenGate, uses with sys.sp_cdc_disable_table", t))
			}
			if _, err := db.ExecContext(ctx,
				`EXEC sys.sp_cdc_disable_table @source_schema = @p1, @source_name = @p2, @capture_instance = @p3`,
				t.Schema, t.Name, old); err != nil {
				return created, errors.WrapError(errors.ErrExternalSourceCapture, err,
					fmt.Sprintf("cannot retire this applier's old capture instance %s of %s", old, t))
			}
			log.Warn("mssql applier retired its old CDC capture instance to follow a schema change",
				zap.Stringer("table", t), zap.String("captureInstance", old))
			instances, err = captureInstances(ctx, db, t.ObjectID)
			if err != nil {
				return created, err
			}
			if len(instances) >= 2 {
				return created, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
					fmt.Sprintf("table %s still has two capture instances after retiring %s", t, old))
			}
		}
		owner := applier
		if len(instances) == 1 && owner == "" {
			owner = beside
		}
		if len(instances) == 1 && owner == "" {
			return created, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"capture instance %s does not capture the columns of %s: the table changed after it was enabled; "+
					"if no other reader, such as GoldenGate, uses it, drop it with sys.sp_cdc_disable_table and start "+
					"again to capture the current columns",
				instances[0].name, t))
		}
		if len(instances) == 1 && applier == "" {
			log.Warn("mssql applier enables a capture instance of its own beside one that does not capture the "+
				"current columns of a table, which it leaves to the reader that may use it",
				zap.Stringer("table", t), zap.String("otherCaptureInstance", instances[0].name))
		}
		stmt := `EXEC sys.sp_cdc_enable_table @source_schema = @p1, @source_name = @p2, @role_name = NULL, @supports_net_changes = 0`
		args := []any{t.Schema, t.Name}
		if owner != "" {
			instance := namedCaptureInstance(owner, t.ObjectID, instances)
			stmt += `, @capture_instance = @p3`
			args = append(args, instance)
		}
		if _, err := db.ExecContext(ctx, stmt, args...); err != nil {
			return created, errors.WrapError(errors.ErrExternalSourceCapture, err,
				fmt.Sprintf("cannot enable Change Data Capture on %s, which needs db_owner", t))
		}
		created = true
		instances, err = captureInstances(ctx, db, t.ObjectID)
		if err != nil {
			return created, err
		}
		if t.CaptureInstance = matchInstance(t, instances); t.CaptureInstance == "" {
			return created, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"the capture instance created for %s does not capture its columns", t))
		}
		log.Info("mssql applier enabled Change Data Capture on a table",
			zap.Stringer("table", t), zap.String("captureInstance", t.CaptureInstance))
	}
	return created, nil
}

func oldestOwnedCaptureInstance(applier string, objectID int64, instances []captureInstance) (string, bool) {
	if applier == "" {
		return "", false
	}
	first := namedCaptureInstance(applier, objectID, nil)
	second := namedCaptureInstance(applier, objectID, []captureInstance{{name: first}})
	var oldest *captureInstance
	for i := range instances {
		in := &instances[i]
		if in.name != first && in.name != second {
			continue
		}
		if oldest == nil || in.startLSN.Compare(oldest.startLSN) < 0 {
			oldest = in
		}
	}
	if oldest == nil {
		return "", false
	}
	return oldest.name, true
}

func namedCaptureInstance(applier string, objectID int64, instances []captureInstance) string {
	digest := sha256.Sum256([]byte(applier))
	base := "ticdc_" + hex.EncodeToString(digest[:6]) + "_" + strconv.FormatInt(objectID, 10)
	name := base + "_a"
	for _, instance := range instances {
		if strings.EqualFold(instance.name, name) {
			return base + "_b"
		}
	}
	return name
}

type captureInstance struct {
	name     string
	startLSN LSN
	columns  map[string]bool
}

func captureInstances(ctx context.Context, db *sql.DB, objectID int64) ([]captureInstance, error) {
	rows, err := db.QueryContext(ctx, `SELECT ct.capture_instance, ct.start_lsn, cc.column_name
 FROM cdc.change_tables ct JOIN cdc.captured_columns cc ON cc.object_id = ct.object_id
 WHERE ct.source_object_id = @p1 ORDER BY ct.capture_instance`, objectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var instances []captureInstance
	for rows.Next() {
		var name, column string
		var lsn []byte
		if err := rows.Scan(&name, &lsn, &column); err != nil {
			return nil, err
		}
		if len(instances) == 0 || instances[len(instances)-1].name != name {
			start, err := LSNFromBytes(lsn)
			if err != nil {
				return nil, err
			}
			instances = append(instances, captureInstance{name: name, startLSN: start, columns: map[string]bool{}})
		}
		instances[len(instances)-1].columns[strings.ToLower(column)] = true
	}
	return instances, rows.Err()
}

// matchInstance returns the name of an instance that captures every
// replicated column of t. SQL Server may also list computed columns in the
// capture instance, although their values are not replicated.
func matchInstance(t *Table, instances []captureInstance) string {
	columns := make(map[string]bool, len(t.Columns))
	for _, c := range t.Columns {
		columns[strings.ToLower(c.Name)] = c.Computed
	}
	for _, in := range instances {
		ok := true
		for name, computed := range columns {
			if !computed && !in.columns[name] {
				ok = false
			}
		}
		for name := range in.columns {
			if _, exists := columns[name]; !exists {
				ok = false
			}
		}
		if ok {
			return in.name
		}
	}
	return ""
}

// MaxLSN is the newest LSN the capture job has harvested; zero when it has
// not run yet.
func MaxLSN(ctx context.Context, db *sql.DB) (LSN, error) {
	var b []byte
	if err := db.QueryRowContext(ctx, "SELECT sys.fn_cdc_get_max_lsn()").Scan(&b); err != nil {
		return LSN{}, err
	}
	if len(b) == 0 {
		return LSN{}, nil
	}
	return LSNFromBytes(b)
}

// WaitMaxLSN waits until the capture job has harvested anything, which
// proves the SQL Server Agent runs it.
func WaitMaxLSN(ctx context.Context, db *sql.DB, timeout time.Duration) (LSN, error) {
	deadline := time.Now().Add(timeout)
	warned := false
	for {
		lsn, err := MaxLSN(ctx, db)
		if err != nil || !lsn.IsZero() {
			return lsn, ClassifyError(err)
		}
		if !warned {
			log.Warn("mssql applier waits for the CDC capture job to harvest the log for the first time; " +
				"the SQL Server Agent service must be running")
			warned = true
		}
		if time.Now().After(deadline) {
			return LSN{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"the CDC capture job harvested nothing within %s: start the SQL Server Agent service on Windows, "+
					"or set MSSQL_AGENT_ENABLED=true and restart the server on Linux; if Agent is running, "+
					"inspect the capture job with EXEC sys.sp_cdc_help_jobs and msdb.dbo.cdc_jobs", timeout))
		}
		select {
		case <-ctx.Done():
			return LSN{}, context.Cause(ctx)
		case <-time.After(time.Second):
		}
	}
}

// SnapshotStart returns the LSN a new snapshot of the tables streams from:
// changes committed after it are captured in full, and rows are copied
// later, so the target converges. It waits for transactions that were
// already running when the capture instances were created (enabledBefore):
// their earlier changes are not captured. Without VIEW SERVER STATE it
// cannot see them and continues with a warning.
func SnapshotStart(ctx context.Context, db *sql.DB, tables []*Table, enabledBefore time.Time, wait time.Duration) (_ LSN, err error) {
	defer func() { err = ClassifyError(err) }()
	deadline := time.Now().Add(wait)
	for {
		var open int
		err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sys.dm_tran_database_transactions dt
 JOIN sys.dm_tran_active_transactions t ON t.transaction_id = dt.transaction_id
 WHERE dt.database_id = DB_ID() AND t.transaction_begin_time < @p1`, enabledBefore).Scan(&open)
		if err != nil {
			log.Warn("mssql applier cannot see the active transactions (VIEW SERVER STATE); a transaction that was "+
				"running while Change Data Capture was enabled on a table and commits after the snapshot position "+
				"is streamed without its earlier changes", zap.Error(err))
			break
		}
		if open == 0 {
			break
		}
		if time.Now().After(deadline) {
			log.Warn("mssql applier stopped waiting for transactions older than the capture instances; "+
				"one that commits after the snapshot position is streamed without its earlier changes",
				zap.Int("transactions", open), zap.Duration("waited", wait))
			break
		}
		select {
		case <-ctx.Done():
			return LSN{}, context.Cause(ctx)
		case <-time.After(time.Second):
		}
	}
	// The position covers the harvested log and the start of every capture
	// instance: instance validity begins there, and everything committed
	// before the later reads of the copy is visible to them.
	lsn, err := WaitMaxLSN(ctx, db, wait)
	if err != nil {
		return LSN{}, err
	}
	for _, t := range tables {
		instances, err := captureInstances(ctx, db, t.ObjectID)
		if err != nil {
			return LSN{}, err
		}
		for _, in := range instances {
			if in.name == t.CaptureInstance && lsn.Compare(in.startLSN) < 0 {
				lsn = in.startLSN
			}
		}
	}
	return lsn, nil
}

// checkValidity fails when the changes after the checkpoint are no longer in
// a change table: CDC cleanup passed the checkpoint, or a capture instance
// was created after it.
func checkValidity(ctx context.Context, db *sql.DB, tables []*Table, from LSN) (err error) {
	defer func() { err = ClassifyError(err) }()
	for _, t := range tables {
		var b []byte
		deadline := time.Now().Add(30 * time.Second)
		for {
			var exists bool
			if err := db.QueryRowContext(ctx, `SELECT sys.fn_cdc_get_min_lsn(@p1),
 CAST(CASE WHEN EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance = @p1) THEN 1 ELSE 0 END AS bit)`,
				t.CaptureInstance).Scan(&b, &exists); err != nil {
				return err
			}
			if len(b) != 0 {
				break
			}
			if !exists {
				return errSchema(fmt.Sprintf("capture instance %s of table %s has no minimum LSN; "+
					"it may have been dropped. Delete the checkpoint to take a new snapshot", t.CaptureInstance, t))
			}
			if time.Now().After(deadline) {
				return errors.ErrExternalSourceCapture.GenWithStackByArgs(fmt.Sprintf(
					"capture instance %s of table %s did not publish its minimum LSN within 30s", t.CaptureInstance, t))
			}
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case <-time.After(200 * time.Millisecond):
			}
		}
		minLSN, err := LSNFromBytes(b)
		if err != nil {
			return err
		}
		if from.Next().Compare(minLSN) < 0 {
			return errPositionLost(fmt.Sprintf("the changes of table %s start at LSN %s, after the checkpoint %s: "+
				"CDC cleanup passed the checkpoint (raise its retention with sys.sp_cdc_change_job), or the table was "+
				"added to the mapping, which only a new snapshot copies; delete the checkpoint to take one, or "+
				"sync an added table with its own applier", t, minLSN, from))
		}
	}
	return nil
}

// Instances lists the capture instances the tables are bound to, sorted.
func Instances(tables []*Table) []string {
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = t.CaptureInstance
	}
	sort.Strings(names)
	return names
}
