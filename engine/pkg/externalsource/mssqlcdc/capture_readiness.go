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
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// An existing capture instance can have no start LSN until the Agent scans
// it. The CDC function can still return NULL or zero after the catalog
// has a start LSN, so neither value alone proves a permission failure.
func captureMinLSN(ctx context.Context, db *sql.DB, table *Table) (LSN, error) {
	var catalog, minimum []byte
	err := db.QueryRowContext(ctx, "SELECT start_lsn, sys.fn_cdc_get_min_lsn(@p1) "+
		"FROM cdc.change_tables WHERE capture_instance = @p1", table.CaptureInstance).Scan(&catalog, &minimum)
	if err == sql.ErrNoRows {
		return LSN{}, errSchema(fmt.Sprintf("capture instance %s of table %s no longer exists", table.CaptureInstance, table))
	}
	if err != nil || len(catalog) == 0 || len(minimum) == 0 {
		return LSN{}, err
	}
	start, err := LSNFromBytes(catalog)
	if err != nil || start.IsZero() {
		return LSN{}, err
	}
	return LSNFromBytes(minimum)
}

// Wait in the same source session. A pending instance has not lost its
// checkpoint, and reconnecting the pipeline cannot make the Agent scan it.
func (r *captureReadiness) minimum(ctx context.Context, db *sql.DB, table *Table) (LSN, error) {
	for {
		minimum, err := captureMinLSN(ctx, db, table)
		if err != nil || !minimum.IsZero() {
			return minimum, err
		}
		r.wait(ctx, db, table.CaptureInstance)
		select {
		case <-ctx.Done():
			return LSN{}, context.Cause(ctx)
		case <-time.After(time.Second):
		}
	}
}

type captureReadiness struct {
	waiting  bool
	instance string
	job      captureJobWatch
}

func (r *captureReadiness) wait(ctx context.Context, db *sql.DB, instance string) {
	if !r.waiting || r.instance != instance {
		log.Info("mssql cdc waiting for LSN", zap.String("captureInstance", instance))
		r.waiting, r.instance = true, instance
	}
	if r.job.poll(ctx, db) {
		// The job can recover before this instance becomes readable.
		log.Info("mssql cdc waiting for LSN", zap.String("captureInstance", instance))
	}
}

func (r *captureReadiness) ready() {
	if r.waiting {
		log.Info("mssql cdc LSN ready")
	}
}

// The capture job is shared by all readers of a database. Inspect its history
// without changing its state or making msdb access a capture requirement.
type captureJobWatch struct {
	lastPoll    time.Time
	lastError   string
	queryFailed bool
}

func (w *captureJobWatch) poll(ctx context.Context, db *sql.DB) bool {
	if time.Since(w.lastPoll) < 10*time.Second {
		return false
	}
	w.lastPoll = time.Now()
	queryCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	failure, err := captureJobFailure(queryCtx, db)
	if err != nil {
		if !w.queryFailed && ctx.Err() == nil {
			log.Info("mssql cdc capture job history cannot be read", zap.Error(externalsource.RedactError(err)))
		}
		w.queryFailed = true
		return false
	}
	w.queryFailed = false
	if failure == w.lastError {
		return false
	}
	w.lastError = failure
	if failure != "" {
		log.Error("mssql cdc capture job error", zap.String("error", failure))
		return false
	}
	log.Info("mssql cdc capture job recovered")
	return true
}

const captureJobHistorySQL = "SELECT j.name, h.run_status, h.sql_message_id, h.message, " +
	"CASE WHEN a.start_execution_date IS NOT NULL AND a.stop_execution_date IS NULL THEN 1 ELSE 0 END, " +
	"DATEADD(second, h.run_duration / 10000 * 3600 + h.run_duration / 100 % 100 * 60 + h.run_duration % 100, " +
	"msdb.dbo.agent_datetime(h.run_date, h.run_time)) " +
	"FROM msdb.dbo.cdc_jobs c JOIN msdb.dbo.sysjobs j ON j.job_id = c.job_id " +
	"LEFT JOIN msdb.dbo.sysjobactivity a ON a.job_id = j.job_id " +
	"AND a.session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions) " +
	"CROSS APPLY (SELECT TOP (1) h.run_status, h.sql_message_id, h.message, h.run_date, h.run_time, h.run_duration " +
	"FROM msdb.dbo.sysjobhistory h WHERE h.job_id = j.job_id AND h.step_id > 0 AND h.run_date > 0 AND h.run_status <> 4 " +
	"AND DATEADD(second, 1, msdb.dbo.agent_datetime(h.run_date, h.run_time)) > " +
	"COALESCE(a.start_execution_date, CONVERT(datetime, '19000101')) ORDER BY h.instance_id DESC) h " +
	"WHERE c.database_id = DB_ID() AND c.job_type = N'capture'"

// During a retry, a new successful scan is better evidence than the previous
// step's history, which the Agent does not replace until the step returns.
// History timestamps have only second precision.
const captureJobRecoveredSQL = "SELECT CAST(CASE WHEN EXISTS (SELECT 1 FROM sys.dm_cdc_log_scan_sessions " +
	"WHERE session_id > 0 AND start_time >= DATEADD(second, 1, @p1) AND end_time IS NOT NULL AND error_count = 0) " +
	"THEN 1 ELSE 0 END AS bit)"

func captureJobFailure(ctx context.Context, db *sql.DB) (string, error) {
	var name, reason string
	var status, number int
	var active bool
	var finished time.Time
	err := db.QueryRowContext(ctx, captureJobHistorySQL).Scan(&name, &status, &number, &reason, &active, &finished)
	if err == sql.ErrNoRows {
		return "", nil
	}
	if err != nil || status == 1 {
		return "", err
	}
	if active {
		var recovered bool
		if err := db.QueryRowContext(ctx, captureJobRecoveredSQL, finished).Scan(&recovered); err == nil && recovered {
			return "", nil
		}
	}
	message := fmt.Sprintf("SQL Server CDC job %s", name)
	if number != 0 {
		message += fmt.Sprintf(" (error %d)", number)
	}
	return externalsource.RedactSecrets(message + ": " + strings.TrimSpace(reason)), nil
}
