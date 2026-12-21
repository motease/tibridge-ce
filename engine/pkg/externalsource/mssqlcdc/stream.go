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
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// checkInterval is how often the captured tables and Views are checked for
// renames, drops and replaced definitions.
const checkInterval = 30 * time.Second

// quickPoll is how soon the source asks again after it found changes: more
// tend to follow, and it waits twice as long each time it finds none, up to
// PollInterval.
const quickPoll = 200 * time.Millisecond

// CDC operation codes of fn_cdc_get_all_changes.
const (
	opDelete       = 1
	opInsert       = 2
	opUpdateBefore = 3
	opUpdateAfter  = 4
)

// stream polls the harvested changes after from and applies them as
// transactions in commit order.
func stream(ctx context.Context, cfg *Config, from LSN, seq uint64, f *flow) error {
	names := make([]string, len(cfg.Tables))
	for i, t := range cfg.Tables {
		names[i] = t.String()
	}
	log.Info("mssql cdc streaming started", zap.String("position", from.String()), zap.Strings("tables", names))
	transactions := 0
	defer func() {
		log.Info("mssql cdc streaming stopped", zap.String("position", from.String()), zap.Int("transactions", transactions))
	}()
	warnCaptureInterval(ctx, cfg.DB)
	lastChecked, lastBeat := time.Now(), time.Now()
	wait := cfg.PollInterval
	var pendingDDL LSN // the last DDL checkPendingDDL checked
	var job captureJobWatch
	stop := cfg.watchJoin(ctx)
	defer stop()
	for {
		if err := cfg.joinTick(ctx, from); err != nil {
			return err
		}
		to, err := MaxLSN(ctx, cfg.DB)
		if err != nil {
			return err
		}
		job.poll(ctx, cfg.DB)
		if to.Compare(from) > 0 {
			wait = min(quickPoll, cfg.PollInterval)
		} else {
			wait = min(wait*2, cfg.PollInterval)
		}
		capped := false
		if to.Compare(from) > 0 {
			if err := cfg.LiveJoin.Withdraw(); err != nil {
				return err
			}
			// A window ends where a table moves to a new capture instance.
			to = switchBound(cfg, from, to)
			commits, windowCapped, err := windowCommits(ctx, cfg.DB, from, to, cfg.MaxWindowTxns)
			if err != nil {
				return err
			}
			capped = windowCapped
			if capped {
				to = commits[len(commits)-1].lsn
			}
			if err := checkDDL(ctx, cfg, from, to); err != nil {
				return err
			}
			if err := checkSwitches(cfg, from); err != nil {
				return err
			}
			if bound := switchBound(cfg, from, to); bound != to {
				// checkDDL followed an ADD with an instance that started within
				// the window
				to, capped = bound, true
				n := 0
				for n < len(commits) && commits[n].lsn.Compare(to) <= 0 {
					n++
				}
				commits = commits[:n]
			}
			switching := switchesAt(cfg, to)
			var emitted int
			if seq, emitted, err = readWindow(ctx, cfg, from, to, seq, f, commits, !switching); err != nil {
				return err
			}
			transactions += emitted
			if emitted > 0 {
				lastBeat = time.Now()
			}
			if switching {
				if seq, err = switchTables(ctx, cfg, to, seq, f, false); err != nil {
					return err
				}
			}
			from = to
		} else if pendingDDL, err = checkPendingDDL(ctx, cfg, from, pendingDDL); err != nil {
			return err
		}
		if err := retireDue(ctx, cfg, f); err != nil {
			return err
		}
		if err := retryWaiting(ctx, cfg, from); err != nil {
			return err
		}
		if f.behind() || cfg.Heartbeat > 0 && time.Since(lastBeat) >= cfg.Heartbeat {
			// The sink may hold a group; an empty transaction lets it flush,
			// after every window: transactions that keep coming would hold
			// it until it is full. A heartbeat lets it do work of its own.
			seq++
			if err := f.apply(ctx, &externalsource.Txn{CommitSeq: seq, Position: StreamPosition(cfg.DatabaseID, from)}, 0); err != nil {
				return err
			}
			lastBeat = time.Now()
		}
		if time.Since(lastChecked) >= checkInterval {
			lastChecked = time.Now()
			if err := checkTables(ctx, cfg); err != nil {
				return err
			}
		}
		if !capped {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(wait):
			}
		}
	}
}

// checkPendingDDL checks the DDL of captured tables that the capture job
// harvested after from while no window reaches it: a transaction of DDL alone
// adds no entry to cdc.lsn_time_mapping, so fn_cdc_get_max_lsn stays before
// it until some captured table changes again, and the applier would follow
// or stop at the DDL only then. Every change before the DDL is harvested and
// read already, so stopping at from loses nothing. It returns the last DDL
// it checked, which it does not check again while no later one comes.
func checkPendingDDL(ctx context.Context, cfg *Config, from, checked LSN) (LSN, error) {
	var b []byte
	if err := cfg.DB.QueryRowContext(ctx, "SELECT MAX(ddl_lsn) FROM cdc.ddl_history WHERE ddl_lsn > @p1",
		from.Bytes()).Scan(&b); err != nil {
		return checked, err
	}
	if len(b) == 0 {
		return checked, nil
	}
	to, err := LSNFromBytes(b)
	if err != nil || to.Compare(checked) <= 0 {
		return checked, err
	}
	return to, checkDDL(ctx, cfg, from, to)
}

// warnCaptureInterval warns when the capture job of the database waits
// more than a second between its scans of the log once it finds nothing to
// harvest: a change reaches the source that late, whatever PollInterval is.
// The job is the DBA's to change.
func warnCaptureInterval(ctx context.Context, db *sql.DB) {
	interval, continuous, err := captureInterval(ctx, db)
	if err != nil {
		log.Info("mssql cdc capture job settings cannot be read, a slow capture job is not reported", zap.Error(err))
		return
	}
	if !continuous || interval <= 1 {
		return
	}
	log.Warn("mssql cdc capture job polls the log slowly, changes reach the applier up to that late",
		zap.Int64("pollingIntervalSeconds", interval),
		zap.String("remedy", "EXEC sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = 1, then restart the capture job"))
}

// captureInterval reads the polling interval of the capture job of the
// database, in seconds, from msdb or, for a user that cannot read msdb,
// from sys.sp_cdc_help_jobs, which db_owner may run.
func captureInterval(ctx context.Context, db *sql.DB) (int64, bool, error) {
	var interval int64
	var continuous bool
	err := db.QueryRowContext(ctx, "SELECT pollinginterval, continuous FROM msdb.dbo.cdc_jobs "+
		"WHERE database_id = DB_ID() AND job_type = N'capture'").Scan(&interval, &continuous)
	if err == nil {
		return interval, continuous, nil
	}
	return helpJobsInterval(ctx, db)
}

// helpJobsInterval reads the polling interval of the capture job of the
// database from sys.sp_cdc_help_jobs.
func helpJobsInterval(ctx context.Context, db *sql.DB) (int64, bool, error) {
	var interval int64
	var continuous bool
	rows, err := db.QueryContext(ctx, "EXEC sys.sp_cdc_help_jobs")
	if err != nil {
		return 0, false, err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return 0, false, err
	}
	values := make([]any, len(columns))
	pointers := make([]any, len(columns))
	for i := range values {
		pointers[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(pointers...); err != nil {
			return 0, false, err
		}
		job := map[string]any{}
		for i, column := range columns {
			job[strings.ToLower(column)] = values[i]
		}
		if kind, _ := job["job_type"].(string); kind != "capture" {
			continue
		}
		interval, _ = job["pollinginterval"].(int64)
		continuous, _ = job["continuous"].(bool)
		return interval, continuous, rows.Err()
	}
	if err := rows.Err(); err != nil {
		return 0, false, err
	}
	return 0, false, sql.ErrNoRows
}
