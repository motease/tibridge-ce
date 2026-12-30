// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// MSSQLCaptureUsage is published by a managed table or view applier. A stopped
// applier's rows remain authoritative: it may need the instance on resume.
type MSSQLCaptureUsage struct {
	TaskID          string `json:"task_id"`
	TaskName        string `json:"task_name"`
	ApplierName     string `json:"applier_name"`
	SourceID        string `json:"source_id"`
	SourceTable     string `json:"source_table"`
	CaptureInstance string `json:"capture_instance"`
	State           string `json:"state"`
	StartLSN        string `json:"start_lsn"`
	Detail          string `json:"detail,omitempty"`
	UpdatedAt       string `json:"updated_at"`
}

type MSSQLCaptureTable struct {
	SourceTable string              `json:"source_table"`
	Usages      []MSSQLCaptureUsage `json:"usages"`
	Waiting     bool                `json:"waiting"`
	Advice      string              `json:"advice,omitempty"`
}

type MSSQLCaptureReport struct {
	SourceAddress  string              `json:"source_address"`
	SourceDatabase string              `json:"source_database"`
	Tables         []MSSQLCaptureTable `json:"tables"`
	Pending        []string            `json:"pending,omitempty"`
	CollectedAt    string              `json:"collected_at"`
}

type mssqlCaptureCandidate struct {
	SourceTable string
	Instance    string
}

type mssqlDeletedCapture struct {
	mssqlCaptureCandidate
	StartLSN string
}

type mssqlCaptureCatalogEntry struct {
	Schema   string
	Table    string
	Instance string
	StartLSN string
}

// mssqlReadsChangeTables reports whether a SQL Server task reads the change
// tables of its capture instances: a log task, or a watermark task that hands
// its tables over to the log capture, which enables their capture instances
// before it takes over.
func mssqlReadsChangeTables(task Task) bool {
	return (!taskWatermark(task) && !taskSnapshotOnly(task)) || watermarkHandoff(task)
}

func mssqlSourceKey(task Task) string {
	return strings.ToLower(strings.TrimSpace(task.Source.Address) + "/" + strings.TrimSpace(task.Source.Database))
}

func (c *Controller) mssqlSourceTasks(task Task) []Task {
	var group []Task
	for _, other := range c.store.list() {
		// a watermark task reads no change table, unless it hands over
		if other.Engine == "mssql" && mssqlReadsChangeTables(other) && mssqlSourceKey(other) == mssqlSourceKey(task) {
			group = append(group, other)
		}
	}
	return group
}

func mssqlApplierIdentity(task Task, kind string) (string, string) {
	return task.ID + "_" + kind, "mssql:" + task.ID + ":" + kind
}

func mssqlCaptureTableSQL(task Task) string {
	return checkpointTableSQL(task, "external_source_mssql_capture")
}

func scanMSSQLCaptureUsage(rows *sql.Rows, task Task) (MSSQLCaptureUsage, error) {
	var usage MSSQLCaptureUsage
	// Oracle stores empty strings as NULL for both optional fields.
	var startLSN, detail sql.NullString
	var updated time.Time
	if err := rows.Scan(&usage.ApplierName, &usage.SourceID, &usage.SourceTable, &usage.CaptureInstance,
		&usage.State, &startLSN, &detail, &updated); err != nil {
		return MSSQLCaptureUsage{}, err
	}
	usage.TaskID, usage.TaskName = task.ID, task.Name
	usage.StartLSN, usage.Detail = startLSN.String, detail.String
	usage.UpdatedAt = updated.In(time.Local).Format(time.RFC3339Nano)
	return usage, nil
}

func (c *Controller) mssqlCaptureRows(ctx context.Context, tasks []Task) ([]MSSQLCaptureUsage, error) {
	// A partial report must never authorize retiring a capture instance.
	return c.readMSSQLCaptureRows(ctx, tasks, nil)
}

// The first worker publishes its usage after the Web start has returned.
// Permit that initial gap only for the read-only report. A missing row on
// resume, after startup, or for a stopped task still needs investigation.
func pendingCaptureRegistration(task Task, name string, queryErr error, pending *[]string, now time.Time) bool {
	if pending == nil || (task.State != "starting" && task.State != "running") ||
		(task.LastStartedAt != "" && task.FirstStartedAt != task.LastStartedAt) {
		return false
	}
	// ORA-00942 can also mean missing read privileges.
	if queryErr != nil && (targetEngine(task) == "oracle" || !targetTableMissing(task, queryErr)) {
		return false
	}
	start, err := time.Parse(time.RFC3339Nano, task.FirstStartedAt)
	if err != nil || now.Before(start) || now.Sub(start) >= time.Minute {
		return false
	}
	*pending = append(*pending, name)
	return true
}

func (c *Controller) readMSSQLCaptureRows(ctx context.Context, tasks []Task, pending *[]string) ([]MSSQLCaptureUsage, error) {
	var out []MSSQLCaptureUsage
	for _, task := range tasks {
		secret, err := os.ReadFile(c.store.path(task.ID, "target.pwd"))
		if err != nil {
			return nil, err
		}
		password := string(secret)
		db, err := openTaskTarget(ctx, task, password)
		if err != nil {
			return nil, fmt.Errorf("任务 %s 的目标库状态不可读: %w", task.ID, redactDBError(err, password))
		}
		table := mssqlCaptureTableSQL(task)
		for _, kind := range kinds(task) {
			name, sourceID := mssqlApplierIdentity(task, kind)
			rows, queryErr := db.QueryContext(ctx, `SELECT applier_name,source_id,source_table,capture_instance,state,start_lsn,detail,updated_at FROM `+
				table+" WHERE applier_name="+targetParameter(task, 1)+" AND source_id="+targetParameter(task, 2), name, sourceID)
			if queryErr != nil {
				if pendingCaptureRegistration(task, name, queryErr, pending, time.Now()) ||
					(task.LastStartedAt == "" && task.State != "starting" && targetTableMissing(task, queryErr)) {
					continue
				}
				_ = db.Close()
				return nil, fmt.Errorf("任务 %s 的 CDC 使用状态不可读: %w", task.ID, redactDBError(queryErr, password))
			}
			found := false
			for rows.Next() {
				usage, err := scanMSSQLCaptureUsage(rows, task)
				if err != nil {
					_ = rows.Close()
					_ = db.Close()
					return nil, err
				}
				out = append(out, usage)
				found = true
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				_ = db.Close()
				return nil, err
			}
			_ = rows.Close()
			// Never infer that an older/stopped process released its instance
			// merely because its binary has not published the new status table.
			if !found && (task.LastStartedAt != "" || task.State == "starting") &&
				!pendingCaptureRegistration(task, name, nil, pending, time.Now()) {
				_ = db.Close()
				return nil, fmt.Errorf("任务 %s 的 %s 进程尚未发布 CDC 使用状态，禁止自动停用实例", task.ID, kind)
			}
		}
		_ = db.Close()
	}
	return out, nil
}

func mssqlCaptureCandidates(usages []MSSQLCaptureUsage) []mssqlCaptureCandidate {
	type state struct{ released, needed bool }
	states := make(map[mssqlCaptureCandidate]*state)
	for _, usage := range usages {
		if usage.CaptureInstance == "" {
			continue
		}
		key := mssqlCaptureCandidate{strings.ToLower(usage.SourceTable), strings.ToLower(usage.CaptureInstance)}
		if states[key] == nil {
			states[key] = &state{}
		}
		switch usage.State {
		case "released":
			states[key].released = true
		case "reading", "next":
			states[key].needed = true
		default:
			states[key].needed = true
		}
	}
	// A waiting row lists the two occupied slots for diagnosis. It does not
	// mean that this process reads both instances: reading/next rows do that.
	var out []mssqlCaptureCandidate
	for key, value := range states {
		if strings.HasPrefix(key.Instance, "ticdc_") && value.released && !value.needed {
			out = append(out, key)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].SourceTable == out[j].SourceTable {
			return out[i].Instance < out[j].Instance
		}
		return out[i].SourceTable < out[j].SourceTable
	})
	return out
}

func captureCandidateExists(candidates []mssqlCaptureCandidate, wanted mssqlCaptureCandidate) bool {
	for _, candidate := range candidates {
		if candidate == wanted {
			return true
		}
	}
	return false
}

func mssqlCaptureNeeded(usages []MSSQLCaptureUsage, wanted mssqlCaptureCandidate) bool {
	for _, usage := range usages {
		if !strings.EqualFold(usage.SourceTable, wanted.SourceTable) {
			continue
		}
		if strings.EqualFold(usage.CaptureInstance, wanted.Instance) && usage.State != "released" {
			return true
		}
	}
	return false
}

func captureReport(task Task, usages []MSSQLCaptureUsage) MSSQLCaptureReport {
	byTable := make(map[string]*MSSQLCaptureTable)
	ready := make(map[string][]string)
	for _, candidate := range mssqlCaptureCandidates(usages) {
		ready[candidate.SourceTable] = append(ready[candidate.SourceTable], candidate.Instance)
	}
	for _, usage := range usages {
		key := strings.ToLower(usage.SourceTable)
		if byTable[key] == nil {
			byTable[key] = &MSSQLCaptureTable{SourceTable: usage.SourceTable}
		}
		byTable[key].Usages = append(byTable[key].Usages, usage)
		if usage.State == "waiting" {
			byTable[key].Waiting = true
			if instances := ready[key]; len(instances) > 0 {
				byTable[key].Advice = "两个捕获实例都被占用：" + usage.Detail + "。平台正在回收已释放的 " + strings.Join(instances, "、") + "；采集进程会在下次重试时继续。"
			} else {
				var manual []string
				for _, occupant := range strings.Split(usage.Detail, ",") {
					occupant = strings.TrimSpace(occupant)
					if occupant != "" && !mssqlCaptureNeeded(usages, mssqlCaptureCandidate{SourceTable: key, Instance: strings.ToLower(occupant)}) {
						manual = append(manual, occupant)
					}
				}
				if len(manual) > 0 {
					byTable[key].Advice = "两个捕获实例都被占用：" + usage.Detail + "。请 DBA 核实 " + strings.Join(manual, "、") + " 没有平台外读者后，手工停用其中一个；平台不会停用非 ticdc_ 实例。"
				} else {
					byTable[key].Advice = "两个捕获实例都被占用：" + usage.Detail + "。当前均有受管进程需要；请先让对应进程完成切换或删除不再使用的任务，不能直接停用。"
				}
			}
		}
	}
	result := MSSQLCaptureReport{SourceAddress: task.Source.Address, SourceDatabase: task.Source.Database,
		Tables: make([]MSSQLCaptureTable, 0, len(byTable)), CollectedAt: time.Now().In(time.Local).Format(time.RFC3339)}
	for _, table := range byTable {
		sort.Slice(table.Usages, func(i, j int) bool {
			if table.Usages[i].ApplierName == table.Usages[j].ApplierName {
				return table.Usages[i].CaptureInstance < table.Usages[j].CaptureInstance
			}
			return table.Usages[i].ApplierName < table.Usages[j].ApplierName
		})
		result.Tables = append(result.Tables, *table)
	}
	sort.Slice(result.Tables, func(i, j int) bool { return result.Tables[i].SourceTable < result.Tables[j].SourceTable })
	return result
}

func (c *Controller) MSSQLCaptures(ctx context.Context, id string) (MSSQLCaptureReport, error) {
	task, ok := c.store.get(id)
	if !ok || task.Engine != "mssql" {
		return MSSQLCaptureReport{}, os.ErrNotExist
	}
	if !mssqlReadsChangeTables(task) {
		// it reads the tables, not change tables
		return MSSQLCaptureReport{}, nil
	}
	var pending []string
	rows, err := c.readMSSQLCaptureRows(ctx, c.mssqlSourceTasks(task), &pending)
	if err != nil {
		return MSSQLCaptureReport{}, err
	}
	report := captureReport(task, rows)
	if len(pending) != 0 {
		sort.Strings(pending)
		report.Pending = pending
		for i := range report.Tables {
			// Occupancy and retirement advice require a complete inventory.
			report.Tables[i].Advice = ""
		}
	}
	return report, nil
}

func mssqlCaptureCatalog(ctx context.Context, db *sql.DB) (map[mssqlCaptureCandidate]mssqlCaptureCatalogEntry, error) {
	rows, err := db.QueryContext(ctx, `SELECT s.name,t.name,ct.capture_instance,CONVERT(varchar(20),ct.start_lsn,2) FROM cdc.change_tables ct
		JOIN sys.tables t ON t.object_id=ct.source_object_id JOIN sys.schemas s ON s.schema_id=t.schema_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[mssqlCaptureCandidate]mssqlCaptureCatalogEntry)
	for rows.Next() {
		var item mssqlCaptureCatalogEntry
		if err := rows.Scan(&item.Schema, &item.Table, &item.Instance, &item.StartLSN); err != nil {
			return nil, err
		}
		out[mssqlCaptureCandidate{strings.ToLower(item.Schema + "." + item.Table), strings.ToLower(item.Instance)}] = item
	}
	return out, rows.Err()
}

func (c *Controller) auditMSSQLCapture(action, source, table, instance, result string) error {
	record := map[string]string{"time": time.Now().UTC().Format(time.RFC3339Nano), "action": action,
		"source": source, "source_table": table, "capture_instance": instance, "result": result}
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(c.store.dir, "mssql-capture-audit.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(append(data, '\n')); err != nil {
		return err
	}
	return f.Sync()
}

func (c *Controller) retireMSSQLCapture(ctx context.Context, task Task, group []Task, wanted mssqlCaptureCandidate, reason, deletedStartLSN string) error {
	// Status and source catalog are both read again immediately before the
	// irreversible SQL Server procedure. Any unavailable status fails closed.
	rows, err := c.mssqlCaptureRows(ctx, group)
	if err != nil {
		return err
	}
	if !captureCandidateExists(mssqlCaptureCandidates(rows), wanted) && !(deletedStartLSN != "" && strings.HasPrefix(wanted.Instance, "ticdc_") && !mssqlCaptureNeeded(rows, wanted)) {
		return nil
	}
	source := task.Source
	if source.Password == "" {
		secret, err := os.ReadFile(c.store.path(task.ID, "source.pwd"))
		if err != nil {
			return err
		}
		source.Password = string(secret)
	}
	db, err := openDB(ctx, "mssql", source)
	if err != nil {
		return err
	}
	defer db.Close()
	catalog, err := mssqlCaptureCatalog(ctx, db)
	if err != nil {
		return redactDBError(err, source.Password)
	}
	item, exists := catalog[wanted]
	if !exists {
		return nil
	}
	if deletedStartLSN != "" {
		if !strings.EqualFold(deletedStartLSN, item.StartLSN) {
			return c.auditMSSQLCapture("disable.skipped", mssqlSourceKey(task), wanted.SourceTable, item.Instance, "deleted task's start_lsn does not match current capture instance")
		}
	} else {
		matched := false
		for _, usage := range rows {
			if strings.EqualFold(usage.SourceTable, wanted.SourceTable) && strings.EqualFold(usage.CaptureInstance, wanted.Instance) &&
				usage.State == "released" && usage.StartLSN != "" && strings.EqualFold(usage.StartLSN, item.StartLSN) {
				matched = true
				break
			}
		}
		if !matched {
			return c.auditMSSQLCapture("disable.skipped", mssqlSourceKey(task), wanted.SourceTable, item.Instance, "released start_lsn does not match current capture instance")
		}
	}
	if err := c.auditMSSQLCapture("disable.prepare", mssqlSourceKey(task), wanted.SourceTable, item.Instance, reason); err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `EXEC sys.sp_cdc_disable_table @source_schema=@p1,@source_name=@p2,@capture_instance=@p3`, item.Schema, item.Table, item.Instance)
	if err != nil {
		clean := redactDBError(err, source.Password)
		_ = c.auditMSSQLCapture("disable.failed", mssqlSourceKey(task), wanted.SourceTable, item.Instance, clean.Error())
		return clean
	}
	return c.auditMSSQLCapture("disable.succeeded", mssqlSourceKey(task), wanted.SourceTable, item.Instance, reason)
}

func (c *Controller) reconcileMSSQLSource(ctx context.Context, task Task) error {
	group := c.mssqlSourceTasks(task)
	rows, err := c.mssqlCaptureRows(ctx, group)
	if err != nil {
		return err
	}
	for _, candidate := range mssqlCaptureCandidates(rows) {
		if err := c.retireMSSQLCapture(ctx, task, group, candidate, "released by all managed consumers", ""); err != nil {
			return err
		}
	}
	return nil
}

// removeMSSQLCaptureTaskRows removes only this task's two applier identities.
// The returned instances are candidates for post-delete retirement; another
// managed process can still veto them during the mandatory fresh read.
func (c *Controller) removeMSSQLCaptureTaskRows(ctx context.Context, task Task) ([]mssqlDeletedCapture, error) {
	secret, err := os.ReadFile(c.store.path(task.ID, "target.pwd"))
	if err != nil {
		return nil, err
	}
	password := string(secret)
	db, err := openTaskTarget(ctx, task, password)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	table := mssqlCaptureTableSQL(task)
	where := " WHERE (applier_name=" + targetParameter(task, 1) + " AND source_id=" + targetParameter(task, 2) +
		") OR (applier_name=" + targetParameter(task, 3) + " AND source_id=" + targetParameter(task, 4) + ")"
	args := []any{task.ID + "_table", "mssql:" + task.ID + ":table", task.ID + "_view", "mssql:" + task.ID + ":view"}
	rows, err := db.QueryContext(ctx, "SELECT source_table,capture_instance,start_lsn FROM "+table+where, args...)
	if err != nil {
		if targetTableMissing(task, err) {
			return nil, nil
		}
		return nil, redactDBError(err, password)
	}
	set := make(map[mssqlCaptureCandidate]string)
	for rows.Next() {
		var table, instance string
		var startLSN sql.NullString
		if err := rows.Scan(&table, &instance, &startLSN); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if strings.HasPrefix(strings.ToLower(instance), "ticdc_") && startLSN.String != "" {
			set[mssqlCaptureCandidate{strings.ToLower(table), strings.ToLower(instance)}] = startLSN.String
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	if err := c.auditMSSQLCapture("task.delete.prepare", mssqlSourceKey(task), "", "", task.ID); err != nil {
		return nil, err
	}
	_, err = db.ExecContext(ctx, "DELETE FROM "+table+where, args...)
	if err != nil {
		return nil, redactDBError(err, password)
	}
	if err := c.auditMSSQLCapture("task.delete.usage_removed", mssqlSourceKey(task), "", "", task.ID); err != nil {
		return nil, err
	}
	var candidates []mssqlDeletedCapture
	for candidate, startLSN := range set {
		candidates = append(candidates, mssqlDeletedCapture{candidate, startLSN})
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].SourceTable == candidates[j].SourceTable {
			return candidates[i].Instance < candidates[j].Instance
		}
		return candidates[i].SourceTable < candidates[j].SourceTable
	})
	return candidates, nil
}

func (c *Controller) scheduleMSSQLCaptures(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	lastError := make(map[string]string)
	lastErrorAt := make(map[string]time.Time)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			seen := make(map[string]bool)
			for _, task := range c.store.list() {
				if task.Engine != "mssql" || !mssqlReadsChangeTables(task) || seen[mssqlSourceKey(task)] {
					continue
				}
				seen[mssqlSourceKey(task)] = true
				c.captureMu.Lock()
				checkCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
				err := c.reconcileMSSQLSource(checkCtx, task)
				cancel()
				c.captureMu.Unlock()
				key := mssqlSourceKey(task)
				if err != nil && !errors.Is(err, context.Canceled) {
					if lastError[key] != err.Error() || time.Since(lastErrorAt[key]) > 5*time.Minute {
						_ = c.auditMSSQLCapture("reconcile.skipped", key, "", "", err.Error())
						lastError[key], lastErrorAt[key] = err.Error(), time.Now()
					}
				} else if err == nil {
					delete(lastError, key)
					delete(lastErrorAt, key)
				}
			}
		}
	}
}
