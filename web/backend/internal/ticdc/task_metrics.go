// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

// TaskProcessMetric is the black-box health of one TiCDC child process.
type TaskProcessMetric struct {
	PID       int               `json:"pid,omitempty"`
	Up        bool              `json:"up"`
	Resources *ProcessResources `json:"resources,omitempty"`
}

// TaskTelemetry is collected without modifying or embedding TiCDC. Process
// state comes from the child process, progress and warnings come from its log,
// and durable progress comes from TiCDC's checkpoint table in TiDB.
type TaskTelemetry struct {
	NativeWrites         *NativeWrites                `json:"native_writes,omitempty"`
	ObjectStatus         ObjectRuntimeReport          `json:"object_status"`
	TaskID               string                       `json:"task_id" public:"identifier"`
	Engine               string                       `json:"engine"`
	State                string                       `json:"state"`
	CollectedAt          string                       `json:"collected_at"`
	Processes            map[string]TaskProcessMetric `json:"processes"`
	Checkpoints          []Checkpoint                 `json:"checkpoints"`
	Phases               map[string]SyncProgress      `json:"phases"`
	PipelineHealth       map[string]PipelineHealth    `json:"pipeline_health"`
	LogErrors            map[string]int               `json:"log_errors"`
	LogWarnings          map[string]int               `json:"log_warnings"`
	ViewVerifyMismatches map[string]int64             `json:"view_verify_mismatches"`

	SnapshotWatch      map[string]SnapshotWatch `json:"snapshot_watch,omitempty"`
	ProgressAgeSeconds map[string]float64       `json:"progress_age_seconds"`
	LogAgeSeconds      map[string]float64       `json:"log_age_seconds"`
	CheckpointError    string                   `json:"checkpoint_error,omitempty"`
	KeepAlive          bool                     `json:"keep_alive"`
	AutoResume         bool                     `json:"auto_resume"`
	RestartCount       int                      `json:"restart_count"`
	RestartStreak      int                      `json:"restart_streak"`
	LastRestartAt      string                   `json:"last_restart_at,omitempty"`
	LastExitReason     string                   `json:"last_exit_reason,omitempty"`
	NextRestartAt      string                   `json:"next_restart_at,omitempty"`
}

func (c *Controller) TaskTelemetry(ctx context.Context, id string) (TaskTelemetry, error) {
	return c.groupTelemetry(ctx, id, c.store.tableWorkers(id), true)
}

func (c *Controller) taskTelemetry(ctx context.Context, id string, readCheckpoints bool) (TaskTelemetry, error) {
	task, ok := c.store.get(id)
	if !ok {
		return TaskTelemetry{}, os.ErrNotExist
	}
	now := time.Now()
	out := TaskTelemetry{
		ObjectStatus: objectRuntimeReport(c.store, task),
		TaskID:       id, Engine: task.Engine, State: task.State, CollectedAt: now.UTC().Format(time.RFC3339),
		Processes: make(map[string]TaskProcessMetric), Phases: make(map[string]SyncProgress),
		PipelineHealth: make(map[string]PipelineHealth),
		LogErrors:      make(map[string]int), LogWarnings: make(map[string]int), ViewVerifyMismatches: make(map[string]int64), LogAgeSeconds: make(map[string]float64), ProgressAgeSeconds: make(map[string]float64),
		KeepAlive: task.KeepAlive, AutoResume: task.AutoResume, RestartCount: task.RestartCount,
		RestartStreak: task.RestartStreak, LastRestartAt: task.LastRestartAt,
		LastExitReason: c.redactTaskSecrets(id, task.LastExitReason), NextRestartAt: task.NextRestartAt,
	}
	for _, kind := range kinds(task) {
		out.LogErrors[kind] = 0
		out.LogWarnings[kind] = 0
		out.ViewVerifyMismatches[kind] = 0
		pid := task.PIDs[kind]
		if pid == 0 && len(task.PIDs) == 0 {
			pid = task.PID
		}
		process := TaskProcessMetric{PID: pid, Up: processAlive(pid)}
		if process.Up {
			process.Resources = readProcessResources(c.store.path(id, kind+"-resources.json"), pid, now, task.LastStartedAt)
		}
		out.Processes[kind] = process
		c.store.writeCountersMu.Lock()
		ledger := c.readWriteCounterLedger(task, kind)
		c.store.writeCountersMu.Unlock()
		out.PipelineHealth[kind] = ledger.Health.at(now)
		path := c.store.path(id, kind+".log")
		text := c.diagnosticLog(ctx, task, kind)
		lines := normalizedSyncLogLines(text)
		for i := len(lines) - 1; i >= 0; i-- {
			if phase, ok := parseSyncProgress(lines[i]); ok {
				if phase.Scope != "view" {
					out.ViewVerifyMismatches[kind] += phase.VerifyMismatches
				}

			}
			if strings.Contains(lines[i], "[ERROR]") {
				out.LogErrors[kind]++
			}
			if strings.Contains(lines[i], "[WARN]") {
				out.LogWarnings[kind]++
			}
		}
		if phase, ok := latestSyncProgress(lines); ok {
			out.Phases[kind] = phase
			if at, err := time.Parse(time.RFC3339Nano, phase.RecordedAt); err == nil {
				out.ProgressAgeSeconds[kind] = nonNegative(now.Sub(at).Seconds())
			}
		}
		if watch, ok := latestSnapshotWatch(lines); ok {
			if out.SnapshotWatch == nil {
				out.SnapshotWatch = make(map[string]SnapshotWatch)
			}
			out.SnapshotWatch[kind] = watch
		}
		if info, err := os.Stat(path); err == nil {
			out.LogAgeSeconds[kind] = nonNegative(now.Sub(info.ModTime()).Seconds())
		}
	}

	out.NativeWrites = c.store.nativeWrites(task).total
	if !readCheckpoints {
		return out, nil
	}
	password, err := os.ReadFile(c.store.path(id, "target.pwd"))
	if err != nil {
		out.CheckpointError = "目标库凭据不可用"
		return out, nil
	}
	out.Checkpoints, err = c.readMonitoringCheckpoints(ctx, task, string(password))
	if err != nil {
		out.CheckpointError = redactDBError(err, string(password)).Error()
	}
	return out, nil
}

// LocalTaskTelemetry reads logs and process state only. Global UI refreshes must
// not open a target database connection for every configured task.
func (c *Controller) LocalTaskTelemetry(ctx context.Context) []TaskTelemetry {
	return c.allTaskTelemetry(ctx, false)
}

func (c *Controller) AllTaskTelemetry(ctx context.Context) []TaskTelemetry {
	return c.allTaskTelemetry(ctx, true)
}

func (c *Controller) allTaskTelemetry(ctx context.Context, readCheckpoints bool) []TaskTelemetry {
	tasks := c.store.list()
	workers := make(map[string][]Task)
	for _, task := range tasks {
		if task.parentID != "" {
			workers[task.parentID] = append(workers[task.parentID], task)
		}
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].ID < tasks[j].ID })
	out := make([]TaskTelemetry, 0, len(tasks))
	for _, task := range tasks {
		if task.parentID != "" {
			continue
		}
		metric, err := c.groupTelemetry(ctx, task.ID, workers[task.ID], readCheckpoints)
		if err == nil {
			out = append(out, metric)
		}
		if ctx.Err() != nil {
			break
		}
	}
	return out
}

// PrometheusMetrics converts TiCDC black-box telemetry into the text format
// consumed by Prometheus. The retained-log warning/error values are gauges
// because TiCDC log retention may remove old entries.
func (c *Controller) PrometheusMetrics(ctx context.Context) string {
	telemetry := c.AllTaskTelemetry(ctx)
	var out strings.Builder
	promHelp(&out, "dbnginx_web_ticdc_task_info", "TiCDC task identity and current state.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_process_up", "Whether the TiCDC child process is alive.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_pipeline_unhealthy", "Whether a running TiCDC pipeline has an unresolved internal failure or schema recovery.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_checkpoint_commit_sequence", "Durable TiCDC checkpoint commit sequence.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_checkpoint_position_offset", "Durable TiCDC source position offset.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_checkpoint_age_seconds", "Seconds since the durable TiCDC checkpoint was updated.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_sync_lag_seconds", "Seconds from source transaction commit to its durable TiDB checkpoint.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_phase_info", "Most recent TiCDC log progress phase.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_snapshot_progress_ratio", "Latest TiCDC snapshot completion ratio from logs; absent while the rows of the snapshot are unknown.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_snapshot_objects_total", "Objects of the current TiCDC parallel snapshot.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_snapshot_objects_done", "Objects the current TiCDC snapshot copied, before a restart included.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_snapshot_objects_reading", "Objects the current TiCDC snapshot is copying.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_snapshot_objects_resumed_total", "Objects a restarted TiCDC snapshot had copied before the restart.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_snapshot_prepare_seconds", "Seconds a step of the TiCDC snapshot preparation took, or has taken so far.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_snapshot_first_row_wait_seconds", "Seconds the TiCDC snapshot object waiting longest for its first row has waited.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_snapshot_last_progress_age_seconds", "Seconds since the TiCDC snapshot last wrote rows or copied an object.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_rows_per_second", "Current TiCDC snapshot or incremental throughput; inactive writers and stale log samples are reported as zero.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_log_errors", "Errors in the retained TiCDC log tail.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_log_warnings", "Warnings in the retained TiCDC log tail.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_view_verify_mismatches", "View local evaluation verification mismatches in the retained current-run log tail.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_log_age_seconds", "Seconds since the TiCDC log file was modified.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_checkpoint_collection_error", "Whether checkpoint collection failed.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_keepalive_enabled", "Whether backend keep-alive is enabled for the TiCDC task.", "gauge")
	promHelp(&out, "dbnginx_web_ticdc_restart_total", "Successful automatic TiCDC task restarts.", "counter")
	promHelp(&out, "dbnginx_web_ticdc_restart_pending", "Whether the TiCDC task is waiting for automatic restart.", "gauge")
	now := time.Now()
	for _, task := range telemetry {
		base := map[string]string{"task_id": task.TaskID, "engine": task.Engine}
		labels := cloneLabels(base)
		labels["state"] = task.State
		promSample(&out, "dbnginx_web_ticdc_task_info", labels, 1)
		for _, kind := range sortedKeys(task.PipelineHealth) {
			labels = cloneLabels(base)
			labels["kind"] = kind
			value := float64(0)
			if (task.State == "running" || task.State == "starting") && task.PipelineHealth[kind].affected() {
				value = 1
			}
			promSample(&out, "dbnginx_web_ticdc_pipeline_unhealthy", labels, value)
		}
		for _, kind := range sortedKeys(task.Processes) {
			labels = cloneLabels(base)
			labels["kind"] = kind
			value := float64(0)
			if task.Processes[kind].Up {
				value = 1
			}
			promSample(&out, "dbnginx_web_ticdc_process_up", labels, value)
		}
		for _, checkpoint := range task.Checkpoints {
			labels = cloneLabels(base)
			labels["kind"] = checkpoint.Kind
			if checkpoint.Source != "" {
				labels["kind"] = checkpoint.Source
			}
			promSample(&out, "dbnginx_web_ticdc_checkpoint_commit_sequence", labels, float64(checkpoint.CommitSeq))
			promSample(&out, "dbnginx_web_ticdc_checkpoint_position_offset", labels, float64(checkpoint.PositionOffset))
			if updated, err := time.Parse(time.RFC3339, checkpoint.UpdatedAt); err == nil {
				promSample(&out, "dbnginx_web_ticdc_checkpoint_age_seconds", labels, nonNegative(now.Sub(updated).Seconds()))
			}
			if checkpoint.SyncLagSeconds != nil {
				promSample(&out, "dbnginx_web_ticdc_sync_lag_seconds", labels, *checkpoint.SyncLagSeconds)
			}
		}
		for _, kind := range sortedKeys(task.Phases) {
			phase := task.Phases[kind]
			labels = cloneLabels(base)
			labels["kind"], labels["phase"] = kind, phase.Phase
			promSample(&out, "dbnginx_web_ticdc_phase_info", labels, 1)
			delete(labels, "phase")
			if phase.Phase == "snapshot" && !phase.PercentUnknown {
				promSample(&out, "dbnginx_web_ticdc_snapshot_progress_ratio", labels, phase.Percent/100)
			}
			rate := livePhaseThroughput(task, kind, phase)
			promSample(&out, "dbnginx_web_ticdc_rows_per_second", labels, rate)
		}
		for _, kind := range sortedKeys(task.SnapshotWatch) {
			promSnapshotWatch(&out, base, kind, task.SnapshotWatch[kind], now)
		}
		for _, kind := range sortedKeys(task.LogErrors) {
			labels = cloneLabels(base)
			labels["kind"] = kind
			promSample(&out, "dbnginx_web_ticdc_log_errors", labels, float64(task.LogErrors[kind]))
			promSample(&out, "dbnginx_web_ticdc_log_warnings", labels, float64(task.LogWarnings[kind]))
			promSample(&out, "dbnginx_web_ticdc_view_verify_mismatches", labels, float64(task.ViewVerifyMismatches[kind]))
			if age, ok := task.LogAgeSeconds[kind]; ok {
				promSample(&out, "dbnginx_web_ticdc_log_age_seconds", labels, age)
			}
		}
		errorValue := float64(0)
		if task.CheckpointError != "" {
			errorValue = 1
		}
		promSample(&out, "dbnginx_web_ticdc_checkpoint_collection_error", base, errorValue)
		keepAliveValue, pendingValue := float64(0), float64(0)
		if task.KeepAlive {
			keepAliveValue = 1
		}
		if task.KeepAlive && task.AutoResume && (task.State == "failed" || task.State == "interrupted") {
			pendingValue = 1
		}
		promSample(&out, "dbnginx_web_ticdc_keepalive_enabled", base, keepAliveValue)
		promSample(&out, "dbnginx_web_ticdc_restart_total", base, float64(task.RestartCount))
		promSample(&out, "dbnginx_web_ticdc_restart_pending", base, pendingValue)
	}
	return out.String()
}

func promHelp(out *strings.Builder, name, help, kind string) {
	fmt.Fprintf(out, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
}

func promSample(out *strings.Builder, name string, labels map[string]string, value float64) {
	keys := sortedKeys(labels)
	out.WriteString(name)
	if len(keys) > 0 {
		out.WriteByte('{')
		for i, key := range keys {
			if i > 0 {
				out.WriteByte(',')
			}
			fmt.Fprintf(out, `%s="%s"`, key, promLabel(labels[key]))
		}
		out.WriteByte('}')
	}
	out.WriteByte(' ')
	out.WriteString(strconv.FormatFloat(value, 'g', -1, 64))
	out.WriteByte('\n')
}

func promLabel(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, "\n", `\n`)
	return strings.ReplaceAll(value, `"`, `\"`)
}

func cloneLabels(labels map[string]string) map[string]string {
	out := make(map[string]string, len(labels)+1)
	for key, value := range labels {
		out[key] = value
	}
	return out
}

func nonNegative(value float64) float64 {
	if value < 0 {
		return 0
	}
	return value
}

func sortedKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// promSnapshotWatch writes the gauges of a snapshot by its objects, with low
// cardinality: the names of the objects stay in the API and the logs.
func promSnapshotWatch(out *strings.Builder, base map[string]string, kind string, watch SnapshotWatch, now time.Time) {
	if watch.State == "" {
		return
	}
	labels := cloneLabels(base)
	labels["kind"] = kind
	reading := int64(len(watch.Copying))
	if watch.Status != nil {
		reading = watch.Status.ObjectsReading
	}
	if watch.Objects > 0 {
		promSample(out, "dbnginx_web_ticdc_snapshot_objects_total", labels, float64(watch.Objects))
		promSample(out, "dbnginx_web_ticdc_snapshot_objects_done", labels, float64(watch.Copied))
		promSample(out, "dbnginx_web_ticdc_snapshot_objects_reading", labels, float64(reading))
		promSample(out, "dbnginx_web_ticdc_snapshot_objects_resumed_total", labels, float64(watch.Resumed))
	}
	steps := map[string]float64{}
	for _, p := range watch.Preparations {
		steps[p.Step] = p.Seconds
	}
	if watch.State == "preparing" && watch.Prepare != nil {
		steps[watch.Prepare.Step] = watch.Prepare.SlowestSeconds
	}
	for _, step := range sortedKeys(steps) {
		stepLabels := cloneLabels(labels)
		stepLabels["step"] = strings.ReplaceAll(step, " ", "_")
		promSample(out, "dbnginx_web_ticdc_snapshot_prepare_seconds", stepLabels, steps[step])
	}
	if watch.State == "done" {
		return
	}
	wait := watch.FirstRowWaitSeconds
	for _, item := range watch.Copying {
		if item.NoRowYet && item.Seconds > wait {
			wait = item.Seconds
		}
	}
	promSample(out, "dbnginx_web_ticdc_snapshot_first_row_wait_seconds", labels, wait)
	age := watch.UnchangedSeconds
	if watch.Status != nil {
		age = watch.Status.LastProgressAgeSeconds
	}
	if recorded, err := time.Parse(time.RFC3339Nano, watch.RecordedAt); err == nil {
		age += nonNegative(now.Sub(recorded).Seconds())
	}
	promSample(out, "dbnginx_web_ticdc_snapshot_last_progress_age_seconds", labels, age)
}
