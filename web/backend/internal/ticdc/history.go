// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	metricHistoryInterval       = 30 * time.Second
	metricProgressFreshness     = 30 * time.Second
	metricStatisticsInterval    = 30 * time.Minute
	metricHistoryRetention      = 7 * 24 * time.Hour
	metricHistoryMaxPoints      = 720
	metricHistoryCompactAtBytes = 12 << 20
)

var metricHistoryRanges = map[string]time.Duration{
	"1h":  time.Hour,
	"6h":  6 * time.Hour,
	"24h": 24 * time.Hour,
	"7d":  7 * 24 * time.Hour,
}

// MetricHistoryPoint is a durable task-level observation. Pointer fields keep
// unavailable values distinct from a real zero so gaps remain visible in the
// chart instead of being reported as healthy zeroes.
type MetricHistoryPoint struct {
	IncrementalBytes          *int64   `json:"incremental_bytes,omitempty"`
	IncrementalBytesPerSecond *float64 `json:"incremental_bytes_per_second,omitempty"`

	CollectorRSSBytes        *float64 `json:"collector_rss_bytes,omitempty"`
	CollectorCPUPercent      *float64 `json:"collector_cpu_percent,omitempty"`
	CollectorHeapBytes       *float64 `json:"collector_heap_bytes,omitempty"`
	CollectorGCCPUPercent    *float64 `json:"collector_gc_cpu_percent,omitempty"`
	CollectedAt              string   `json:"collected_at"`
	State                    string   `json:"state"`
	Phase                    string   `json:"phase,omitempty"`
	ThroughputRowsPerSecond  float64  `json:"throughput_rows_per_second"`
	IncrementalRowsPerSecond *float64 `json:"incremental_rows_per_second,omitempty"`
	LagSeconds               *float64 `json:"lag_seconds,omitempty"`
	SyncLagSeconds           *float64 `json:"sync_lag_seconds,omitempty"`
	SourceRows               *int64   `json:"source_rows,omitempty"`
	TargetRows               *int64   `json:"target_rows,omitempty"`
	FullSyncedRows           *int64   `json:"full_synced_rows,omitempty"`
	IncrementalSyncedRows    *int64   `json:"incremental_synced_rows,omitempty"`
	WriteCountersPartial     bool     `json:"write_counters_partial,omitempty"`
	WriteCountSince          string   `json:"write_count_since,omitempty"`
	DifferenceRows           *int64   `json:"difference_rows,omitempty"`
	SourceCPUPercent         *float64 `json:"source_cpu_percent,omitempty"`
	SourceMemoryPercent      *float64 `json:"source_memory_percent,omitempty"`
	SourceIOMiBPerSecond     *float64 `json:"source_io_mib_per_second,omitempty"`
	TargetCPUPercent         *float64 `json:"target_cpu_percent,omitempty"`
	TargetMemoryPercent      *float64 `json:"target_memory_percent,omitempty"`
	TargetIOMiBPerSecond     *float64 `json:"target_io_mib_per_second,omitempty"`
	ProcessUp                int      `json:"process_up"`
	ProcessTotal             int      `json:"process_total"`
	LogErrors                int      `json:"log_errors"`
	LogWarnings              int      `json:"log_warnings"`
	RestartCount             int      `json:"restart_count"`
}

type TaskMetricHistory struct {
	TaskID          string               `json:"task_id"`
	Range           string               `json:"range"`
	From            string               `json:"from"`
	To              string               `json:"to"`
	SampleSeconds   int                  `json:"sample_seconds"`
	RetentionDays   int                  `json:"retention_days"`
	AvailablePoints int                  `json:"available_points"`
	Points          []MetricHistoryPoint `json:"points"`
}

func (c *Controller) scheduleMetricHistory(ctx context.Context) {
	c.sampleMetricHistory(ctx, false)
	ticker := time.NewTicker(metricHistoryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.sampleMetricHistory(ctx, false)
			c.collectNextDueStatistics(ctx)
		}
	}
}

// collectNextDueStatistics staggers expensive exact row counts. At most one
// task is sampled per history tick. Snapshot and hand-over events can expire a
// sample before the regular interval; busy sources and failed samples still
// defer collection. This prevents simultaneous scans after a restart.
func (c *Controller) collectNextDueStatistics(ctx context.Context) {
	now := time.Now()
	for _, task := range c.store.list() {
		if task.State != "running" {
			continue
		}
		if c.statisticsDeferral(task) != "" {
			continue
		}
		c.statisticsMu.Lock()
		last := c.statisticsAt[task.ID]
		running := c.statisticsRun[task.ID] != nil
		failed := c.statisticsFailures[task.ID] > 0
		retryAt := c.statisticsRetryAt[task.ID]
		c.statisticsMu.Unlock()
		if running || now.Before(retryAt) {
			continue
		}
		cached, _ := c.CachedStatistics(task.ID)
		if !cached.CountsStale && !failed && !last.IsZero() && now.Sub(last) < metricStatisticsInterval {
			continue
		}
		sampleCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
		if cached.CountsStale {
			_, _ = c.RefreshStatistics(sampleCtx, task.ID)
		} else {
			_, _ = c.Statistics(sampleCtx, task.ID)
		}
		cancel()
		return
	}
}

func (c *Controller) sampleMetricHistory(ctx context.Context, collectStatistics bool) {
	for _, task := range c.store.visibleTasks() {
		if ctx.Err() != nil {
			return
		}
		pointCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
		point, err := c.collectMetricHistoryPoint(pointCtx, task, collectStatistics)
		cancel()
		if err == nil {
			_ = c.appendMetricHistory(task.ID, point)
		}
	}
}

func taskProcessAlive(task Task) bool {
	if processAlive(task.PID) {
		return true
	}
	for _, pid := range task.PIDs {
		if processAlive(pid) {
			return true
		}
	}
	return false
}

func (c *Controller) collectMetricHistoryPoint(ctx context.Context, task Task, collectStatistics bool) (MetricHistoryPoint, error) {
	var metric map[string]interface{}
	if task.State != "running" && !taskProcessAlive(task) {
		telemetry, err := c.groupTelemetry(ctx, task.ID, c.store.tableWorkers(task.ID), false)
		if err != nil {
			return MetricHistoryPoint{}, err
		}
		metric = map[string]interface{}{"ticdc": telemetry}
	} else {
		metric = c.Metrics(ctx, task.ID)
	}
	if metric == nil {
		return MetricHistoryPoint{}, os.ErrNotExist
	}
	now := time.Now()
	if c.historyNow != nil {
		now = c.historyNow()
	}
	point := MetricHistoryPoint{CollectedAt: now.UTC().Format(time.RFC3339), State: task.State}
	if telemetry, ok := metric["ticdc"].(TaskTelemetry); ok {
		phases := make([]string, 0, len(telemetry.Phases))
		for _, phase := range telemetry.Phases {
			if phase.Phase != "" {
				phases = append(phases, phase.Phase)
			}
		}
		point.ThroughputRowsPerSecond = telemetryThroughput(telemetry)
		point.IncrementalRowsPerSecond = incrementalWriteRate(telemetry)
		if n := telemetry.NativeWrites; n != nil && !n.Stale {
			point.IncrementalBytes = cloneInt64(n.Bytes)
			if point.IncrementalRowsPerSecond != nil {
				point.IncrementalBytesPerSecond = cloneFloat64(n.BytesPerSecond)
			}
		}
		sort.Strings(phases)
		point.Phase = strings.Join(uniqueStrings(phases), ",")
		point.ProcessTotal = len(telemetry.Processes)
		for _, process := range telemetry.Processes {
			if process.Up {
				point.ProcessUp++
			}
		}
		collectProcessResourceHistory(&point, telemetry.Processes)
		for _, count := range telemetry.LogErrors {
			point.LogErrors += count
		}
		for _, count := range telemetry.LogWarnings {
			point.LogWarnings += count
		}
		point.RestartCount = telemetry.RestartCount
		point.LagSeconds = latestCheckpointAge(now, telemetry.Checkpoints)
		point.SyncLagSeconds = latestCheckpointSyncLag(telemetry.Checkpoints)
	}
	point.SourceCPUPercent = metricNumber(metric["source"], "cpu")
	point.SourceMemoryPercent = metricNumber(metric["source"], "memory")
	point.SourceIOMiBPerSecond = metricNumber(metric["source"], "io")
	point.TargetCPUPercent = metricNumber(metric["target"], "cpu")
	point.TargetMemoryPercent = metricNumber(metric["target"], "memory")
	point.TargetIOMiBPerSecond = metricNumber(metric["target"], "io")

	statistics, ok := c.cachedTaskStatistics(task.ID)
	if collectStatistics {
		if current, err := c.Statistics(ctx, task.ID); err == nil {
			statistics, ok = current, true
		}
	}
	statistics = c.refreshLogCounters(task, statistics)
	if len(task.AddedTables) > 0 {
		var err error
		statistics, err = c.DisplayStatistics(ctx, task.ID, false)
		if err != nil {
			return MetricHistoryPoint{}, err
		}
	}
	point.FullSyncedRows = cloneInt64(statistics.FullSyncedRows)
	point.IncrementalSyncedRows = cloneInt64(statistics.IncrementalSyncedRows)
	point.WriteCountersPartial = statistics.WriteCountersPartial
	point.WriteCountSince = statistics.WriteCountSince
	if ok {
		if point.LagSeconds == nil {
			point.LagSeconds = cloneFloat64(statistics.LagSeconds)
		}
		point.SourceRows = cloneInt64(statistics.SourceRows)
		point.TargetRows = cloneInt64(statistics.TargetRows)
		point.DifferenceRows = cloneInt64(statistics.DifferenceRows)
	}
	return point, nil
}

func latestCheckpointSyncLag(checkpoints []Checkpoint) *float64 {
	var lag *float64
	for _, checkpoint := range checkpoints {
		if checkpoint.SyncLagSeconds == nil {
			continue
		}
		if lag == nil || *checkpoint.SyncLagSeconds > *lag {
			value := *checkpoint.SyncLagSeconds
			lag = &value
		}
	}
	return lag
}

func telemetryThroughput(telemetry TaskTelemetry) float64 {
	var throughput float64
	if _, havePhase := telemetry.Phases["table"]; !havePhase && telemetry.NativeWrites != nil {
		throughput += livePhaseThroughput(telemetry, "table", SyncProgress{})
	}
	for kind, phase := range telemetry.Phases {
		throughput += livePhaseThroughput(telemetry, kind, phase)
	}
	return throughput
}

// A fresh applier window can report incremental activity even when a crash
// left a gap in the task's cumulative write totals.
func incrementalWriteRate(telemetry TaskTelemetry) *float64 {
	const kind = "table"
	if n := telemetry.NativeWrites; n != nil {
		if telemetry.State != "running" || n.Stale || !telemetry.Processes[kind].Up || telemetry.PipelineHealth[kind].affected() {
			return nil
		}
		return cloneFloat64(n.RowsPerSecond)
	}
	phase := telemetry.Phases[kind]
	age, known := telemetry.ProgressAgeSeconds[kind]
	if telemetry.State != "running" || !telemetry.Processes[kind].Up ||
		telemetry.PipelineHealth[kind].affected() || !known || age > metricProgressFreshness.Seconds() ||
		phase.WrittenChangeRows == nil || phase.WindowSeconds <= 0 {
		return nil
	}
	rate := float64(*phase.WrittenChangeRows) / phase.WindowSeconds
	return &rate
}

// Retained progress describes a completed window. A fresh log alone does not
// mean the task or its writer is still running.
func livePhaseThroughput(telemetry TaskTelemetry, kind string, phase SyncProgress) float64 {
	if kind == "table" && telemetry.NativeWrites != nil {
		if rate := incrementalWriteRate(telemetry); rate != nil {
			return *rate
		}
		return 0
	}
	if telemetry.PipelineHealth[kind].affected() {
		return 0
	}
	age, known := telemetry.ProgressAgeSeconds[kind]
	if !known {
		age = telemetry.LogAgeSeconds[kind]
	}
	if telemetry.State != "running" || age > metricProgressFreshness.Seconds() {
		return 0
	}
	if process, known := telemetry.Processes[kind]; known && !process.Up {
		return 0
	}
	return phaseThroughput(phase)
}

func phaseThroughput(phase SyncProgress) float64 {
	if phase.Phase == "snapshot" {
		if phase.WindowRowsPerSecond != nil {
			return *phase.WindowRowsPerSecond
		}
		return 0
	}
	if phase.Phase == "writing" || phase.Phase == "incremental" {
		return phase.WrittenRowsPerSecond
	}
	return 0
}

func latestCheckpointAge(now time.Time, checkpoints []Checkpoint) *float64 {
	var latest time.Time
	for _, checkpoint := range checkpoints {
		updated, err := time.Parse(time.RFC3339, checkpoint.UpdatedAt)
		if err == nil && updated.After(latest) {
			latest = updated
		}
	}
	if latest.IsZero() {
		return nil
	}
	age := nonNegative(now.Sub(latest).Seconds())
	return &age
}

func (c *Controller) cachedTaskStatistics(id string) (TaskStatistics, bool) {
	c.statisticsMu.Lock()
	defer c.statisticsMu.Unlock()
	statistics, ok := c.statistics[id]
	return statistics, ok
}

func (c *Controller) appendMetricHistory(id string, point MetricHistoryPoint) error {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	path := c.store.path(id, "metrics-history.jsonl")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	data, err := json.Marshal(point)
	if err == nil {
		_, err = file.Write(append(data, '\n'))
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if info, statErr := os.Stat(path); statErr == nil && info.Size() >= metricHistoryCompactAtBytes {
		return c.compactMetricHistoryLocked(path, time.Now().Add(-metricHistoryRetention))
	}
	return nil
}

func (c *Controller) compactMetricHistoryLocked(path string, cutoff time.Time) error {
	points, err := readMetricHistoryFile(path)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	for _, point := range points {
		at, err := time.Parse(time.RFC3339, point.CollectedAt)
		if err == nil && !at.Before(cutoff) {
			if err := encoder.Encode(point); err != nil {
				file.Close()
				return err
			}
		}
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (c *Controller) MetricHistory(id, selectedRange string) (TaskMetricHistory, error) {
	if _, ok := c.store.get(id); !ok {
		return TaskMetricHistory{}, os.ErrNotExist
	}
	window, ok := metricHistoryRanges[selectedRange]
	if !ok {
		return TaskMetricHistory{}, errors.New("历史范围仅支持 1h、6h、24h 或 7d")
	}
	now := time.Now()
	if c.historyNow != nil {
		now = c.historyNow()
	}
	cutoff := now.Add(-window)
	c.historyMu.Lock()
	points, err := readMetricHistoryFile(c.store.path(id, "metrics-history.jsonl"))
	c.historyMu.Unlock()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return TaskMetricHistory{}, err
	}
	filtered := make([]MetricHistoryPoint, 0, len(points))
	for _, point := range points {
		at, parseErr := time.Parse(time.RFC3339, point.CollectedAt)
		if parseErr == nil && !at.Before(cutoff) && !at.After(now.Add(time.Minute)) {
			filtered = append(filtered, point)
		}
	}
	available := len(filtered)
	filtered = limitMetricHistoryPoints(filtered, metricHistoryMaxPoints)
	return TaskMetricHistory{
		TaskID: id, Range: selectedRange, From: cutoff.UTC().Format(time.RFC3339), To: now.UTC().Format(time.RFC3339),
		SampleSeconds: int(metricHistoryInterval.Seconds()), RetentionDays: int(metricHistoryRetention.Hours() / 24),
		AvailablePoints: available, Points: filtered,
	}, nil
}

func readMetricHistoryFile(path string) ([]MetricHistoryPoint, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	points := []MetricHistoryPoint{}
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	for scanner.Scan() {
		var point MetricHistoryPoint
		if json.Unmarshal(scanner.Bytes(), &point) == nil && point.CollectedAt != "" {
			points = append(points, point)
		}
	}
	return points, scanner.Err()
}

func limitMetricHistoryPoints(points []MetricHistoryPoint, limit int) []MetricHistoryPoint {
	if len(points) <= limit || limit < 2 {
		return points
	}
	result := make([]MetricHistoryPoint, 0, limit)
	step := float64(len(points)-1) / float64(limit-1)
	last := -1
	for i := 0; i < limit; i++ {
		index := int(math.Round(float64(i) * step))
		if index != last {
			result = append(result, points[index])
			last = index
		}
	}
	return result
}

func metricNumber(value interface{}, name string) *float64 {
	text := ""
	switch metric := value.(type) {
	case map[string]string:
		text = metric[name]
	case HostMetric:
		switch name {
		case "cpu":
			text = metric.CPU
		case "memory":
			text = metric.Memory
		case "io":
			text = metric.IO
		}
	}
	fields := strings.Fields(strings.TrimSpace(strings.TrimSuffix(text, "%")))
	if len(fields) == 0 || fields[0] == "—" {
		return nil
	}
	parsed, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return nil
	}
	return &parsed
}

func uniqueStrings(values []string) []string {
	result := values[:0]
	for _, value := range values {
		if len(result) == 0 || result[len(result)-1] != value {
			result = append(result, value)
		}
	}
	return result
}

func cloneInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func cloneFloat64(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}
