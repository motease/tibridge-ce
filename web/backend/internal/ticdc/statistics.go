// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const statisticsQueryTimeout = 3 * time.Second
const statisticsCacheTTL = 30 * time.Minute
const targetStatisticsPrefix = "目标库: "

type ObjectStatistics struct {
	NativeWrites *NativeWrites `json:"native_writes,omitempty"`

	Source                string `json:"source" public:"identifier"`
	Kind                  string `json:"kind" public:"identifier"`
	Target                string `json:"target" public:"identifier"`
	SourceRows            *int64 `json:"source_rows"`
	TargetRows            *int64 `json:"target_rows"`
	NativeSnapshotRows    *int64 `json:"native_snapshot_rows,omitempty"`
	FullSyncedRows        *int64 `json:"full_synced_rows"`
	IncrementalSyncedRows *int64 `json:"incremental_synced_rows"`
	WriteCountersPartial  bool   `json:"write_counters_partial,omitempty"`
	DifferenceRows        *int64 `json:"difference_rows"`
	State                 string `json:"state"`
	Status                string `json:"status"`
	Error                 string `json:"error,omitempty"`
	CountsStale           bool   `json:"counts_stale,omitempty"`
	targetErrorAt         time.Time
}

type TaskStatistics struct {
	NativeWrites          *NativeWrites      `json:"native_writes,omitempty"`
	TaskID                string             `json:"task_id" public:"identifier"`
	State                 string             `json:"state"`
	Status                string             `json:"status"`
	SourceRows            *int64             `json:"source_rows"`
	TargetRows            *int64             `json:"target_rows"`
	FullSyncedRows        *int64             `json:"full_synced_rows"`
	IncrementalSyncedRows *int64             `json:"incremental_synced_rows"`
	WriteCountersPartial  bool               `json:"write_counters_partial,omitempty"`
	WriteCountSince       string             `json:"write_count_since,omitempty"`
	WriteCountAt          string             `json:"write_count_at,omitempty"`
	DifferenceRows        *int64             `json:"difference_rows"`
	LastCheckpoint        *Checkpoint        `json:"last_checkpoint,omitempty"`
	LagSeconds            *float64           `json:"lag_seconds,omitempty"`
	Objects               []ObjectStatistics `json:"objects"`
	CollectedAt           string             `json:"collected_at"`
	CountType             string             `json:"count_type"`
	DeferredReason        string             `json:"deferred_reason,omitempty"`
	NextSampleAt          string             `json:"next_sample_at,omitempty"`
	Cached                bool               `json:"cached,omitempty"`
	CountsStale           bool               `json:"counts_stale,omitempty"`
	Semantics             map[string]string  `json:"semantics"`
}

type StatisticsSummary struct {
	TaskCount      int `json:"task_count"`
	AvailableTasks int `json:"available_tasks"`
	ObjectCount    int `json:"object_count"`
	TableCount     int `json:"table_count"`

	SourceRows            *int64 `json:"source_rows"`
	TargetRows            *int64 `json:"target_rows"`
	FullSyncedRows        *int64 `json:"full_synced_rows"`
	IncrementalSyncedRows *int64 `json:"incremental_synced_rows"`
	WriteCountersPartial  bool   `json:"write_counters_partial,omitempty"`
	DifferenceRows        *int64 `json:"difference_rows"`
	Partial               bool   `json:"partial"`
	CollectedAt           string `json:"collected_at"`
}

// StatisticsSummary aggregates the latest completed per-task snapshots. It
// never starts new COUNT queries, so opening the task list does not add load to
// every source database. The background history sampler refreshes these
// snapshots and missing tasks are reported through Partial/AvailableTasks.
func (c *Controller) StatisticsSummary() StatisticsSummary {
	tasks := c.store.list()
	out := StatisticsSummary{}
	for _, task := range tasks {
		if task.parentID == "" {
			out.TaskCount++
		}
		out.ObjectCount += len(task.Objects)
		for _, object := range task.Objects {
			if object.Kind == "table" {
				out.TableCount++
			}
		}
	}
	c.statisticsMu.Lock()
	snapshots := make(map[string]TaskStatistics, len(c.statistics))
	for id, snapshot := range c.statistics {
		snapshots[id] = snapshot
	}
	c.statisticsMu.Unlock()

	var sourceRows, targetRows, fullRows, incrementalRows, differenceRows int64
	var sourceKnown, targetKnown, fullKnown, incrementalKnown, differenceKnown bool
	for _, task := range tasks {
		statistics, ok := snapshots[task.ID]
		if ok {
			if task.parentID == "" {
				out.AvailableTasks++
			}
			if statistics.CollectedAt > out.CollectedAt {
				out.CollectedAt = statistics.CollectedAt
			}
		} else {
			out.Partial = true
			statistics = TaskStatistics{TaskID: task.ID, Objects: make([]ObjectStatistics, len(task.Objects))}
			for index, object := range task.Objects {
				statistics.Objects[index] = ObjectStatistics{Source: object.Source, Kind: object.Kind, Target: object.TargetSchema + "." + object.TargetTable}
			}
		}
		statistics = c.refreshLogCounters(task, statistics)
		if statistics.WriteCountersPartial || (task.Incremental == nil && statistics.FullSyncedRows == nil) || statistics.IncrementalSyncedRows == nil {
			out.WriteCountersPartial = true
		}
		if statistics.SourceRows != nil {
			sourceRows += *statistics.SourceRows
			sourceKnown = true
		}
		if statistics.TargetRows != nil {
			targetRows += *statistics.TargetRows
			targetKnown = true
		}
		if statistics.FullSyncedRows != nil {
			fullRows += *statistics.FullSyncedRows
			fullKnown = true
		}
		if statistics.IncrementalSyncedRows != nil {
			incrementalRows += *statistics.IncrementalSyncedRows
			incrementalKnown = true
		}
		if statistics.DifferenceRows != nil {
			differenceRows += *statistics.DifferenceRows
			differenceKnown = true
		}
	}
	if sourceKnown {
		out.SourceRows = int64Pointer(sourceRows)
	}
	if targetKnown {
		out.TargetRows = int64Pointer(targetRows)
	}
	if fullKnown {
		out.FullSyncedRows = int64Pointer(fullRows)
	}
	if incrementalKnown {
		out.IncrementalSyncedRows = int64Pointer(incrementalRows)
	}
	if differenceKnown {
		out.DifferenceRows = int64Pointer(differenceRows)
	}
	out.Partial = out.Partial || out.AvailableTasks < out.TaskCount || out.WriteCountersPartial
	return out
}

// CachedStatistics returns the latest exact row-count snapshot and refreshes
// cheap log-derived counters. It never connects to a source or target database.
// Automatic UI polling must use this path; exact COUNT queries are reserved for
// the staggered background sampler and explicit user requests.
func (c *Controller) CachedStatistics(id string) (TaskStatistics, error) {
	task, ok := c.store.get(id)
	if !ok {
		return TaskStatistics{}, os.ErrNotExist
	}
	c.statisticsMu.Lock()
	result, exists := c.statistics[id]
	c.statisticsMu.Unlock()
	if !exists {
		result = TaskStatistics{
			TaskID: task.ID, State: task.State, Status: "pending", Cached: true,
			Objects: make([]ObjectStatistics, len(task.Objects)),
		}
		for index, object := range task.Objects {
			result.Objects[index] = ObjectStatistics{
				Source: object.Source, Kind: object.Kind,
				Target: object.TargetSchema + "." + object.TargetTable,
				State:  task.State, Status: "pending",
			}
		}
	}
	result.State = task.State
	result.Cached = true
	result.CountType = "cache"
	return c.refreshLogCounters(task, result), nil
}

// Row counts retain their sampling time and TTL. Write counts use local
// worker reports, so routine polling doesn't need to query either database.
func (c *Controller) refreshLogCounters(task Task, result TaskStatistics) TaskStatistics {
	logs := c.taskLogStatistics(task)
	result.Objects = append([]ObjectStatistics(nil), result.Objects...)
	sampledAt, sampleTimeErr := time.Parse(time.RFC3339Nano, result.CollectedAt)
	clearedInitializationError := false
	counts := map[string]int{}
	for _, object := range task.Objects {
		counts[object.Kind]++
	}
	for i := range result.Objects {
		item := &result.Objects[i]
		item.State = task.State
		changedAt := logs.countChanged[canonicalObjectName(task, item.Source)]
		if targetAt := logs.countChanged[canonicalObjectName(task, item.Target)]; targetAt.After(changedAt) {
			changedAt = targetAt
		}
		if sampleTimeErr == nil && changedAt.After(sampledAt) {
			item.CountsStale = true
			item.SourceRows, item.TargetRows, item.DifferenceRows = nil, nil, nil
			result.CountsStale = true
		}
		// An initial sample can precede automatic target creation. A later
		// successful CREATE invalidates that missing-table error, but does not
		// provide an exact row count or justify querying the source again.
		createdAt := logs.targetCreatedAt[strings.ToLower(item.Target)]
		// A queued COUNT may run after CREATE even if the batch started before it.
		failedAt := item.targetErrorAt
		if failedAt.IsZero() {
			failedAt = sampledAt
		}
		if !failedAt.IsZero() && createdAt.After(failedAt) && item.TargetRows == nil && item.Error != "" {
			parts := strings.Split(item.Error, "；")
			remaining := make([]string, 0, len(parts))
			removed := false
			for _, part := range parts {
				if strings.HasPrefix(part, targetStatisticsPrefix+"Error 1146:") || strings.HasPrefix(part, "TiDB: Error 1146:") {
					removed = true
					continue
				}
				if part != "" {
					remaining = append(remaining, part)
				}
			}
			if removed {
				clearedInitializationError = true
				item.Error = strings.Join(remaining, "；")
				if item.Error == "" {
					item.Status = "pending"
				}
			}
		}
		item.FullSyncedRows, item.IncrementalSyncedRows, item.NativeSnapshotRows = nil, nil, nil
		item.WriteCountersPartial = false
		item.NativeWrites = nil
		if rows, ok := logs.fullRows[canonicalObjectName(task, item.Source)]; ok {
			item.NativeSnapshotRows = int64Pointer(rows)
		}
		if counts[item.Kind] == 1 {
			if rows, ok := logs.snapshotWritten[item.Kind]; ok {
				item.FullSyncedRows = int64Pointer(rows)
			}
			if rows, ok := logs.incrementalRows[item.Kind]; ok {
				item.IncrementalSyncedRows = int64Pointer(rows)
			}
			item.WriteCountersPartial = logs.partialWrites[item.Kind]
		} else if report, ok := logs.objectWrites[item.Kind]; ok {
			if written, recorded := report.counts[item.Target]; recorded || !report.partial {
				item.FullSyncedRows = int64Pointer(written.Snapshot)
				item.IncrementalSyncedRows = int64Pointer(written.Change)
				item.WriteCountersPartial = report.partial
			}
		}
		if n := logs.native.object(item.Source); n != nil {
			item.NativeWrites = n
			item.IncrementalSyncedRows = int64Pointer(n.Rows)
			item.WriteCountersPartial = n.Partial
		}
	}
	if result.CountsStale {
		result.SourceRows = sumObjectValues(result.Objects, func(o ObjectStatistics) *int64 { return o.SourceRows })
		result.TargetRows = sumObjectValues(result.Objects, func(o ObjectStatistics) *int64 { return o.TargetRows })
		result.DifferenceRows = sumObjectValues(result.Objects, func(o ObjectStatistics) *int64 { return o.DifferenceRows })
	}
	if clearedInitializationError && result.Status != "cancelled" {
		failures := 0
		for _, item := range result.Objects {
			if item.Status == "error" {
				failures++
			}
		}
		switch {
		case failures == len(result.Objects):
			result.Status = "error"
		case failures > 0:
			result.Status = "degraded"
		default:
			result.Status = "pending"
		}
	}
	result.FullSyncedRows, result.IncrementalSyncedRows = nil, nil
	result.WriteCountersPartial = false
	result.WriteCountSince, result.WriteCountAt = logs.writeCountSince, logs.writeCountAt
	if len(logs.snapshotWritten) > 0 {
		var full, incremental int64
		for _, rows := range logs.snapshotWritten {
			full += rows
		}
		for _, rows := range logs.incrementalRows {
			incremental += rows
		}
		result.FullSyncedRows, result.IncrementalSyncedRows = int64Pointer(full), int64Pointer(incremental)
		result.WriteCountersPartial = len(logs.partialWrites) > 0 || len(logs.snapshotWritten) < len(counts)
	}
	result.NativeWrites = logs.native.total
	if n := result.NativeWrites; n != nil {
		result.IncrementalSyncedRows = int64Pointer(n.Rows)
		result.WriteCountAt = n.SampledAt
		if result.WriteCountSince == "" {
			result.WriteCountSince = logs.native.since
		}
		result.WriteCountersPartial = result.WriteCountersPartial || n.Partial
	}
	return result
}

// RefreshStatistics invalidates the TTL for a user-requested exact sample.
func (c *Controller) RefreshStatistics(ctx context.Context, id string) (TaskStatistics, error) {
	c.statisticsMu.Lock()
	delete(c.statisticsAt, id)
	c.statisticsMu.Unlock()
	return c.Statistics(ctx, id)
}

// An object edit changes what a row count describes. Keep an in-flight
// collector running, but prevent its old mapping from repopulating the cache.
func (c *Controller) invalidateTaskStatistics(id string) {
	c.statisticsMu.Lock()
	defer c.statisticsMu.Unlock()
	if c.statisticsEpoch == nil {
		c.statisticsEpoch = make(map[string]uint64)
	}
	c.statisticsEpoch[id]++
	delete(c.statistics, id)
	delete(c.statisticsAt, id)
}

// Statistics serializes collection per task. A polling request arriving while
// collection is active receives the latest completed snapshot, or waits for
// the first snapshot, instead of starting duplicate COUNT queries.
func (c *Controller) Statistics(ctx context.Context, id string) (TaskStatistics, error) {
	if task, ok := c.store.get(id); ok {
		if reason := c.statisticsDeferral(task); reason != "" {
			result, err := c.CachedStatistics(id)
			result.DeferredReason = reason
			return result, err
		}
	}
	c.statisticsMu.Lock()
	task, ok := c.store.get(id)
	if !ok {
		c.statisticsMu.Unlock()
		return TaskStatistics{}, os.ErrNotExist
	}
	if c.statisticsRun == nil {
		c.statisticsRun = make(map[string]chan struct{})
	}
	if c.statistics == nil {
		c.statistics = make(map[string]TaskStatistics)
	}
	if c.statisticsAt == nil {
		c.statisticsAt = make(map[string]time.Time)
	}
	now := time.Now()
	if c.statisticsNow != nil {
		now = c.statisticsNow()
	}
	if c.statisticsRetryAt != nil && now.Before(c.statisticsRetryAt[id]) {
		retry := c.statisticsRetryAt[id]
		c.statisticsMu.Unlock()
		result, err := c.CachedStatistics(id)
		result.NextSampleAt = retry.UTC().Format(time.RFC3339)
		result.DeferredReason = "上次统计未完成，正在退避等待"
		return result, err
	}
	if c.statisticsNow != nil {
		now = c.statisticsNow()
	}
	if cached, exists := c.statistics[id]; exists && cached.Status != "error" && cached.Status != "degraded" && cached.Status != "cancelled" && statisticsSnapshotFresh(c.statisticsAt[id], now) {
		cached.Cached = true
		c.statisticsMu.Unlock()
		return cached, nil
	}
	if running := c.statisticsRun[id]; running != nil {
		if cached, exists := c.statistics[id]; exists {
			cached.Cached = true
			c.statisticsMu.Unlock()
			return cached, nil
		}
		c.statisticsMu.Unlock()
		select {
		case <-running:
			c.statisticsMu.Lock()
			result, exists := c.statistics[id]
			c.statisticsMu.Unlock()
			if !exists {
				return c.CachedStatistics(id)
			}
			result.Cached = true
			return result, nil
		case <-ctx.Done():
			return TaskStatistics{}, ctx.Err()
		}
	}
	done := make(chan struct{})
	epoch := c.statisticsEpoch[id]
	if c.statisticsSlots == nil {
		c.statisticsSlots = make(chan struct{}, 1)
	}
	c.statisticsRun[id] = done
	c.statisticsMu.Unlock()

	collector := c.statisticsFn
	if collector == nil {
		collector = c.collectStatistics
	}
	// Bound simultaneous exact collectors across all tasks, not just within a task.
	select {
	case c.statisticsSlots <- struct{}{}:
	case <-ctx.Done():
		c.statisticsMu.Lock()
		delete(c.statisticsRun, id)
		close(done)
		c.statisticsMu.Unlock()
		return TaskStatistics{}, ctx.Err()
	}
	// A collector can wait behind another task while this source starts a
	// snapshot or comparison. Recheck after the slot is acquired, before COUNT.
	if current, exists := c.store.get(id); exists {
		if reason := c.statisticsDeferral(current); reason != "" {
			<-c.statisticsSlots
			c.statisticsMu.Lock()
			delete(c.statisticsRun, id)
			close(done)
			c.statisticsMu.Unlock()
			cached, err := c.CachedStatistics(id)
			cached.DeferredReason = reason
			return cached, err
		}
	}
	result := collector(ctx, task)
	<-c.statisticsSlots
	completedAt := time.Now()
	if c.statisticsNow != nil {
		completedAt = c.statisticsNow()
	}
	c.statisticsMu.Lock()
	stale := c.statisticsEpoch[id] != epoch
	if !stale {
		if c.statisticsFailures == nil {
			c.statisticsFailures = map[string]int{}
			c.statisticsRetryAt = map[string]time.Time{}
		}
		if result.Status == "error" || result.Status == "degraded" || result.Status == "cancelled" {
			c.statisticsFailures[id]++
			delay := time.Minute
			for i := 1; i < c.statisticsFailures[id] && delay < statisticsCacheTTL; i++ {
				delay *= 2
			}
			if delay > statisticsCacheTTL {
				delay = statisticsCacheTTL
			}
			c.statisticsRetryAt[id] = completedAt.Add(delay)
			result.NextSampleAt = c.statisticsRetryAt[id].UTC().Format(time.RFC3339)
		} else {
			delete(c.statisticsFailures, id)
			delete(c.statisticsRetryAt, id)
		}
		c.statistics[id] = result
		c.statisticsAt[id] = completedAt
	}
	delete(c.statisticsRun, id)
	close(done)
	c.statisticsMu.Unlock()
	if stale {
		return c.CachedStatistics(id)
	}
	return result, nil
}

func statisticsSnapshotFresh(completedAt, now time.Time) bool {
	if completedAt.IsZero() {
		return false
	}
	age := now.Sub(completedAt)
	return age >= 0 && age < statisticsCacheTTL
}

func (c *Controller) collectStatistics(ctx context.Context, task Task) TaskStatistics {
	now := time.Now()
	result := TaskStatistics{
		TaskID: task.ID, State: task.State, Status: "healthy", Objects: make([]ObjectStatistics, len(task.Objects)),
		CollectedAt: now.UTC().Format(time.RFC3339Nano), CountType: "exact",
		Semantics: map[string]string{
			"source_rows":             "采集时对源对象执行 COUNT(*) 的当前行数",
			"target_rows":             "目标当前有效行数；软删除对象排除 DELETE 标记行",
			"full_synced_rows":        "引擎已上报的全量持久写入计数，跨进程累计；日志缺失时为已确认下限",
			"incremental_synced_rows": "引擎已上报的增量持久写入计数，跨进程累计；日志缺失时为已确认下限",
			"difference_rows":         "源与目标当前有效行数的绝对差；目标排除软删除行，不代表逐行校验结果",
			"lag_seconds":             "距最近持久化检查点更新时间的秒数，不等同于源库事务延迟",
		},
	}
	sourcePassword, sourceErr := os.ReadFile(c.store.path(task.ID, "source.pwd"))
	targetPassword, targetErr := os.ReadFile(c.store.path(task.ID, "target.pwd"))
	var sourceDB, targetDB *sql.DB
	if sourceErr == nil {
		source := task.Source
		source.Password = string(sourcePassword)
		openCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		sourceDB, sourceErr = openDB(openCtx, task.Engine, source)
		cancel()
	}
	if targetErr == nil {
		openCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		targetDB, targetErr = openTaskTarget(openCtx, task, string(targetPassword))
		cancel()
	}
	if sourceDB != nil {
		defer sourceDB.Close()
	}
	if targetDB != nil {
		defer targetDB.Close()
	}

	checkpointsFound := []Checkpoint{}
	if targetErr == nil {
		checkpointCtx, cancel := context.WithTimeout(ctx, statisticsQueryTimeout)
		checkpointsFound, _ = checkpoints(checkpointCtx, task, string(targetPassword), c.store.path(task.ID, "tidb-native.json"))
		cancel()
	}
	for i := range checkpointsFound {
		checkpoint := checkpointsFound[i]
		updated, err := time.Parse(time.RFC3339, checkpoint.UpdatedAt)
		if err != nil {
			continue
		}
		if result.LastCheckpoint == nil || checkpoint.UpdatedAt > result.LastCheckpoint.UpdatedAt {
			copy := checkpoint
			result.LastCheckpoint = &copy
			lag := nonNegative(now.Sub(updated).Seconds())
			result.LagSeconds = &lag
		}
	}
	logStats := c.taskLogStatistics(task)
	kindCounts := map[string]int{}
	for _, object := range task.Objects {
		kindCounts[object.Kind]++
	}

	var wg sync.WaitGroup
	semaphore := make(chan struct{}, 2)
	for i, object := range task.Objects {
		i, object := i, object
		wg.Add(1)
		go func() {
			defer wg.Done()
			semaphore <- struct{}{}
			defer func() { <-semaphore }()
			item := ObjectStatistics{Source: object.Source, Kind: object.Kind, Target: object.TargetSchema + "." + object.TargetTable, State: task.State, Status: "ok"}
			if copied, exists := logStats.fullRows[canonicalObjectName(task, object.Source)]; exists {
				item.NativeSnapshotRows = int64Pointer(copied)
			}
			if kindCounts[object.Kind] == 1 {
				if applied, exists := logStats.incrementalRows[object.Kind]; exists {
					item.IncrementalSyncedRows = int64Pointer(applied)
				}
			}
			errorsFound := []string{}
			if sourceErr != nil {
				errorsFound = append(errorsFound, "源库: 凭据或连接不可用")
			} else if rows, err := countSourceObject(ctx, sourceDB, task, object); err != nil {
				errorsFound = append(errorsFound, "源库: "+safeStatisticsError(err, string(sourcePassword)))
			} else {
				item.SourceRows = int64Pointer(rows)
			}
			if targetErr != nil {
				errorsFound = append(errorsFound, targetStatisticsPrefix+"凭据或连接不可用")
			} else if rows, err := countTargetObject(ctx, targetDB, task, object); err != nil {
				item.targetErrorAt = time.Now()
				errorsFound = append(errorsFound, targetStatisticsPrefix+safeStatisticsError(err, string(targetPassword)))
			} else {
				item.TargetRows = int64Pointer(rows)
			}
			if item.SourceRows != nil && item.TargetRows != nil {
				difference := *item.SourceRows - *item.TargetRows
				if difference < 0 {
					difference = -difference
				}
				item.DifferenceRows = &difference
			}
			if len(errorsFound) > 0 {
				item.Status = "error"
				item.Error = strings.Join(errorsFound, "；")
			}
			result.Objects[i] = item
		}()
	}
	wg.Wait()

	result.SourceRows = sumObjectValues(result.Objects, func(item ObjectStatistics) *int64 { return item.SourceRows })
	result.TargetRows = sumObjectValues(result.Objects, func(item ObjectStatistics) *int64 { return item.TargetRows })
	result.FullSyncedRows = sumObjectValues(result.Objects, func(item ObjectStatistics) *int64 { return item.FullSyncedRows })
	result.DifferenceRows = differencePointer(result.SourceRows, result.TargetRows)
	if len(logStats.incrementalRows) == len(kinds(task)) {
		var total int64
		for _, rows := range logStats.incrementalRows {
			total += rows
		}
		result.IncrementalSyncedRows = &total
	}
	failures := 0
	for _, item := range result.Objects {
		if item.Status == "error" {
			failures++
		}
	}
	cancelled := false
	for i := range result.Objects {
		if strings.Contains(result.Objects[i].Error, "ORA-01013") {
			result.Objects[i].Status = "cancelled"
			cancelled = true
		}
	}
	if cancelled {
		result.Status = "cancelled"
	} else if failures == len(result.Objects) && failures > 0 {
		result.Status = "error"
	} else if failures > 0 {
		result.Status = "degraded"
	}
	return c.refreshLogCounters(task, result)
}

func countSourceObject(parent context.Context, db *sql.DB, task Task, object Object) (int64, error) {
	query, err := sourceCountQuery(task, object)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(parent, statisticsQueryTimeout)
	defer cancel()
	var count int64
	if task.Engine != "oracle" || task.Source.PDB == "" {
		err = db.QueryRowContext(ctx, query).Scan(&count)
		return count, err
	}
	container, err := oracleContainerIdentifier(task.Source.PDB)
	if err != nil {
		return 0, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	if _, err = conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+container); err != nil {
		return 0, err
	}
	err = conn.QueryRowContext(ctx, query).Scan(&count)
	return count, err
}

func countTargetObject(parent context.Context, db *sql.DB, task Task, object Object) (int64, error) {
	engine := targetEngine(task)
	if !validRelationName(engine, object.TargetSchema) || !validRelationName(engine, object.TargetTable) {
		return 0, errors.New("无效目标对象名称")
	}
	ctx, cancel := context.WithTimeout(parent, statisticsQueryTimeout)
	defer cancel()
	var count int64
	qualified := targetTableSQL(task, object.TargetSchema, object.TargetTable)
	if targetEngine(task) == "oracle" {
		schema, table, err := oracleMappedTarget(ctx, db, object.TargetSchema, object.TargetTable)
		if err != nil {
			return 0, err
		}
		qualified = `"` + strings.ReplaceAll(schema, `"`, `""`) + `"."` + strings.ReplaceAll(table, `"`, `""`) + `"`
	}
	query := "SELECT COUNT(*) FROM " + qualified
	var args []any
	if config := object.ExchangeType; config != nil && (config.SoftDelete == nil || *config.SoftDelete) {
		column := strings.TrimSpace(config.Column)
		if column == "" {
			column = "exchange_type"
		}
		if !safeName.MatchString(column) {
			return 0, errors.New("无效操作标记列")
		}
		query += " WHERE (`" + column + "` IS NULL OR `" + column + "` <> ?)"
		args = append(args, "DELETE")
	}
	err := db.QueryRowContext(ctx, query, args...).Scan(&count)
	return count, err
}

func sourceCountQuery(task Task, object Object) (string, error) {
	if task.Engine == "oracle" {
		relation, err := oracleObjectName(object.Source, task.Source.PDB)
		if err != nil {
			return "", err
		}
		return "SELECT COUNT(*) FROM " + relation.quoted(), nil
	}
	relation, err := relationFromObject(task, object)
	if err != nil {
		return "", err
	}
	if !validRelationName(task.Engine, relation.schema) || !validRelationName(task.Engine, relation.name) {
		return "", errors.New("无效源对象名称")
	}
	return "SELECT COUNT(*) FROM " + relation.quoted(task.Engine), nil
}

type taskLogStats struct {
	native          nativeWriteSnapshot
	runtime         ObjectRuntimeReport
	objectDDL       map[string]objectDDLEvidence
	structure       map[string]*StructureRun
	prepared        map[string]bool
	fullRows        map[string]int64
	incrementalRows map[string]int64
	snapshotWritten map[string]int64
	partialWrites   map[string]bool
	objectWrites    map[string]objectWriteReport
	writeCountSince string
	writeCountAt    string
	targetCreatedAt map[string]time.Time
	countChanged    map[string]time.Time
}

type objectWriteReport struct {
	counts  map[string]objectWriteCounts
	partial bool
}

func mappedObjectWrites(task Task, kind string, state writeCounterLedger) objectWriteReport {
	exact, folded := map[string]bool{}, map[string]string{}
	for _, object := range task.Objects {
		if object.Kind != kind {
			continue
		}
		target := object.TargetSchema + "." + object.TargetTable
		lower := strings.ToLower(target)
		if previous, ok := folded[lower]; ok && previous != target {
			folded[lower] = ""
		} else {
			folded[lower] = target
		}
		exact[target] = true
	}
	report := objectWriteReport{counts: make(map[string]objectWriteCounts)}
	var covered objectWriteCounts
	for target, written := range state.ObjectWrites {
		mapped := target
		if !exact[target] {
			mapped = folded[strings.ToLower(target)]
		}
		if mapped == "" {
			continue
		}
		total := report.counts[mapped]
		total.Snapshot += written.Snapshot
		total.Change += written.Change
		report.counts[mapped] = total
		covered.Snapshot += written.Snapshot
		covered.Change += written.Change
	}
	report.partial = !state.Reliable || !state.Reported || covered.Snapshot != state.Snapshot || covered.Change != state.Change
	return report
}

var statisticsLogTimestamp = regexp.MustCompile(`^\[([^\]]+)\]`)

func (c *Controller) taskLogStatistics(task Task) taskLogStats {
	native := c.store.nativeWrites(task)
	c.store.writeCountersMu.Lock()
	defer c.store.writeCountersMu.Unlock()
	result := taskLogStats{objectDDL: map[string]objectDDLEvidence{}, structure: map[string]*StructureRun{}, prepared: map[string]bool{}, fullRows: map[string]int64{}, incrementalRows: map[string]int64{}, snapshotWritten: map[string]int64{}, partialWrites: map[string]bool{}, objectWrites: map[string]objectWriteReport{}, targetCreatedAt: map[string]time.Time{}, countChanged: map[string]time.Time{}}
	var pgNames *progressObjectNames
	if task.Engine == "postgres" {
		pgNames = newProgressObjectNames(task)
	}
	for _, kind := range kinds(task) {
		state := c.readWriteCounterLedger(task, kind)
		for name, item := range state.ObjectDDL {
			result.objectDDL[name] = item
		}
		result.structure[kind] = state.Structure
		for name := range state.Prepared {
			result.prepared[canonicalObjectName(task, name)] = true
		}
		for name, rows := range state.FullObjects {
			key := canonicalObjectName(task, name)
			if pgNames != nil && pgNames.folded[key] == "" {
				continue // A folded ledger entry must identify a single selected source.
			}
			// Older PostgreSQL ledgers stored schema.table. Prefer the current
			// qualified entry when a resumed task has recorded both spellings.
			if _, qualified := state.FullObjects[key]; !qualified || name == key {
				result.fullRows[key] = rows
			}
		}
		for name, at := range state.Created {
			result.targetCreatedAt[name] = at
		}
		for name, at := range state.CountChanged {
			key := canonicalObjectName(task, name)
			if at.After(result.countChanged[key]) {
				result.countChanged[key] = at
			}
		}
		if state.Reported {
			result.snapshotWritten[kind] = state.Snapshot
			result.incrementalRows[kind] = state.Change
			if !state.Reliable {
				result.partialWrites[kind] = true
			}
		}
		if state.ObjectsReported {
			result.objectWrites[kind] = mappedObjectWrites(task, kind, state)
		}
		c.readCommittedWriteCounters(task, kind, &result)
	}
	addMergedCounters(task, &result)
	result.runtime = objectRuntimeReport(c.store, task)
	result.native = native
	// Snapshot logs count rows scanned, even when an isolated batch was
	// discarded. Keep actual committed-write counters intact.
	for _, obj := range result.runtime.Objects {
		if obj.State == "failed" || obj.Resnapshot && obj.Stage == "snapshot" {
			delete(result.fullRows, canonicalObjectName(task, obj.Source))
		}
	}
	return result
}

func logFields(line string) map[string]string {
	fields := make(map[string]string)
	for _, match := range ticdcLogField.FindAllStringSubmatch(line, -1) {
		fields[match[1]] = strings.Trim(match[2], `"`)
	}
	return fields
}

func canonicalObjectName(task Task, value string) string {
	value = strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(value, "`", ""), `"`, ""))
	parts := strings.Split(value, ".")
	if task.Engine == "postgres" && task.Source.Database != "" && len(parts) == 2 {
		value = task.Source.Database + "." + value
	}
	if task.Engine == "oracle" && task.Source.PDB != "" && len(parts) == 2 {
		value = task.Source.PDB + "." + value
	}
	return strings.ToUpper(value)
}

func safeStatisticsError(err error, password string) string {
	if err == nil {
		return ""
	}
	return redactDBError(err, password).Error()
}

func int64Pointer(value int64) *int64 { return &value }

func sumObjectValues(items []ObjectStatistics, value func(ObjectStatistics) *int64) *int64 {
	var total int64
	for _, item := range items {
		current := value(item)
		if current == nil {
			return nil
		}
		total += *current
	}
	return &total
}

func differencePointer(left, right *int64) *int64 {
	if left == nil || right == nil {
		return nil
	}
	value := *left - *right
	if value < 0 {
		value = -value
	}
	return &value
}

func (c *Controller) statisticsDeferral(task Task) string {
	if reason := c.taskStatisticsDeferral(task); reason != "" {
		return reason
	}
	// COUNT competes with other pipelines on the same database instance too.
	for _, other := range c.store.list() {
		if other.ID == task.ID || other.Engine != task.Engine || !strings.EqualFold(strings.TrimSpace(other.Source.Address), strings.TrimSpace(task.Source.Address)) {
			continue
		}
		if reason := c.taskStatisticsDeferral(other); reason != "" {
			return "同源任务“" + other.Name + "”：" + reason
		}
	}
	return ""
}

func (c *Controller) taskStatisticsDeferral(task Task) string {
	if task.Compare == "running" || task.Compare == "repairing" {
		return "校验或修复进行中，精确统计延后"
	}
	if task.State == "starting" || task.State == "resetting" || task.State == "pausing" {
		return "任务操作进行中，精确统计延后"
	}
	if c.runner != nil {
		c.runner.mu.Lock()
		busy := c.runner.comparing[task.ID] || c.runner.preflight[task.ID] || c.runner.resyncing[task.ID]
		c.runner.mu.Unlock()
		if busy {
			return "校验、预检或重新同步进行中，精确统计延后"
		}
	}
	if task.State == "running" {
		for _, kind := range kinds(task) {
			text, _ := tail(c.store.path(task.ID, kind+".log"), 50000)
			run := latestTiCDCRun(text)
			if strings.Contains(run, `["Welcome to `) && !strings.Contains(run, "applier started") {
				return "执行程序初始化中，精确统计延后"
			}
			if strings.Contains(run, "prepared the initial snapshot") && !snapshotWritesComplete(task, kind, run) && !strings.Contains(run, "capture started") {
				return "全量复制进行中，精确统计延后"
			}
			if p, ok := latestSyncProgress(strings.Split(text, "\n")); ok && (p.Phase == "snapshot" || p.WrittenSnapshotRows != nil && *p.WrittenSnapshotRows > 0) && !snapshotWritesComplete(task, kind, text) {
				return "全量复制进行中，精确统计延后"
			}
		}
	}
	return ""
}

// A stale last snapshot window must not defer COUNT forever on an idle source.
// Completion needs every source object plus a drained durable writer, not an SCN.
func snapshotWritesComplete(task Task, kind, text string) bool {
	completed := map[string]int64{}
	fields := map[string]string{}
	for _, line := range strings.Split(text, "\n") {
		if strings.Contains(line, "applier started") {
			completed = map[string]int64{}
			fields = map[string]string{}
		}
		if strings.Contains(line, "snapshot copied a table") || strings.Contains(line, "snapshot copied a View") || strings.Contains(line, "datafile load copied a table") {
			f := logFields(line)
			object := f["table"]
			if object == "" {
				object = f["view"]
			}
			if n, err := strconv.ParseInt(f["rows"], 10, 64); err == nil {
				completed[canonicalObjectName(task, object)] = n
			}
		}
		if strings.Contains(line, "external source applier progress") {
			fields = logFields(line)
		}
	}
	if fields["inflightTxns"] != "0" {
		return false
	}
	written, err := strconv.ParseInt(fields["totalSnapshotRowsWritten"], 10, 64)
	if err != nil {
		return false
	}
	var expected int64
	for _, obj := range task.Objects {
		if obj.Kind != kind {
			continue
		}
		key := canonicalObjectName(task, obj.Source)
		n, ok := completed[key]
		if !ok {
			return false
		}
		delete(completed, key)
		expected += n
	}
	return written >= expected
}
