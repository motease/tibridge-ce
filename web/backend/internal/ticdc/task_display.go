// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"os"
	"strings"
)

// Combine only read models. Engine mappings, caches, and checkpoints are
// owned by each worker and must never receive the combined result.
func totalWrites(a, b *int64) *int64 {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return int64Pointer(*a + *b)
}

func (out *StageProgress) include(part StageProgress) {
	out.Objects += part.Objects
	out.Prepared += part.Prepared
	out.Copied += part.Copied
	if (out.SnapshotWritten == nil) != (part.SnapshotWritten == nil) || (out.ChangeWritten == nil) != (part.ChangeWritten == nil) {
		out.WriteCountersPartial = true
	}
	if out.WriteCountSince == "" || part.WriteCountSince != "" && part.WriteCountSince < out.WriteCountSince {
		out.WriteCountSince = part.WriteCountSince
	}
	out.SnapshotWritten = totalWrites(out.SnapshotWritten, part.SnapshotWritten)
	out.ChangeWritten = totalWrites(out.ChangeWritten, part.ChangeWritten)
	out.NativeWrites = combineNativeWrites(out.NativeWrites, part.NativeWrites)
	out.WriteCountersPartial = out.WriteCountersPartial || part.WriteCountersPartial
	out.SnapshotHistoryMissing = out.SnapshotHistoryMissing || part.SnapshotHistoryMissing
	for source, result := range part.Results {
		out.Results[source] = result
	}
	for _, run := range part.Structure {
		found := false
		for i := range out.Structure {
			current := &out.Structure[i]
			if current.Operation != run.Operation {
				continue
			}
			current.Checked += run.Checked
			current.Failed += run.Failed
			current.Total += run.Total
			if run.Current != "" {
				current.Current = run.Current
			}
			if run.RecordedAt.After(current.RecordedAt) {
				current.RecordedAt = run.RecordedAt
			}
			found = true
			break
		}
		if !found {
			out.Structure = append(out.Structure, run)
		}
	}
}

func (out *TaskStatistics) include(part TaskStatistics) {
	out.Objects = append(out.Objects, part.Objects...)
	if (out.FullSyncedRows == nil) != (part.FullSyncedRows == nil) || (out.IncrementalSyncedRows == nil) != (part.IncrementalSyncedRows == nil) {
		out.WriteCountersPartial = true
	}
	if out.WriteCountSince == "" || part.WriteCountSince != "" && part.WriteCountSince < out.WriteCountSince {
		out.WriteCountSince = part.WriteCountSince
	}
	if part.WriteCountAt > out.WriteCountAt {
		out.WriteCountAt = part.WriteCountAt
	}
	out.FullSyncedRows = totalWrites(out.FullSyncedRows, part.FullSyncedRows)
	out.IncrementalSyncedRows = totalWrites(out.IncrementalSyncedRows, part.IncrementalSyncedRows)
	out.NativeWrites = combineNativeWrites(out.NativeWrites, part.NativeWrites)
	out.WriteCountersPartial = out.WriteCountersPartial || part.WriteCountersPartial
	out.CountsStale = out.CountsStale || part.CountsStale
	out.Cached = out.Cached || part.Cached
	if part.CountType != "exact" {
		out.CountType = "cache"
	}
	if part.CollectedAt < out.CollectedAt {
		out.CollectedAt = part.CollectedAt
	}
	if part.Status != out.Status {
		out.Status = "degraded"
	}
	if out.DeferredReason == "" {
		out.DeferredReason = part.DeferredReason
	}
	if part.NextSampleAt > out.NextSampleAt {
		out.NextSampleAt = part.NextSampleAt
	}
	if part.LagSeconds != nil && (out.LagSeconds == nil || *part.LagSeconds > *out.LagSeconds) {
		out.LagSeconds = part.LagSeconds
	}
}

// Never hold the store lock during database or filesystem reads. A join
// retires a worker under that lock, possibly after the parent was sampled.
// Discard the entire mixed result (including any missing-file error) only
// when a member actually disappeared. Bound retries by the original group.
func readStableGroup[T any](s *store, parent Task, workers []Task, read func(Task, []Task) (T, error)) (T, error) {
	var zero T
	for remaining := len(workers); ; remaining-- {
		if parent.ID == "" {
			return zero, os.ErrNotExist
		}
		out, err := read(parent, workers)
		retired := false
		for _, w := range workers {
			if _, ok := s.get(w.ID); !ok {
				retired = true
				break
			}
		}
		if !retired {
			return out, err
		}
		if remaining == 0 {
			return zero, errors.New("任务表持续变更，请稍后刷新")
		}
		parent, workers, _ = s.groupSnapshot(parent.ID)
	}
}

// Automatic page refreshes must remain local-only. An explicit exact refresh
// samples each worker via the same bounded collector used by ordinary tasks.
func (c *Controller) DisplayStatistics(ctx context.Context, id string, exact bool) (TaskStatistics, error) {
	read := c.CachedStatistics
	if exact {
		read = func(key string) (TaskStatistics, error) { return c.RefreshStatistics(ctx, key) }
	}
	t, workers, _ := c.store.groupSnapshot(id)
	return readStableGroup(c.store, t, workers, func(parent Task, members []Task) (TaskStatistics, error) {
		if err := ctx.Err(); err != nil {
			return TaskStatistics{}, err
		}
		out, err := read(parent.ID)
		if err != nil {
			return out, err
		}
		return includeTableStatistics(members, out, read)
	})
}

func includeTableStatistics(workers []Task, out TaskStatistics, read func(string) (TaskStatistics, error)) (TaskStatistics, error) {
	if len(workers) == 0 {
		return out, nil
	}
	for _, w := range workers {
		part, err := read(w.ID)
		if err != nil {
			return TaskStatistics{}, err
		}
		out.include(part)
	}
	// A missing sample means the total is unknown, even when the other
	// tables have known counts. Keep their individual numbers visible.
	out.SourceRows = sumObjectValues(out.Objects, func(o ObjectStatistics) *int64 { return o.SourceRows })
	out.TargetRows = sumObjectValues(out.Objects, func(o ObjectStatistics) *int64 { return o.TargetRows })
	out.DifferenceRows = sumObjectValues(out.Objects, func(o ObjectStatistics) *int64 { return o.DifferenceRows })
	return out, nil
}

func includeWorkerMetric[T any](out, part map[string]T, key string) {
	if value, ok := part["table"]; ok {
		out[key] = value
	}
}

func checkpointMessages(current, source, message string) string {
	if message == "" {
		return current
	}
	if current != "" {
		current += "\n"
	}
	return current + source + " · " + message
}

func (c *Controller) groupTelemetry(ctx context.Context, id string, workers []Task, readCheckpoints bool) (TaskTelemetry, error) {
	return readStableGroup(c.store, Task{ID: id}, workers, func(parent Task, members []Task) (TaskTelemetry, error) {
		if err := ctx.Err(); err != nil {
			return TaskTelemetry{}, err
		}
		return c.readGroupTelemetry(ctx, parent.ID, members, readCheckpoints)
	})
}

func (c *Controller) readGroupTelemetry(ctx context.Context, id string, workers []Task, readCheckpoints bool) (TaskTelemetry, error) {
	out, err := c.taskTelemetry(ctx, id, readCheckpoints)
	if err != nil {
		return out, err
	}
	for _, worker := range workers {
		if len(worker.Objects) != 1 {
			continue
		}
		part, err := c.taskTelemetry(ctx, worker.ID, readCheckpoints)
		if err != nil {
			return TaskTelemetry{}, err
		}
		key := worker.Objects[0].Source
		if !nativeAttached(worker) {
			includeWorkerMetric(out.Processes, part.Processes, key)
		}
		includeWorkerMetric(out.Phases, part.Phases, key)
		includeWorkerMetric(out.ProgressAgeSeconds, part.ProgressAgeSeconds, key)
		includeWorkerMetric(out.LogAgeSeconds, part.LogAgeSeconds, key)
		includeWorkerMetric(out.PipelineHealth, part.PipelineHealth, key)
		includeWorkerMetric(out.LogWarnings, part.LogWarnings, key)
		includeWorkerMetric(out.LogErrors, part.LogErrors, key)
		if len(part.SnapshotWatch) > 0 {
			if out.SnapshotWatch == nil {
				out.SnapshotWatch = make(map[string]SnapshotWatch)
			}
			includeWorkerMetric(out.SnapshotWatch, part.SnapshotWatch, key)
		}
		out.NativeWrites = combineNativeWrites(out.NativeWrites, part.NativeWrites)
		out.RestartCount += part.RestartCount
		out.Checkpoints = append(out.Checkpoints, part.Checkpoints...)
		out.CheckpointError = checkpointMessages(out.CheckpointError, key, part.CheckpointError)
	}
	return out, nil
}

// The summary is keyed by the actual source table so two independent
// workers with kind "table" cannot overwrite one another.
type progressDisplay struct {
	runtime  ObjectRuntimeReport
	stages   StageProgress
	phases   map[string]SyncProgress
	watches  map[string]SnapshotWatch
	last     map[string]string
	ck       []Checkpoint
	message  string
	handoff  *HandoffStatus
	logMiner *LogMinerProgress
}

func (out *progressDisplay) include(source string, part progressDisplay) {
	out.stages.include(part.stages)
	includeWorkerMetric(out.phases, part.phases, source)
	includeWorkerMetric(out.watches, part.watches, source)
	includeWorkerMetric(out.last, part.last, source)
	out.ck = append(out.ck, part.ck...)
	out.message = checkpointMessages(out.message, source, strings.TrimSpace(part.message))
}
