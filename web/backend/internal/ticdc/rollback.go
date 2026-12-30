// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strconv"
	"time"
)

// Confirmation is per check. Loading a previous registration must not carry
// manual acknowledgments or a stale "ready" decision into a new cutover.
type RollbackRequest struct {
	CaptureFence       bool              `json:"capture_fence,omitempty"`
	Load               bool              `json:"load,omitempty"`
	StopTS             string            `json:"stop_ts"`
	WritesIsolated     bool              `json:"writes_isolated"`
	ExternalVerified   bool              `json:"external_verified"`
	AllocatorsReviewed bool              `json:"allocators_reviewed"`
	NoSequences        bool              `json:"no_sequences,omitempty"`
	Bindings           []RollbackBinding `json:"bindings"`
}

type RollbackReport struct {
	FenceAt      string            `json:"fence_at,omitempty"`
	TaskID       string            `json:"task_id" public:"identifier"`
	ForwardID    string            `json:"forward_id" public:"identifier"`
	CheckedAt    string            `json:"checked_at,omitempty"`
	Ready        bool              `json:"ready"`
	StartTS      string            `json:"start_ts"`
	StopTS       string            `json:"stop_ts"`
	CheckpointTS string            `json:"checkpoint_ts,omitempty"`
	FeedState    string            `json:"feed_state,omitempty"`
	ComparedAt   string            `json:"compared_at,omitempty"`
	Tables       int               `json:"tables"`
	Bindings     []RollbackBinding `json:"bindings"`
	Checks       []RollbackItem    `json:"checks"`
}
type RollbackItem struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
	SQL    string `json:"sql,omitempty"`
}

func (p *RollbackReport) check(name string, passed bool, detail string) {
	status := "passed"
	if !passed {
		status = "blocked"
		p.Ready = false
	}
	p.Checks = append(p.Checks, RollbackItem{Name: name, Status: status, Detail: detail})
}

func (p *RollbackReport) confirm(name string, confirmed bool) {
	status := "confirmed"
	if !confirmed {
		status = "pending"
		p.Ready = false
	}
	p.Checks = append(p.Checks, RollbackItem{Name: name, Status: status})
}

func rollbackComparison(t Task, stopTS uint64) bool {
	if t.Compare != "equal" || t.LastCompareScope != CompareScopeFull || t.LastComparedAt == "" ||
		t.LastComparedAt != t.LastFullComparedAt || len(t.LastCompareObjects) > 0 || t.LastCompareTrigger == "repair" ||
		t.LastCompareSelection == nil || len(t.LastCompareSelection.Filters) > 0 || t.LastCompareSelection.From != "" || t.LastCompareSelection.To != "" {
		return false
	}
	started, e1 := time.Parse(time.RFC3339, t.CompareStartedAt)
	stopped, e2 := time.Parse(time.RFC3339, t.StopRequestedAt)
	finished, e3 := time.Parse(time.RFC3339, t.LastComparedAt)
	if result := t.StopResult; result != nil {
		// A compare concurrent with shutdown must not count as a final
		// validation even when it finishes after the process exits.
		confirmed, err := time.Parse(time.RFC3339Nano, result.CheckedAt)
		if err != nil || !started.After(confirmed) {
			return false
		}
	}
	// The existing compare timestamps have second precision. Require a new
	// full compare strictly after the stopped feed and the write fence.
	return stopTS > 0 && e1 == nil && e2 == nil && e3 == nil && !finished.Before(started) &&
		started.After(stopped) && started.After(time.UnixMilli(int64(stopTS>>18)))
}

func (r *runner) rollbackStopped(t Task) bool {
	id := t.ID
	if (t.State != "stopped" && t.State != "paused" && t.State != "completed") || t.LastStartedAt == "" || t.AutoResume || t.NextRestartAt != "" ||
		t.ResyncPending || t.BaselinePending || r.preflight[id] || r.resyncing[id] || r.restarting[id] ||
		r.comparing[id] || len(r.processes[id]) != 0 || r.stopping[id] || r.pausing[id] ||
		t.StopResult != nil && t.StopResult.Method != "graceful" && t.StopResult.CheckpointStatus != "confirmed" {
		return false
	}
	return r.requireNoResidualProcesses(t) == nil && r.requireTargetAvailable(t) == nil
}

// RollbackCheck validates a stopped pair without altering either database.
// The stored file is an audit snapshot; it is never authority to switch traffic.
func (c *Controller) RollbackCheck(ctx context.Context, id string, input RollbackRequest) (RollbackReport, error) {
	var p RollbackReport
	t, ok := c.store.get(id)
	if !ok {
		return p, os.ErrNotExist
	}
	if t.ReverseOf == "" || t.Incremental == nil || t.Engine != "tidb" {
		return p, errors.New("请在关联的反向增量任务中执行回退检查")
	}
	forward, workers, ok := c.store.groupSnapshot(t.ReverseOf)
	if !ok {
		return p, errors.New("未找到关联的正向任务")
	}
	path := c.store.path(id, "rollback-report.json")
	p = RollbackReport{TaskID: id, ForwardID: t.ReverseOf, StartTS: t.Incremental.Resolved, Tables: len(t.Objects)}
	if input.CaptureFence {
		return c.captureRollbackFence(ctx, t, forward, input, p)
	}
	fence, err := c.readRollbackFence(t)
	if err != nil {
		return p, err
	}
	if input.Load {
		p.StopTS, p.FenceAt = fence.StopTS, fence.CapturedAt
		if p.StopTS != "" && t.State == "running" {
			if feed, ok := c.rollbackFeed(ctx, t); ok {
				p.CheckpointTS, p.FeedState = strconv.FormatUint(feed.CheckpointTS, 10), feed.State
			}
		}
		raw, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			return p, nil
		}
		var previous RollbackReport
		if err != nil || json.Unmarshal(raw, &previous) != nil || previous.TaskID != id || previous.ForwardID != t.ReverseOf {
			return p, errors.New("无法读取上次回退检查登记")
		}
		p.Bindings = previous.Bindings
		return p, nil
	}
	if err := normalizeRollbackBindings(t, &input); err != nil {
		return p, err
	}
	p.Ready = true
	p.Bindings, p.StopTS, p.ComparedAt = input.Bindings, input.StopTS, t.LastComparedAt
	start, err1 := strconv.ParseUint(p.StartTS, 10, 64)
	stop, err2 := strconv.ParseUint(p.StopTS, 10, 64)
	recorded, _ := strconv.ParseUint(fence.StopTS, 10, 64)
	validStop := err1 == nil && err2 == nil && start > 1 && stop >= start && stop >= recorded
	if input.StopTS == fence.StopTS {
		p.FenceAt = fence.CapturedAt
	}
	p.check("停写位点有效", validStop, "")
	p.check("正向代际与反向映射一致", len(workers) == 0 && validateReverse(t, forward) == nil, forward.ID)
	if targetEngine(t) == "oracle" {
		c.checkRollbackSequences(ctx, t, input, &p)
	}
	feed, matched := c.rollbackFeed(ctx, t)
	if matched {
		p.CheckpointTS = strconv.FormatUint(feed.CheckpointTS, 10)
		p.FeedState = feed.State
	}
	p.check("反向任务身份与路由一致", matched, "")
	p.check("反向检查点已追平停写位点", matched && validStop && feed.CheckpointTS >= stop, p.CheckpointTS)
	p.check("原生变更流已停止", matched && feed.State == "stopped", p.FeedState)
	if result := t.StopResult; result != nil && result.CheckpointStatus == "confirmed" {
		p.check("停止后位点未被改写", len(result.Points) == 1 && result.Points[0].Position == "tso:"+p.CheckpointTS, result.CheckedAt)
	}
	p.check("停止回写后全表校验一致", validStop && rollbackComparison(t, stop), p.ComparedAt)
	p.confirm("应用与后台写入已隔离", input.WritesIsolated)
	p.confirm("外部支付与结算已核对", input.ExternalVerified)
	p.confirm("取号方式、缓存与预留号段已核实", input.AllocatorsReviewed)
	r := c.runner
	r.mu.Lock()
	defer r.mu.Unlock()
	current, ok := c.store.get(id)
	other, exists := c.store.get(forward.ID)
	if !ok || !exists || !reflect.DeepEqual(current, t) || !reflect.DeepEqual(other, forward) {
		return RollbackReport{}, errors.New("检查期间任务发生变化，请重新检查")
	}
	p.check("正向已停止且无残留写入或自动重启", r.rollbackStopped(forward), forward.State)
	p.check("反向已停止且无残留写入或自动重启", r.rollbackStopped(t), t.State)
	p.CheckedAt = time.Now().UTC().Format(time.RFC3339Nano)
	if err := writeRollbackFile(path, p); err != nil {
		return RollbackReport{}, err
	}
	return p, nil
}
