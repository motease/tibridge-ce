// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"time"
)

// A write fence belongs to one reverse run. It survives navigating to Pause
// and Compare, but does not cross a restart or restore manual approvals.
type rollbackFence struct {
	ForwardGeneration string `json:"forward_generation"`
	Run               string `json:"run"`
	StartTS           string `json:"start_ts"`
	StopTS            string `json:"stop_ts"`
	CapturedAt        string `json:"captured_at"`
}

func (c *Controller) readRollbackFence(t Task) (rollbackFence, error) {
	var f rollbackFence
	raw, err := os.ReadFile(c.store.path(t.ID, "rollback-fence.json"))
	if errors.Is(err, os.ErrNotExist) {
		return f, nil
	}
	if err != nil || json.Unmarshal(raw, &f) != nil {
		return f, errors.New("无法读取停写位点，请重新核实")
	}
	if f.ForwardGeneration != t.ReverseGeneration || f.Run != t.LastStartedAt || f.StartTS != t.Incremental.Resolved {
		return rollbackFence{}, nil
	}
	if _, err := parseTSO(f.StopTS); err != nil {
		return rollbackFence{}, err
	}
	return f, nil
}

// The caller serializes writes under runner.mu and checks the current task.
func writeRollbackFile(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	if err = os.WriteFile(path+".tmp", data, 0600); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

func (c *Controller) rollbackFeed(ctx context.Context, t Task) (nativeFeed, bool) {
	state, err := readNativeState(c.store.path(t.ID, "tidb-native.json"))
	if err != nil || !nativeBootstrapStateMatches(c.store.path(t.ID, ""), state, t) {
		return nativeFeed{}, false
	}
	feed, err := newNativeHTTP(t.TiDBCDCAddress).feed(ctx, t.TiDBChangefeedID)
	return feed, err == nil && nativeFeedMatches(feed, state, t)
}

func (c *Controller) captureRollbackFence(ctx context.Context, t, forward Task, input RollbackRequest, p RollbackReport) (RollbackReport, error) {
	if !input.WritesIsolated || input.Load || t.State != "running" || t.LastStartedAt == "" {
		return p, errors.New("仅在反向任务运行且已确认写入隔离时允许读取停写位点")
	}
	if err := validateReverse(t, forward); err != nil {
		return p, err
	}
	feed, matched := c.rollbackFeed(ctx, t)
	if !matched || feed.State != "normal" || feed.Error != nil {
		return p, errors.New("请等待原生反向任务正常运行后再读取停写位点")
	}
	raw, err := os.ReadFile(c.store.path(t.ID, "source.pwd"))
	if err != nil {
		return p, errors.New("无法读取反向任务源库连接")
	}
	source := t.Source
	source.Password = string(raw)
	probe := t
	probe.Incremental = &IncrementalStart{Mode: "current", Identity: t.Incremental.Identity}
	if err := c.runner.resolvePoint(ctx, probe, source); err != nil {
		return p, redactDBError(err, source.Password)
	}
	return c.recordRollbackFence(t, feed, probe.Incremental.Resolved, p)
}

func (c *Controller) recordRollbackFence(t Task, feed nativeFeed, stopTS string, p RollbackReport) (RollbackReport, error) {
	current, err := parseTSO(stopTS)
	if err != nil || current < feed.StartTS {
		return p, errors.New("源库当前位点早于反向任务起点")
	}
	r := c.runner
	r.mu.Lock()
	defer r.mu.Unlock()
	saved, ok := c.store.get(t.ID)
	if !ok || saved.State != "running" || saved.LastStartedAt != t.LastStartedAt || saved.ReverseGeneration != t.ReverseGeneration ||
		r.stopping[t.ID] || r.pausing[t.ID] || r.requireDirectionAvailable(saved) != nil {
		return p, errors.New("检查期间任务发生变化，请重新检查")
	}
	old, err := c.readRollbackFence(t)
	if err != nil {
		return p, err
	}
	if prior, _ := strconv.ParseUint(old.StopTS, 10, 64); prior > current {
		return p, errors.New("已有更新的停写位点，请刷新")
	}
	f := rollbackFence{ForwardGeneration: t.ReverseGeneration, Run: t.LastStartedAt, StartTS: t.Incremental.Resolved, StopTS: stopTS, CapturedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	if err = writeRollbackFile(c.store.path(t.ID, "rollback-fence.json"), f); err != nil {
		return p, err
	}
	p.StopTS, p.FenceAt, p.CheckpointTS, p.FeedState = f.StopTS, f.CapturedAt, strconv.FormatUint(feed.CheckpointTS, 10), feed.State
	return p, nil
}
