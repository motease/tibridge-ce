// Copyright 2026 TenSafe, Inc.
package ticdc

import (
	"context"
	"crypto/hmac"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"time"
)

// Bind the edit to the exact previous start (including its resolution time),
// mapping and task generation. A create preview or another editor's stale
// preview cannot authorize skipping changes in this task.
func editStartProof(t Task, point IncrementalStart) string {
	point.Proof, point.BaselineConfirmed = "", false
	return signStartPreview([]any{"edit-start", t.ID, t.CreatedAt, t.LastStartedAt,
		t.ReverseOf, t.ReverseGeneration, nativeFingerprint(t), point})
}

func editableStartTask(t Task) error {
	if !nativeTiDBTask(t) || t.Incremental == nil || t.parentID != "" || t.Incremental.Identity == "" || t.Incremental.Resolved == "" {
		return errors.New("仅支持修改 TiDB 仅增量任务的初始位点")
	}
	if (t.State != "stopped" && t.State != "failed") || t.AutoResume || t.NextRestartAt != "" || t.StopResult != nil ||
		t.PID != 0 || len(t.PIDs) != 0 || t.Compare == "running" || t.Compare == "repairing" {
		return errors.New("请先停稳任务。已有断点的任务只能沿用断点恢复")
	}
	return nil
}

// A failed first bootstrap can leave an unbound native state and an empty
// Bolt file. Never discard a checkpoint, a create intent or uncertain history.
func editableNativeState(dir string, t Task) (*nativeState, error) {
	if t.TiDBChangefeedID != nativeFeedID(filepath.Join(dir, "task.json")) {
		return nil, errors.New("原生任务身份不符，不能修改增量起点")
	}
	state, err := readNativeState(filepath.Join(dir, "tidb-native.json"))
	if os.IsNotExist(err) {
		if _, e := os.Lstat(filepath.Join(dir, nativeBootstrapFile)); !os.IsNotExist(e) || t.FirstStartedAt != "" || t.LastStartedAt != "" {
			return nil, errors.New("缺少原生任务状态，无法确认断点，禁止修改增量起点")
		}
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("无法核实原生任务状态，禁止修改增量起点: %w", err)
	}
	empty, err := nativeBootstrapCanRetryDDL(dir, state, t)
	if err != nil {
		return nil, err
	}
	if !empty || state.SnapshotRows != 0 || len(state.Prepared) != 0 || len(state.TablePreparation) != 0 {
		return nil, errors.New("已交接或无法确认引导状态为空，禁止修改增量起点。请核实原 changefeed 和断点")
	}
	return &state, nil
}

// EditIncrementalStart uses the same reservation as startup. Neither preview nor
// save launches a worker, creates a feed, or changes the target database.
func (c *Controller) EditIncrementalStart(ctx context.Context, id string, point IncrementalStart, save bool) (IncrementalStart, error) {
	r := c.runner
	t, err := r.reserveStart(id)
	if err != nil {
		return IncrementalStart{}, err
	}
	defer func() {
		r.mu.Lock()
		delete(r.preflight, id)
		r.mu.Unlock()
	}()
	if err := editableStartTask(t); err != nil {
		return IncrementalStart{}, err
	}
	dir := r.store.path(id, "")
	before, err := editableNativeState(dir, t)
	if err != nil {
		return IncrementalStart{}, err
	}
	if save {
		if !point.BaselineConfirmed || point.Resolved == "" || !hmac.Equal([]byte(point.Proof), []byte(editStartProof(t, point))) {
			return IncrementalStart{}, errors.New("请重新解析增量起点并确认停写和数据基线")
		}
	} else {
		point.Resolved, point.Identity, point.ResolvedAt, point.Proof, point.GCSafePoint = "", "", "", "", ""
	}
	candidate := t
	candidate.Incremental = &point
	point.BaselineConfirmed = true // Validate the proposed mode before contacting the source.
	if err := validateIncremental(candidate); err != nil {
		return IncrementalStart{}, err
	}
	password, err := os.ReadFile(r.store.path(id, "source.pwd"))
	if err != nil {
		return IncrementalStart{}, err
	}
	source := t.Source
	source.Password = string(password)
	if err := r.resolvePoint(ctx, candidate, source); err != nil {
		return IncrementalStart{}, redactDBError(err, source.Password)
	}
	if point.Identity != t.Incremental.Identity {
		return IncrementalStart{}, errors.New("源 TiDB 集群已变化，不能修改原任务起点")
	}
	if err := requireNativeBootstrapFeedMissing(ctx, newNativeHTTP(t.TiDBCDCAddress), t.TiDBChangefeedID); err != nil {
		return IncrementalStart{}, err
	}
	if !save {
		point.BaselineConfirmed = false
		point.ResolvedAt = time.Now().UTC().Format(time.RFC3339Nano)
		point.Proof = editStartProof(t, point)
		return point, nil
	}
	point.Proof, point.GCSafePoint = "", ""
	if err := ctx.Err(); err != nil {
		return IncrementalStart{}, err
	}
	if err := r.commitIncrementalStart(t, point, before); err != nil {
		return IncrementalStart{}, err
	}
	return point, nil
}

func (r *runner) commitIncrementalStart(t Task, point IncrementalStart, before *nativeState) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := t.ID
	if !r.preflight[id] || r.closing || r.stopping[id] || r.pausing[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] || len(r.processes[id]) != 0 {
		return errors.New("任务状态已变化，请刷新后重新解析")
	}
	if err := r.requireTargetAvailable(t); err != nil {
		return err
	}
	dir := r.store.path(id, "")
	current, err := editableNativeState(dir, t)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(before, current) {
		return errors.New("原生任务状态已变化，禁止修改增量起点")
	}
	path := filepath.Join(dir, "tidb-native.json")
	staged := false
	err = r.store.update(id, func(saved *Task) error {
		if editableStartTask(*saved) != nil || saved.State != t.State || saved.TiDBChangefeedID != t.TiDBChangefeedID || editStartProof(*saved, point) != editStartProof(t, point) {
			return errors.New("任务配置已变化，请刷新后重新解析")
		}
		saved.Incremental = &point
		saved.State, saved.Error, saved.LastExitReason = "stopped", "", ""
		if current != nil {
			start, err := parseTSO(point.Resolved)
			if err != nil {
				return err
			}
			current.StartTS, current.Fingerprint = start, nativeFingerprint(*saved)
			if err := writeNativeState(path, *current); err != nil {
				return err
			}
			staged = true
		}
		return nil
	})
	// A mismatch after an interrupted write also fails the normal startup
	// identity check. Never erase either file or fall back to a newer TSO.
	if err != nil && staged {
		return errors.Join(err, writeNativeState(path, *before))
	}
	return err
}
