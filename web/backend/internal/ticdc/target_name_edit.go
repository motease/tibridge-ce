// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"crypto/hmac"
	"errors"
	"os"
	"strings"
)

type TargetNameEdit struct {
	Objects []struct {
		Source       string `json:"source"`
		TargetSchema string `json:"target_schema"`
		TargetTable  string `json:"target_table"`
	} `json:"objects"`
	Proof string `json:"proof,omitempty"`
}

type TargetNamePreview struct {
	TargetNameReport
	Proof string `json:"proof,omitempty"`
}

// Creation can preview the catalog before selecting a start position.
func (c *Controller) ResolveTargetNames(ctx context.Context, t Task) (TargetNameReport, error) {
	if !standaloneIncremental(t) || t.TargetTableMode != TargetTableModeExisting {
		return TargetNameReport{}, errors.New("仅支持独立仅增量任务识别已有目标表")
	}
	if err := validateEngine(t.Engine); err != nil {
		return TargetNameReport{}, err
	}
	if t.TargetDataSourceID != "" {
		endpoint, err := c.ResolveDataSourceEndpoint(t.TargetDataSourceID, targetEngine(t), t.Target, t.TargetOverrideFields)
		if err != nil {
			return TargetNameReport{}, err
		}
		t.Target = endpoint
	}
	if err := validateTaskTarget(t); err != nil {
		return TargetNameReport{}, err
	}
	return resolveTaskTargetNames(ctx, t, t.Target.Password)
}

// A retry after a failed initial preflight has no worker history. Never
// reinterpret an existing checkpoint, reverse mapping or active route.
func (r *runner) canEditTargetNames(t Task) bool {
	if r == nil || !checkInitialTargetNames(t) || t.TargetTableMode != TargetTableModeExisting ||
		(t.State != "failed" && t.State != "stopped") || t.AutoResume || t.NextRestartAt != "" ||
		t.StopResult != nil || t.PID != 0 || len(t.PIDs) > 0 || t.Compare == "running" || t.Compare == "repairing" ||
		t.Incremental.Identity == "" || t.Incremental.Resolved == "" || len(t.merged) > 0 || len(t.AddedTables) > 0 ||
		t.ResyncPending || t.BaselinePending {
		return false
	}
	if exists, err := r.taskHasStartArtifacts(t.ID); err != nil || exists {
		return false
	}
	if nativeTiDBTask(t) {
		s, err := editableNativeState(r.store.path(t.ID, ""), t)
		return err == nil && s == nil
	}
	return true
}

func targetNamesProof(t Task, objects []Object) string {
	return signStartPreview([]any{"target-names", t.ID, t.Engine, t.CreatedAt, t.State, t.TiDBChangefeedID, nativeFingerprint(t), objects})
}

func (edit TargetNameEdit) candidate(t Task) (Task, error) {
	candidate := t
	candidate.Objects = cloneObjects(t.Objects)
	if len(edit.Objects) == 0 && edit.Proof == "" {
		return candidate, nil
	}
	if len(edit.Objects) != len(t.Objects) {
		return Task{}, errors.New("请保留原任务的全部同步表")
	}
	for i, m := range edit.Objects {
		o := &candidate.Objects[i]
		if o.Source != m.Source || !strings.EqualFold(m.TargetSchema, o.TargetSchema) || !strings.EqualFold(m.TargetTable, o.TargetTable) {
			return Task{}, errors.New("仅允许修正目标 Schema 和表名的大小写，不能修改同步范围")
		}
		o.TargetSchema, o.TargetTable = m.TargetSchema, m.TargetTable
	}
	return candidate, nil
}

// Both operations reserve the task like startup and read current metadata.
// A successful preview never changes the stored mapping or starts a worker.
func (c *Controller) EditTargetNames(ctx context.Context, id string, edit TargetNameEdit, save bool) (TargetNamePreview, error) {
	r := c.runner
	t, err := r.reserveStart(id)
	if err != nil {
		return TargetNamePreview{}, err
	}
	defer func() { r.mu.Lock(); delete(r.preflight, id); r.mu.Unlock() }()
	_, workers, _ := r.store.groupSnapshot(id)
	if len(workers) > 0 || !r.canEditTargetNames(t) {
		return TargetNamePreview{}, errors.New("仅可修改尚未启动且无断点的独立仅增量任务")
	}
	candidate, err := edit.candidate(t)
	if err != nil {
		return TargetNamePreview{}, err
	}
	if save && (edit.Proof == "" || !hmac.Equal([]byte(edit.Proof), []byte(targetNamesProof(t, candidate.Objects)))) {
		return TargetNamePreview{}, errors.New("任务或映射已变化，请重新识别并确认")
	}
	password, err := os.ReadFile(r.store.path(id, "target.pwd"))
	if err != nil {
		return TargetNamePreview{}, err
	}
	report, err := resolveTaskTargetNames(ctx, candidate, string(password))
	if err != nil {
		return TargetNamePreview{}, err
	}
	result := TargetNamePreview{TargetNameReport: report}
	result.Changed = 0
	for i, item := range report.Items {
		o := t.Objects[i]
		if (item.Status == "matched" || item.Status == "exact") && (o.TargetSchema != item.TargetSchema || o.TargetTable != item.TargetTable) {
			result.Changed++
		}
	}
	if !save && result.Unresolved != 0 {
		return result, nil
	}
	if err := report.Apply(&candidate); err != nil {
		return TargetNamePreview{}, err
	}
	result.Proof = targetNamesProof(t, candidate.Objects)
	if save && (result.Changed == 0 || !hmac.Equal([]byte(edit.Proof), []byte(result.Proof))) {
		return TargetNamePreview{}, errors.New("目标表已变化或无可保存的修改，请重新识别")
	}
	if nativeTiDBTask(t) {
		if err := requireNativeBootstrapFeedMissing(ctx, newNativeHTTP(t.TiDBCDCAddress), t.TiDBChangefeedID); err != nil {
			return TargetNamePreview{}, err
		}
	} else {
		stored, err := r.objectEditCheckpoints(ctx, t, string(password))
		if err != nil || len(stored) > 0 {
			return TargetNamePreview{}, errors.New("已存在断点或无法确认断点状态，禁止修改映射")
		}
	}
	if !save {
		return result, nil
	}
	source, err := os.ReadFile(r.store.path(id, "source.pwd"))
	if err != nil {
		return TargetNamePreview{}, err
	}
	check := candidate
	check.Objects = cloneObjects(candidate.Objects)
	check.Source.Password, check.Target.Password = string(source), string(password)
	if err := validateTask(&check); err != nil {
		return TargetNamePreview{}, err
	}
	if err := ctx.Err(); err != nil {
		return TargetNamePreview{}, err
	}
	if err := r.commitTargetNames(t, candidate, edit.Proof); err != nil {
		return TargetNamePreview{}, err
	}
	c.invalidateTaskStatistics(id)
	return result, nil
}

func (r *runner) commitTargetNames(t, candidate Task, proof string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := t.ID
	if !r.preflight[id] || r.closing || r.stopping[id] || r.pausing[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] || len(r.processes[id]) > 0 {
		return errors.New("任务状态已变化，请刷新后重新识别")
	}
	if err := r.requireTargetAvailable(candidate); err != nil {
		return err
	}
	return r.store.update(id, func(saved *Task) error {
		if !r.canEditTargetNames(*saved) || !hmac.Equal([]byte(proof), []byte(targetNamesProof(*saved, candidate.Objects))) {
			return errors.New("任务配置已变化，请刷新后重新识别")
		}
		saved.Objects = cloneObjects(candidate.Objects)
		saved.State, saved.Error, saved.LastExitReason = "stopped", "", ""
		return nil
	})
}
