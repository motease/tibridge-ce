// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
)

// The target is locked and reset once for the whole task. Each member
// retains its own applier ID, source state and target creation policy.
type resyncGroup struct {
	combined Task
	members  []Task // parent first
}

func (r *runner) resyncGroup(id string) (resyncGroup, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.resyncGroupLocked(id)
}

func (r *runner) resyncGroupLocked(id string) (resyncGroup, error) {
	parent, err := r.resyncCandidateLocked(id)
	if err != nil {
		return resyncGroup{}, err
	}
	if parent.parentID != "" {
		return resyncGroup{}, os.ErrNotExist
	}
	workers := r.store.tableWorkers(id)
	members := []Task{parent}
	for _, worker := range workers {
		member, err := r.resyncCandidateLocked(worker.ID)
		if err != nil {
			return resyncGroup{}, fmt.Errorf("%s: %w", worker.Name, err)
		}
		if member.parentID != id || len(member.Objects) != 1 || member.Engine != parent.Engine ||
			targetEngine(member) != targetEngine(parent) || member.Source != parent.Source || member.Target != parent.Target {
			return resyncGroup{}, fmt.Errorf("%s 与任务的连接信息不一致，请先核对源库和目标库", member.Name)
		}
		members = append(members, member)
	}
	combined := withTableWorkers(parent, members[1:])
	if len(resyncTargets(combined)) != len(combined.Objects) {
		return resyncGroup{}, errors.New("目标表映射重复，请先核对任务配置")
	}
	return resyncGroup{combined, members}, nil
}

func (g resyncGroup) fingerprint() string {
	parts := make([]string, len(g.members))
	for i, t := range g.members {
		parts[i] = resyncFingerprint(t)
	}
	return strings.Join(parts, ".")
}

func (c *Controller) checkResyncMembers(ctx context.Context, g resyncGroup) error {
	for _, t := range g.members {
		if _, _, err := c.runner.mysqlRowPreflight(ctx, t); err != nil {
			return fmt.Errorf("重新全量前大行预检失败，未清理目标表和检查点: %w", err)
		}
		if err := c.checkResyncDDL(ctx, t); err != nil {
			return err
		}
	}
	return nil
}

// A worker added to a managed-DDL task uses an existing table. Never drop
// a user-maintained table just because another member recreates its own.
func (g resyncGroup) splitTargets(targets []resyncRelation) (keep, recreate []resyncRelation) {
	existing := make(map[resyncRelation]bool)
	for _, t := range g.members {
		for _, rel := range resyncTargets(t) {
			if targetTableMode(t) == TargetTableModeExisting || targetTableMode(t) == TargetTableModeManaged && slices.Contains(t.existingTargets, rel.schema+"."+rel.table) {
				existing[rel] = true
			}
		}
	}
	for _, rel := range targets {
		if existing[rel] {
			keep = append(keep, rel)
		} else {
			recreate = append(recreate, rel)
		}
	}
	return
}

func (g resyncGroup) action() string {
	keep, recreate := g.splitTargets(resyncTargets(g.combined))
	if len(keep) == 0 || len(recreate) == 0 {
		return resyncResetAction(g.combined)
	}
	return "清空并保留表结构（" + strings.Join(resyncNames(keep), "、") + "），删除并重建（" + strings.Join(resyncNames(recreate), "、") + "）"
}

func (c *Controller) resetNativeMember(ctx context.Context, task Task) error {
	if !nativeTiDBTask(task) {
		return nil
	}
	stateFile := c.store.path(task.ID, "tidb-native.json")
	bootstrapPath := c.store.path(task.ID, nativeBootstrapFile)
	if _, err := os.Stat(stateFile); os.IsNotExist(err) {
		if _, err := os.Stat(bootstrapPath); !os.IsNotExist(err) {
			return errors.New("缺少原生 TiDB 恢复点，无法核对现有引导状态的任务身份")
		}
	}
	if err := deleteTiDBFeed(ctx, task, stateFile); err != nil {
		return err
	}
	for _, path := range []string{bootstrapPath, stateFile} {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}
