// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
)

type MySQLFailoverConfig struct {
	ServerUUIDs string `json:"server_uuids"`
}

func validateMySQLFailover(t *Task) error {
	t.MySQLFailoverServerUUIDs = strings.TrimSpace(t.MySQLFailoverServerUUIDs)
	if t.MySQLFailoverServerUUIDs == "" {
		return nil
	}
	if t.Engine != "mysql" || taskSnapshotOnly(*t) || taskWatermark(*t) || t.ViewFullSyncReason != "" {
		return errors.New("MySQL GTID 主备续跑仅支持日志 CDC 基表任务")
	}
	for _, object := range t.Objects {
		if object.Kind != "table" {
			return errors.New("MySQL GTID 主备续跑仅支持日志 CDC 基表任务")
		}
		if len(object.Key) == 1 && strings.EqualFold(object.Key[0], "_cdc_row_key") {
			return errors.New("MySQL GTID 主备续跑要求稳定唯一键")
		}
	}
	members := strings.Split(t.MySQLFailoverServerUUIDs, ",")
	if len(members) < 2 {
		return errors.New("MySQL GTID 主备续跑至少需要两个实例 UUID")
	}
	seen := make(map[string]bool, len(members))
	for i, member := range members {
		text := strings.ToLower(strings.TrimSpace(member))
		id, err := uuid.Parse(text)
		if err != nil || id == uuid.Nil || id.String() != text || seen[text] {
			return errors.New("请填写不同的 MySQL 实例 UUID，以逗号分隔")
		}
		members[i], seen[text] = text, true
	}
	t.MySQLFailoverServerUUIDs = strings.Join(members, ",")
	return nil
}

func (c *Controller) UpdateMySQLFailover(id string, config MySQLFailoverConfig) (Task, error) {
	r := c.runner
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.processes[id]) > 0 || r.preflight[id] || r.restarting[id] || r.resyncing[id] {
		return Task{}, errors.New("请先暂停或停止任务，再修改 MySQL 主备设置")
	}
	err := r.store.update(id, func(task *Task) error {
		if task.Engine != "mysql" || taskSnapshotOnly(*task) || taskWatermark(*task) {
			return errors.New("MySQL GTID 主备续跑仅支持日志 CDC 基表任务")
		}
		switch task.State {
		case "running", "starting", "stopping", "pausing", "resetting":
			return errors.New("请先暂停或停止任务，再修改 MySQL 主备设置")
		}
		if task.MySQLFailoverServerUUIDs != "" && strings.TrimSpace(config.ServerUUIDs) == "" {
			if _, err := os.Stat(filepath.Join(r.store.path(id, "mysql-gtid-table"), "coverage.db")); !os.IsNotExist(err) {
				return errors.New("任务已建立 GTID 状态，停用主备续跑需要重新建立同步基线")
			}
		}
		task.MySQLFailoverServerUUIDs = config.ServerUUIDs
		return validateMySQLFailover(task)
	})
	if err != nil {
		return Task{}, err
	}
	task, _ := r.store.get(id)
	return task, nil
}
