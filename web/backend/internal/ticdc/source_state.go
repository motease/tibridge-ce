// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// One persistent root per task: ordinary starts retain it; a confirmed full
// resync removes it before touching the target. Never remove a shared cache.
func (r *runner) attachSourceState(task Task, cmd *exec.Cmd) error {
	root, err := filepath.Abs(r.store.path(task.ID, "source-state"))
	if err != nil {
		return err
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return fmt.Errorf("创建任务持久状态目录失败: %w", err)
	}
	env := cmd.Env
	if env == nil {
		env = os.Environ()
	}
	cmd.Env = make([]string, 0, len(env)+1)
	for _, value := range env {
		if !strings.HasPrefix(value, "TICDC_SOURCE_STATE_DIR=") {
			cmd.Env = append(cmd.Env, value)
		}
	}
	cmd.Env = append(cmd.Env, "TICDC_SOURCE_STATE_DIR="+root)
	if task.SnapshotConsistent || datafileSnapshotOnly(task) {
		for _, kind := range kinds(task) {
			if commandFlagEquals(strings.Join(cmd.Args, " "), "applier-name", task.ID+"_"+kind) {
				cmd.Args = append(cmd.Args, "--baseline-output", r.store.path(task.ID, "baseline-"+kind+".json"))
			}
		}
	}

	if task.BaselineSourceTaskID != "" {
		for _, kind := range kinds(task) {
			manifest := r.store.path(task.ID, "baseline-import/"+kind+".json")
			if commandFlagEquals(strings.Join(cmd.Args, " "), "applier-name", task.ID+"_"+kind) {
				if _, err := os.Stat(manifest); err != nil {
					return err
				}
				engine, command := task.Engine, "sync"
				if datafileSnapshotOnly(task) {
					command = "datafile-load"
				} else if taskWatermark(task) || taskSnapshotOnly(task) {
					engine = "watermark"
				}
				if err := sourceCommandHelp(context.Background(), r.cdc, engine, command, "baseline-import-file"); err != nil {
					return fmt.Errorf("当前引擎不支持独立任务基线导入: %w", err)
				}
				cmd.Args = append(cmd.Args, "--baseline-import-file", manifest)
			}
		}
	}
	return nil
}

func (r *runner) clearSourceState(task Task) error {
	for _, name := range []string{"baseline-table.json", "baseline-view.json", "baseline-import", "source-state", "txn-state-table", "txn-state-view", "handoff-verify", "handoff-verify-view", "dblink-state", "table-snapshot-baseline.json", "view-snapshot-baseline.json", "mysql-gtid-table"} {
		if err := os.RemoveAll(r.store.path(task.ID, name)); err != nil {
			return fmt.Errorf("清理任务持久状态 %s 失败: %w", name, err)
		}
	}
	return nil
}
