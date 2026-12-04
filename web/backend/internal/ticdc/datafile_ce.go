//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"fmt"
	"os/exec"
)

type runnerDatafile struct{}

func (r *runner) initDatafile() {}

func (r *runner) datafileCommand(Task, string, string) (*exec.Cmd, error) {
	return nil, errEnterpriseFeature
}

func (r *runner) resolveDatafile(_ context.Context, task *Task) error {
	return validateDatafileSnapshot(task)
}

func validateDatafileSnapshot(task *Task) error {
	if task.Datafile != nil {
		return fmt.Errorf("%w：Oracle 物理数据文件任务", errEnterpriseFeature)
	}
	return nil
}

func datafileSnapshotArgs(Task, string) []string { return []string{"--snapshot", "auto"} }

func (r *runner) datafileLoadPreflight(context.Context, Task) (Preflight, error) {
	return Preflight{}, errEnterpriseFeature
}

func datafileTaskChecks(context.Context, Task, Endpoint, string) []Check { return nil }
