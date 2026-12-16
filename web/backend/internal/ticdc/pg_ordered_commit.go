// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"fmt"
)

var pgOrderedCommitFlags = []string{"pg-ordered-commit", "txn-split-rows", "txn-split-bytes"}

func checkPGOrderedCommitEngine(ctx context.Context, binary string) error {
	if err := sourceCommandOptions(ctx, binary, "postgres", "sync", pgOrderedCommitFlags...); err != nil {
		return fmt.Errorf("当前引擎不支持按源端事务顺序提交，请升级引擎：%w", err)
	}
	return nil
}

func validatePGOrderedCommit(t Task) error {
	if !t.PGOrderedCommit {
		return nil
	}
	if t.Engine != "postgres" || targetEngine(t) != "tidb" || taskSnapshotOnly(t) ||
		(t.CaptureMode != "" && t.CaptureMode != CaptureModeLog) || len(t.Objects) != 1 || t.Objects[0].Kind != "table" {
		return errors.New("按源端事务顺序提交仅支持 PostgreSQL 到 TiDB 的单张普通表全量接增量任务")
	}
	if t.SchemaRecovery == "follow" {
		return errors.New("按源端事务顺序提交不能同时启用结构变化自动重新全量")
	}
	return nil
}
