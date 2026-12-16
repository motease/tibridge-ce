//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"fmt"
)

const CommunityEdition = true

var errEnterpriseFeature = errors.New("当前 TiBridge CE 构建未启用该功能")

func validateEditionTask(task Task) error {
	if err := validatePGOrderedCommit(task); err != nil {
		return err
	}
	if len(task.ChaosProxies) != 0 {
		return fmt.Errorf("%w：故障演练代理", errEnterpriseFeature)
	}
	if err := validateDatafileSnapshot(&task); err != nil {
		return err
	}
	if task.SharedCapture != nil && task.SharedCapture.Mode == sharedModeShared {
		return fmt.Errorf("%w：任务使用共享采集检查点", errEnterpriseFeature)
	}
	return nil
}

func (s *dataSourceStore) migrateEdition(context.Context) error { return nil }

func validateEditionWorker(task Task, kind string) error {
	if kind != "table" {
		return fmt.Errorf("不支持的同步进程类型 %q", kind)
	}
	return validateEditionTask(task)
}
