// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"github.com/sijms/go-ora/v2/network"
)

const (
	preflightTimeout    = "timeout"
	preflightCanceled   = "canceled"
	preflightPermission = "permission"
	preflightQuery      = "query"
	preflightInvalidKey = "invalid_key"
)

func taskPreflightBudget(task Task) time.Duration {
	minutes := task.PreflightTimeoutMin
	if minutes == 0 {
		minutes = 10
	}
	return time.Duration(minutes) * time.Minute
}

// TaskStartBudget bounds the HTTP response, including target preparation,
// metadata checks and worker preparation.
func TaskStartBudget(task Task) time.Duration {
	return 4 * taskPreflightBudget(task)
}

func preflightErrorKind(ctx context.Context, err error) string {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return preflightTimeout
	}
	if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
		return preflightCanceled
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return preflightTimeout
	}
	var oe *network.OracleError
	if errors.As(err, &oe) {
		switch oe.ErrCode {
		case 1013:
			return preflightCanceled
		case 1031:
			return preflightPermission
		}
	}
	// Older checks carry only a redacted message. Preserve their classification
	// before considering a permanent snapshot fallback.
	message := strings.ToLower(err.Error())
	switch {
	case strings.Contains(message, "deadline exceeded"), strings.Contains(message, "timeout"), strings.Contains(message, "timed out"), strings.Contains(message, "超时"):
		return preflightTimeout
	case strings.Contains(message, "ora-01013"), strings.Contains(message, "canceled"), strings.Contains(message, "cancelled"), strings.Contains(message, "取消"):
		return preflightCanceled
	case strings.Contains(message, "ora-01031"), strings.Contains(message, "insufficient privileges"), strings.Contains(message, "permission denied"):
		return preflightPermission
	}
	return preflightQuery
}

func preflightErrorCheck(ctx context.Context, name string, err error) Check {
	kind := preflightErrorKind(ctx, err)
	label := map[string]string{preflightTimeout: "预检超时，请调整预检预算后重新启动", preflightCanceled: "预检已取消，请重新启动", preflightPermission: "预检权限不足", preflightQuery: "预检查询失败"}[kind]
	return Check{Name: name, FailureKind: kind, Detail: label + ": " + err.Error()}
}

type preflightTaskIDKey struct{}
type preflightLoggerKey struct{}
type preflightBudgetKey struct{}

func logPreflightStage(ctx context.Context, view, stage string, started time.Time, err error, password string) {
	remaining := time.Duration(0)
	if deadline, ok := ctx.Deadline(); ok {
		remaining = max(0, time.Until(deadline))
	}
	kind, detail := "", ""
	if err != nil {
		kind, detail = preflightErrorKind(ctx, err), redactDBError(err, password).Error()
	}
	logger, ok := ctx.Value(preflightLoggerKey{}).(*log.Logger)
	if !ok {
		logger = log.Default()
	}
	taskID, _ := ctx.Value(preflightTaskIDKey{}).(string)
	budget, _ := ctx.Value(preflightBudgetKey{}).(time.Duration)
	logger.Printf("preflight SQL stage task=%q view=%q stage=%q duration=%s budget=%s remaining=%s failure_kind=%q error=%q", taskID, view, stage, time.Since(started), budget, remaining, kind, detail)
}

// The page reads this report only; it never authorizes a later start.
func (r *runner) recordPreflight(id string, result Preflight) error {
	result.CheckedAt = time.Now().UTC().Format(time.RFC3339)
	secrets := taskSecrets(r.store, id)
	for i := range result.Checks {
		result.Checks[i].Detail = RedactPublicText(result.Checks[i].Detail, secrets...)
		result.Checks[i].SQL = RedactPublicText(result.Checks[i].SQL, secrets...)
	}
	result.FallbackReason = RedactPublicText(result.FallbackReason, secrets...)
	for i := range result.Advice {
		result.Advice[i] = RedactPublicText(result.Advice[i], secrets...)
	}
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(r.store.path(id, ""), "preflight-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), r.store.path(id, "preflight.json"))
}

func (r *runner) readPreflight(id string) (Preflight, error) {
	data, err := os.ReadFile(r.store.path(id, "preflight.json"))
	if errors.Is(err, os.ErrNotExist) {
		return Preflight{Status: "not_run", Checks: []Check{}}, nil
	}
	if err != nil {
		return Preflight{}, err
	}
	var result Preflight
	if err := json.Unmarshal(data, &result); err != nil {
		return Preflight{}, fmt.Errorf("读取上次启动预检结果失败: %w", err)
	}
	if result.Status == "running" {
		r.mu.Lock()
		active := r.preflight[id]
		r.mu.Unlock()
		if !active {
			result.Status = "failed"
			result.Checks = append(result.Checks, Check{Name: "上次启动预检", FailureKind: preflightCanceled, Detail: "上次预检已中断，请重新启动任务"})
		}
	}
	return result, nil
}
