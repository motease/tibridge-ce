// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/pingcap/log"
	"go.uber.org/zap"
)

// BeginReport replaces a previous omission report only when this source is inventoried again.
func BeginReport(source string) {
	log.Info("initial structure inventory start", zap.String("source", source))
}

// Warn records a non-fatal loss of DDL semantics for one mapped source object.
func Warn(source, reason string) {
	log.Warn("initial structure warning", zap.String("source", source), zap.String("reason", reason))
}

// ProgressReporter emits the shared per-pass counters consumed by Web.
func ProgressReporter(operation string, total int) func(int, int, string) {
	return func(checked, failed int, source string) {
		log.Info("initial structure progress", zap.String("operation", operation), zap.String("source", source),
			zap.Int("checked", checked), zap.Int("failed", failed), zap.Int("total", total))
	}
}

// Walk reports progress before each independent object and once at completion.
// The terminal JSON report also travels through the CLI's single-line error.
func Walk(ctx context.Context, total int, name func(int) string, visit func(int) error, report func(checked, failed int, current string)) error {
	type failure struct {
		Object string `json:"object"`
		Reason string `json:"reason"`
	}
	var failures []failure
	for i := 0; i < total; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		object := name(i)
		report(i, len(failures), object)
		if err := visit(i); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Error("initial structure object failed", zap.String("source", object), zap.String("reason", err.Error()))
			failures = append(failures, failure{object, err.Error()})
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	report(total, len(failures), "")
	if len(failures) == 0 {
		return nil
	}
	data, err := json.Marshal(failures)
	if err != nil {
		return err
	}
	return errors.New("[initial_structure_failed] " + string(data))
}
