//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"fmt"
)

type runnerSharedCapture struct{}

func (r *runner) initSharedCapture()                 {}
func (r *runner) configureSharedCapture(*Controller) {}
func (r *runner) stopSharedProducers()               {}
func (r *runner) reconcileSharedProducers()          {}
func defaultSharedCapture(*Task)                     {}

func (r *runner) prepareSharedCapture(_ context.Context, task *Task) error {
	return validateEditionTask(*task)
}

func sharedConsumerArgs(*sharedStreamRef) []string { return nil }
func sharedHandoffFlags(*sharedStreamRef) []string { return nil }
func sharedView(Task) bool                         { return false }

func validateNewSharedCapture(enabled *bool) error {
	if enabled != nil && *enabled {
		return fmt.Errorf("%w：共享日志采集", errEnterpriseFeature)
	}
	return nil
}
