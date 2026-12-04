//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"sync"
)

type controllerEdition struct{}

func (c *Controller) initializeEditionRuntime(string) error { return nil }

func (c *Controller) scheduleEditionRuntime(context.Context, *sync.WaitGroup) {}

func supportedEditionDataSource(string) bool { return false }

func (c *Controller) probeRelayDataSource(context.Context, DataSource) error {
	return errEnterpriseFeature
}

func (c *Controller) relayCatalog(context.Context, string, Endpoint) ([]CatalogObject, error) {
	return nil, errEnterpriseFeature
}

func (c *Controller) WorkflowRelayCount() int { return 0 }

func (c *Controller) SetWorkflowStartGuard(func(int) error) {}

func redactEditionDBError(_ error, message error) error { return message }
