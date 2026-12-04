//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package service

import (
	"context"
	"fmt"

	metadb "dbnginx-web/backend/internal/database"
	"dbnginx-web/backend/internal/model"
)

func loadConfigDrafts(context.Context, *metadb.Repository) ([]model.ConfigDraft, error) {
	return nil, nil
}

func demoConfigDrafts() []model.ConfigDraft { return nil }

func cloneConfigDrafts([]model.ConfigDraft) []model.ConfigDraft { return []model.ConfigDraft{} }

func configurationGovernanceCheck(control model.ControlPlaneOverview) model.ComplianceControl {
	return model.ComplianceControl{
		ID:          "configuration-governance",
		Domain:      "配置管理",
		Requirement: "展示已记录的配置版本及发布摘要。",
		Status:      "ready",
		OwnerRole:   "安全操作员",
		Evidence: []model.ComplianceEvidence{
			{Kind: "control", Source: fmt.Sprintf("versions=%d releases=%d", len(control.Versions), len(control.Releases)), Status: "ready"},
			{Kind: "api", Source: "/api/control-plane /api/config/versions /api/releases", Status: "ready"},
		},
	}
}

const controlPlaneAdminDescription = "配置版本与发布摘要"

func configDraftAdminEndpoint() model.AdminEndpoint { return model.AdminEndpoint{} }
