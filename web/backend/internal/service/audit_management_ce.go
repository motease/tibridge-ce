//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package service

import "dbnginx-web/backend/internal/model"

const (
	auditCounterDescription    = "审计事件写入计数，用于核对审计记录。"
	auditAssessmentObject      = "管理台审计链与日志"
	auditAssessmentGap         = "提供哈希链校验和筛选导出，按部署核对备份策略状态及演练记录。"
	publishEvidenceRemediation = "变更发布参数时核对审批记录和发布摘要。"
)

func auditProtectionFlowStep() model.ProtectionFlowStep {
	return model.ProtectionFlowStep{
		ID: "audit", Stage: "审计监督", Component: "审计日志", Status: "enabled",
		Description: "查询审计事件并按条件导出。", Evidence: "/api/audit /api/audit/export",
	}
}
