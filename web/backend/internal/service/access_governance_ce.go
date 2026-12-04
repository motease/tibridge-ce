//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package service

import (
	"context"
	"time"

	metadb "dbnginx-web/backend/internal/database"
	"dbnginx-web/backend/internal/model"
)

type accessGovernanceState struct {
	requests []model.PermissionRequest
	reviews  []model.AccessReview
}

const opsOperatorDescription = "可查看运行态、指标和控制面草稿。"

const accessControlRemediation = "新增页面或 API 时必须同步定义权限点及角色映射。"

func (s *Store) initAccessGovernance() {}

func (s *Store) accessGovernanceSeedsLocked() accessGovernanceState {
	return accessGovernanceState{}
}

func seedAccessGovernance(context.Context, *metadb.Repository, accessGovernanceState) error {
	return nil
}

func loadAccessGovernance(context.Context, *metadb.Repository) (accessGovernanceState, error) {
	return accessGovernanceState{}, nil
}

func (s *Store) accessGovernanceEvidenceLocked() []model.ComplianceEvidence { return nil }

func (s *Store) refreshEffectivePermissionsLocked(_ time.Time) {
	for username, account := range s.users {
		account.User.Permissions = permissionsForRoleRefs(s.roles, account.User.Roles)
		s.users[username] = account
	}
}
