//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"errors"
	"net/http"
)

func (s *Server) updateAuditRetention(w http.ResponseWriter, _ *http.Request) {
	auditManagementUnavailable(w)
}

func (s *Server) updateAuditBackup(w http.ResponseWriter, _ *http.Request) {
	auditManagementUnavailable(w)
}

func (s *Server) auditEvidencePackage(w http.ResponseWriter, _ *http.Request) {
	auditManagementUnavailable(w)
}

func auditManagementUnavailable(w http.ResponseWriter) {
	writeError(w, http.StatusNotImplemented, errors.New("当前 TiBridge CE 构建未启用该审计治理功能"))
}
