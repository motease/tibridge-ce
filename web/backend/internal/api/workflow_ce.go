//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"errors"
	"net/http"
)

func (s *Server) handleWorkflows(w http.ResponseWriter, _ *http.Request, _ string) {
	writeError(w, http.StatusNotImplemented, errors.New("当前 TiBridge CE 构建未启用该功能"))
}
