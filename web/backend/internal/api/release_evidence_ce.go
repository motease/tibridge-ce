//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"errors"
	"net/http"
)

func (s *Server) releaseEvidence(w http.ResponseWriter, r *http.Request) {
	if _, ok := pathID(r.URL.Path, "/api/releases/", "/evidence"); !ok {
		writeError(w, http.StatusNotFound, errors.New("not found"))
		return
	}
	writeError(w, http.StatusNotImplemented, errors.New("当前 TiBridge CE 构建未启用该功能"))
}
