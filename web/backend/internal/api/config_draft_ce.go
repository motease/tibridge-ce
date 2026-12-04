//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"errors"
	"net/http"

	"dbnginx-web/backend/internal/service"
)

func (s *Server) configDrafts(w http.ResponseWriter, _ *http.Request) {
	configDraftUnavailable(w)
}

func (s *Server) configDraftReadActions(w http.ResponseWriter, r *http.Request) {
	const prefix = "/api/config/drafts/"
	if _, ok := pathID(r.URL.Path, prefix, "/items"); ok {
		configDraftUnavailable(w)
		return
	}
	_, raw := pathID(r.URL.Path, prefix, "/raw")
	_, diff := pathID(r.URL.Path, prefix, "/diff")
	if !raw && !diff {
		writeError(w, http.StatusNotFound, errors.New("not found"))
		return
	}
	if !service.UserHasPermission(authFromContext(r).User, "data:config.raw.read") {
		writeError(w, http.StatusForbidden, service.ErrForbidden)
		return
	}
	configDraftUnavailable(w)
}

func (s *Server) configDraftActions(w http.ResponseWriter, r *http.Request) {
	const prefix = "/api/config/drafts/"
	_, validate := pathID(r.URL.Path, prefix, "/validate")
	if r.URL.Path == prefix+"import" || validate {
		configDraftUnavailable(w)
		return
	}
	writeError(w, http.StatusNotFound, errors.New("not found"))
}

func configDraftUnavailable(w http.ResponseWriter) {
	writeError(w, http.StatusNotImplemented, errors.New("当前 TiBridge CE 构建未启用配置草稿功能"))
}
