//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"errors"
	"net/http"
)

func (s *Server) handleNotifications(w http.ResponseWriter, r *http.Request, path string) {
	w.Header().Set("Cache-Control", "no-store")
	switch {
	case path == "/notifications" && r.Method == http.MethodGet,
		(path == "/notifications/channels" || path == "/notifications/test") && r.Method == http.MethodPost:
		communityFeatureUnavailable(w)
	default:
		writeError(w, http.StatusNotFound, errors.New("通知接口不存在"))
	}
}
