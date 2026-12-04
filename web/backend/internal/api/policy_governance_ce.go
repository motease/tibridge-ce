//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"errors"
	"net/http"
)

func (s *Server) approveChange(w http.ResponseWriter, r *http.Request) {
	_, approve := pathID(r.URL.Path, "/api/approvals/", "/approve")
	_, reject := pathID(r.URL.Path, "/api/approvals/", "/reject")
	if !approve && !reject {
		writeError(w, http.StatusNotFound, errors.New("not found"))
		return
	}
	communityFeatureUnavailable(w)
}
