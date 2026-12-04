//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"errors"
	"net/http"
)

func (s *Server) accessGovernanceRoutes() {
	s.handle(http.MethodPost, "/api/permission-requests", s.authorize("page:overview", s.createPermissionRequest))
	s.handle(http.MethodPost, "/api/permission-requests/", s.authorize("action:approval.approve", s.permissionRequestAction))
	s.handle(http.MethodPost, "/api/access-reviews/", s.authorize("action:approval.approve", s.accessReviewAction))
}

func (s *Server) createPermissionRequest(w http.ResponseWriter, _ *http.Request) {
	communityFeatureUnavailable(w)
}

func (s *Server) permissionRequestAction(w http.ResponseWriter, r *http.Request) {
	_, approve := pathID(r.URL.Path, "/api/permission-requests/", "/approve")
	_, reject := pathID(r.URL.Path, "/api/permission-requests/", "/reject")
	if !approve && !reject && r.URL.Path != "/api/permission-requests/revoke-expired" {
		writeError(w, http.StatusNotFound, errors.New("not found"))
		return
	}
	communityFeatureUnavailable(w)
}

func (s *Server) accessReviewAction(w http.ResponseWriter, r *http.Request) {
	if _, ok := pathID(r.URL.Path, "/api/access-reviews/", "/complete"); !ok {
		writeError(w, http.StatusNotFound, errors.New("not found"))
		return
	}
	communityFeatureUnavailable(w)
}
