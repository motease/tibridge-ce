//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import "net/http"

func (s *Server) handleTiCDCChaos(w http.ResponseWriter, _ *http.Request, _ string) {
	communityFeatureUnavailable(w)
}
