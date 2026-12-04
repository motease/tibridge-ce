//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"dbnginx-web/backend/internal/model"
	"dbnginx-web/backend/internal/service"
)

func TestCommunityReleaseEvidenceBoundary(t *testing.T) {
	t.Setenv("DBNGINX_WEB_TICDC_BINARY", "")
	t.Setenv("DBNGINX_WEB_SYNC_SINGLE_ADMIN", "0")
	store := service.NewStore(model.StorageInfo{Driver: "memory", Status: "memory"})
	store.SetCaptchaDisabled(true)
	admin, err := store.LoginSyncAdmin("admin", "admin123", "", "")
	if err != nil {
		t.Fatal(err)
	}
	auditor, err := store.LoginSyncAdmin("auditor", "auditor123", "", "")
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer(store, "")
	const evidence = "/api/releases/rel-20260705-3/evidence"
	for _, test := range []struct {
		name, method, path, token, allow string
		status                           int
	}{
		{"session", http.MethodGet, "/api/auth/me", admin.Token, "", http.StatusOK},
		{"release summary", http.MethodGet, "/api/releases", admin.Token, "", http.StatusOK},
		{"admin endpoint catalog", http.MethodGet, "/api/admin-endpoints", admin.Token, "", http.StatusOK},
		{"anonymous", http.MethodGet, evidence, "", "", http.StatusUnauthorized},
		{"insufficient permission", http.MethodGet, evidence, auditor.Token, "", http.StatusForbidden},
		{"community edition", http.MethodGet, evidence, admin.Token, "", http.StatusNotImplemented},
		{"unsupported method", http.MethodPost, evidence, admin.Token, http.MethodGet, http.StatusMethodNotAllowed},
		{"unrecognized action", http.MethodGet, "/api/releases/rel-20260705-3/missing", admin.Token, "", http.StatusNotFound},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(test.method, test.path, nil)
			if test.token != "" {
				request.Header.Set("Authorization", "Bearer "+test.token)
			}
			response := httptest.NewRecorder()
			server.ServeHTTP(response, request)
			if response.Code != test.status || response.Header().Get("Allow") != test.allow {
				t.Fatalf("got status %d and Allow %q, want %d and %q: %s", response.Code,
					response.Header().Get("Allow"), test.status, test.allow, response.Body.String())
			}
			if test.path == "/api/admin-endpoints" && strings.Contains(response.Body.String(), "/api/releases/{id}/evidence") {
				t.Fatal("community catalog advertised enterprise release evidence")
			}
			if test.status == http.StatusNotImplemented && !strings.Contains(response.Body.String(), "TiBridge CE") {
				t.Fatalf("expected a CE compatibility error, got %s", response.Body.String())
			}
		})
	}
}
