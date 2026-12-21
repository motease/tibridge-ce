//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dbnginx-web/backend/internal/model"
	"dbnginx-web/backend/internal/service"
)

func TestCommunityOrdinaryTasksWithoutLicense(t *testing.T) {
	t.Setenv("DBNGINX_WEB_TICDC_BINARY", "/bin/sh")
	t.Setenv("DBNGINX_WEB_TICDC_DATA_DIR", t.TempDir())
	store := service.NewStore(model.StorageInfo{Driver: "memory", Status: "memory"})
	store.SetCaptchaDisabled(true)
	session, err := store.LoginSyncAdmin("admin", "admin123", "", "")
	if err != nil {
		t.Fatal(err)
	}

	uiDir := t.TempDir()
	const index = "<!doctype html><title>TiBridge</title>"
	if err := os.WriteFile(filepath.Join(uiDir, "index.html"), []byte(index), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	handler, done := NewServerWithLifecycle(ctx, store, uiDir)
	defer func() { cancel(); <-done }()
	request := func(method, path, token, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req)
		return out
	}
	for _, token := range []string{"", session.Token} {
		out := request(http.MethodPost, "/api/license/import", token, `{"content":"sample-license"}`)
		var response model.APIError
		if out.Code != http.StatusNotFound || out.Header().Get("Content-Type") != "application/json; charset=utf-8" ||
			json.Unmarshal(out.Body.Bytes(), &response) != nil || response.Error != "not found" {
			t.Errorf("license import: got %d %s %q, want the JSON 404", out.Code, out.Header().Get("Content-Type"), out.Body.String())
		}
	}
	if out := request(http.MethodGet, "/api/license", "", ""); out.Code != http.StatusUnauthorized {
		t.Errorf("anonymous license status: got %d, want 401", out.Code)
	}
	out := request(http.MethodGet, "/api/license", session.Token, "")
	var licenseStatus model.LicenseStatus
	if out.Code != http.StatusOK || json.Unmarshal(out.Body.Bytes(), &licenseStatus) != nil || licenseStatus.State != "disabled" {
		t.Errorf("authenticated license status: got %d %s, want disabled", out.Code, out.Body.String())
	}
	if out := request(http.MethodGet, "/sync/tasks", "", ""); out.Code != http.StatusOK || out.Body.String() != index {
		t.Errorf("SPA navigation: got %d %s, want the index", out.Code, out.Body.String())
	}
	// A precreated PostgreSQL target defers DB access until start. These
	// route tests must run without a live MySQL checkpoint database.
	const body = `{"id":"%s","name":"CE task","engine":"mysql","source":{"address":"127.0.0.1:3306","user":"root","password":"sample-source-pass"},"target_engine":"postgres","target":{"address":"127.0.0.1:5432","database":"dest","user":"root","password":"sample-target-pass"},"objects":[{"source":"db.orders","kind":"%s","target_schema":"db","target_table":"%s"}]}`
	const oracle = `{"id":"%s","name":"CE Oracle","engine":"oracle","source":{"address":"127.0.0.1:1521","user":"reader","password":"sample-source-pass","service":"ORCLCDB"},"target_engine":"postgres","target":{"address":"127.0.0.1:5432","database":"dest","user":"root"},"objects":[{"source":"APP.ORDERS","kind":"table","target_schema":"db","target_table":"oracle_orders"}]%s}`
	const datafile = `,"datafile":{"dir":"/not-an-export"}`
	for _, test := range []struct {
		method, path, token, body string
		status                    int
	}{
		{http.MethodPost, "/api/ticdc/tasks", "", fmt.Sprintf(body, "anonymous", "table", "orders0"), http.StatusUnauthorized},
		{http.MethodPost, "/api/ticdc/tasks", session.Token, fmt.Sprintf(body, "first", "table", "orders1"), http.StatusCreated},
		{http.MethodPost, "/api/ticdc/tasks", session.Token, fmt.Sprintf(body, "second", "table", "orders2"), http.StatusCreated},
		{http.MethodPost, "/api/ticdc/tasks/first/add-table", "", "{}", http.StatusUnauthorized},
		{http.MethodPost, "/api/ticdc/tasks/first/add-table", session.Token, `{"object":{"kind":"table","source":"db.extra","target_schema":"db","target_table":"extra"}}`, http.StatusConflict},
		{http.MethodPost, "/api/ticdc/tasks/first/add-table", session.Token, `{"table_parent_id":"second"}`, http.StatusBadRequest},
		{http.MethodPost, "/api/ticdc/tasks/first/retry-table", session.Token, `{"source":"db.extra"}`, http.StatusConflict},
		{http.MethodPost, "/api/ticdc/tasks/first/discard-table", session.Token, `{"source":"db.extra"}`, http.StatusConflict},
		{http.MethodPost, "/api/ticdc/tasks", session.Token, fmt.Sprintf(body, "with_view", "view", "orders3"), http.StatusBadRequest},
		{http.MethodGet, "/api/ticdc/tasks/page?workflow_owners=1", session.Token, "", http.StatusOK},
		{http.MethodGet, "/api/ticdc/workflows", "", "", http.StatusUnauthorized},
		{http.MethodGet, "/api/ticdc/workflows", session.Token, "", http.StatusNotImplemented},
		{http.MethodPost, "/api/ticdc/workflows/legacy/sql-preview", session.Token, "{}", http.StatusNotImplemented},
		{http.MethodGet, "/api/ticdc/workflow-runs/legacy/relay-audit", session.Token, "", http.StatusNotImplemented},
		{http.MethodGet, "/api/ticdc/notifications", "", "", http.StatusUnauthorized},
		{http.MethodGet, "/api/ticdc/notifications", session.Token, "", http.StatusNotImplemented},
		{http.MethodPost, "/api/ticdc/notifications/channels", session.Token, `{ "enabled": true }`, http.StatusNotImplemented},
		{http.MethodPost, "/api/ticdc/notifications/test", session.Token, `{}`, http.StatusNotImplemented},
		{http.MethodGet, "/api/ticdc/chaos/experiments", "", "", http.StatusUnauthorized},
		{http.MethodGet, "/api/ticdc/chaos/experiments", session.Token, "", http.StatusNotImplemented},
		{http.MethodPost, "/api/ticdc/chaos/experiments", session.Token, `{}`, http.StatusNotImplemented},
		{http.MethodPost, "/api/ticdc/chaos/experiments/legacy/recover", session.Token, `{}`, http.StatusNotImplemented},
		{http.MethodGet, "/api/ticdc/quality/policies", session.Token, "", http.StatusNotImplemented},
		{http.MethodPost, "/api/ticdc/tasks", session.Token, fmt.Sprintf(oracle, "ordinary_oracle", ""), http.StatusCreated},
		{http.MethodPost, "/api/ticdc/tasks", session.Token, fmt.Sprintf(oracle, "physical_oracle", datafile), http.StatusBadRequest},
		{http.MethodGet, "/api/ticdc/datafile/kit", "", "", http.StatusUnauthorized},
		{http.MethodGet, "/api/ticdc/datafile/kit", session.Token, "", http.StatusNotImplemented},
		{http.MethodGet, "/api/ticdc/datafile/browse?path=/", session.Token, "", http.StatusNotImplemented},
		{http.MethodGet, "/api/ticdc/datafile/inspect?dir=/", session.Token, "", http.StatusNotImplemented},
		{http.MethodGet, "/api/ticdc/datafile/exports", session.Token, "", http.StatusNotImplemented},
		{http.MethodGet, "/api/ticdc/tasks/ordinary_oracle/datafile", session.Token, "", http.StatusNotImplemented},
		{http.MethodPost, "/api/ticdc/tasks/ordinary_oracle/datafile", session.Token, `{ "enabled": true, "dir": "/not-an-export" }`, http.StatusNotImplemented},
		{http.MethodGet, "/api/ticdc/tasks/ordinary_oracle/datafile-kit", session.Token, "", http.StatusNotImplemented},
	} {
		out := request(test.method, test.path, test.token, test.body)
		if got := out.Code; got != test.status {
			t.Errorf("%s %s: status %d, want %d: %s", test.method, test.path, got, test.status, out.Body.String())
		}
		if strings.Contains(out.Body.String(), "sample-source-pass") || strings.Contains(out.Body.String(), "sample-target-pass") {
			t.Error("task endpoint returned a database credential")
		}
	}
	for _, path := range []string{"/view-keys", "/memory/config", "/tasks/first/view-keys", "/tasks/first/check-view-keys", "/tasks/first/view-key-change"} {
		out := request(http.MethodPost, "/api/ticdc"+path, session.Token, "{}")
		if out.Code != http.StatusNotFound {
			t.Errorf("removed route %s returned %d", path, out.Code)
		}
	}

}
