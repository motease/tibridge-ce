//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metadb "dbnginx-web/backend/internal/database"
	"dbnginx-web/backend/internal/service"
)

func TestCommunityLegacyAccessGovernance(t *testing.T) {
	t.Setenv("DBNGINX_WEB_TICDC_BINARY", "")
	t.Setenv("DBNGINX_WEB_SYNC_SINGLE_ADMIN", "0")
	ctx := context.Background()
	cfg := metadb.Config{Driver: "sqlite", DSN: filepath.Join(t.TempDir(), "metadata.db")}
	db, info := metadb.Open(ctx, cfg)
	if db == nil {
		t.Fatalf("open SQLite: %s", info.Error)
	}
	t.Cleanup(func() { _ = db.Close() })
	repository := metadb.NewRepository(db, info.Driver)
	if err := repository.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	store := service.NewStore(info)
	if err := store.UseRepository(ctx, repository); err != nil {
		t.Fatal(err)
	}
	store.SetCaptchaDisabled(true)
	login, err := store.LoginSyncAdmin("operator", "operator123", "", "")
	if err != nil {
		t.Fatal(err)
	}

	start := time.Now().Format(time.RFC3339)
	expires := time.Now().Add(time.Hour).Format(time.RFC3339)
	if _, err := db.ExecContext(ctx, `INSERT INTO permission_requests
        (id, requester, target_user, permission_text, scope_text, reason, risk, status,
         requested_at, expires_at, reviewer, resolved_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"old-grant", "operator", "operator", "page:users", "legacy", "synthetic", "high", "approved", start, expires, "admin", start); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO access_reviews
        (id, name, scope_text, owner_role, status, due_at, completed_at)
        VALUES ('old-review', 'synthetic', 'legacy', 'audit-admin', 'in_progress', '2026-07-15', '')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, info := metadb.Open(ctx, cfg)
	if reopened == nil {
		t.Fatalf("reopen SQLite: %s", info.Error)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	store = service.NewStore(info)
	if err := store.UseRepository(ctx, metadb.NewRepository(reopened, info.Driver)); err != nil {
		t.Fatal(err)
	}
	store.SetCaptchaDisabled(true)
	admin, err := store.LoginSyncAdmin("admin", "admin123", "", "")
	if err != nil {
		t.Fatal(err)
	}

	server := NewServer(store, "")
	for _, test := range []struct {
		name, method, route, token string
		status                     int
	}{
		{"restored session", "GET", "/api/auth/me", login.Token, 200},
		{"base permissions", "GET", "/api/control-plane", login.Token, 200},
		{"legacy grant inactive", "GET", "/api/users", login.Token, 403},
		{"shared governance", "GET", "/api/governance", login.Token, 200},
		{"compliance summary", "GET", "/api/compliance/baseline", admin.Token, 200},
		{"anonymous", "POST", "/api/permission-requests", "", 401},
		{"insufficient permission", "POST", "/api/permission-requests/old-grant/approve", login.Token, 403},
		{"unsupported method", "GET", "/api/permission-requests", admin.Token, 405},
		{"legacy create", "POST", "/api/permission-requests", login.Token, 501},
		{"legacy approve", "POST", "/api/permission-requests/old-grant/approve", admin.Token, 501},
		{"legacy reject", "POST", "/api/permission-requests/old-grant/reject", admin.Token, 501},
		{"legacy revoke", "POST", "/api/permission-requests/revoke-expired", admin.Token, 501},
		{"legacy review", "POST", "/api/access-reviews/old-review/complete", admin.Token, 501},
		{"anonymous rule approval", "POST", "/api/approvals/ap-20260705-01/approve", "", 401},
		{"rule approval insufficient permission", "POST", "/api/approvals/ap-20260705-01/approve", login.Token, 403},
		{"legacy rule approve", "POST", "/api/approvals/ap-20260705-01/approve", admin.Token, 501},
		{"legacy rule reject", "POST", "/api/approvals/ap-20260705-01/reject", admin.Token, 501},
		{"rule approval method", "GET", "/api/approvals/ap-20260705-01/approve", admin.Token, 405},
		{"unknown approval action", "POST", "/api/approvals/ap-20260705-01/unknown", admin.Token, 404},
		{"unknown permission action", "POST", "/api/permission-requests/old-grant/unknown", admin.Token, 404},
		{"unknown review action", "POST", "/api/access-reviews/old-review/unknown", admin.Token, 404},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(test.method, test.route, nil)
			if test.token != "" {
				req.Header.Set("Authorization", "Bearer "+test.token)
			}
			res := httptest.NewRecorder()
			server.ServeHTTP(res, req)
			if res.Code != test.status {
				t.Fatalf("got status %d, want %d: %s", res.Code, test.status, res.Body.String())
			}
			if res.Code == http.StatusNotImplemented && !strings.Contains(res.Body.String(), "TiBridge CE") {
				t.Fatalf("missing CE compatibility response: %s", res.Body.String())
			}
			if res.Code == http.StatusMethodNotAllowed && res.Header().Get("Allow") != "POST" {
				t.Fatalf("unexpected Allow headers: %v", res.Header())
			}
			if test.route == "/api/governance" {
				for _, array := range []string{`"permissionRequests":[]`, `"accessReviews":[]`} {
					if !strings.Contains(res.Body.String(), array) {
						t.Fatalf("legacy %s is not an empty array: %s", array, res.Body.String())
					}
				}
			}
			if res.Code == http.StatusOK {
				for _, sample := range []string{"old-grant", "old-review", "temporary_grants="} {
					if strings.Contains(res.Body.String(), sample) {
						t.Fatalf("enterprise governance leaked into %s", test.route)
					}
				}
			}
		})
	}
	var grant, review, approval string
	if err := reopened.QueryRowContext(ctx, `SELECT status FROM permission_requests WHERE id = 'old-grant'`).Scan(&grant); err != nil {
		t.Fatal(err)
	}
	if err := reopened.QueryRowContext(ctx, `SELECT status FROM access_reviews WHERE id = 'old-review'`).Scan(&review); err != nil {
		t.Fatal(err)
	}
	if err := reopened.QueryRowContext(ctx, `SELECT status FROM change_approvals WHERE id = 'ap-20260705-01'`).Scan(&approval); err != nil {
		t.Fatal(err)
	}
	if grant != "approved" || review != "in_progress" || approval != "waiting" {
		t.Fatalf("CE changed legacy records: %s, %s, %s", grant, review, approval)
	}
}
