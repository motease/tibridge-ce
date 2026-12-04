//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	metadb "dbnginx-web/backend/internal/database"
	"dbnginx-web/backend/internal/model"
	"dbnginx-web/backend/internal/service"
)

func TestCommunityLegacyConfigDrafts(t *testing.T) {
	t.Setenv("DBNGINX_WEB_TICDC_BINARY", "")
	t.Setenv("DBNGINX_WEB_SYNC_SINGLE_ADMIN", "0")
	ctx := context.Background()
	cfg := metadb.Config{Driver: "sqlite", DSN: filepath.Join(t.TempDir(), "metadata.db")}
	db, info := metadb.Open(ctx, cfg)
	if db == nil {
		t.Fatalf("open SQLite: %s", info.Error)
	}
	defer db.Close()
	repository := metadb.NewRepository(db, info.Driver)
	if err := repository.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var created int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master
        WHERE type = 'table' AND name IN ('config_drafts', 'config_draft_blocks')`).Scan(&created); err != nil || created != 0 {
		t.Fatalf("CE draft tables count = %d, err = %v", created, err)
	}
	// The prior draft exists, but CE must never read or upgrade its schema.
	for _, statement := range []string{
		`CREATE TABLE config_drafts (id TEXT PRIMARY KEY, status TEXT NOT NULL, raw_text TEXT NOT NULL)`,
		`CREATE TABLE config_draft_blocks (draft_id TEXT, block_name TEXT, block_order INTEGER)`,
		`INSERT INTO config_drafts VALUES ('legacy-draft', 'validated', 'synthetic-draft-body')`,
		`INSERT INTO config_draft_blocks VALUES ('legacy-draft', 'synthetic-block', 0)`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, info = metadb.Open(ctx, cfg)
	if db == nil {
		t.Fatalf("reopen SQLite: %s", info.Error)
	}
	defer db.Close()
	repository = metadb.NewRepository(db, info.Driver)
	if err := repository.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	store := service.NewStore(info)
	if err := store.UseRepository(ctx, repository); err != nil {
		t.Fatal(err)
	}
	store.SetCaptchaDisabled(true)
	admin, err := store.LoginSyncAdmin("admin", "admin123", "", "")
	if err != nil {
		t.Fatal(err)
	}
	operator, err := store.LoginSyncAdmin("operator", "operator123", "", "")
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer(store, "")
	for _, fixture := range []struct {
		method, path, token string
		want                int
	}{
		{"GET", "/api/config/drafts", "", 401},
		{"GET", "/api/config/drafts", admin.Token, 501},
		{"POST", "/api/config/drafts/import", admin.Token, 501},
		{"POST", "/api/config/drafts/legacy-draft/validate", admin.Token, 501},
		{"GET", "/api/config/drafts/legacy-draft/items", operator.Token, 501},
		{"GET", "/api/config/drafts/legacy-draft/raw", operator.Token, 403},
		{"GET", "/api/config/drafts/legacy-draft/diff", admin.Token, 501},
		{"GET", "/api/config/drafts/legacy-draft/raw", admin.Token, 501},
		{"POST", "/api/config/drafts/legacy-draft/unknown", admin.Token, 404},
		{"GET", "/api/config/drafts/legacy-draft/unknown", admin.Token, 404},
		{"PUT", "/api/config/drafts/legacy-draft/validate", admin.Token, 405},
		{"GET", "/api/control-plane", operator.Token, 200},
		{"GET", "/api/config/versions", operator.Token, 200},
		{"GET", "/api/releases", operator.Token, 200},
		{"GET", "/api/audit", admin.Token, 200},
		{"GET", "/api/auth/login-settings", admin.Token, 200},
		{"GET", "/api/compliance/baseline", admin.Token, 200},
		{"GET", "/api/admin-endpoints", admin.Token, 200},
	} {
		t.Run(fixture.method+"_"+fixture.path, func(t *testing.T) {
			req := httptest.NewRequest(fixture.method, fixture.path, nil)
			if fixture.token != "" {
				req.Header.Set("Authorization", "Bearer "+fixture.token)
			}
			res := httptest.NewRecorder()
			server.ServeHTTP(res, req)
			if res.Code != fixture.want {
				t.Fatalf("status %d, want %d: %s", res.Code, fixture.want, res.Body.String())
			}
			if fixture.want == http.StatusNotImplemented && !strings.Contains(res.Body.String(), "TiBridge CE") {
				t.Fatalf("missing CE explanation: %s", res.Body.String())
			}
			if fixture.want == http.StatusMethodNotAllowed && res.Header().Get("Allow") != "GET, POST" {
				t.Fatalf("changed Allow header: %s", res.Header().Get("Allow"))
			}
			if fixture.path == "/api/control-plane" {
				var summary model.ControlPlaneOverview
				if err := json.Unmarshal(res.Body.Bytes(), &summary); err != nil ||
					summary.Drafts == nil || len(summary.Drafts) != 0 ||
					len(summary.Versions) == 0 || len(summary.Releases) == 0 {
					t.Fatalf("unexpected control-plane summary: %s (%v)", res.Body.String(), err)
				}
			}
			if fixture.path == "/api/admin-endpoints" && strings.Contains(res.Body.String(), "/api/config/drafts") {
				t.Fatal("admin endpoint catalog advertises a removed config draft action")
			}
			for _, secret := range []string{"legacy-draft", "synthetic-draft-body", "synthetic-block"} {
				if strings.Contains(res.Body.String(), secret) {
					t.Fatalf("response exposed historical draft data: %s", res.Body.String())
				}
			}
		})
	}
	var raw, status, block string
	if err := db.QueryRowContext(ctx, `SELECT raw_text, status FROM config_drafts WHERE id = 'legacy-draft'`).Scan(&raw, &status); err != nil ||
		raw != "synthetic-draft-body" || status != "validated" {
		t.Fatalf("changed original draft: %q %q (%v)", raw, status, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT block_name FROM config_draft_blocks WHERE draft_id = 'legacy-draft'`).Scan(&block); err != nil ||
		block != "synthetic-block" {
		t.Fatalf("changed original draft block: %q (%v)", block, err)
	}
}
