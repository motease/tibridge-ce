//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	metadb "dbnginx-web/backend/internal/database"
	"dbnginx-web/backend/internal/model"
	"dbnginx-web/backend/internal/service"
)

func TestCommunityAuditManagementBoundary(t *testing.T) {
	t.Setenv("DBNGINX_WEB_TICDC_BINARY", "")
	t.Setenv("DBNGINX_WEB_SYNC_SINGLE_ADMIN", "0")
	ctx := context.Background()
	cfg := metadb.Config{Driver: "sqlite", DSN: filepath.Join(t.TempDir(), "metadata.db")}
	db, info := metadb.Open(ctx, cfg)
	if db == nil {
		t.Fatalf("open SQLite: %s", info.Error)
	}
	defer db.Close()
	repo := metadb.NewRepository(db, info.Driver)
	if err := repo.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	historical := model.AuditRetention{
		RetentionDays: 483, HotDays: 72, ArchiveTarget: "historical-retention",
		CapacityThreshold: 75, IntegrityMode: "hash-chain", Status: "ready",
		QueryKeys: []string{"actor"}, ExportFormats: []string{"csv", "json"},
	}
	if err := repo.SeedAuditRetention(ctx, historical); err != nil {
		t.Fatal(err)
	}
	if err := repo.SeedAuditBackupPolicy(ctx, model.AuditBackupPolicy{
		Enabled: true, Target: "historical-backup", Schedule: "daily", RPOHours: 7,
		Encryption: "historical-encryption", IntegrityMode: "hash-chain", Status: "ready",
	}); err != nil {
		t.Fatal(err)
	}
	if err := repo.CreateAuditEntry(ctx, model.AuditEntry{
		ID: "historical-audit", At: "2026-06-11 11:22:33", Actor: "historic-operator",
		Action: "task.paused", Target: "ordinary-table", Result: "success",
		Severity: "info", Plane: "管理面",
	}); err != nil {
		t.Fatal(err)
	}
	store := service.NewStore(info)
	if err := store.UseRepository(ctx, repo); err != nil {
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
	for _, test := range []struct {
		name, method, path, token, contains string
		status                              int
	}{
		{"anonymous package", "GET", "/api/audit/evidence-package", "", "", 401},
		{"package permission", "GET", "/api/audit/evidence-package", operator.Token, "", 403},
		{"package method", "POST", "/api/audit/evidence-package", admin.Token, "", 405},
		{"retention method", "PUT", "/api/audit/retention", admin.Token, "", 405},
		{"backup permission", "POST", "/api/audit/backup", operator.Token, "", 403},
		{"legacy package", "GET", "/api/audit/evidence-package", admin.Token, "TiBridge CE", 501},
		{"legacy retention update", "POST", "/api/audit/retention", admin.Token, "TiBridge CE", 501},
		{"legacy backup update", "POST", "/api/audit/backup", admin.Token, "TiBridge CE", 501},
		{"retention state", "GET", "/api/audit/retention", admin.Token, "historical-retention", 200},
		{"backup state", "GET", "/api/audit/backup", admin.Token, "historical-backup", 200},
		{"ordinary filter", "GET", "/api/audit?actor=historic-operator", admin.Token, "historical-audit", 200},
		{"ordinary JSON", "GET", "/api/audit/export?format=json&actor=historic-operator", admin.Token, "historical-audit", 200},
		{"ordinary CSV", "GET", "/api/audit/export?format=csv&actor=historic-operator", admin.Token, "historical-audit", 200},
		{"ordinary integrity", "GET", "/api/audit/integrity", admin.Token, "verified", 200},
		{"auth audit", "GET", "/api/audit?actor=admin", admin.Token, "login", 200},
		{"system settings", "GET", "/api/auth/login-settings", admin.Token, "captcha", 200},
		{"protection summary", "GET", "/api/protection", admin.Token, "/api/audit /api/audit/export", 200},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(test.method, test.path, strings.NewReader("{}"))
			if test.token != "" {
				req.Header.Set("Authorization", "Bearer "+test.token)
			}
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			if rec.Code != test.status || !strings.Contains(rec.Body.String(), test.contains) {
				t.Fatalf("status = %d, want %d, want body containing %q: %s", rec.Code, test.status, test.contains, rec.Body.String())
			}
			if strings.HasSuffix(test.path, "?actor=historic-operator") || strings.Contains(test.path, "format=") {
				if strings.Contains(rec.Body.String(), "login") || strings.Count(rec.Body.String(), "historical-audit") != 1 {
					t.Fatalf("audit filter did not isolate historical task event: %s", rec.Body.String())
				}
			}
			if test.name == "protection summary" && strings.Contains(rec.Body.String(), "/api/audit/evidence-package") {
				t.Fatal("protection summary advertises removed audit evidence action")
			}
		})
	}
	retention, err := repo.AuditRetention(ctx)
	if err != nil || retention.ArchiveTarget != "historical-retention" || retention.RetentionDays != historical.RetentionDays {
		t.Fatalf("retention history changed: %+v, %v", retention, err)
	}
	backup, err := repo.AuditBackupPolicy(ctx)
	if err != nil || backup.Target != "historical-backup" || backup.RPOHours != 7 {
		t.Fatalf("backup history changed: %+v, %v", backup, err)
	}
}
