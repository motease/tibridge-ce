// Copyright 2026 TenSafe, Inc.

package service

import (
	"context"
	"path/filepath"
	"testing"

	metadb "dbnginx-web/backend/internal/database"
	"dbnginx-web/backend/internal/model"
)

func TestLoginSettingsTurnTheCaptchaOffAndOn(t *testing.T) {
	store := NewStore(model.StorageInfo{Driver: "memory", Status: "memory"})
	if settings := store.LoginSettings(); !settings.CaptchaEnabled || settings.CaptchaForcedOff {
		t.Fatalf("the captcha is on by default: %+v", settings)
	}
	settings, err := store.UpdateLoginSettings(model.LoginSettingsUpdateRequest{CaptchaEnabled: false}, "admin")
	if err != nil {
		t.Fatal(err)
	}
	if settings.CaptchaEnabled || settings.UpdatedBy != "admin" || settings.UpdatedAt == "" {
		t.Fatalf("settings after turning the captcha off: %+v", settings)
	}
	if audit := store.Audit(); len(audit) == 0 || audit[0].Action != "auth.captcha.change" || audit[0].Result != "disabled" {
		t.Fatalf("the change was not audited: %+v", audit[:1])
	}
	if challenge, err := store.NewCaptcha(); err != nil || challenge.Enabled {
		t.Fatalf("a captcha is still asked for: %+v %v", challenge, err)
	}
	if store.AuthPolicy().SessionPolicy.CaptchaEnabled {
		t.Fatal("the session policy still reports the captcha")
	}
	if login, err := store.Login("operator", "operator123", "", ""); err != nil || login.Token == "" {
		t.Fatalf("login without a captcha: %+v %v", login, err)
	}

	if _, err := store.UpdateLoginSettings(model.LoginSettingsUpdateRequest{CaptchaEnabled: true}, "admin"); err != nil {
		t.Fatal(err)
	}
	if challenge, err := store.NewCaptcha(); err != nil || !challenge.Enabled || challenge.Image == "" {
		t.Fatalf("the captcha did not come back: %+v %v", challenge, err)
	}
	if _, err := store.Login("operator", "operator123", "", ""); err == nil {
		t.Fatal("login without a captcha after turning it on")
	}

	// -disable-captcha wins over the setting
	store.SetCaptchaDisabled(true)
	if settings := store.LoginSettings(); !settings.CaptchaEnabled || !settings.CaptchaForcedOff {
		t.Fatalf("settings under -disable-captcha: %+v", settings)
	}
	if challenge, err := store.NewCaptcha(); err != nil || challenge.Enabled {
		t.Fatalf("-disable-captcha still asks for a captcha: %+v %v", challenge, err)
	}
}

func TestLoginSettingsPersist(t *testing.T) {
	ctx := context.Background()
	dsn := "file:" + filepath.Join(t.TempDir(), "dbnginx_web.db") + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	db, info := metadb.Open(ctx, metadb.Config{Driver: "sqlite", DSN: dsn})
	if db == nil {
		t.Fatal("expected sqlite database")
	}
	defer db.Close()
	repo := metadb.NewRepository(db, info.Driver)
	if err := repo.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	store := NewStore(info)
	if err := store.UseRepository(ctx, repo); err != nil {
		t.Fatal(err)
	}
	if !store.LoginSettings().CaptchaEnabled {
		t.Fatal("a new database turns the captcha off")
	}
	if _, err := store.UpdateLoginSettings(model.LoginSettingsUpdateRequest{CaptchaEnabled: false}, "admin"); err != nil {
		t.Fatal(err)
	}
	// a restart loads the setting
	restarted := NewStore(info)
	if err := restarted.UseRepository(ctx, repo); err != nil {
		t.Fatal(err)
	}
	if settings := restarted.LoginSettings(); settings.CaptchaEnabled || settings.UpdatedBy != "admin" {
		t.Fatalf("the setting was not kept: %+v", settings)
	}
	if challenge, err := restarted.NewCaptcha(); err != nil || challenge.Enabled {
		t.Fatalf("a restarted server asks for a captcha: %+v %v", challenge, err)
	}
}
