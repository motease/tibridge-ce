// Copyright 2026 TenSafe, Inc.

package service

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	metadb "dbnginx-web/backend/internal/database"
	"dbnginx-web/backend/internal/model"
)

func TestInitialAdminUsesStoredIdentityAndPassword(t *testing.T) {
	ctx := context.Background()
	db, info := metadb.Open(ctx, metadb.Config{Driver: "sqlite", DSN: filepath.Join(t.TempDir(), "meta.db")})
	if info.Status != "connected" {
		t.Fatal(info.Status)
	}
	defer db.Close()
	repo := metadb.NewRepository(db, info.Driver)
	if err := repo.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	start := func(username, password string) *Store {
		t.Helper()
		store := NewStore(info)
		if err := store.UseRepositoryWithInitialAdmin(ctx, repo, username, password); err != nil {
			t.Fatal(err)
		}
		store.SetCaptchaDisabled(true)
		return store
	}
	const initial = "First@9=# pass"
	const rotated = "Second#42!Key"
	store := start("Site.Owner", initial)
	if !store.IsPlatformAdminUsername("SITE.OWNER") || store.IsPlatformAdminUsername("admin") || store.IsPlatformAdminUsername("operator") {
		t.Fatal("unexpected single administrator identity")
	}
	login, err := store.LoginSyncAdmin("site.owner", initial, "", "")
	if err != nil || login.User.ID != PlatformAdminID {
		t.Fatal("custom administrator login failed", err)
	}
	if _, err := store.ChangePassword(login.User.ID, initial, rotated, login.User.Username); err != nil {
		t.Fatal(err)
	}
	for _, store := range []*Store{start("operator", "ignored"), start("", "")} {
		if !store.IsPlatformAdminUsername("site.owner") {
			t.Fatal("bootstrap settings changed the existing administrator")
		}
		if _, err := store.LoginSyncAdmin("site.owner", initial, "", ""); !errors.Is(err, ErrInvalidCredentials) {
			t.Fatal("initial credential accepted after password rotation")
		}
		if _, err := store.LoginSyncAdmin("site.owner", rotated, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	history, err := repo.PasswordHistory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var adminEntries int
	for _, entry := range history {
		if entry.UserID == PlatformAdminID {
			adminEntries++
		}
	}
	if adminEntries != 2 {
		t.Fatalf("got %d administrator password history entries, want 2", adminEntries)
	}
}

func TestInitialAdminRejectsInvalidCredentials(t *testing.T) {
	seeds := accountRecords(demoAccounts(demoRoles()))
	for _, account := range seeds {
		if account.User.ID != PlatformAdminID {
			continue
		}
		for _, tc := range []struct{ name, password string }{
			{"operator", "Strong@81"}, {"bad/name", "Strong@81"}, {"owner", ""}, {"admin", "weak"},
		} {
			admin := model.UserAccount{User: account.User, PasswordHash: account.PasswordHash}
			if err := configureInitialAdmin(&admin, seeds, tc.name, tc.password); err == nil {
				t.Errorf("invalid initial credentials accepted for %q", tc.name)
			}
		}
	}
}
