// Copyright 2026 TenSafe, Inc.

package database

import (
	"context"
	"path/filepath"
	"testing"
)

func TestOpenMemoryWhenDriverEmpty(t *testing.T) {
	db, info := Open(context.Background(), Config{})
	if db != nil {
		t.Fatal("expected nil database for memory mode")
	}
	if info.Driver != "memory" || info.Status != "memory" {
		t.Fatalf("expected memory storage, got %s/%s", info.Driver, info.Status)
	}
}

func TestOpenSQLite(t *testing.T) {
	dsn := "file:" + filepath.Join(t.TempDir(), "dbnginx_web.db") + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"

	db, info := Open(context.Background(), Config{Driver: "sqlite", DSN: dsn})
	if db != nil {
		defer db.Close()
	}
	if info.Driver != "sqlite" {
		t.Fatalf("expected sqlite driver, got %s", info.Driver)
	}
	if info.Status != "connected" {
		t.Fatalf("expected connected sqlite storage, got %s: %s", info.Status, info.Error)
	}
	if len(info.Supported) != 3 {
		t.Fatalf("expected supported drivers, got %v", info.Supported)
	}
}
