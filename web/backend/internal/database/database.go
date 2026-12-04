// Copyright 2026 TenSafe, Inc.

package database

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"strings"
	"time"

	"dbnginx-web/backend/internal/model"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"
	moderncsqlite "modernc.org/sqlite"
)

type Config struct {
	Driver string
	DSN    string
}

var supportedDrivers = []string{"mysql", "pgsql", "sqlite"}

func init() {
	for _, driverName := range sql.Drivers() {
		if driverName == "sqlite3" {
			return
		}
	}
	sql.Register("sqlite3", &moderncsqlite.Driver{})
}

func FromEnv(driverFlag, dsnFlag string) Config {
	driver := strings.TrimSpace(driverFlag)
	dsn := strings.TrimSpace(dsnFlag)
	if driver == "" {
		driver = os.Getenv("DBNGINX_WEB_DB_DRIVER")
	}
	if dsn == "" {
		dsn = os.Getenv("DBNGINX_WEB_DB_DSN")
	}
	return Config{Driver: driver, DSN: dsn}
}

func Open(ctx context.Context, cfg Config) (*sql.DB, model.StorageInfo) {
	info := model.StorageInfo{
		Driver:    "memory",
		Status:    "memory",
		DSN:       "",
		Supported: append([]string(nil), supportedDrivers...),
	}
	if strings.TrimSpace(cfg.Driver) == "" {
		return nil, info
	}

	driver, defaultDSN, err := normalizeDriver(cfg.Driver)
	if err != nil {
		info.Driver = cfg.Driver
		info.Status = "error"
		info.Error = err.Error()
		return nil, info
	}

	dsn := strings.TrimSpace(cfg.DSN)
	if dsn == "" {
		dsn = defaultDSN
	}

	db, err := sql.Open(driver, dsn)
	info.Driver = displayDriver(cfg.Driver)
	info.DSN = maskDSN(dsn)
	if err != nil {
		info.Status = "error"
		info.Error = err.Error()
		return nil, info
	}
	if driver == "sqlite3" {
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
	}

	var pingErr error
	if driver == "sqlite3" {
		pingErr = db.Ping()
	} else {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		pingErr = db.PingContext(pingCtx)
	}
	if pingErr != nil {
		info.Status = "error"
		info.Error = pingErr.Error()
		return db, info
	}

	info.Status = "connected"
	return db, info
}

func normalizeDriver(driver string) (string, string, error) {
	switch strings.ToLower(strings.TrimSpace(driver)) {
	case "mysql":
		return "mysql", "", nil
	case "pgsql", "postgres", "postgresql":
		return "postgres", "", nil
	case "sqlite", "sqlite3":
		return "sqlite3", "dbnginx_web.db", nil
	default:
		return "", "", errors.New("unsupported database driver: " + driver)
	}
}

func displayDriver(driver string) string {
	switch strings.ToLower(strings.TrimSpace(driver)) {
	case "postgres", "postgresql":
		return "pgsql"
	case "sqlite3":
		return "sqlite"
	default:
		return strings.ToLower(strings.TrimSpace(driver))
	}
}

func maskDSN(dsn string) string {
	if dsn == "" {
		return ""
	}
	if parsed, err := url.Parse(dsn); err == nil && parsed.User != nil {
		username := parsed.User.Username()
		parsed.User = url.UserPassword(username, "***")
		return parsed.String()
	}
	if at := strings.LastIndex(dsn, "@"); at > 0 {
		return "***" + dsn[at:]
	}
	return dsn
}
