// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/go-sql-driver/mysql"
)

// Existing tasks were created with UTC; omission must retain that meaning.
func taskTimeZone(t Task) string {
	if t.TiDBTimeZone == "" {
		return "UTC"
	}
	return t.TiDBTimeZone
}

func validateTiDBTimeZone(zone string) (string, error) {
	zone = strings.TrimSpace(zone)
	if zone == "" {
		return "UTC", nil
	}
	// Local/System depend on the machine running each component, not the task.
	if zone == "Local" || strings.EqualFold(zone, "system") || strings.ContainsAny(zone, "'\"\\\r\n") || strings.HasPrefix(zone, "/") || len(zone) > 128 {
		return "", errors.New("同步时区请填写明确的 IANA 名称，例如 Asia/Shanghai 或 UTC")
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return "", errors.New("无效同步时区，请填写 Asia/Shanghai、UTC 等 IANA 名称")
	}
	return loc.String(), nil
}

func nativeFingerprintZone(t Task) string {
	if taskTimeZone(t) == "UTC" {
		return ""
	}
	return taskTimeZone(t)
}

func nativeFeedTimeZoneMatches(f nativeFeed, t Task) bool {
	u, err := url.Parse(f.SinkURI)
	if err != nil {
		return false
	}
	zone := u.Query().Get("time-zone")
	// Older platform feeds always used UTC; never adopt an unspecified zone
	// for a task configured with a different one.
	if zone == "" {
		zone = "UTC"
	}
	return zone == taskTimeZone(t)
}

// Session and driver parsing locations must agree on every pooled connection.
// Setting a session once via sql.DB.Exec does not cover later connections.
func nativeMySQLConfig(e Endpoint, zone string, readTimeout time.Duration) (*mysql.Config, error) {
	zone, err := validateTiDBTimeZone(zone)
	if err != nil {
		return nil, err
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return nil, err
	}
	cfg := mysql.NewConfig()
	cfg.User, cfg.Passwd, cfg.Net, cfg.Addr, cfg.DBName = e.User, e.Password, "tcp", e.Address, e.Database
	cfg.ParseTime, cfg.Loc = true, loc
	cfg.Timeout, cfg.ReadTimeout = 5*time.Second, readTimeout
	cfg.Params = map[string]string{"time_zone": "'" + zone + "'"}
	return cfg, nil
}
func openNativeTaskDB(ctx context.Context, e Endpoint, zone string, readTimeout time.Duration) (*sql.DB, error) {
	cfg, err := nativeMySQLConfig(e, zone, readTimeout)
	if err != nil {
		return nil, err
	}
	return openAndPing(ctx, "mysql", cfg.FormatDSN(), e.Password)
}

func (r *runner) updateTiDBTimeZone(id string, config TiDBTimeZoneConfig) (Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	task, ok := r.store.get(id)
	if !ok {
		return Task{}, os.ErrNotExist
	}
	if task.Engine != "tidb" {
		return Task{}, errors.New("此设置仅适用于 TiDB 原生同步任务")
	}
	if len(r.processes[id]) > 0 || r.preflight[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] || task.State == "starting" || task.State == "running" || task.State == "stopping" || task.State == "pausing" || task.State == "resetting" {
		return Task{}, errors.New("请先暂停或停止任务，并等待校验完成，再修改同步时区")
	}
	zone, err := validateTiDBTimeZone(config.TimeZone)
	if err != nil {
		return Task{}, err
	}
	// Do not alter the remote service or feed here. Changing the fingerprint
	// forces explicit re-full before a different zone can reuse persisted data.
	err = r.store.update(id, func(t *Task) error { t.TiDBTimeZone = zone; return nil })
	if err != nil {
		return Task{}, err
	}
	updated, _ := r.store.get(id)
	return updated, nil
}
