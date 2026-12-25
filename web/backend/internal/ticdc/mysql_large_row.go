// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Operator opt-in. Only scan a table explicitly selected for a size check.
// This estimates the source payload, not the encoded size of a TiKV entry.
type mysqlRowPolicy struct {
	Source  string   `json:"source"`
	Columns []string `json:"byte_columns"`
	Fixed   int64    `json:"fixed_bytes"`
	Limit   int64    `json:"max_row_bytes"`
}

func (p mysqlRowPolicy) query(t Task) (string, error) {
	schema, table, ok := strings.Cut(p.Source, ".")
	if t.Engine != "mysql" || targetEngine(t) != "tidb" || taskSnapshotOnly(t) || taskWatermark(t) ||
		!ok || !validRelationName("mysql", schema) || !validRelationName("mysql", table) {
		return "", errors.New("大行检查仅支持 MySQL → TiDB 日志同步的普通表")
	}
	found := false
	for _, obj := range t.Objects {
		if obj.Kind == "table" && obj.Source == p.Source {
			found = true
		}
	}
	if !found || len(p.Columns) == 0 || p.Limit <= 6<<20 || p.Limit >= 120<<20 || p.Fixed < 0 || p.Fixed > p.Limit {
		return "", errors.New("大行检查表未映射或字节预算无效")
	}
	terms := []string{strconv.FormatInt(p.Fixed, 10)}
	for _, column := range p.Columns {
		if !validRelationName("mysql", column) {
			return "", errors.New("大行检查列名无效")
		}
		terms = append(terms, "COALESCE(OCTET_LENGTH(`"+column+"`),0)")
	}
	return "SELECT COALESCE(MAX(" + strings.Join(terms, "+") + "),0) FROM `" + schema + "`.`" + table + "`", nil
}

func parseConfigBytes(raw string) (int64, error) {
	s := strings.ToUpper(strings.TrimSpace(raw))
	for _, unit := range []struct {
		suffix string
		factor int64
	}{{"GIB", 1 << 30}, {"GB", 1 << 30}, {"MIB", 1 << 20}, {"MB", 1 << 20}, {"KIB", 1 << 10}, {"KB", 1 << 10}, {"B", 1}, {"", 1}} {
		if strings.HasSuffix(s, unit.suffix) {
			n, err := strconv.ParseUint(strings.TrimSpace(strings.TrimSuffix(s, unit.suffix)), 10, 63)
			if err != nil || n == 0 || n > uint64((1<<63-1)/unit.factor) {
				break
			}
			return int64(n) * unit.factor, nil
		}
	}
	return 0, errors.New("无法识别配置的字节数")
}

const tidbRowSettings = "SHOW CONFIG WHERE (type = 'tidb' AND name = 'performance.txn-entry-size-limit') OR (type = 'tikv' AND name = 'raftstore.raft-entry-max-size')"

func checkRowTarget(ctx context.Context, db *sql.DB, limit int64) error {
	var packet int64
	if err := db.QueryRowContext(ctx, "SELECT @@GLOBAL.max_allowed_packet").Scan(&packet); err != nil {
		return err
	}
	// The SQL sink can escape binary data to twice the original byte length.
	if packet <= 2*limit {
		return fmt.Errorf("目标 max_allowed_packet=%d，需大于 %d 字节以容纳转义后的 SQL", packet, 2*limit)
	}
	rows, err := db.QueryContext(ctx, tidbRowSettings)
	if err != nil {
		return fmt.Errorf("无法读取 TiDB/TiKV 限制，请核对 SHOW CONFIG 权限: %w", err)
	}
	defer rows.Close()
	var tidb, tikv bool
	for rows.Next() {
		var kind, instance, name, value string
		if err := rows.Scan(&kind, &instance, &name, &value); err != nil {
			return err
		}
		switch {
		case kind == "tidb" && name == "performance.txn-entry-size-limit":
			tidb = true
		case kind == "tikv" && name == "raftstore.raft-entry-max-size":
			tikv = true
		default:
			continue
		}
		n, err := parseConfigBytes(value)
		if err != nil {
			return fmt.Errorf("%s %s: %w", instance, name, err)
		}
		if n <= limit {
			return fmt.Errorf("%s %s=%s，需高于任务上限 %d 字节并预留编码开销", instance, name, value, limit)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !tidb || !tikv {
		return errors.New("SHOW CONFIG 未返回完整的 TiDB 和 TiKV 限制")
	}
	return nil
}

// CheckMySQLRowPolicy is also used by the offline operator check. It never
// prepares the destination or touches a checkpoint.
func CheckMySQLRowPolicy(ctx context.Context, dir, id, binary string, data []byte) (string, error) {
	if !ValidTaskID(id) {
		return "", errors.New("无效任务 ID")
	}
	s := &store{dir: dir}
	raw, err := os.ReadFile(s.path(id, "task.json"))
	if err != nil {
		return "", err
	}
	var t Task
	if err := decodeStoredTask(raw, &t); err != nil || t.ID != id {
		return "", errors.New("无法核对本地任务")
	}
	_, detail, err := s.verifyMySQLRowPolicy(ctx, t, binary, data)
	return detail, err
}

func (s *store) verifyMySQLRowPolicy(ctx context.Context, t Task, binary string, data []byte) (int64, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	var p mysqlRowPolicy
	if err := json.Unmarshal(data, &p); err != nil {
		return 0, "", errors.New("mysql-large-row.json 无效")
	}
	query, err := p.query(t)
	if err != nil {
		return 0, "", err
	}
	if err := sourceCommandOptions(ctx, binary, "mysql", "sync", "max-row-bytes", "txn-split-bytes"); err != nil {
		return 0, "", err
	}
	pw, err := os.ReadFile(s.path(t.ID, "source.pwd"))
	if err != nil {
		return 0, "", err
	}
	source := t.Source
	source.Password = string(pw)
	db, err := openDBWithReadTimeout(ctx, "mysql", source, 30*time.Second)
	if err != nil {
		return 0, "", redactDBError(err, source.Password)
	}
	defer db.Close()
	var largest int64
	if err := db.QueryRowContext(ctx, query).Scan(&largest); err != nil {
		return 0, "", redactDBError(err, source.Password)
	}
	detail := fmt.Sprintf("%s 最大估算行 %d 字节，任务上限 %d 字节", p.Source, largest, p.Limit)
	if largest > p.Limit {
		return 0, "", errors.New(detail + "，请先调整单行上限")
	}
	pw, err = os.ReadFile(s.path(t.ID, "target.pwd"))
	if err != nil {
		return 0, "", err
	}
	target, err := openTaskTarget(ctx, t, string(pw))
	if err != nil {
		return 0, "", redactDBError(err, string(pw))
	}
	defer target.Close()
	if err := checkRowTarget(ctx, target, p.Limit); err != nil {
		return 0, "", fmt.Errorf("%s，%w", detail, redactDBError(err, string(pw)))
	}
	return p.Limit, detail, nil
}

func (r *runner) mysqlRowPreflight(ctx context.Context, t Task) (int64, string, error) {
	if t.Engine != "mysql" || targetEngine(t) != "tidb" {
		return 0, "", nil
	}
	data, err := os.ReadFile(r.store.path(t.ID, "mysql-large-row.json"))
	if os.IsNotExist(err) {
		return 0, "", nil
	}
	if err != nil {
		return 0, "", err
	}
	return r.store.verifyMySQLRowPolicy(ctx, t, r.cdc, data)
}
