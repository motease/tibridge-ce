// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

func cloneExchangeType(value *ExchangeType) *ExchangeType {
	if value == nil {
		return nil
	}
	cloned := *value
	if value.SoftDelete != nil {
		enabled := *value.SoftDelete
		cloned.SoftDelete = &enabled
	}
	return &cloned
}

func validateExchangeTypes(task *Task) error {
	for i := range task.Objects {
		object := &task.Objects[i]
		if object.ExchangeType == nil {
			continue
		}
		// Never mutate another task's configuration through a shared pointer.
		object.ExchangeType = cloneExchangeType(object.ExchangeType)
		config := object.ExchangeType
		config.Column = strings.TrimSpace(config.Column)
		if config.Column == "" {
			config.Column = "exchange_type"
		}
		if !safeName.MatchString(config.Column) {
			return fmt.Errorf("对象 %s 的操作标记列无效: %q", object.Source, config.Column)
		}
		if task.Engine == "tidb" {
			return fmt.Errorf("TiDB 原生链路暂不支持软删除操作标记")
		}
		for _, key := range object.Key {
			target := key
			for source, mapped := range object.Columns {
				if strings.EqualFold(source, key) {
					target = mapped
				}
			}
			if strings.EqualFold(target, config.Column) {
				return fmt.Errorf("对象 %s 的操作标记列不能是唯一键", object.Source)
			}
		}
		for _, target := range object.Columns {
			if strings.EqualFold(target, config.Column) {
				return fmt.Errorf("对象 %s 的操作标记列不能映射源字段", object.Source)
			}
		}
	}
	return nil
}

// Missing tables in auto mode get their operation column during creation.
// Existing tables must already have a compatible writable column.
func exchangeTargetChecks(ctx context.Context, target Endpoint, task Task) []Check {
	var objects []Object
	for _, object := range task.Objects {
		if object.ExchangeType != nil {
			objects = append(objects, object)
		}
	}
	if len(objects) == 0 {
		return nil
	}
	db, err := openDB(ctx, "tidb", target)
	if err != nil {
		return []Check{{Name: "目标操作标记列", Detail: redactDBError(err, target.Password).Error()}}
	}
	defer db.Close()
	var checks []Check
	for _, object := range objects {
		check := Check{Name: object.Source + " 操作标记列", OK: true, Detail: "目标标记列可写；使用 INSERT/UPDATE/DELETE/ADDHIS"}
		planned, err := exchangeTargetAutoCreate(ctx, db, object, task)
		if err == nil && !planned {
			err = checkExchangeTargetColumn(ctx, db, object)
		}
		if planned {
			check.Detail = "目标表尚未创建；自动建表时一并创建操作标记列 VARCHAR(16)"
		}
		if err != nil {
			check.OK = false
			check.Detail = redactDBError(err, target.Password).Error()
		}
		checks = append(checks, check)
	}
	return checks
}

func exchangeTargetAutoCreate(ctx context.Context, db *sql.DB, object Object, task Task) (bool, error) {
	if targetTableMode(task) != TargetTableModeAuto {
		return false, nil
	}
	var count int
	err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`,
		object.TargetSchema, object.TargetTable).Scan(&count)
	return err == nil && count == 0, err
}

func checkExchangeTargetColumn(ctx context.Context, db *sql.DB, object Object) error {
	column := strings.TrimSpace(object.ExchangeType.Column)
	if column == "" {
		column = "exchange_type"
	}
	var dataType, key, extra string
	var length sql.NullInt64
	err := db.QueryRowContext(ctx, `SELECT DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, COLUMN_KEY, EXTRA
 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?`, object.TargetSchema, object.TargetTable, column).Scan(&dataType, &length, &key, &extra)
	name := object.TargetSchema + "." + object.TargetTable + "." + column
	if err == sql.ErrNoRows {
		return fmt.Errorf("目标操作标记列 %s 不存在，请在已有表或自定义建表 SQL 中添加（建议 VARCHAR(16)）；自动建表仅创建缺失的表", name)
	}
	if err != nil {
		return err
	}
	if key == "PRI" || key == "UNI" || strings.Contains(strings.ToUpper(extra), "GENERATED") {
		return fmt.Errorf("目标操作标记列 %s 不能是主键、唯一索引列或生成列", name)
	}
	switch strings.ToLower(dataType) {
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext":
		if length.Valid && length.Int64 >= 6 {
			return nil
		}
	}
	return fmt.Errorf("目标操作标记列 %s 必须是至少容纳 6 个字符的文本列（建议 VARCHAR(16)）", name)
}

func hasExchangeType(task Task) bool {
	for _, object := range task.Objects {
		if object.ExchangeType != nil {
			return true
		}
	}
	return false
}

// Probe the actual source command paths before any task or reset can run.
// The runtime flag below also protects against replacing a binary after this check.
func exchangeBinaryChecks(ctx context.Context, binary string, task Task) []Check {
	if !hasExchangeType(task) && !hasIgnoreTargetColumns(task) {
		return nil
	}
	check := Check{Name: "TiCDC 软删除能力", OK: true, Detail: "同步、重拷及比对修复均支持操作标记"}
	if hasIgnoreTargetColumns(task) {
		check.Name = "TiCDC 下游维护字段能力"
		check.Detail = "同步、重拷及比对修复均保留下游维护字段；目标不存在的字段跳过"
	}
	type command struct{ engine, name string }
	commands := []command{}
	if nativeTiDBTask(task) {
		commands = append(commands, command{"mysql", "sync-cmp"})
	} else if ordinarySnapshot(task) {
		commands = append(commands, command{snapshotDriver(task.Engine), "snapshot"})
	} else if datafileSnapshotOnly(task) {
		commands = append(commands, command{"oracle", "datafile-load"})
	} else {
		engine := task.Engine
		if taskWatermark(task) || taskSnapshotOnly(task) {
			engine = "watermark"
		}
		commands = append(commands, command{engine, "sync"})
	}
	compareEngine := task.Engine
	if taskWatermark(task) && sourceCommandHelp(ctx, binary, "watermark", "sync-cmp", "compare-from") == nil {
		compareEngine = "watermark"
	}
	if !ordinarySnapshot(task) && !nativeTiDBTask(task) {
		commands = append(commands, command{compareEngine, "sync-cmp"})
	}
	seen := map[command]bool{}
	for _, cmd := range commands {
		if seen[cmd] {
			continue
		}
		seen[cmd] = true
		var required []string
		if hasIgnoreTargetColumns(task) {
			required = append(required, "require-ignore-target-columns")
		}
		if hasExchangeType(task) {
			required = append(required, "require-exchange-type")
		}
		if hasExchangeType(task) && cmd.name != "sync-cmp" {
			required = append(required, "exchange-type-resnapshot")
			if targetTableMode(task) == TargetTableModeAuto {
				required = append(required, "require-exchange-type-auto-create")
			}
		}
		if err := sourceCommandHelp(ctx, binary, cmd.engine, cmd.name, required...); err != nil {
			check.OK = false
			check.Detail = fmt.Sprintf("当前 TiCDC %s %s 不支持所需操作标记或下游维护字段能力，请同时升级同步和比对引擎: %v", cmd.engine, cmd.name, err)
			break
		}
	}
	return []Check{check}
}

func exchangeCommandArgs(task Task, args []string) []string {
	if hasIgnoreTargetColumns(task) {
		args = append(args, "--require-ignore-target-columns")
	}
	if !hasExchangeType(task) {
		return args
	}
	args = append(args, "--require-exchange-type")
	if len(args) >= 3 && args[2] != "sync-cmp" && targetTableMode(task) == TargetTableModeAuto {
		args = append(args, "--require-exchange-type-auto-create")
	}
	if len(args) >= 3 && args[2] != "sync-cmp" && (task.ExchangeTypeResnapshot || task.LastStartedAt != "") {
		args = append(args, "--exchange-type-resnapshot")
	}
	return args
}
