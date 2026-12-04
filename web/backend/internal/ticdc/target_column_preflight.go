// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

type oracleOutputMetadata struct {
	source  string
	columns []oracleColumn
}
type targetColumnMetadata struct {
	name, typ string
	length    sql.NullInt64
	nullable  string
}

// Reuse the source columns from preflight and cap target metadata reads.
func quickTargetColumnChecks(parent context.Context, target Endpoint, task Task, checks []Check) []Check {
	if task.Engine != "oracle" || targetTableMode(task) != TargetTableModeExisting || task.ObjectFailurePolicy == "isolate" {
		return nil
	}
	metadata := map[string][]oracleColumn{}
	for _, check := range checks {
		if m := check.oracleOutputColumns; m != nil {
			metadata[strings.ToUpper(m.source)] = m.columns
		}
	}
	if len(metadata) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	started := time.Now()
	defer func() { logPreflightStage(parent, "", "target_columns_metadata", started, ctx.Err(), target.Password) }()
	warning := func(detail string) Check {
		return Check{Name: "目标字段轻量兼容性", OK: true, Level: CheckWarning, Detail: detail + "；运行期仍校验实际字段和值"}
	}
	db, err := openDB(ctx, "tidb", target)
	if err != nil {
		return []Check{warning("未完成目录检查：" + redactDBError(err, target.Password).Error())}
	}
	defer db.Close()
	var out []Check
	cache := map[string][]targetColumnMetadata{}
	for _, object := range task.Objects {
		source := metadata[strings.ToUpper(object.Source)]
		if len(source) == 0 {
			continue
		}
		key := strings.ToLower(object.TargetSchema + "." + object.TargetTable)
		columns, ok := cache[key]
		if !ok {
			if len(cache) >= 16 || ctx.Err() != nil {
				out = append(out, warning("已达到轻量检查预算，剩余对象不增加启动等待"))
				break
			}
			columns, err = readTargetColumnMetadata(ctx, db, object)
			if err != nil {
				out = append(out, warning("目录查询未完成："+redactDBError(err, target.Password).Error()))
				break
			}
			cache[key] = columns
		}
		check := compareTargetColumns(object, source, columns)
		out = append(out, check)
	}
	return out
}

func readTargetColumnMetadata(ctx context.Context, db *sql.DB, object Object) ([]targetColumnMetadata, error) {
	rows, err := db.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=?`, object.TargetSchema, object.TargetTable)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []targetColumnMetadata
	for rows.Next() {
		var c targetColumnMetadata
		if err := rows.Scan(&c.name, &c.typ, &c.length, &c.nullable); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func compareTargetColumns(object Object, source []oracleColumn, target []targetColumnMetadata, nullProof ...map[string]bool) Check {
	check := Check{Name: object.Source + " 目标字段轻量兼容性", OK: true, Detail: "映射列存在；未扫描业务数据，实际值仍在运行期校验"}
	ignored := func(names []string, name string) bool {
		for _, v := range names {
			if strings.EqualFold(v, name) {
				return true
			}
		}
		return false
	}
	targets := map[string]targetColumnMetadata{}
	for _, c := range target {
		targets[strings.ToUpper(c.name)] = c
	}
	var missing, nullRejected, risks, proven []string
	for _, c := range source {
		if ignored(object.IgnoreColumns, c.name) {
			continue
		}
		name := c.name
		for from, to := range object.Columns {
			if strings.EqualFold(from, c.name) {
				name = to
				break
			}
		}
		if ignored(object.IgnoreTargetColumns, name) || object.ExchangeType != nil && strings.EqualFold(object.ExchangeType.Column, name) {
			continue
		}
		t, ok := targets[strings.ToUpper(name)]
		if !ok {
			missing = append(missing, name)
			continue
		}
		sourceType := strings.ToUpper(c.typ)
		targetType := strings.ToLower(t.typ)
		text := strings.Contains(sourceType, "CHAR") || strings.Contains(sourceType, "CLOB")
		if text && numericTargetType(targetType) && len(nullProof) != 0 && nullProof[0][strings.ToUpper(c.name)] {
			if strings.EqualFold(t.nullable, "YES") {
				proven = append(proven, name+": 源表达式恒为 NULL，目标允许 NULL")
				continue
			}
			if strings.EqualFold(t.nullable, "NO") {
				nullRejected = append(nullRejected, name)
				continue
			}
		}
		// Oracle text may contain valid numbers, so metadata alone cannot reject it.
		if text && numericTargetType(targetType) {
			risks = append(risks, fmt.Sprintf("%s: %s → %s，需确认实际内容为数值", name, c.typ, t.typ))
		} else if strings.Contains(sourceType, "CLOB") && t.length.Valid && (targetType == "varchar" || targetType == "char") {
			risks = append(risks, fmt.Sprintf("%s: %s → %s(%d)，存在超长风险", name, c.typ, t.typ, t.length.Int64))
		}
	}
	if len(missing) > 0 {
		check.OK = false
		check.FailureKind = "configuration"
		check.Detail = "目标缺少映射列: " + strings.Join(missing, ", ")
	} else if len(nullRejected) > 0 {
		check.OK = false
		check.FailureKind = "configuration"
		check.Detail = "源表达式恒为 NULL，但目标列不允许 NULL: " + strings.Join(nullRejected, ", ")
	} else if len(risks) > 0 {
		check.Level = CheckWarning
		check.Detail = strings.Join(risks, "；") + "；未扫描实际数据"
	}
	if len(proven) > 0 {
		check.Detail += "；" + strings.Join(proven, "；") + "（依据当前视图定义，无需扫描业务数据）"
	}
	return check
}

func numericTargetType(typ string) bool {
	switch strings.ToLower(typ) {
	case "decimal", "numeric", "tinyint", "smallint", "mediumint", "int", "integer", "bigint", "double", "float", "real":
		return true
	}
	return false
}
