// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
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

func mappedOracleTargetColumn(object Object, source string) (string, bool) {
	includes := func(names []string, name string) bool {
		return slices.ContainsFunc(names, func(v string) bool { return strings.EqualFold(v, name) })
	}
	if includes(object.IgnoreColumns, source) {
		return "", false
	}
	name := source
	for from, to := range object.Columns {
		if strings.EqualFold(from, source) {
			name = to
			break
		}
	}
	if includes(object.IgnoreTargetColumns, name) || object.ExchangeType != nil && strings.EqualFold(object.ExchangeType.Column, name) {
		return "", false
	}
	return name, true
}

func sqlServerUnicodeTargetChecks(parent context.Context, db targetQuerier, objects []Object, sourceChecks []Check) []Check {
	const query = `SELECT c.name, c.collation_name, CONVERT(int, COLLATIONPROPERTY(c.collation_name, 'Version'))
FROM sys.columns c
WHERE c.object_id = OBJECT_ID(QUOTENAME(@p1) + N'.' + QUOTENAME(@p2), N'U')
AND c.system_type_id IN (99, 231, 239) AND c.collation_name IS NOT NULL
ORDER BY c.column_id`
	sourceColumns := make(map[string][]oracleColumn)
	for _, check := range sourceChecks {
		if m := check.oracleOutputColumns; m != nil {
			sourceColumns[strings.ToUpper(m.source)] = m.columns
		}
	}
	if len(sourceColumns) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	var findings []string
	for _, obj := range objects {
		mapped := make(map[string]bool)
		for _, col := range sourceColumns[strings.ToUpper(obj.Source)] {
			switch strings.ToUpper(col.typ) {
			case "CHAR", "NCHAR", "VARCHAR", "VARCHAR2", "NVARCHAR", "NVARCHAR2", "CLOB", "NCLOB", "LONG", "XMLTYPE":
				if name, include := mappedOracleTargetColumn(obj, col.name); include {
					mapped[strings.ToUpper(name)] = true
				}
			}
		}
		if len(mapped) == 0 {
			continue
		}
		rows, err := db.QueryContext(ctx, query, obj.TargetSchema, obj.TargetTable)
		if err == nil {
			for rows.Next() {
				var name, collation string
				var version int
				if err = rows.Scan(&name, &collation, &version); err != nil {
					break
				}
				upper := strings.ToUpper(collation)
				// Match the SQL Server writer's check for SC and modern collations.
				supported := version >= 3 || strings.HasSuffix(upper, "_SC") ||
					strings.Contains(upper, "_SC_") || strings.HasSuffix(upper, "_UTF8")
				if mapped[strings.ToUpper(name)] && !supported {
					findings = append(findings, fmt.Sprintf("%s.%s.%s (%s)", obj.TargetSchema, obj.TargetTable, name, collation))
				}
			}
			if err == nil {
				err = rows.Err()
			}
			rows.Close()
		}
		if err != nil {
			findings = append(findings, fmt.Sprintf("未能完成 %s.%s 的目录检查: %v", obj.TargetSchema, obj.TargetTable, err))
			break
		}
	}
	if len(findings) == 0 {
		return nil
	}
	return []Check{{Name: "SQL Server 目标列 Unicode 排序规则", OK: true, Level: CheckWarning,
		Detail: "以下现有目标列可能无法写入 Unicode 补充字符，建议使用支持补充字符的排序规则。预检未扫描源数据。\n" +
			strings.Join(findings, "\n")}}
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
	targets := map[string]targetColumnMetadata{}
	for _, c := range target {
		targets[strings.ToUpper(c.name)] = c
	}
	var missing, nullRejected, risks, proven []string
	for _, c := range source {
		name, include := mappedOracleTargetColumn(object, c.name)
		if !include {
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
