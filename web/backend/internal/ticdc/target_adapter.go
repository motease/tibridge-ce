// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/sijms/go-ora/v2/network"
)

// Tasks saved before the target selector always identify a TiDB downstream.
func targetEngine(task Task) string {
	if engine := strings.ToLower(strings.TrimSpace(task.TargetEngine)); engine != "" {
		return engine
	}
	return "tidb"
}

func targetCheckpointSchema(task Task) string {
	if targetEngine(task) == "oracle" {
		return strings.ToUpper(task.Target.User)
	}
	return "tidb_cdc"
}

func defaultMSSQLAddedColumns(task Task) string {
	if targetEngine(task) == "tidb" {
		return "follow"
	}
	return "stop"
}

// The worker receives its password separately. Keep diagnostics and comparison
// command arguments independent of the target credential.
func targetSinkURL(task Task) *url.URL {
	engine := targetEngine(task)
	u := &url.URL{Scheme: engine, Host: task.Target.Address, Path: "/", User: url.User(task.Target.User)}
	q := u.Query()
	q.Set("time-zone", taskTimeZone(task))
	workers, maxTxnRows, _ := sinkWriteProfile(task.SnapshotSpeed)
	q.Set("worker-count", strconv.Itoa(workers))
	q.Set("max-txn-row", strconv.Itoa(maxTxnRows))
	switch engine {
	case "tidb":
		if !nativeTiDBTask(task) && task.oracleDictionaryGeneration != oracleDictionaryManaged {
			u.Scheme = "mysql"
		}
	case "postgres":
		u.Path += task.Target.Database
	case "mssql":
		u.Scheme = "sqlserver"
		q.Set("database", task.Target.Database)
		q.Set("encrypt", "disable")
	case "oracle":
		u.Path += task.Target.Service
		q.Set("oracle-strict", "true")
	}
	u.RawQuery = q.Encode()
	return u
}

func openTaskTarget(ctx context.Context, task Task, password string) (*sql.DB, error) {
	endpoint := task.Target
	endpoint.Password = password
	return openDB(ctx, targetEngine(task), endpoint)
}

func quoteTargetIdentifier(name, delimiter string) string {
	return delimiter + strings.ReplaceAll(name, delimiter, delimiter+delimiter) + delimiter
}

func targetTableSQL(task Task, schema, table string) string {
	switch targetEngine(task) {
	case "oracle":
		return quoteTargetIdentifier(strings.ToUpper(schema), `"`) + "." + quoteTargetIdentifier(strings.ToUpper(table), `"`)
	case "postgres":
		return quoteTargetIdentifier(schema, `"`) + "." + quoteTargetIdentifier(table, `"`)
	case "mssql":
		bracket := func(name string) string { return "[" + strings.ReplaceAll(name, "]", "]]") + "]" }
		return bracket(schema) + "." + bracket(table)
	default:
		return quoteTargetIdentifier(schema, "`") + "." + quoteTargetIdentifier(table, "`")
	}
}

func targetParameter(task Task, number int) string {
	arg := strconv.Itoa(number)
	switch targetEngine(task) {
	case "oracle":
		return ":" + arg
	case "postgres":
		return "$" + arg
	case "mssql":
		return "@p" + arg
	default:
		return "?"
	}
}

func validateTaskTarget(task Task) error {
	engine := targetEngine(task)
	switch engine {
	case "oracle", "mysql", "postgres", "mssql", "tidb":
	default:
		return fmt.Errorf("不支持的目标库类型: %q", engine)
	}
	if err := validateEndpoint(task.Target, engine, false); err != nil {
		return fmt.Errorf("目标库: %w", err)
	}
	if engine == "tidb" {
		return nil
	}
	switch engine {
	case "postgres", "mssql":
		if task.Target.Database == "" {
			return fmt.Errorf("%s 目标数据库名必填", engineLabel(engine))
		}
	case "oracle":
		service := task.Target.Service
		if service == "" || len(service) > 255 || strings.ContainsAny(service, " \t\r\n/\\") {
			return errors.New("Oracle 目标库必须填写有效的 PDB 或非 CDB 服务名")
		}
		if !safeName.MatchString(task.Target.User) {
			return errors.New("Oracle 目标用户名必须是可用作检查点 Schema 的普通数据库标识符")
		}
	}
	if !ordinarySnapshot(task) && ((task.CaptureMode != "" && task.CaptureMode != CaptureModeLog) || taskSnapshotOnly(task)) ||
		task.SnapshotConsistent || task.IntelligentSync != nil {
		return errors.New("当前目标库仅支持普通表全量和单向日志增量")
	}
	if task.ObjectFailurePolicy == "isolate" || task.SchemaRecovery == "follow" || task.SelfHealMode == "auto" {
		return errors.New("当前目标库不支持对象隔离、自动结构重建或自动自愈")
	}
	if task.Engine == "mssql" && (task.MSSQLAddedColumns == "follow" || task.MSSQLRetireOwnedCDC) {
		return errors.New("SQL Server 源库在当前目标上必须遇新增列停止，并保留原 CDC 捕获实例")
	}
	for _, object := range task.Objects {
		if object.Kind != "table" {
			return fmt.Errorf("当前目标库仅支持普通表: %s", object.Source)
		}
		if object.ExchangeType != nil || objectRowKey(object) || (!externalAutoTarget(task) && (task.Engine != "tidb" && len(object.IgnoreTargetColumns) != 0 || len(object.ColumnTypes) != 0)) {
			return fmt.Errorf("当前目标库使用预建表结构，不支持整行行键、软删除、下游维护字段或目标类型覆盖: %s", object.Source)
		}
	}
	return nil
}

// Non-TiDB targets opt in to initial CREATE explicitly. Tasks saved before
// this option continue to use DBA-maintained targets.
func externalAutoTarget(task Task) bool {
	return targetEngine(task) != "tidb" && task.TargetTableMode == TargetTableModeAuto && strings.TrimSpace(task.TargetTableDDL) == ""
}

func taskUsesPortableTarget(task Task) bool {
	switch targetEngine(task) {
	case "oracle", "postgres", "mssql":
		return true
	default:
		return false
	}
}

func checkNonTiDBTarget(ctx context.Context, task Task, source Endpoint, password string, sourceChecks []Check) []Check {
	engine := targetEngine(task)
	connected := Check{Name: "连接 " + engineLabel(engine) + " 目标库"}
	db, err := openTaskTarget(ctx, task, password)
	if err != nil {
		connected.Detail = redactDBError(err, password).Error()
		return []Check{connected}
	}
	defer db.Close()
	var targetContainer string
	switch engine {
	case "mysql":
		var version string
		if err = db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err == nil && strings.Contains(strings.ToLower(version), "tidb") {
			err = errors.New("目标是 TiDB 服务，请在向导中选择 TiDB")
		}
	case "oracle":
		targetContainer, err = oracleSessionContainer(ctx, db)
		if err == nil && (strings.EqualFold(targetContainer, "CDB$ROOT") || strings.EqualFold(targetContainer, "PDB$SEED")) {
			err = errors.New("请使用目标 Oracle PDB 服务或非 CDB 服务")
		}
	}
	if err != nil {
		connected.Detail = redactDBError(err, password).Error()
		return []Check{connected}
	}
	connected.OK, connected.Detail = true, "目标库连接已验证"
	result := []Check{connected}
	if conflicts := sourceTargetOverlaps(task); len(conflicts) != 0 {
		if same, _ := sourceTargetDatabaseIdentity(ctx, task, source, db, targetContainer); same {
			return append(result, Check{Name: "源库与目标库对象隔离", Detail: "源表和目标表重合: " + strings.Join(conflicts, "、")})
		}
	}
	if task.Engine == "oracle" && engine == "mssql" {
		result = append(result, sqlServerUnicodeTargetChecks(ctx, db, task.Objects, sourceChecks)...)
	}
	if externalAutoTarget(task) || nativeTiDBTask(task) && targetTableMode(task) == TargetTableModeManaged {
		if oracleSQLServerAutoTarget(task) {
			missing, err := missingSQLServerTargets(ctx, db, task.Objects)
			if err != nil {
				return append(result, Check{Name: "SQL Server 目标表", Detail: redactDBError(err, password).Error()})
			}
			if len(missing) > 0 {
				result = append(result, oracleSQLServerNumericCheck(ctx, task, source, missing))
			}
		}
		return result
	}
	return append(result, mappedTargetTablesCheck(ctx, db, task, password))
}

type targetQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func missingSQLServerTargets(ctx context.Context, db targetQuerier, objects []Object) ([]Object, error) {
	const query = `SELECT COUNT(*) FROM sys.tables t JOIN sys.schemas s ON t.schema_id=s.schema_id
WHERE LOWER(s.name)=LOWER(@p1) AND LOWER(t.name)=LOWER(@p2)`
	var missing []Object
	for _, object := range objects {
		var count int
		if err := db.QueryRowContext(ctx, query, object.TargetSchema, object.TargetTable).Scan(&count); err != nil {
			return nil, err
		}
		if count == 0 {
			missing = append(missing, object)
		}
	}
	return missing, nil
}

// Oracle 11g has no multitenant container attribute. Confirm the server
// version before treating an unavailable attribute as a non-CDB.
func oracleSessionContainer(ctx context.Context, db targetQuerier) (string, error) {
	var name sql.NullString
	err := db.QueryRowContext(ctx, "SELECT SYS_CONTEXT('USERENV','CON_NAME') FROM dual").Scan(&name)
	if err == nil && name.Valid && name.String != "" {
		return name.String, nil
	}
	var oe *network.OracleError
	if err != nil && (!errors.As(err, &oe) || oe.ErrCode != 2003) {
		return "", err
	}
	var legacy int
	if e := db.QueryRowContext(ctx, "SELECT 1 FROM SYS.V_$VERSION WHERE BANNER LIKE 'Oracle Database 11g %' AND ROWNUM=1").Scan(&legacy); e != nil {
		return "", fmt.Errorf("无法确认 Oracle 非 CDB 版本: %w", e)
	}
	return "", nil
}

// Resolve the exact configured spelling first, then accept one unambiguous
// Oracle dictionary match for legacy tasks with unquoted names.
func oracleMappedTarget(ctx context.Context, db targetQuerier, schema, table string) (string, string, error) {
	rows, err := db.QueryContext(ctx, `SELECT OWNER,TABLE_NAME FROM ALL_TABLES WHERE UPPER(OWNER)=UPPER(:1) AND UPPER(TABLE_NAME)=UPPER(:2) AND TEMPORARY='N'`, schema, table)
	if err != nil {
		return "", "", err
	}
	defer rows.Close()
	var matchSchema, matchTable string
	count := 0
	for rows.Next() {
		if err := rows.Scan(&matchSchema, &matchTable); err != nil {
			return "", "", err
		}
		if matchSchema == schema && matchTable == table {
			return schema, table, nil
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return "", "", err
	}
	switch count {
	case 0:
		return "", "", sql.ErrNoRows
	case 1:
		return matchSchema, matchTable, nil
	}
	return "", "", fmt.Errorf("目标 %s.%s 匹配多个仅大小写不同的表，请使用实际名称", schema, table)
}

func mappedTargetTablesCheck(ctx context.Context, db targetQuerier, task Task, password string) Check {
	check := Check{Name: engineLabel(targetEngine(task)) + " 目标表"}
	if checkInitialTargetNames(task) {
		report, err := resolveTargetNames(ctx, db, task)
		if err != nil {
			check.Detail = redactDBError(err, password).Error()
			return check
		}
		if err := report.problems(true); err != nil {
			check.Detail = err.Error()
			return check
		}
	} else {
		missing, err := missingMappedTargetTables(ctx, db, task)
		if err != nil {
			check.Detail = redactDBError(err, password).Error()
			return check
		}
		if len(missing) > 0 {
			check.Detail = missingMappedTargetTablesDetail(missing)
			return check
		}
	}
	if nativeTiDBTask(task) && targetEngine(task) == "mysql" {
		// Report visible triggers before starting the worker. The Engine still
		// verifies catalog visibility and locks the table during admission.
		const query = "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?"
		var blocked []string
		for _, object := range task.Objects {
			var count int
			name := object.TargetSchema + "." + object.TargetTable
			if err := db.QueryRowContext(ctx, query, object.TargetSchema, object.TargetTable).Scan(&count); err != nil {
				check.Detail = fmt.Sprintf("无法检查 MySQL 目标表 %s 的触发器，请核实目录读取权限。%s", name, redactDBError(err, password))
				return check
			}
			if count > 0 {
				blocked = append(blocked, fmt.Sprintf("%s（%d 个）", name, count))
			}
		}
		if len(blocked) > 0 {
			check.Detail = "MySQL 目标表存在触发器：" + strings.Join(blocked, "、") +
				"。TiDB 原生同步在重放时可能重复执行触发器逻辑。请使用无触发器的目标表，由 DBA 核实数据基线后再启动。"
			return check
		}
	}
	check.OK, check.Detail = true, fmt.Sprintf("%d 个映射目标表均已存在", len(task.Objects))
	return check
}

func missingMappedTargetTablesDetail(missing []string) string {
	return "目标库缺少可见的预建普通表: " + strings.Join(missing, "、")
}

func missingMappedTargetTables(ctx context.Context, db targetQuerier, task Task) ([]string, error) {
	engine := targetEngine(task)
	var query string
	switch engine {
	case "mysql", "tidb":
		query = "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE'"
	case "postgres":
		query = "SELECT COUNT(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2 AND c.relkind IN ('r','p')"
	case "mssql":
		query = "SELECT COUNT(*) FROM sys.tables t JOIN sys.schemas s ON t.schema_id=s.schema_id WHERE s.name=@p1 AND t.name=@p2 AND t.is_ms_shipped=0"
	}
	var missing []string
	for _, object := range task.Objects {
		schema, table := object.TargetSchema, object.TargetTable
		if engine == "oracle" {
			_, _, err := oracleMappedTarget(ctx, db, schema, table)
			if errors.Is(err, sql.ErrNoRows) {
				missing = append(missing, schema+"."+table)
				continue
			}
			if err != nil {
				return nil, err
			}
			continue
		}
		var count int
		if err := db.QueryRowContext(ctx, query, schema, table).Scan(&count); err != nil {
			return nil, err
		}
		if count == 0 {
			missing = append(missing, schema+"."+table)
		}
	}
	return missing, nil
}

func sourceTargetOverlaps(task Task) []string {
	return sourceTargetOverlapsWith(task, resyncTargets(task))
}

func sourceTargetOverlapsWith(task Task, targets []resyncRelation) []string {
	if task.Engine != targetEngine(task) {
		return nil
	}
	sources := make(map[string]bool, len(task.Objects))
	for _, object := range task.Objects {
		parts := strings.Split(object.Source, ".")
		if len(parts) >= 2 {
			sources[strings.ToLower(strings.Join(parts[len(parts)-2:], "."))] = true
		}
	}
	var overlaps []string
	for _, target := range targets {
		if sources[strings.ToLower(target.name())] {
			overlaps = append(overlaps, target.name())
		}
	}
	return overlaps
}

// Keep a failed lookup distinct from a proof that the databases differ.
func sourceTargetDatabaseIdentity(ctx context.Context, task Task, source Endpoint, target targetQuerier, targetContainer string) (bool, error) {
	var identityQuery string
	sameAddress := targetEndpointKey(source) == targetEndpointKey(task.Target)
	switch task.Engine {
	case "tidb":
		if sameAddress {
			return true, nil
		}
		db, err := openDB(ctx, task.Engine, source)
		if err != nil {
			return false, err
		}
		defer db.Close()
		sourceID, err := sqlClusterID(ctx, db)
		if err != nil {
			return false, err
		}
		targetID, err := sqlClusterID(ctx, target)
		return sourceID == targetID, err
	case "mysql":
		identityQuery = "SELECT @@server_uuid"
	case "postgres":
		if source.Database != task.Target.Database {
			return false, nil
		}
		identityQuery = "SELECT system_identifier::text FROM pg_control_system()"
	case "mssql":
		if !strings.EqualFold(source.Database, task.Target.Database) {
			return false, nil
		}
		identityQuery = "SELECT CONVERT(varchar(36), database_guid) FROM sys.database_recovery_status WHERE database_id=DB_ID()"
	case "oracle":
		if source.PDB != "" {
			if !strings.EqualFold(source.PDB, targetContainer) {
				return false, nil
			}
		} else if !strings.EqualFold(source.Service, task.Target.Service) {
			sameAddress = false
		}
		identityQuery = "SELECT TO_CHAR(DBID) FROM V$DATABASE"
	default:
		return false, fmt.Errorf("不支持核对 %s 数据库身份", task.Engine)
	}
	if sameAddress {
		return true, nil
	}
	db, err := openDB(ctx, task.Engine, source)
	if err != nil {
		return false, err
	}
	defer db.Close()
	if task.Engine == "oracle" && source.PDB == "" {
		sourceContainer, err := oracleSessionContainer(ctx, db)
		if err != nil {
			return false, err
		}
		if !strings.EqualFold(sourceContainer, targetContainer) {
			return false, nil
		}
	}
	var sourceID, targetID string
	if err := db.QueryRowContext(ctx, identityQuery).Scan(&sourceID); err != nil {
		return false, err
	}
	if err := target.QueryRowContext(ctx, identityQuery).Scan(&targetID); err != nil {
		return false, err
	}
	if sourceID == "" || targetID == "" {
		return false, errors.New("数据库未返回实例标识")
	}
	return sourceID == targetID, nil
}
