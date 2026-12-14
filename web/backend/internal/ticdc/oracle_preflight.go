// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/sijms/go-ora/v2/network"
)

type OraclePDB struct {
	Name     string `json:"name"`
	OpenMode string `json:"open_mode"`
}

func oraclePDBs(ctx context.Context, source Endpoint) ([]OraclePDB, error) {
	source.PDB = ""
	db, err := openDB(ctx, "oracle", source)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT NAME, OPEN_MODE FROM V$PDBS WHERE NAME <> 'PDB$SEED' ORDER BY NAME`)
	if err != nil {
		return nil, redactDBError(fmt.Errorf("无法查询 V$PDBS（请检查当前账号的字典权限）: %w", err), source.Password)
	}
	defer rows.Close()
	out := []OraclePDB{}
	for rows.Next() {
		var item OraclePDB
		if err := rows.Scan(&item.Name, &item.OpenMode); err != nil {
			return nil, redactDBError(err, source.Password)
		}
		out = append(out, item)
	}
	return out, redactDBError(rows.Err(), source.Password)
}

func allChecksPass(checks []Check) bool {
	for _, check := range checks {
		if !check.OK {
			return false
		}
	}
	return true
}

// An enabled but closed redo thread can later resume below the current SCN.
// Block every task until all enabled threads are open; otherwise old builds
// could proceed without the pause required by newer TiCDC builds.
const oracleRedoThreadCheckName = "Oracle redo thread 可用性"

func oracleRedoThreadCheck(ctx context.Context, source Endpoint) Check {
	check := Check{Name: oracleRedoThreadCheckName}
	db, err := openDB(ctx, "oracle", source)
	if err != nil {
		check.Detail = redactDBError(err, source.Password).Error()
		return check
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, "SELECT THREAD#, STATUS FROM V$THREAD WHERE ENABLED <> 'DISABLED' ORDER BY THREAD#")
	if err != nil {
		check.Detail = redactDBError(fmt.Errorf("无法读取 V$THREAD: %w", err), source.Password).Error()
		return check
	}
	defer rows.Close()
	threads := 0
	closed := []string{}
	for rows.Next() {
		var number int
		var status string
		if err := rows.Scan(&number, &status); err != nil {
			check.Detail = redactDBError(fmt.Errorf("无法读取 V$THREAD: %w", err), source.Password).Error()
			return check
		}
		threads++
		if !strings.EqualFold(status, "OPEN") {
			closed = append(closed, fmt.Sprintf("%d=%s", number, status))
		}
	}
	if err := rows.Err(); err != nil {
		check.Detail = redactDBError(fmt.Errorf("无法读取 V$THREAD: %w", err), source.Password).Error()
		return check
	}
	if threads == 0 {
		check.Detail = "未发现已启用的 redo thread，无法确认增量捕获可用性"
		return check
	}
	if len(closed) > 0 {
		check.Detail = fmt.Sprintf("已启用的 redo thread %s 未处于 OPEN；增量位点可能停滞或漏数据，需确认 Oracle 实例和 redo thread 状态", strings.Join(closed, ", "))
		return check
	}
	check.OK, check.Detail = true, fmt.Sprintf("%d 个启用且 OPEN 的 redo thread", threads)
	return check
}

func taskHasTable(task Task) bool {
	for _, object := range task.Objects {
		if object.Kind == "table" {
			return true
		}
	}
	return false
}

type oracleRelation struct{ owner, name string }

func oracleObjectName(source string, pdb string) (oracleRelation, error) {
	parts := strings.Split(source, ".")
	if pdb != "" {
		if len(parts) != 3 || !strings.EqualFold(parts[0], pdb) {
			return oracleRelation{}, errors.New("源对象 PDB 与连接 PDB 不一致")
		}
		parts = parts[1:]
	}
	if len(parts) != 2 || !safeOracleName.MatchString(parts[0]) || !safeOracleName.MatchString(parts[1]) {
		return oracleRelation{}, errors.New("无效 Oracle 对象名称")
	}
	return oracleRelation{strings.ToUpper(parts[0]), strings.ToUpper(parts[1])}, nil
}

func (r oracleRelation) label() string  { return r.owner + "." + r.name }
func (r oracleRelation) quoted() string { return `"` + r.owner + `"."` + r.name + `"` }

func oracleObjectChecks(ctx context.Context, task Task, source Endpoint) []Check {
	ctx, cancel := context.WithTimeout(ctx, taskPreflightBudget(task))
	defer cancel()
	db, err := openDBWithReadTimeout(ctx, "oracle", source, taskPreflightBudget(task))
	if err != nil {
		return []Check{{Name: "Oracle 对象连接", OK: false, Detail: redactDBError(err, source.Password).Error()}}
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return []Check{{Name: "Oracle 对象连接", OK: false, Detail: redactDBError(err, source.Password).Error()}}
	}
	defer conn.Close()
	if source.PDB != "" {
		container, err := oracleContainerIdentifier(source.PDB)
		if err == nil {
			_, err = conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+container)
		}
		if err != nil {
			return []Check{{Name: "Oracle 对象 PDB 切换", OK: false, Detail: redactDBError(err, source.Password).Error()}}
		}
	}
	var checks []Check
	if watermarkHandoff(task) {
		checks = append(checks, oracleHandoffLogGroupsAccess(ctx, conn, source.User, source.Password))
	}
	checkedTables := map[oracleRelation]bool{}
	readable := map[oracleRelation]bool{}
	for _, obj := range task.Objects {
		if err := ctx.Err(); err != nil {
			checks = append(checks, preflightErrorCheck(ctx, "Oracle 批量对象预检", err))
			break
		}
		r, err := oracleObjectName(obj.Source, source.PDB)
		if err != nil {
			checks = append(checks, Check{Name: obj.Source, Detail: err.Error()})
			continue
		}
		if !readable[r] {
			checks = append(checks, oracleReadable(ctx, conn, r, obj.Kind, source.Password))
			readable[r] = true
		}
		columns := oracleColumnTypes(ctx, conn, r, &obj, source.Password)
		checks = append(checks, columns)
		if obj.Kind == "table" && columns.OK && columns.oracleOutputColumns != nil {
			types := columns.oracleOutputColumns.columns
			var hasXML, hasZonedTime bool
			for _, column := range types {
				if slices.ContainsFunc(obj.IgnoreColumns, func(name string) bool {
					return strings.EqualFold(name, column.name)
				}) {
					continue
				}
				if oracleXMLType(column.typ) {
					hasXML = true
					checks = append(checks, oracleXMLStorage(ctx, conn, r, column.name, source.Password))
				}
				hasZonedTime = hasZonedTime || oracleZonedTimestamp(column.typ)
			}
			var flashbackTypes []string
			if replicatesOracleLong(types, obj.IgnoreColumns) {
				flashbackTypes = append(flashbackTypes, "LONG")
			}
			if hasXML {
				flashbackTypes = append(flashbackTypes, "XMLTYPE")
			}
			if hasZonedTime {
				flashbackTypes = append(flashbackTypes, "带时区时间戳")
			}
			if len(flashbackTypes) > 0 {
				checks = append(checks, oracleCommitFlashback(ctx, conn, r, strings.Join(flashbackTypes, " / "), task.OracleFlashback, source.User, source.Password))
			}
		}
		checks = appendTableChecks(ctx, conn, checks, checkedTables, r, &obj, false, source.Password)
		if objectRowKey(obj) {
			checks = append(checks, oracleRowKeyFlashback(ctx, conn, r, source.User, source.Password, watermarkHandoff(task)))
		}
	}
	return checks
}

func replicatesOracleLong(columns []oracleColumn, ignored []string) bool {
	for _, column := range columns {
		if strings.EqualFold(strings.TrimSpace(column.typ), "LONG") {
			// Oracle permits only one LONG column per table.
			return !slices.ContainsFunc(ignored, func(name string) bool {
				return strings.EqualFold(name, column.name)
			})
		}
	}
	return false
}

func oracleCommitFlashback(ctx context.Context, conn *sql.Conn, r oracleRelation, valueType, mode, user, password string) Check {
	check := Check{Name: r.label() + " " + valueType + " 按 SCN 读取"}
	if mode == "off" {
		check.Detail = "同步 " + valueType + " 需要按事务提交 SCN 读取，请启用 Oracle 闪回读取"
		return check
	}
	var scn uint64
	if err := conn.QueryRowContext(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&scn); err != nil {
		check.Detail = "无法取得 Oracle 当前 SCN：" + redactDBError(err, password).Error()
		return check
	}
	var n int
	err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+r.quoted()+" AS OF SCN :1 WHERE ROWNUM = 1", scn).Scan(&n)
	if err != nil {
		check.Detail = "同步 " + valueType + " 需要按事务提交 SCN 读取：" + redactDBError(err, password).Error()
		var oracleErr *network.OracleError
		if errors.As(err, &oracleErr) && oracleErr.ErrCode == 1031 {
			check.SQL = "GRANT FLASHBACK ON " + r.quoted() + " TO " + oracleGrantPrincipal(user) + ";"
		}
		return check
	}
	check.OK, check.Detail = true, "可使用 Oracle 闪回读取事务提交后的行"
	return check
}

func oracleXMLType(typ string) bool {
	typ = strings.ToUpper(strings.TrimSpace(typ))
	return typ == "XMLTYPE" || typ == "SYS.XMLTYPE"
}

func oracleXMLStorage(ctx context.Context, conn *sql.Conn, r oracleRelation, column, password string) Check {
	check := Check{Name: r.label() + "." + column + " XMLTYPE 存储方式"}
	var storage string
	var schema sql.NullString
	err := conn.QueryRowContext(ctx, `SELECT STORAGE_TYPE, XMLSCHEMA FROM ALL_XML_TAB_COLS
 WHERE OWNER = :1 AND TABLE_NAME = :2 AND COLUMN_NAME = :3`, r.owner, r.name, column).Scan(&storage, &schema)
	if err != nil {
		check.Detail = "无法确认 XMLTYPE 存储方式：" + redactDBError(err, password).Error()
		return check
	}
	if !strings.EqualFold(strings.TrimSpace(storage), "CLOB") || schema.String != "" {
		check.Detail = "当前增量同步支持未绑定 XML Schema 的 CLOB 存储，实际存储为 " + storage
		if schema.String != "" {
			check.Detail += "，已绑定 XML Schema"
		}
		return check
	}
	check.OK, check.Detail = true, "CLOB 存储且未绑定 XML Schema"
	return check
}

func oracleFlashbackSCN(ctx context.Context, conn *sql.Conn, user, password string) Check {
	var scn int64
	err := conn.QueryRowContext(ctx, "SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER FROM DUAL").Scan(&scn)
	return oracleFlashbackSCNResult(err, user, password)
}

func oracleFlashbackSCNResult(err error, user, password string) Check {
	check := Check{Name: "Oracle DBMS_FLASHBACK 捕获 SCN"}
	if err != nil {
		redacted := redactDBError(err, password).Error()
		var oracleErr *network.OracleError
		if errors.As(err, &oracleErr) && oracleFlashbackUnavailableCode(oracleErr.ErrCode) {
			check.OK, check.Level = true, CheckWarning
			check.Detail = "可启动，但无法使用 Flashback 固定 SCN（" + redacted + "）；oracle-flashback=auto 将改读当前数据，追平后收敛，追平前目标不对应检查点且初始全量不能断点续传"
			check.SQL = "GRANT EXECUTE ON SYS.DBMS_FLASHBACK TO " + oracleGrantPrincipal(user) + ";"
			return check
		}
		check.Detail = "无法确认 Flashback 能力: " + redacted
		return check
	}
	check.OK, check.Detail = true, "可读取捕获 SCN"
	return check
}

// oracleRowKeyFlashback checks that the capture user reads a table keyed by
// row hash as of an SCN: the snapshot of a log task copies it so, and a
// hand-over repairs it as of the SCN the log capture starts from. Without
// FLASHBACK on it a log task copies it as it is, and the changes streamed
// during the copy may be written twice; a hand-over cannot take it.
func oracleRowKeyFlashback(ctx context.Context, conn *sql.Conn, r oracleRelation, user, password string, handoff bool) Check {
	var n int
	err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+r.quoted()+" AS OF TIMESTAMP SYSTIMESTAMP WHERE ROWNUM = 1").Scan(&n)
	return oracleRowKeyFlashbackResult(r, err, user, password, handoff)
}

func oracleRowKeyFlashbackResult(r oracleRelation, err error, user, password string, handoff bool) Check {
	check := Check{Name: r.label() + " 行键表按 SCN 读取"}
	if err == nil {
		check.OK, check.Detail = true, "可按 SCN（Flashback）读取，按整行行键同步的表与日志起点精确对齐"
		return check
	}
	redacted := redactDBError(err, password).Error()
	check.SQL = "GRANT FLASHBACK ON " + r.quoted() + " TO " + oracleGrantPrincipal(user) + ";"
	if handoff {
		check.Detail = "无法按 SCN 读取（" + redacted + "）；交接给 LogMiner 时要按日志起点 SCN 比对修复按整行行键同步的表，否则不能交接"
		return check
	}
	check.OK, check.Level = true, CheckWarning
	check.Detail = "可启动，但无法按 SCN 读取（" + redacted + "）；全量改读当前数据，复制期间的变更可能重复写入（无唯一键，无法去重）。" +
		"建议授权后再启动，已同步的任务运行数据校验并修复"
	return check
}

func oracleHandoffLogGroupsAccess(ctx context.Context, conn *sql.Conn, user, password string) Check {
	var count int
	err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM DBA_LOG_GROUPS WHERE 1=0").Scan(&count)
	return oracleHandoffLogGroupsAccessResult(err, user, password)
}

func oracleHandoffLogGroupsAccessResult(err error, user, password string) Check {
	check := Check{Name: "Oracle 日志接管补充日志字典"}
	if err == nil {
		check.OK, check.Detail = true, "可读取 DBA_LOG_GROUPS"
		return check
	}
	check.Detail = "融合采集无法检查底层表的 ALL COLUMN LOGGING: " + redactDBError(err, password).Error()
	check.SQL = "GRANT SELECT ON SYS.DBA_LOG_GROUPS TO " + oracleGrantPrincipal(user) + ";"
	return check
}

func oracleGrantPrincipal(user string) string {
	principal := strings.ToUpper(strings.TrimSpace(user))
	if !safeOracleName.MatchString(principal) {
		return "<CAPTURE_USER>"
	}
	return principal
}

func oracleFlashbackUnavailableCode(code int) bool {
	switch code {
	case 904, 942, 1031, 6550, 6553:
		return true
	default:
		return false
	}
}

func oracleReadable(ctx context.Context, conn *sql.Conn, r oracleRelation, kind, password string) Check {
	name := r.label() + " " + kind + " 可读"
	rows, err := conn.QueryContext(ctx, "SELECT 1 FROM "+r.quoted()+" WHERE 1=0")
	if err != nil {
		return Check{Name: name, Detail: redactDBError(fmt.Errorf("对象不可读或不存在: %w", err), password).Error()}
	}
	defer rows.Close()
	if err := rows.Err(); err != nil {
		return Check{Name: name, Detail: redactDBError(err, password).Error()}
	}
	return Check{Name: name, OK: true, Detail: "可读"}
}

// rowKeyBase marks a base table used only by Views with a supported keyless
// refresh path. Direct keyed table mappings still require a catalog key.
func appendTableChecks(ctx context.Context, conn *sql.Conn, checks []Check, done map[oracleRelation]bool, r oracleRelation, mapping *Object, rowKeyBase bool, password string) []Check {
	if done[r] {
		return checks
	}
	if mapping != nil && objectRowKey(*mapping) {
		// not done: as the base table of a View it still needs its key
		checks = append(checks, oracleAllColumnLogging(ctx, conn, r, true, password))
		return append(checks, Check{Name: r.label() + " 主键或非空唯一键", OK: true,
			Detail: "按整行内容生成行键 " + rowKeyColumn + "，不需要源表主键；删除和更新按 ALL COLUMN 补充日志的整行前镜像定位"})
	}
	done[r] = true
	if mapping == nil {
		checks = append(checks, oracleColumnTypes(ctx, conn, r, nil, password))
	}
	checks = append(checks, oracleAllColumnLogging(ctx, conn, r, false, password))
	key := oracleTableKey(ctx, conn, r, password)
	if rowKeyBase {
		key = rowKeyBaseTableKey(key)
	}
	return append(checks, key)
}

// rowKeyBaseTableKey only relaxes a proven missing key, for base tables read
// exclusively by supported View refresh paths. Dictionary failures still fail.
func rowKeyBaseTableKey(check Check) Check {
	if check.OK || check.Detail != oracleNoTableKeyDetail {
		return check
	}
	check.OK, check.Level = true, CheckWarning
	check.Detail = oracleNoTableKeyDetail + "；作为视图基表兼容采集：仍需 ALL COLUMN 补充日志、完整依赖及受支持列类型；显式业务键视图按完整结果重读比较，" +
		"内容行键 " + rowKeyColumn + " 视图保留原切片/整读路径，删除和检查点仍受一致性校验保护"
	return check
}

func oracleSupportedType(typ string) bool {
	typ = strings.ToUpper(strings.TrimSpace(typ))
	switch typ {
	case "NUMBER", "INTEGER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE",
		"DATE", "VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "RAW",
		"CLOB", "NCLOB", "BLOB", "LONG", "XMLTYPE", "SYS.XMLTYPE":
		return true
	}
	if oracleZonedTimestamp(typ) {
		return true
	}
	return strings.HasPrefix(typ, "TIMESTAMP(") && !strings.Contains(typ, "TIME ZONE") ||
		strings.HasPrefix(typ, "INTERVAL YEAR") || strings.HasPrefix(typ, "INTERVAL DAY")
}

func oracleZonedTimestamp(typ string) bool {
	typ = strings.ToUpper(strings.TrimSpace(typ))
	if typ == "TIMESTAMP WITH LOCAL TIME ZONE" || typ == "TIMESTAMP WITH TIME ZONE" {
		return true
	}
	prefix, zone, ok := strings.Cut(typ, ") ")
	if !ok || len(prefix) != len("TIMESTAMP(0") || !strings.HasPrefix(prefix, "TIMESTAMP(") {
		return false
	}
	precision := prefix[len(prefix)-1]
	return zone == "WITH LOCAL TIME ZONE" && precision >= '0' && precision <= '6' ||
		zone == "WITH TIME ZONE" && precision >= '0' && precision <= '9'
}

type oracleColumn struct{ name, typ string }

func oracleColumnIssues(columns []oracleColumn, mapping *Object) []string {
	available := map[string]string{}
	for _, column := range columns {
		available[strings.ToUpper(column.name)] = column.typ
	}
	ignored := map[string]bool{}
	if mapping != nil {
		for _, column := range mapping.IgnoreColumns {
			name := strings.ToUpper(column)
			if _, ok := available[name]; !ok {
				return []string{"忽略列不存在: " + column}
			}
			ignored[name] = true
		}
		for source := range mapping.Columns {
			if _, ok := available[strings.ToUpper(source)]; !ok {
				return []string{"列映射源列不存在: " + source}
			}
		}
		for source := range mapping.ColumnTypes {
			if _, ok := available[strings.ToUpper(source)]; !ok || ignored[strings.ToUpper(source)] {
				return []string{"目标类型覆盖列不存在或已被忽略: " + source}
			}
		}
	}
	var issues []string
	targetNames := map[string]string{}
	for _, column := range columns {
		name := strings.ToUpper(column.name)
		if ignored[name] {
			continue
		}
		if !oracleSupportedType(column.typ) {
			issues = append(issues, "TiCDC 不支持 "+column.name+"("+column.typ+")")
		}
		if mapping != nil && objectRowKey(*mapping) && (strings.EqualFold(strings.TrimSpace(column.typ), "LONG") || oracleXMLType(column.typ) || oracleZonedTimestamp(column.typ)) {
			issues = append(issues, column.typ+" 列 "+column.name+" 需要使用主键或非空唯一键定位提交后的源行")
		}
		target := name
		if mapping != nil {
			for source, renamed := range mapping.Columns {
				if strings.EqualFold(source, name) {
					target = strings.ToUpper(renamed)
				}
			}
		}
		if prior := targetNames[target]; prior != "" {
			issues = append(issues, "目标列 "+target+" 同时映射自 "+prior+" 与 "+name)
		} else {
			targetNames[target] = name
		}
	}
	return issues
}

func oracleColumnTypes(ctx context.Context, conn *sql.Conn, r oracleRelation, mapping *Object, password string) Check {
	check := Check{Name: r.label() + " 列类型与映射"}
	rows, err := conn.QueryContext(ctx, "SELECT COLUMN_NAME,DATA_TYPE FROM ALL_TAB_COLUMNS WHERE OWNER=:1 AND TABLE_NAME=:2 ORDER BY COLUMN_ID", r.owner, r.name)
	if err != nil {
		check.Detail = redactDBError(fmt.Errorf("无法查询 ALL_TAB_COLUMNS（请检查字典权限）: %w", err), password).Error()
		return check
	}
	defer rows.Close()
	var columns []oracleColumn
	for rows.Next() {
		var column, typ string
		if err := rows.Scan(&column, &typ); err != nil {
			check.Detail = redactDBError(fmt.Errorf("无法读取列类型字典: %w", err), password).Error()
			return check
		}
		columns = append(columns, oracleColumn{column, typ})
	}
	if err := rows.Err(); err != nil {
		check.Detail = redactDBError(fmt.Errorf("无法读取列类型字典: %w", err), password).Error()
	} else if len(columns) == 0 {
		check.Detail = "未发现可访问的列"
	} else if issues := oracleColumnIssues(columns, mapping); len(issues) > 0 {
		check.Detail = strings.Join(issues, "；")
	} else {
		check.OK, check.Detail = true, "列类型均受支持"
	}
	if rows.Err() == nil && mapping == nil {
		check.oracleBaseColumns = &oracleBaseColumnMetadata{columns: columns}
	}
	if rows.Err() == nil && mapping != nil && len(columns) > 0 {
		check.oracleOutputColumns = &oracleOutputMetadata{source: mapping.Source, columns: columns}
	}
	return check
}

func oracleSQLServerAutoTarget(task Task) bool {
	return task.Engine == "oracle" && targetEngine(task) == "mssql" && externalAutoTarget(task)
}

func oracleSQLServerNumericCheck(ctx context.Context, task Task, source Endpoint, objects []Object) Check {
	check := Check{Name: "SQL Server 自动建表数值类型"}
	if ordinarySnapshot(task) && source.PDBService != "" {
		source.Service, task.Source.PDB = source.PDBService, ""
	}
	db, err := openDB(ctx, "oracle", source)
	if err != nil {
		check.Detail = redactDBError(err, source.Password).Error()
		return check
	}
	defer db.Close()
	conn, err := sourceConn(ctx, db, task)
	if err != nil {
		check.Detail = redactDBError(err, source.Password).Error()
		return check
	}
	defer conn.Close()
	failures, err := oracleSQLServerNumericFailures(ctx, conn, source.PDB, objects)
	switch {
	case err != nil:
		check.Detail = redactDBError(err, source.Password).Error()
	case len(failures) > 0:
		check.Detail = structureFailureSummary(failures)
	default:
		check.OK, check.Detail = true, "数值列均有可用的目标精度或显式类型映射"
	}
	return check
}

func oracleSQLServerNumericFailures(ctx context.Context, conn *sql.Conn, pdb string, objects []Object) ([]structureFailure, error) {
	const query = `SELECT COLUMN_NAME, DATA_TYPE, DATA_PRECISION, DATA_SCALE
FROM ALL_TAB_COLS WHERE OWNER=:1 AND TABLE_NAME=:2 AND HIDDEN_COLUMN='NO' AND VIRTUAL_COLUMN='NO'
AND DATA_TYPE IN ('NUMBER', 'DECIMAL', 'NUMERIC', 'FLOAT') ORDER BY COLUMN_ID`
	var failures []structureFailure
	for _, object := range objects {
		relation, err := oracleObjectName(object.Source, pdb)
		if err != nil {
			return nil, err
		}
		rows, err := conn.QueryContext(ctx, query, relation.owner, relation.name)
		if err != nil {
			return nil, fmt.Errorf("读取 %s 的数值类型失败: %w", object.Source, err)
		}
		issues, err := oracleSQLServerNumericColumnIssues(rows, object)
		rows.Close()
		if err != nil {
			return nil, fmt.Errorf("读取 %s 的数值类型失败: %w", object.Source, err)
		}
		if len(issues) > 0 {
			failures = append(failures, structureFailure{Object: object.Source,
				Reason: strings.Join(issues, "；") + "。请在字段映射中显式选择目标列类型"})
		}
	}
	return failures, nil
}

func oracleSQLServerNumericColumnIssues(rows *sql.Rows, object Object) ([]string, error) {
	configured := make(map[string]bool, len(object.IgnoreColumns)+len(object.ColumnTypes))
	for _, column := range object.IgnoreColumns {
		configured[strings.ToUpper(strings.TrimSpace(column))] = true
	}
	var issues []string
	for column, typ := range object.ColumnTypes {
		typ = strings.ToUpper(strings.TrimSpace(typ))
		if typ == "" {
			continue
		}
		configured[strings.ToUpper(strings.TrimSpace(column))] = true
		var precision, scale int
		if n, _ := fmt.Sscanf(typ, "DECIMAL(%d,%d)", &precision, &scale); n == 2 &&
			(precision < 1 || precision > 38 || scale > precision) {
			issues = append(issues, fmt.Sprintf("%s 的显式映射 %s 超出 SQL Server DECIMAL 的范围", column, typ))
		}
	}
	for rows.Next() {
		var column, typ string
		var precision, scale sql.NullInt64
		if err := rows.Scan(&column, &typ, &precision, &scale); err != nil {
			return nil, err
		}
		if !configured[strings.ToUpper(column)] {
			if reason := oracleSQLServerNumericIssue(typ, precision, scale); reason != "" {
				issues = append(issues, column+" "+reason)
			}
		}
	}
	slices.Sort(issues)
	return issues, rows.Err()
}

// Match Oracle logical type inference and the SQL Server DECIMAL limit.
func oracleSQLServerNumericIssue(typ string, precision, scale sql.NullInt64) string {
	if typ == "FLOAT" {
		if precision.Valid && precision.Int64 >= 1 && precision.Int64 <= 49 {
			return ""
		}
		return "Oracle FLOAT 的精度和取值范围无法无损自动映射到 SQL Server"
	}
	if !scale.Valid {
		scale.Int64 = -1
	}
	if !precision.Valid || precision.Int64 <= 0 {
		if scale.Int64 < 0 {
			return "未声明固定精度和小数位，无法自动选择 SQL Server DECIMAL"
		}
		precision.Int64 = 38
	}
	digits := max(precision.Int64, scale.Int64) - min(scale.Int64, 0)
	if digits > 38 {
		return fmt.Sprintf("需要 DECIMAL(%d,%d)，超出 SQL Server 38 位精度上限", digits, max(scale.Int64, 0))
	}
	return ""
}

// oracleAllColumnLogging checks that the redo of a table holds all its
// columns: by its ALL COLUMN log group, or by the supplemental logging of
// all columns of the database. A table keyed by row hash finds the rows a
// delete or an update changes by all their columns.
func oracleAllColumnLogging(ctx context.Context, conn *sql.Conn, r oracleRelation, rowKey bool, password string) Check {
	check := Check{Name: r.label() + " ALL COLUMN LOGGING"}
	var count int
	err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_LOG_GROUPS WHERE OWNER=:1 AND TABLE_NAME=:2 AND LOG_GROUP_TYPE='ALL COLUMN LOGGING' AND ALWAYS='ALWAYS'`, r.owner, r.name).Scan(&count)
	if err == nil && count == 0 {
		var all string
		if conn.QueryRowContext(ctx, "SELECT SUPPLEMENTAL_LOG_DATA_ALL FROM V$DATABASE").Scan(&all) == nil && strings.EqualFold(strings.TrimSpace(all), "YES") {
			check.OK, check.Detail = true, "数据库已启用全部列补充日志"
			return check
		}
	}
	if err != nil {
		check.Detail = redactDBError(fmt.Errorf("无法查询 ALL_LOG_GROUPS（请检查字典权限）: %w", err), password).Error()
	} else if count == 0 {
		check.Detail = "未启用始终生效的 ALL COLUMN LOGGING"
		if rowKey {
			check.Detail += "；按整行行键同步的表删除和更新需要整行前镜像"
		}
		check.SQL = "ALTER TABLE " + r.quoted() + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;"
	} else {
		check.OK, check.Detail = true, "已启用"
	}
	return check
}

type oracleKeyColumn struct{ constraint, typ, column, nullable string }

func qualifiedOracleKey(rows []oracleKeyColumn) bool {
	groups := map[string][]oracleKeyColumn{}
	for _, row := range rows {
		groups[row.constraint] = append(groups[row.constraint], row)
	}
	for _, group := range groups {
		if len(group) == 0 {
			continue
		}
		valid := group[0].typ == "P" || group[0].typ == "U"
		for _, col := range group {
			valid = valid && col.nullable == "N"
		}
		if valid {
			return true
		}
	}
	return false
}

const oracleNoTableKeyDetail = "未发现启用且已验证的主键或非空唯一键"

func oracleTableKey(ctx context.Context, conn *sql.Conn, r oracleRelation, password string) Check {
	check := Check{Name: r.label() + " 主键或非空唯一键"}
	rows, err := conn.QueryContext(ctx, `SELECT c.CONSTRAINT_NAME,c.CONSTRAINT_TYPE,cc.COLUMN_NAME,NVL(tc.NULLABLE,'Y')
FROM ALL_CONSTRAINTS c JOIN ALL_CONS_COLUMNS cc
  ON c.OWNER=cc.OWNER AND c.CONSTRAINT_NAME=cc.CONSTRAINT_NAME AND c.TABLE_NAME=cc.TABLE_NAME
LEFT JOIN ALL_TAB_COLUMNS tc ON tc.OWNER=cc.OWNER AND tc.TABLE_NAME=cc.TABLE_NAME AND tc.COLUMN_NAME=cc.COLUMN_NAME
WHERE c.OWNER=:1 AND c.TABLE_NAME=:2 AND c.CONSTRAINT_TYPE IN ('P','U')
  AND c.STATUS='ENABLED' AND c.VALIDATED='VALIDATED'
ORDER BY c.CONSTRAINT_NAME,cc.POSITION`, r.owner, r.name)
	if err != nil {
		check.Detail = redactDBError(fmt.Errorf("无法查询约束字典（请检查字典权限）: %w", err), password).Error()
		return check
	}
	defer rows.Close()
	var columns []oracleKeyColumn
	for rows.Next() {
		var col oracleKeyColumn
		if err := rows.Scan(&col.constraint, &col.typ, &col.column, &col.nullable); err != nil {
			check.Detail = redactDBError(fmt.Errorf("无法读取约束字典: %w", err), password).Error()
			return check
		}
		columns = append(columns, col)
	}
	if err := rows.Err(); err != nil {
		check.Detail = redactDBError(fmt.Errorf("无法读取约束字典: %w", err), password).Error()
		return check
	}
	check.OK = qualifiedOracleKey(columns)
	if check.OK {
		check.Detail = "存在启用且已验证的主键或非空唯一键"
	} else {
		check.Detail = oracleNoTableKeyDetail
	}
	return check
}
