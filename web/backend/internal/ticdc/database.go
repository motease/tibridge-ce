// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/lib/pq"
	mssql "github.com/microsoft/go-mssqldb"
	go_ora "github.com/sijms/go-ora/v2"
)

type CatalogObject struct {
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	Category   string `json:"category"`
	Selectable bool   `json:"selectable"`
	Reason     string `json:"reason,omitempty"`
}

const (
	catalogCategoryBusiness          = "business"
	catalogCategoryInternal          = "internal"
	oracleCaptureControlObjectName   = "LOG_MINING_FLUSH"
	oracleCaptureControlObjectReason = "TiCDC 内部控制表，不能作为同步对象"
)

type Check struct {
	// Live metadata for base-column proof; never persisted or accepted from clients.
	oracleBaseColumns   *oracleBaseColumnMetadata
	oracleOutputColumns *oracleOutputMetadata
	Name                string `json:"name"`
	OK                  bool   `json:"ok"`
	Detail              string `json:"detail"`
	FailureKind         string `json:"failure_kind,omitempty"`
	// Level is CheckWarning for a check that does not stop the start but
	// leaves a risk; empty is passed or failed by OK.
	Level string `json:"level,omitempty"`
	// SQL is what clears a warning or a failure, for the user to run, with
	// the names of the task filled in.
	SQL string `json:"sql,omitempty"`
}

// CheckWarning is the Level of a check that passes with a risk.
const CheckWarning = "warning"

type Preflight struct {
	oracleReadOnlyStandby    bool
	Status                   string          `json:"status,omitempty"`
	CheckedAt                string          `json:"checked_at,omitempty"`
	Checks                   []Check         `json:"checks"`
	Advice                   []string        `json:"advice"`
	TiDBNative               *TiDBNativeInfo `json:"tidb_native,omitempty"`
	FallbackMode             string          `json:"fallback_mode,omitempty"`
	FallbackReason           string          `json:"fallback_reason,omitempty"`
	OraclePrunedBaseColumns  bool            `json:"oracle_pruned_base_columns,omitempty"`
	OracleIndependentCapture bool            `json:"oracle_independent_capture,omitempty"`
}

type TiDBNativeInfo struct {
	effectivePD       string
	incrementalSQL    bool
	TiCDCVersion      string                   `json:"ticdc_version"`
	Architecture      string                   `json:"architecture"`
	UpstreamID        uint64                   `json:"upstream_id,omitempty"`
	PDEndpoints       []string                 `json:"pd_endpoints,omitempty"`
	SourcePDEndpoints []string                 `json:"source_pd_endpoints,omitempty"`
	RegisteredTiCDC   []TiDBClusterServiceInfo `json:"registered_ticdc,omitempty"`
	SourceVersion     string                   `json:"source_version"`
	SourceClusterID   uint64                   `json:"source_cluster_id,omitempty"`
	PDDiscoverySource string                   `json:"pd_discovery_source,omitempty"`
}

type TiDBClusterServiceInfo struct {
	Instance      string `json:"instance"`
	StatusAddress string `json:"status_address"`
}

func openDB(ctx context.Context, engine string, e Endpoint) (*sql.DB, error) {
	return openDBWithReadTimeout(ctx, engine, e, 10*time.Second)
}

// Object preflight can scan a large View to verify its keys. It uses the
// caller's bounded preflight budget instead of the short catalog read timeout.
func openDBWithReadTimeout(ctx context.Context, engine string, e Endpoint, readTimeout time.Duration) (*sql.DB, error) {
	var driver, dsn string
	switch engine {
	case "mysql", "tidb":
		cfg := mysqlDBConfig(e, readTimeout)
		driver, dsn = "mysql", cfg.FormatDSN()
	case "postgres":
		return openPostgresDB(ctx, e)
	case "mssql":
		u := &url.URL{Scheme: "sqlserver", Host: e.Address, User: url.UserPassword(e.User, e.Password)}
		q := u.Query()
		q.Set("database", e.Database)
		q.Set("app name", "dbnginx-web-ticdc")
		q.Set("connection timeout", "5")
		q.Set("dial timeout", "5")
		q.Set("encrypt", "disable")
		u.RawQuery = q.Encode()
		return openAndPing(ctx, "sqlserver", u.String(), e.Password)
	case "oracle":
		host, portText, err := net.SplitHostPort(e.Address)
		if err != nil {
			return nil, err
		}
		port, err := strconv.Atoi(portText)
		if err != nil {
			return nil, err
		}
		driver, dsn = "oracle", go_ora.BuildUrl(host, port, e.Service, e.User, e.Password, map[string]string{"CONNECTION TIMEOUT": "5", "TIMEOUT": strconv.Itoa(int(readTimeout / time.Second))})
	default:
		return nil, fmt.Errorf("unsupported engine %q", engine)
	}
	return openAndPing(ctx, driver, dsn, e.Password)
}

// MySQL and TiDB serialize TIMESTAMP values in the session time zone, while
// the driver parses them in cfg.Loc. Pin both sides to UTC so hosts and
// database containers with different local time zones still describe the
// same instant. DATETIME values keep their wall-clock fields unchanged.
func mysqlDBConfig(e Endpoint, readTimeout time.Duration) *mysql.Config {
	cfg := mysql.NewConfig()
	cfg.User = e.User
	cfg.Passwd = e.Password
	cfg.Net = "tcp"
	cfg.Addr = e.Address
	cfg.DBName = e.Database
	cfg.ParseTime = true
	cfg.Loc = time.UTC
	cfg.Params = map[string]string{"time_zone": "'+00:00'"}
	cfg.Timeout = 5 * time.Second
	cfg.ReadTimeout = readTimeout
	return cfg
}

func openPostgresDB(ctx context.Context, e Endpoint) (*sql.DB, error) {
	var last error
	for _, mode := range []string{"require", "disable"} {
		u := &url.URL{Scheme: "postgres", Host: e.Address, Path: "/" + e.Database, User: url.UserPassword(e.User, e.Password)}
		q := u.Query()
		q.Set("sslmode", mode)
		u.RawQuery = q.Encode()
		db, err := openAndPing(ctx, "postgres", u.String(), e.Password)
		if err == nil {
			return db, nil
		}
		last = err
	}
	return nil, last
}

func openAndPing(ctx context.Context, driver, dsn, password string) (*sql.DB, error) {
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2)
	db.SetConnMaxLifetime(time.Minute)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, redactDBError(err, password)
	}
	return db, nil
}

func redactDBError(err error, password string) error {
	if err == nil {
		return nil
	}
	message := errors.New(RedactPublicText(err.Error(), password))
	return redactEditionDBError(err, message)
}

const CatalogTimeout = 45 * time.Second

func catalog(ctx context.Context, engine string, e Endpoint) ([]CatalogObject, error) {
	// Catalog visibility checks can exceed the short connection probe budget.
	ctx, cancel := context.WithTimeout(ctx, CatalogTimeout)
	defer cancel()
	db, err := openDBWithReadTimeout(ctx, engine, e, CatalogTimeout)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	return readCatalog(ctx, db, engine, e)
}

func readCatalog(ctx context.Context, db *sql.DB, engine string, e Endpoint) ([]CatalogObject, error) {
	var query string
	switch engine {
	case "mysql", "tidb":
		query = `SELECT TABLE_SCHEMA,TABLE_NAME,TABLE_TYPE FROM information_schema.TABLES WHERE LOWER(TABLE_SCHEMA) NOT IN ('mysql','information_schema','performance_schema','metrics_schema','sys') AND TABLE_TYPE='BASE TABLE'`
		if e.Database != "" {
			// The DSN selects the effective database, including data-source overrides.
			// Respect case-sensitive schema names even on a case-insensitive metadata collation.
			query += " AND TABLE_SCHEMA = DATABASE() AND (@@lower_case_table_names <> 0 OR BINARY TABLE_SCHEMA = BINARY DATABASE())"
		}
		query += ` ORDER BY TABLE_SCHEMA,TABLE_NAME LIMIT 5000`
	case "postgres":
		query = `SELECT n.nspname,c.relname,c.relkind::text FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.relkind IN ('r','p') AND n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%' ORDER BY n.nspname,c.relname LIMIT 5000`
	case "mssql":
		query = `SELECT TOP (5000) s.name,o.name,'BASE TABLE' FROM sys.objects o JOIN sys.schemas s ON s.schema_id=o.schema_id WHERE o.type='U' AND o.is_ms_shipped=0 ORDER BY s.name,o.name`
	case "oracle":
		query = `SELECT o.OWNER,o.OBJECT_NAME,o.OBJECT_TYPE FROM (` + oracleCatalogObjects + `) o JOIN ALL_USERS u ON u.USERNAME=o.OWNER WHERE u.ORACLE_MAINTAINED='N' ORDER BY o.OWNER,o.OBJECT_NAME FETCH FIRST 5000 ROWS ONLY`
	default:
		return nil, fmt.Errorf("unsupported engine %q", engine)
	}
	var rows *sql.Rows
	var err error
	if engine == "oracle" {
		var conn *sql.Conn
		rows, conn, err = oracleCatalogRows(ctx, db, e, query)
		if conn != nil {
			defer conn.Close()
		}
	} else {
		rows, err = db.QueryContext(ctx, query)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []CatalogObject
	for rows.Next() {
		var schema, name, typ string
		if err := rows.Scan(&schema, &name, &typ); err != nil {
			return nil, err
		}
		out = append(out, catalogObject(engine, e, schema, name, typ))
	}
	if out == nil {
		out = []CatalogObject{}
	}
	return out, rows.Err()
}

// Avoid ALL_OBJECTS, which expands indexes, partitions and other irrelevant
// objects before applying costly visibility checks on Oracle 11g.
const oracleCatalogObjects = `SELECT OWNER,TABLE_NAME AS OBJECT_NAME,'TABLE' AS OBJECT_TYPE FROM ALL_TABLES t WHERE NOT EXISTS (SELECT 1 FROM ALL_MVIEWS m WHERE m.OWNER=t.OWNER AND m.MVIEW_NAME=t.TABLE_NAME)`

func oracleCatalogRows(ctx context.Context, db *sql.DB, source Endpoint, modernQuery string) (*sql.Rows, *sql.Conn, error) {
	var queryer interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	} = db
	var conn *sql.Conn
	if source.PDB != "" {
		container, err := oracleContainerIdentifier(source.PDB)
		if err != nil {
			return nil, nil, err
		}
		conn, err = db.Conn(ctx)
		if err != nil {
			return nil, nil, err
		}
		if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+container); err != nil {
			conn.Close()
			return nil, nil, err
		}
		queryer = conn
	}
	rows, err := queryer.QueryContext(ctx, modernQuery)
	if err == nil || (!strings.Contains(err.Error(), "ORA-00933") && !strings.Contains(err.Error(), "ORA-00904")) {
		return rows, conn, err
	}
	// Oracle 11g has neither FETCH FIRST nor ALL_USERS.ORACLE_MAINTAINED.
	rows, err = queryer.QueryContext(ctx, `SELECT OWNER,OBJECT_NAME,OBJECT_TYPE FROM (
		SELECT o.OWNER,o.OBJECT_NAME,o.OBJECT_TYPE FROM (`+oracleCatalogObjects+`) o
		WHERE o.OWNER NOT IN
		('SYS','SYSTEM','XDB','MDSYS','CTXSYS','ORDSYS','ORDDATA','OLAPSYS','WMSYS','OUTLN','DBSNMP','SYSMAN','EXFSYS','DMSYS','ANONYMOUS','APEX_PUBLIC_USER','FLOWS_FILES','OWBSYS','SI_INFORMTN_SCHEMA','APPQOSSYS','GSMADMIN_INTERNAL','AUDSYS')
		ORDER BY o.OWNER,o.OBJECT_NAME
	) WHERE ROWNUM <= 5000`)
	return rows, conn, err
}

func catalogObject(engine string, source Endpoint, schema, name, typ string) CatalogObject {
	full := schema + "." + name
	if engine == "postgres" {
		full = source.Database + "." + full
	}
	if engine == "oracle" && source.PDB != "" {
		full = source.PDB + "." + full
	}
	object := CatalogObject{Name: full, Kind: "table", Category: catalogCategoryBusiness, Selectable: true}
	if engine == "oracle" && isOracleCaptureControlObject(source.User, full) {
		object.Category = catalogCategoryInternal
		object.Selectable = false
		object.Reason = oracleCaptureControlObjectReason
	}
	return object
}

func isOracleCaptureControlObject(sourceUser, sourceObject string) bool {
	parts := strings.Split(sourceObject, ".")
	if len(parts) < 2 {
		return false
	}
	owner, name := parts[len(parts)-2], parts[len(parts)-1]
	return strings.EqualFold(owner, strings.TrimSpace(sourceUser)) && strings.EqualFold(name, oracleCaptureControlObjectName)
}

func preflight(ctx context.Context, engine string, e Endpoint) Preflight {
	return sourcePreflight(ctx, Task{Engine: engine}, e)
}

func sourcePreflight(ctx context.Context, task Task, e Endpoint) Preflight {
	engine := task.Engine
	p := Preflight{Checks: []Check{}, Advice: []string{}}
	db, err := openDB(ctx, engine, e)
	if err != nil {
		p.Checks = append(p.Checks, Check{Name: "连接源库", Detail: err.Error()})
		return p
	}
	defer db.Close()
	p.Checks = append(p.Checks, Check{Name: "连接源库", OK: true, Detail: "连接成功"})
	check := func(name, query, want string) {
		var got string
		err := db.QueryRowContext(ctx, query).Scan(&got)
		if err != nil {
			p.Checks = append(p.Checks, Check{Name: name, Detail: err.Error()})
			return
		}
		p.Checks = append(p.Checks, Check{Name: name, OK: strings.EqualFold(got, want), Detail: got + "（期望 " + want + "）"})
	}
	switch engine {
	case "tidb":
		c := tidbTargetCheck(ctx, e)
		c.Name = "TiDB 源库版本"
		p.Checks = append(p.Checks, c)
		p.Advice = append(p.Advice, "平台从源库 CLUSTER_INFO 自动发现 PD。", "首次全量装载要求目标表为空。仅增量同步保留已有数据，请核实目标基线与起点一致。", "请确保 GC 保留窗口覆盖所需的历史数据和停机时间。请勿删除平台创建的 changefeed。")
	case "mysql":
		version, versionCheck := mysqlServerVersionCheck(ctx, db)
		p.Checks = append(p.Checks, versionCheck)
		check("binlog 已开启", "SELECT @@log_bin", "1")
		check("binlog_format", "SELECT @@binlog_format", "ROW")
		check("binlog_row_image", "SELECT @@binlog_row_image", "FULL")
		p.Checks = append(p.Checks, mysqlBinlogRowMetadataCheck(ctx, db, version, task.MySQLFailoverServerUUIDs != ""))
		p.Checks = append(p.Checks, mysqlBinlogRowValueOptionsCheck(ctx, db))
		p.Checks = append(p.Checks, mysqlServerIDCheck(ctx, db))
		p.Checks = append(p.Checks, mysqlCapturePrivilegeCheck(ctx, db, false))
		p.Advice = append(p.Advice, "全局只授予 REPLICATION SLAVE/REPLICA、REPLICATION CLIENT；按业务 Schema 授予 SELECT、LOCK TABLES，只有 View 任务再授予 SHOW VIEW", "MySQL 8.0+ 必须 binlog_row_metadata=FULL 且 binlog_row_value_options 为空；5.7 还需 server_id 非 0", "不要使用 --mysql-snapshot-lock=none；它可能漏掉取位点瞬间的事务")
	case "postgres":
		p.Checks = append(p.Checks, postgresVersionCheck(ctx, db))
		check("wal_level", "SHOW wal_level", "logical")
		check("账号登录权限", "SELECT CASE WHEN rolcanlogin THEN 'yes' ELSE 'no' END FROM pg_roles WHERE rolname=current_user", "yes")
		check("复制权限", "SELECT CASE WHEN r.rolreplication OR r.rolsuper OR EXISTS (SELECT 1 FROM pg_roles cloud WHERE cloud.rolname='rds_replication' AND pg_has_role(current_user,cloud.oid,'member')) THEN 'yes' ELSE 'no' END FROM pg_roles r WHERE r.rolname=current_user", "yes")
		check("数据库连接权限", "SELECT CASE WHEN has_database_privilege(current_user,current_database(),'CONNECT') THEN 'yes' ELSE 'no' END", "yes")
		p.Checks = append(p.Checks, postgresReplicationCapacityChecks(ctx, db)...)
		p.Advice = append(p.Advice, "每张同步表与 View 最终基表需 REPLICA IDENTITY FULL；分区表的父表和每个分区都要设置", "捕获用户需 LOGIN、REPLICATION、USAGE ON SCHEMA 和逐对象 SELECT；云数据库使用它提供的复制角色", "每个实际采集进程各占 1 个 replication slot 和 WAL sender；复制槽会保留未消费 WAL")
	case "mssql":
		p.Checks = append(p.Checks, mssqlCaptureChecks(ctx, db, e.User)...)
		p.Advice = append(p.Advice,
			"SQL Server Agent 必须持续运行并设为自动启动；Linux 容器设置 MSSQL_AGENT_ENABLED=true",
			"每个业务库由 sysadmin 执行一次 EXEC sys.sp_cdc_enable_db；捕获账号需源库 db_owner，因为同步进程会创建和回收表级捕获实例",
			"CDC 保留时间需覆盖全量快照、停机和故障恢复窗口；Express Edition 不支持 CDC",
			"SQL Server 2019 及以前建议授予 VIEW SERVER STATE；SQL Server 2022+ 建议授予 VIEW SERVER SECURITY STATE 和 VIEW SERVER PERFORMANCE STATE")
	case "oracle":
		p.Checks = append(p.Checks,
			oracleDatabaseSettingCheck(ctx, db, "归档模式", "SELECT LOG_MODE FROM V$DATABASE", "ARCHIVELOG", false,
				"SHUTDOWN IMMEDIATE;\nSTARTUP MOUNT;\nALTER DATABASE ARCHIVELOG;\nALTER DATABASE OPEN;"),
			oracleDatabaseSettingCheck(ctx, db, "最小补充日志", "SELECT SUPPLEMENTAL_LOG_DATA_MIN FROM V$DATABASE", "YES", false,
				"ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;"),
			oracleDatabaseSettingCheck(ctx, db, "强制日志", "SELECT FORCE_LOGGING FROM V$DATABASE", "YES", true,
				"ALTER DATABASE FORCE LOGGING;"),
		)
		p.Checks = append(p.Checks, oracleRedoThreadCheck(ctx, e))
		if e.PDB != "" {
			container, err := oracleContainerIdentifier(e.PDB)
			if err != nil {
				p.Checks = append(p.Checks, Check{Name: "PDB 切换", Detail: err.Error()})
				break
			}
			conn, err := db.Conn(ctx)
			if err == nil {
				_, err = conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+container)
				if err == nil && oracleDictionaryNeedsStandbyProof(task) {
					p.oracleReadOnlyStandby = oracleReadOnlyPhysicalStandby(ctx, conn, e.PDB)
				}
				conn.Close()
			}
			p.Checks = append(p.Checks, Check{Name: "PDB 切换", OK: err == nil, Detail: detailForCheck(err)})
		}
		p.Advice = append(p.Advice,
			"每张同步表与视图基表必须 ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
			"最小权限使用逐对象 SELECT 和直接 V_$ 视图授权；不要默认授予 SELECT ANY TABLE、FLASHBACK ANY TABLE、DBA 或 SYSDBA",
			"Flashback 权限是推荐项；oracle-flashback=auto 缺少权限时改读当前数据，追平后收敛，但追平前不对应检查点且初始全量不能续传",
			"归档日志保留必须覆盖全量、停机和恢复窗口；使用 Flashback 时还要保证实际 Undo 保留覆盖全量和同步延迟")
	}
	return p
}

// The capture account can see a different set of PDBs from the root session.
// Match the configured PDB and the current container on the switched connection.
func oracleReadOnlyPhysicalStandby(ctx context.Context, conn *sql.Conn, pdb string) bool {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var role, databaseMode, pdbMode string
	err := conn.QueryRowContext(ctx, `SELECT d.DATABASE_ROLE, d.OPEN_MODE, p.OPEN_MODE
  FROM V$DATABASE d CROSS JOIN V$PDBS p
 WHERE p.NAME = :1 AND p.CON_ID > 2
   AND p.NAME = SYS_CONTEXT('USERENV','CON_NAME')
   AND p.CON_ID = TO_NUMBER(SYS_CONTEXT('USERENV','CON_ID'))`, strings.ToUpper(pdb)).Scan(&role, &databaseMode, &pdbMode)
	return err == nil && role == "PHYSICAL STANDBY" && pdbMode == "READ ONLY" &&
		(databaseMode == "READ ONLY" || databaseMode == "READ ONLY WITH APPLY")
}

func oracleDatabaseSettingCheck(ctx context.Context, db *sql.DB, name, query, want string, warning bool, remediation string) Check {
	var got string
	err := db.QueryRowContext(ctx, query).Scan(&got)
	check := Check{Name: name, SQL: remediation}
	if err != nil {
		check.Detail = err.Error()
		if warning {
			check.OK, check.Level = true, CheckWarning
		}
		return check
	}
	if strings.EqualFold(strings.TrimSpace(got), want) {
		check.OK, check.Detail, check.SQL = true, got+"（符合要求）", ""
		return check
	}
	check.Detail = got + "（期望 " + want + "）"
	if warning {
		check.OK, check.Level = true, CheckWarning
		check.Detail += "；可启动，但 NOLOGGING 写入可能无法被增量捕获"
	}
	return check
}

func mysqlBinlogRowMetadataCheck(ctx context.Context, db *sql.DB, version string, failover bool) Check {
	var value string
	err := db.QueryRowContext(ctx, "SELECT @@GLOBAL.binlog_row_metadata").Scan(&value)
	return mysqlBinlogRowMetadataResult(version, failover, value, err)
}

func mysqlServerVersionCheck(ctx context.Context, db *sql.DB) (string, Check) {
	var version string
	if err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		return "", Check{Name: "MySQL 版本", Detail: err.Error()}
	}
	ok, detail := mysqlVersionResult(version, false)
	return version, Check{Name: "MySQL 版本", OK: ok, Detail: detail}
}

func mysqlVersionResult(version string, view bool) (bool, string) {
	lower := strings.ToLower(strings.TrimSpace(version))
	if strings.Contains(lower, "mariadb") {
		return false, version + "；当前引擎不支持 MariaDB binlog"
	}
	parts := strings.SplitN(lower, ".", 3)
	if len(parts) < 2 {
		return false, version + "；无法识别版本"
	}
	major, majorErr := strconv.Atoi(parts[0])
	minor, minorErr := strconv.Atoi(parts[1])
	patch := 0
	if len(parts) == 3 {
		digits := strings.TrimLeftFunc(parts[2], func(r rune) bool { return r < '0' || r > '9' })
		end := strings.IndexFunc(digits, func(r rune) bool { return r < '0' || r > '9' })
		if end >= 0 {
			digits = digits[:end]
		}
		patch, _ = strconv.Atoi(digits)
	}
	if majorErr != nil || minorErr != nil || !(major == 5 && minor == 7 || major >= 8) {
		return false, version + "；要求 MySQL 5.7 或 8.0+"
	}
	if view && major == 8 && minor == 0 && patch < 13 {
		return false, version + "；View 同步要求 MySQL 8.0.13+ 或 5.7"
	}
	return true, version + "；版本可用"
}

func mysqlBinlogRowValueOptionsCheck(ctx context.Context, db *sql.DB) Check {
	check := Check{Name: "binlog_row_value_options"}
	var value string
	err := db.QueryRowContext(ctx, "SELECT @@GLOBAL.binlog_row_value_options").Scan(&value)
	if err != nil {
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1193 {
			check.OK, check.Detail = true, "当前 MySQL 版本不提供该参数，无需配置"
			return check
		}
		check.Detail = err.Error()
		return check
	}
	check.OK = strings.TrimSpace(value) == ""
	if check.OK {
		check.Detail = "空（符合要求）"
	} else {
		check.Detail = value + "（期望为空）；部分 JSON 更新会缺少完整列值"
		check.SQL = "SET PERSIST binlog_row_value_options = '';"
	}
	return check
}

func mysqlServerIDCheck(ctx context.Context, db *sql.DB) Check {
	check := Check{Name: "MySQL 5.7 server_id"}
	var version string
	var serverID uint64
	if err := db.QueryRowContext(ctx, "SELECT VERSION(),@@GLOBAL.server_id").Scan(&version, &serverID); err != nil {
		check.Detail = err.Error()
		return check
	}
	parts := strings.SplitN(version, ".", 2)
	if len(parts) == 0 || parts[0] != "5" {
		check.OK, check.Detail = true, "非 MySQL 5.7，该项不适用"
		return check
	}
	check.OK = serverID != 0
	check.Detail = fmt.Sprintf("server_id=%d", serverID)
	if !check.OK {
		check.Detail += "；MySQL 5.7 需由 DBA 配置唯一非 0 值并重启"
	}
	return check
}

func postgresVersionCheck(ctx context.Context, db *sql.DB) Check {
	check := Check{Name: "PostgreSQL 版本"}
	var number int
	var version string
	if err := db.QueryRowContext(ctx, "SELECT current_setting('server_version_num')::int,current_setting('server_version')").Scan(&number, &version); err != nil {
		check.Detail = err.Error()
		return check
	}
	check.OK = number >= 100000
	check.Detail = version
	if !check.OK {
		check.Detail += "；要求 PostgreSQL 10 或更高版本"
	} else {
		check.Detail += "；版本可用"
	}
	return check
}

func mysqlBinlogRowMetadataResult(version string, failover bool, value string, err error) Check {
	check := Check{Name: "binlog_row_metadata"}
	if err != nil {
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1193 && strings.HasPrefix(version, "5.7.") {
			check.OK = !failover
			check.Detail = "MySQL 5.7 通过快照位点记录普通表结构，用于解析后续 binlog"
			if failover {
				check.Detail = "MySQL 5.7 不支持此任务配置的 GTID 主备续跑，需要支持 FULL 行元数据的源库"
			}
			return check
		}
		check.Detail = err.Error()
		return check
	}
	check.OK = strings.EqualFold(strings.TrimSpace(value), "FULL")
	check.Detail = value + "（期望 FULL）"
	if !check.OK {
		check.Detail += "；MySQL 8.0+ 增量捕获无法使用 MINIMAL 元数据"
		check.SQL = "SET PERSIST binlog_row_metadata = 'FULL';"
	}
	return check
}

func mssqlCaptureChecks(ctx context.Context, db *sql.DB, user string) []Check {
	checks := []Check{}
	var version, edition string
	var engineEdition int
	if err := db.QueryRowContext(ctx, `SELECT CONVERT(varchar(128),SERVERPROPERTY('ProductVersion')),CONVERT(varchar(128),SERVERPROPERTY('Edition')),CONVERT(int,SERVERPROPERTY('EngineEdition'))`).Scan(&version, &edition, &engineEdition); err != nil {
		checks = append(checks, Check{Name: "SQL Server 版本与版本类型", Detail: err.Error()})
	} else {
		ok, detail := mssqlCDCEditionResult(version, edition, engineEdition)
		checks = append(checks, Check{Name: "SQL Server 版本与版本类型", OK: ok, Detail: detail})
		if ok && mssqlCDCBefore2017CU4(version) {
			checks = append(checks, Check{Name: "SQL Server 2017 捕获作业补丁", OK: true, Level: CheckWarning,
				Detail: "此版本的捕获作业可能报错 217。请 DBA 核对 KB4073684 并评估安装包含 CU4 修复的累积更新。"})
		}
	}
	var cdcEnabled, sysadmin, dbOwner int
	if err := db.QueryRowContext(ctx, `SELECT CONVERT(int,is_cdc_enabled),ISNULL(IS_SRVROLEMEMBER('sysadmin'),0),ISNULL(IS_ROLEMEMBER('db_owner'),0) FROM sys.databases WHERE database_id=DB_ID()`).Scan(&cdcEnabled, &sysadmin, &dbOwner); err != nil {
		checks = append(checks, Check{Name: "数据库 CDC", Detail: err.Error()})
	} else {
		ok := cdcEnabled == 1 || sysadmin == 1
		detail := "已启用"
		enableSQL := ""
		if cdcEnabled != 1 && sysadmin == 1 {
			detail = "尚未启用；当前 sysadmin 账号可在启动时准备 CDC"
			enableSQL = "EXEC sys.sp_cdc_enable_db;"
		} else if cdcEnabled != 1 {
			detail = "尚未启用；请由 sysadmin 执行 EXEC sys.sp_cdc_enable_db"
			enableSQL = "EXEC sys.sp_cdc_enable_db;"
		}
		checks = append(checks, Check{Name: "数据库 CDC", OK: ok, Detail: detail, SQL: enableSQL})
		dbOwnerOK := dbOwner == 1 || sysadmin == 1
		dbOwnerSQL := ""
		if !dbOwnerOK {
			dbOwnerSQL = "EXEC sys.sp_addrolemember N'db_owner', N'" + strings.ReplaceAll(user, "'", "''") + "';"
		}
		checks = append(checks, Check{Name: "捕获账号 db_owner", OK: dbOwnerOK, Detail: map[bool]string{true: "权限可用；可由同步进程管理表级 CDC 捕获实例", false: "请在每个源数据库授予 db_owner"}[dbOwnerOK], SQL: dbOwnerSQL})
	}
	statePermission := mssqlAgentStatePermission(version)
	var viewState int
	permissionQuery := fmt.Sprintf("SELECT CONVERT(int,HAS_PERMS_BY_NAME(NULL,NULL,'%s'))", statePermission)
	if err := db.QueryRowContext(ctx, permissionQuery).Scan(&viewState); err == nil && viewState == 1 {
		var running, automatic int
		// servicename is localized (for example, SQL Server 代理 on Chinese
		// Windows). The executable name identifies Agent across locales.
		err = db.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(CASE WHEN startup_type=2 THEN 1 ELSE 0 END),0) FROM sys.dm_server_services WHERE LOWER(filename) LIKE '%sqlagent%' AND status_desc='Running'`).Scan(&running, &automatic)
		if err != nil {
			// SQL Server 2008 has no sys.dm_server_services. The service
			// control procedure is available to the sysadmin capture account.
			var state string
			if fallbackErr := db.QueryRowContext(ctx, `EXEC master.dbo.xp_servicecontrol N'QUERYSTATE', N'SQLSERVERAGENT'`).Scan(&state); fallbackErr == nil {
				running = 0
				if strings.EqualFold(strings.TrimSpace(strings.TrimSuffix(state, ".")), "Running") {
					running = 1
				}
				err = nil
			} else {
				checks = append(checks, Check{Name: "SQL Server Agent 状态", OK: true, Detail: "当前版本无法自动读取 Agent 服务状态；请确认 Agent 正在运行"})
			}
		}
		if err == nil {
			checks = append(checks, Check{Name: "SQL Server Agent", OK: running > 0, Detail: map[bool]string{true: "正在运行", false: "未检测到运行中的 SQL Server Agent"}[running > 0]})
			if running > 0 && automatic == 0 {
				checks = append(checks, Check{Name: "SQL Server Agent 自动启动", OK: true, Level: CheckWarning, Detail: "Agent 当前正在运行，但未检测到自动启动；请由管理员设置为自动启动"})
			}
		}
	} else {
		quotedUser := "[" + strings.ReplaceAll(user, "]", "]]") + "]"
		checks = append(checks, Check{
			Name: "SQL Server Agent 状态", OK: true, Level: CheckWarning,
			Detail: "账号无 " + statePermission + "；无法自动确认 Agent 是否运行并自动启动，请由管理员确认",
			SQL:    "GRANT " + statePermission + " TO " + quotedUser + ";",
		})
	}
	return checks
}

// KB4073684 is specific to the SQL Server 2017 capture job. CU4 is
// 14.0.3022.28. Do not infer the cause of other nesting-limit errors.
func mssqlCDCBefore2017CU4(version string) bool {
	parts := strings.Split(strings.TrimSpace(version), ".")
	if len(parts) != 4 || parts[0] != "14" || parts[1] != "0" {
		return false
	}
	build, err := strconv.ParseUint(parts[2], 10, 32)
	revision, revErr := strconv.ParseUint(parts[3], 10, 32)
	return err == nil && revErr == nil && build >= 1000 && (build < 3022 || (build == 3022 && revision < 28))
}

func mssqlCDCEditionResult(version, edition string, engineEdition int) (bool, string) {
	detail := strings.TrimSpace(version) + " · " + strings.TrimSpace(edition)
	parts := strings.Split(strings.TrimSpace(version), ".")
	major, build := 0, 0
	if len(parts) > 0 {
		major, _ = strconv.Atoi(parts[0])
	}
	if len(parts) > 2 {
		build, _ = strconv.Atoi(parts[2])
	}
	lowerEdition := strings.ToLower(edition)
	switch {
	case major > 0 && major < 10:
		return false, detail + "；要求 SQL Server 2008 或更高版本"
	case engineEdition == 4 || strings.Contains(lowerEdition, "express") || strings.Contains(lowerEdition, "localdb"):
		return false, detail + "；Express / LocalDB 不支持 CDC"
	case strings.Contains(lowerEdition, "standard") && (major < 13 || major == 13 && build < 4001):
		return false, detail + "；Standard Edition 需要 SQL Server 2016 SP1（13.0.4001）或更高版本"
	case strings.Contains(lowerEdition, "web") && !(major == 13 && build >= 4001):
		return false, detail + "；该 Web Edition 版本不支持 CDC"
	default:
		return true, detail + "；版本类型支持 CDC"
	}
}

func mssqlAgentStatePermission(version string) string {
	major, _ := strconv.Atoi(strings.SplitN(strings.TrimSpace(version), ".", 2)[0])
	if major >= 16 {
		return "VIEW SERVER SECURITY STATE"
	}
	return "VIEW SERVER STATE"
}

func mysqlCapturePrivilegeCheck(ctx context.Context, db *sql.DB, requireShowView bool) Check {
	check := Check{Name: "MySQL 捕获账号权限"}
	rows, err := db.QueryContext(ctx, "SHOW GRANTS FOR CURRENT_USER()")
	if err != nil {
		check.Detail = err.Error()
		return check
	}
	defer rows.Close()
	grants := []string{}
	for rows.Next() {
		var grant string
		if err := rows.Scan(&grant); err != nil {
			check.Detail = err.Error()
			return check
		}
		grants = append(grants, grant)
	}
	if err := rows.Err(); err != nil {
		check.Detail = err.Error()
		return check
	}
	missing := mysqlPrivilegeIssues(grants, requireShowView)
	if len(missing) > 0 {
		check.Detail = "缺少 " + strings.Join(missing, "、")
		return check
	}
	check.OK, check.Detail = true, "对象读取、复制状态和快照表锁权限可用"
	if requireShowView {
		check.Detail = "对象读取、视图定义、复制状态和快照表锁权限可用"
	}
	return check
}

func mysqlPrivilegeIssues(grants []string, requireShowView bool) []string {
	all := strings.ToUpper(strings.Join(grants, "\n"))
	globalAll := strings.Contains(all, "GRANT ALL PRIVILEGES ON *.*")
	objectAll := globalAll || strings.Contains(all, "GRANT ALL PRIVILEGES ON `")
	requirements := []struct {
		name string
		ok   bool
	}{
		{"SELECT", objectAll || strings.Contains(all, "GRANT SELECT")},
		{"REPLICATION SLAVE/REPLICA", globalAll || strings.Contains(all, "REPLICATION SLAVE") || strings.Contains(all, "REPLICATION REPLICA")},
		{"REPLICATION CLIENT", globalAll || strings.Contains(all, "REPLICATION CLIENT")},
		{"LOCK TABLES", objectAll || strings.Contains(all, "LOCK TABLES")},
	}
	if requireShowView {
		requirements = append(requirements, struct {
			name string
			ok   bool
		}{"SHOW VIEW", objectAll || strings.Contains(all, "SHOW VIEW")})
	}
	var missing []string
	for _, requirement := range requirements {
		if !requirement.ok {
			missing = append(missing, requirement.name)
		}
	}
	return missing
}

func postgresReplicationCapacityChecks(ctx context.Context, db *sql.DB) []Check {
	return []Check{
		postgresReplicationCapacityCheck(ctx, db, "PostgreSQL replication slot 余量", "max_replication_slots", "SELECT COUNT(*) FROM pg_replication_slots"),
		postgresReplicationCapacityCheck(ctx, db, "PostgreSQL WAL sender 余量", "max_wal_senders", "SELECT COUNT(*) FROM pg_stat_replication"),
	}
}

func postgresReplicationCapacityCheck(ctx context.Context, db *sql.DB, name, setting, usedQuery string) Check {
	check := Check{Name: name}
	var maximum, used int
	if err := db.QueryRowContext(ctx, "SELECT current_setting($1)::int", setting).Scan(&maximum); err != nil {
		check.Detail = err.Error()
		return check
	}
	if err := db.QueryRowContext(ctx, usedQuery).Scan(&used); err != nil {
		check.Detail = err.Error()
		return check
	}
	if maximum-used <= 0 {
		check.OK, check.Level = true, CheckWarning
		check.Detail = fmt.Sprintf("已用 %d / 上限 %d，当前无新建余量；任务预检会再判断是否可复用本任务的既有复制槽", used, maximum)
		return check
	}
	check.OK, check.Detail = true, fmt.Sprintf("已用 %d / 上限 %d，可用 %d", used, maximum, maximum-used)
	return check
}

func oracleContainerIdentifier(pdb string) (string, error) {
	if !safeName.MatchString(pdb) {
		return "", errors.New("invalid Oracle PDB identifier")
	}
	return `"` + strings.ToUpper(pdb) + `"`, nil
}

func detailForCheck(err error) string {
	if err != nil {
		return err.Error()
	}
	return "切换成功"
}

type Checkpoint struct {
	nativeFrontier *NativeFrontier
	Source             string   `json:"source,omitempty"`
	ApplierName        string   `json:"applier_name,omitempty"`
	Kind               string   `json:"kind"`
	PositionFile       string   `json:"position_file"`
	PositionOffset     uint64   `json:"position_offset"`
	CommitSeq          uint64   `json:"commit_seq"`
	SourceCommitTime   string   `json:"source_commit_time,omitempty"`
	SourcePositionTime string   `json:"source_position_time,omitempty"`
	SyncLagSeconds     *float64 `json:"sync_lag_seconds,omitempty"`
	UpdatedAt          string   `json:"updated_at"`
}

func checkpointTableSQL(t Task, tableName string) string {
	schema := targetCheckpointSchema(t)
	if targetEngine(t) == "oracle" {
		// The Oracle engine quotes its internal table names in lowercase.
		return quoteTargetIdentifier(schema, `"`) + "." + quoteTargetIdentifier(tableName, `"`)
	}
	return targetTableSQL(t, schema, tableName)
}

func checkpointRowSQL(t Task, includeSourceCommitTime bool) string {
	table := checkpointTableSQL(t, "external_source_checkpoint")
	fields := "position_file,position_offset,commit_seq"
	if targetEngine(t) == "oracle" {
		fields = "position_file,TO_CHAR(position_offset),TO_CHAR(commit_seq)"
	}
	if includeSourceCommitTime {
		fields += ",source_commit_time"
	}
	return "SELECT " + fields + ",updated_at FROM " + table + " WHERE applier_name=" + targetParameter(t, 1)
}

// Checkpoints live outside the business schema, which auto-create tasks may
// still need to create. Do not select that schema during the SQL handshake.
func openCheckpointTarget(ctx context.Context, t Task, password string) (*sql.DB, error) {
	if targetEngine(t) == "mysql" || targetEngine(t) == "tidb" {
		t.Target.Database = ""
	}
	return openTaskTarget(ctx, t, password)
}

func checkpoints(ctx context.Context, t Task, password string, nativeState ...string) ([]Checkpoint, error) {
	if nativeTiDBTask(t) {
		return tiDBCheckpoints(ctx, t, nativeState...)
	}
	return externalCheckpoints(ctx, t, password, false)
}

func externalCheckpoints(ctx context.Context, t Task, password string, verifySource bool) ([]Checkpoint, error) {
	db, err := openCheckpointTarget(ctx, t, password)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var out []Checkpoint
	for _, kind := range kinds(t) {
		if t.ObjectFailurePolicy == "isolate" {
			prefix := t.ID + "_" + kind + ".oi."
			rows, err := db.QueryContext(ctx, `SELECT applier_name,position_file,position_offset,commit_seq,source_commit_time,updated_at FROM tidb_cdc.external_source_checkpoint WHERE LEFT(applier_name, ?) = ? AND source_id = ? ORDER BY applier_name`, len(prefix), prefix, t.Engine+":"+t.ID+":"+kind)
			if err != nil {
				return out, err
			}
			for rows.Next() {
				var c Checkpoint
				var commit sql.NullString
				var updated time.Time
				if err := rows.Scan(&c.ApplierName, &c.PositionFile, &c.PositionOffset, &c.CommitSeq, &commit, &updated); err != nil {
					rows.Close()
					return out, err
				}
				c.Kind, c.SourceCommitTime, c.UpdatedAt = kind, commit.String, updated.UTC().Format(time.RFC3339)
				c.SyncLagSeconds = checkpointSyncLag(c.SourceCommitTime, sourceCommitTimeZone(t.Engine), updated)
				out = append(out, c)
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return out, err
			}
			continue
		}
		var c Checkpoint
		var positionFile, sourceCommitTime sql.NullString
		var updated time.Time
		query := func(withCommit bool) *sql.Row {
			statement := checkpointRowSQL(t, withCommit)
			args := []any{t.ID + "_" + kind}
			if verifySource {
				statement += " AND source_id=" + targetParameter(t, 2)
				args = append(args, t.Engine+":"+t.ID+":"+kind)
			}
			return db.QueryRowContext(ctx, statement, args...)
		}
		err := query(true).Scan(&positionFile, &c.PositionOffset, &c.CommitSeq, &sourceCommitTime, &updated)
		if mysqlErr, ok := err.(*mysql.MySQLError); ok && mysqlErr.Number == 1054 {
			// Checkpoints written by an older TiCDC do not include source commit
			// time. Keep process/checkpoint monitoring available during rolling
			// upgrades and report transaction lag as unavailable.
			err = query(false).Scan(&positionFile, &c.PositionOffset, &c.CommitSeq, &updated)
		}
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return out, err
		}
		c.Kind = kind
		c.PositionFile = positionFile.String
		c.SourceCommitTime = sourceCommitTime.String
		c.UpdatedAt = updated.UTC().Format(time.RFC3339)
		c.SyncLagSeconds = checkpointSyncLag(c.SourceCommitTime, sourceCommitTimeZone(t.Engine), updated)
		out = append(out, c)
	}
	return out, nil
}

// The downstream is known after resolving a task's target.
func usesMySQLCheckpointTable(t Task) bool {
	return !nativeTiDBTask(t) && (targetEngine(t) == "mysql" || targetEngine(t) == "tidb")
}

func initializeTaskCheckpoint(ctx context.Context, t Task, password string) error {
	if !usesMySQLCheckpointTable(t) {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, err := openCheckpointTarget(ctx, t, password)
	if err == nil {
		defer db.Close()
		err = ensureMySQLCheckpointTable(ctx, db, t.LastStartedAt == "")
	}
	if err != nil {
		return fmt.Errorf("初始化目标检查点表失败: %w", redactDBError(err, password))
	}
	return nil
}

func ensureMySQLCheckpointTable(ctx context.Context, db *sql.DB, allowCreate bool) error {
	// Existing installations can run with DML-only grants. Never recreate a
	// previously started task's missing recovery state during resume.
	rows, err := db.QueryContext(ctx, "SELECT 1 FROM tidb_cdc.external_source_checkpoint LIMIT 0")
	if err == nil {
		return rows.Close()
	}
	var missing *mysql.MySQLError
	if !allowCreate || !errors.As(err, &missing) || (missing.Number != 1146 && missing.Number != 1049) {
		return err
	}
	if _, err := db.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS tidb_cdc"); err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS tidb_cdc.external_source_checkpoint (
  applier_name VARCHAR(128) NOT NULL PRIMARY KEY COMMENT 'Unique replication applier',
  source_id VARCHAR(255) NOT NULL COMMENT 'Source bound to this recovery position',
  position_file VARCHAR(255) NOT NULL COMMENT 'Source log file or snapshot cursor',
  position_offset BIGINT UNSIGNED NOT NULL COMMENT 'Offset within the source position',
  commit_seq BIGINT UNSIGNED NOT NULL COMMENT 'Monotonic committed transaction sequence',
  source_commit_id VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'Source transaction identifier',
  source_commit_time VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'Source transaction commit time',
  updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6) COMMENT 'Last durable checkpoint update'
) COMMENT='Recovery positions committed by external source appliers'`)
	return err
}

func (c *Controller) readMonitoringCheckpoints(ctx context.Context, t Task, password string) ([]Checkpoint, error) {
	result, err := checkpoints(ctx, t, password, c.store.path(t.ID, "tidb-native.json"))
	if t.parentID != "" && len(t.Objects) == 1 {
		for i := range result {
			result[i].Source = t.Objects[0].Source
		}
	}
	if t.Engine == "oracle" {
		c.fillOraclePositionTimes(ctx, t, result)
	}
	return result, checkpointMonitoringError(t, err)
}

// The external-source engine initializes its checkpoint table on first start.
func checkpointMonitoringError(t Task, err error) error {
	if !nativeTiDBTask(t) && t.State == "stopped" && t.LastStartedAt == "" && targetTableMissing(t, err) {
		return nil
	}
	return err
}

// persistedTaskCheckpoints probes both possible applier names. Object editing
// must also detect a checkpoint for a kind that the proposed mapping removes.
func persistedTaskCheckpoints(ctx context.Context, t Task, password string) ([]Checkpoint, error) {
	probe := t
	probe.Objects = []Object{{Kind: "table"}, {Kind: "view"}}
	result, err := checkpoints(ctx, probe, password)
	if targetTableMissing(t, err) {
		return nil, nil
	}
	return result, err
}

func targetTableMissing(t Task, err error) bool {
	if err == nil {
		return false
	}
	switch targetEngine(t) {
	case "oracle":
		return strings.Contains(err.Error(), "ORA-00942:")
	case "postgres":
		var pgErr *pq.Error
		return errors.As(err, &pgErr) && pgErr.Code == "42P01"
	case "mssql":
		var sqlServerErr mssql.Error
		return errors.As(err, &sqlServerErr) && sqlServerErr.Number == 208
	}
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1146
}

// checkpointSyncLag measures how long a source transaction took to reach a
// durable TiDB checkpoint. It deliberately compares two fixed timestamps, so
// an idle source does not look increasingly delayed. A source commit time
// without a zone is read in zone (sourceCommitTimeZone).
func checkpointSyncLag(sourceCommitTime string, zone *time.Location, checkpointUpdatedAt time.Time) *float64 {
	sourceCommittedAt, ok := parseSourceCommitTime(sourceCommitTime, zone)
	if !ok {
		return nil
	}
	lag := nonNegative(checkpointUpdatedAt.Sub(sourceCommittedAt).Seconds())
	return &lag
}

// sourceCommitTimeZone is the zone of the commit times a source engine
// writes to its checkpoint: MySQL binlog and PostgreSQL commit times are
// written in UTC, while Oracle (LogMiner), SQL Server and Dameng write the
// wall clock of the source, taken to be the zone of this server.
func sourceCommitTimeZone(engine string) *time.Location {
	switch engine {
	case "mysql", "postgres":
		return time.UTC
	default:
		return time.Local
	}
}

func parseSourceCommitTime(value string, zone *time.Location) (time.Time, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, false
	}
	// the layouts take an optional fraction of a second
	for _, layout := range []string{
		"2006-01-02 15:04:05",
		"2006-01-02:15:04:05",
		time.RFC3339Nano,
	} {
		if parsed, err := time.ParseInLocation(layout, value, zone); err == nil {
			return parsed, true
		}
	}
	return time.Time{}, false
}
