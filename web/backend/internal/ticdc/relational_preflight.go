// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

type sourceRelation struct {
	schema string
	name   string
}

func (r sourceRelation) label() string { return r.schema + "." + r.name }

func relationFromObject(task Task, object Object) (sourceRelation, error) {
	parts := strings.Split(object.Source, ".")
	if task.Engine == "mysql" || task.Engine == "mssql" || task.Engine == "tidb" {
		if len(parts) != 2 {
			return sourceRelation{}, fmt.Errorf("%s 对象 %q 必须是 SCHEMA.OBJECT", engineLabel(task.Engine), object.Source)
		}
		return sourceRelation{schema: parts[0], name: parts[1]}, nil
	}
	if task.Engine == "postgres" {
		if len(parts) != 3 || !strings.EqualFold(parts[0], task.Source.Database) {
			return sourceRelation{}, fmt.Errorf("PostgreSQL 对象 %q 的数据库必须与连接数据库 %q 一致", object.Source, task.Source.Database)
		}
		return sourceRelation{schema: parts[1], name: parts[2]}, nil
	}
	return sourceRelation{}, fmt.Errorf("不支持的关系型源库 %q", task.Engine)
}

func (r sourceRelation) quoted(engine string) string {
	if engine == "mysql" || engine == "tidb" {
		return "`" + r.schema + "`.`" + r.name + "`"
	}
	if engine == "mssql" {
		return "[" + r.schema + "].[" + r.name + "]"
	}
	return `"` + r.schema + `"."` + r.name + `"`
}

func relationalObjectChecks(ctx context.Context, task Task, source Endpoint) []Check {
	db, err := openDB(ctx, task.Engine, source)
	if err != nil {
		return []Check{{Name: engineLabel(task.Engine) + " 对象连接", Detail: redactDBError(err, source.Password).Error()}}
	}
	defer db.Close()
	checks := []Check{}
	if task.Engine == "postgres" {
		checks = append(checks, postgresTaskReplicationCapacityChecks(ctx, db, task)...)
	}
	if task.Engine == "mssql" && taskHasRowKeyTable(task) {
		checks = append(checks, mssqlRowKeyGateChecks(ctx, db, watermarkHandoff(task))...)
	}
	checkedTables := map[sourceRelation]bool{}
	for _, object := range task.Objects {
		relation, err := relationFromObject(task, object)
		if err != nil {
			checks = append(checks, Check{Name: object.Source, Detail: err.Error()})
			continue
		}
		checks = append(checks, relationalKindCheck(ctx, db, task, relation, object.Kind))
		checks = append(checks, relationalReadableCheck(ctx, db, task.Engine, relation, object.Kind))
		checks = append(checks, relationalColumnsCheck(ctx, db, task.Engine, relation, object))
		checks = appendRelationalTableCheck(ctx, db, checks, checkedTables, task.Engine, relation, object.Key)
	}
	return checks
}

func postgresCaptureName(taskID, kind string) string {
	var name strings.Builder
	name.WriteString("ticdc_")
	for _, r := range strings.ToLower(taskID + "_" + kind) {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			name.WriteRune(r)
		} else {
			name.WriteByte('_')
		}
	}
	value := name.String()
	if len(value) > 63 {
		value = value[:63]
	}
	return value
}

func postgresTableStreaming(positions []Checkpoint) bool {
	found := false
	for _, ck := range positions {
		if ck.Kind == "table" {
			if ck.PositionFile != "lsn" || ck.PositionOffset == 0 {
				return false
			}
			found = true
		}
	}
	return found
}

func postgresTaskReplicationCapacityChecks(ctx context.Context, db *sql.DB, task Task) []Check {
	required, temporary := len(kinds(task)), ""
	// ExportSnapshot overlaps the permanent slot even for ordinary CE
	// tables. A durable streaming LSN skips this step on resume.
	if task.Incremental == nil && !task.pgStreaming && (taskHasRowKeyTable(task) || CommunityEdition && hasTableStream(task)) {
		required, temporary = required+1, "（含一致性快照所需的 1 个临时槽）"
	}
	expected := map[string]bool{}
	for _, kind := range kinds(task) {
		if task.Incremental != nil {
			expected[task.Incremental.Slot] = true
		} else {
			expected[postgresCaptureName(task.ID, kind)] = true
		}
	}
	slotCheck := Check{Name: "PostgreSQL 任务 replication slot 容量"}
	var maximum int
	if err := db.QueryRowContext(ctx, "SELECT current_setting('max_replication_slots')::int").Scan(&maximum); err != nil {
		slotCheck.Detail = err.Error()
	} else {
		rows, err := db.QueryContext(ctx, "SELECT slot_name FROM pg_replication_slots")
		if err != nil {
			slotCheck.Detail = err.Error()
		} else {
			unrelated := 0
			for rows.Next() {
				var name string
				if err := rows.Scan(&name); err != nil {
					slotCheck.Detail = err.Error()
					break
				}
				if !expected[name] {
					unrelated++
				}
			}
			if slotCheck.Detail == "" {
				if err := rows.Err(); err != nil {
					slotCheck.Detail = err.Error()
				} else if maximum-unrelated < required {
					slotCheck.Detail = fmt.Sprintf("上限 %d，其他任务已占 %d，当前任务需要 %d 个复制槽%s，容量不足", maximum, unrelated, required, temporary)
				} else {
					slotCheck.OK, slotCheck.Detail = true, fmt.Sprintf("上限 %d，其他任务已占 %d，可容纳当前 %d 个复制槽%s（已有同名槽可复用）", maximum, unrelated, required, temporary)
				}
			}
			rows.Close()
		}
	}
	senderCheck := Check{Name: "PostgreSQL 任务 WAL sender 容量"}
	var used int
	if err := db.QueryRowContext(ctx, "SELECT current_setting('max_wal_senders')::int,(SELECT COUNT(*) FROM pg_stat_replication)").Scan(&maximum, &used); err != nil {
		senderCheck.Detail = err.Error()
	} else if maximum-used < required {
		senderCheck.Detail = fmt.Sprintf("已用 %d / 上限 %d，当前任务需要 %d 个 WAL sender", used, maximum, required)
	} else {
		senderCheck.OK, senderCheck.Detail = true, fmt.Sprintf("已用 %d / 上限 %d，当前任务需要 %d 个", used, maximum, required)
	}
	return []Check{slotCheck, senderCheck}
}

func relationalKindCheck(ctx context.Context, db *sql.DB, task Task, relation sourceRelation, want string) Check {
	check := Check{Name: relation.label() + " 对象类型"}
	engine := task.Engine
	var got string
	var err error
	if engine == "mysql" || engine == "tidb" {
		var storage string
		err = db.QueryRowContext(ctx, `SELECT TABLE_TYPE, COALESCE(ENGINE,'') FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?`, relation.schema, relation.name).Scan(&got, &storage)
		if want == "table" && strings.EqualFold(got, "BASE TABLE") {
			if err == nil && engine == "mysql" && (CommunityEdition || task.MySQLFailoverServerUUIDs != "") && !strings.EqualFold(storage, "InnoDB") {
				check.Detail = fmt.Sprintf("一致性快照要求 InnoDB，当前存储引擎为 %s", storage)
				return check
			}
			check.OK = err == nil
		}
	} else if engine == "mssql" {
		err = db.QueryRowContext(ctx, `SELECT type FROM sys.objects WHERE schema_id=SCHEMA_ID(@p1) AND name=@p2 AND type IN ('U','V')`, relation.schema, relation.name).Scan(&got)
		got = strings.TrimSpace(got)
		if want == "table" && got == "U" {
			check.OK = err == nil
		}
	} else {
		err = db.QueryRowContext(ctx, `SELECT c.relkind::text FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2`, relation.schema, relation.name).Scan(&got)
		if want == "table" && (got == "r" || got == "p") {
			check.OK = err == nil
		}
	}
	if err != nil {
		check.Detail = "对象不存在或目录不可见: " + err.Error()
	} else if !check.OK {
		check.Detail = fmt.Sprintf("实际类型 %s，与任务声明的 %s 不一致", got, want)
	} else {
		check.Detail = "类型匹配"
	}
	return check
}

func relationalReadableCheck(ctx context.Context, db *sql.DB, engine string, relation sourceRelation, kind string) Check {
	check := Check{Name: relation.label() + " " + kind + " 可读"}
	rows, err := db.QueryContext(ctx, "SELECT 1 FROM "+relation.quoted(engine)+" WHERE 1=0")
	if err != nil {
		check.Detail = "对象不可读或不存在: " + err.Error()
		return check
	}
	defer rows.Close()
	if err := rows.Err(); err != nil {
		check.Detail = err.Error()
		return check
	}
	check.OK, check.Detail = true, "可读"
	return check
}

func relationalColumnsCheck(ctx context.Context, db *sql.DB, engine string, relation sourceRelation, object Object) Check {
	check := Check{Name: relation.label() + " 列与映射"}
	var rows *sql.Rows
	var err error
	if engine == "mysql" || engine == "tidb" {
		rows, err = db.QueryContext(ctx, `SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=?`, relation.schema, relation.name)
	} else if engine == "mssql" {
		rows, err = db.QueryContext(ctx, `SELECT c.name FROM sys.columns c JOIN sys.objects o ON o.object_id=c.object_id WHERE o.schema_id=SCHEMA_ID(@p1) AND o.name=@p2 ORDER BY c.column_id`, relation.schema, relation.name)
	} else {
		rows, err = db.QueryContext(ctx, `SELECT column_name FROM information_schema.columns WHERE table_schema=$1 AND table_name=$2`, relation.schema, relation.name)
	}
	if err != nil {
		check.Detail = err.Error()
		return check
	}
	defer rows.Close()
	available := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			check.Detail = err.Error()
			return check
		}
		available[strings.ToUpper(name)] = true
	}
	if err := rows.Err(); err != nil {
		check.Detail = err.Error()
		return check
	}
	if len(available) == 0 {
		check.Detail = "未发现列；对象不存在或目录不可见"
		return check
	}
	var wanted []string
	if !objectRowKey(object) {
		// the row key is no source column
		wanted = append(wanted, object.Key...)
	}
	for name := range object.Columns {
		wanted = append(wanted, name)
	}
	wanted = append(wanted, object.IgnoreColumns...)
	for name := range object.ColumnTypes {
		wanted = append(wanted, name)
	}
	for _, name := range wanted {
		if !available[strings.ToUpper(name)] {
			check.Detail = "任务引用的列不存在: " + name
			return check
		}
	}
	check.OK, check.Detail = true, fmt.Sprintf("%d 列可见，任务映射列均存在", len(available))
	return check
}

func appendRelationalTableCheck(ctx context.Context, db *sql.DB, checks []Check, done map[sourceRelation]bool, engine string, table sourceRelation, configuredKey []string) []Check {
	if done[table] {
		return checks
	}
	if engine != "postgres" && keyIsRowKey(configuredKey) {
		// not done: as the base table of a View it still needs a key; a
		// PostgreSQL table still needs REPLICA IDENTITY FULL
		return append(checks, Check{Name: table.label() + " 行定位键", OK: true,
			Detail: "按整行内容生成行键 " + rowKeyColumn + "，不需要源表主键；删除和更新按整行前镜像定位"})
	}
	done[table] = true
	if engine == "mysql" || engine == "tidb" {
		return append(checks, mysqlTableKeyCheck(ctx, db, table))
	}
	if engine == "mssql" {
		return append(checks, mssqlTableKeyCheck(ctx, db, table, configuredKey))
	}
	return append(checks, postgresReplicaIdentityChecks(ctx, db, table)...)
}

func mssqlTableKeyCheck(ctx context.Context, db *sql.DB, table sourceRelation, configuredKey []string) Check {
	check := Check{Name: table.label() + " 行定位键"}
	if len(configuredKey) > 0 {
		check.OK = true
		check.Detail = "任务已配置键列: " + strings.Join(configuredKey, ", ")
		return check
	}
	var count int
	err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sys.indexes i WHERE i.object_id=OBJECT_ID(@p1) AND i.is_primary_key=1`, table.label()).Scan(&count)
	if err != nil {
		check.Detail = err.Error()
	} else if count == 0 {
		check.Detail = "未发现主键；表可在对象配置中填写稳定唯一键，视图基表必须建立主键"
	} else {
		check.OK, check.Detail = true, "主键可用"
	}
	return check
}

// mssqlRowKeyGateChecks checks that a SQL Server database allows snapshot
// isolation, which gates the copy of each table keyed by row hash: without
// it the engine copies such a table as the others, and the changes the
// capture gives during the copy may be copied twice. A hand-over repairs such
// a table in a snapshot as of the point the capture starts from, and cannot
// without it. An account that cannot read sys.databases skips the check.
func mssqlRowKeyGateChecks(ctx context.Context, db *sql.DB, handoff bool) []Check {
	var (
		database string
		state    int
	)
	if err := db.QueryRowContext(ctx, "SELECT DB_NAME(), snapshot_isolation_state FROM sys.databases WHERE name = DB_NAME()").Scan(&database, &state); err != nil {
		return nil
	}
	return []Check{mssqlRowKeyGateResult(database, state, handoff)}
}

func mssqlRowKeyGateResult(database string, state int, handoff bool) Check {
	check := Check{Name: "SQL Server 行键表全量闸门", OK: true}
	if state == 1 {
		check.Detail = "ALLOW_SNAPSHOT_ISOLATION 已开启；按整行行键同步的表在快照事务中全量复制，复制期间的变更不会重复"
		return check
	}
	if handoff {
		check.OK = false
		check.Detail = "ALLOW_SNAPSHOT_ISOLATION 未开启；交接给 CDC 时要在快照事务中按日志起点比对修复按整行行键同步的表，未开启不能交接"
		check.SQL = "ALTER DATABASE [" + strings.ReplaceAll(database, "]", "]]") + "] SET ALLOW_SNAPSHOT_ISOLATION ON;"
		return check
	}
	check.Level = CheckWarning
	check.Detail = "ALLOW_SNAPSHOT_ISOLATION 未开启；可启动，但按整行行键同步的表全量复制期间发生的变更可能重复写入目标（无唯一键，无法去重）。" +
		"建议开启后再启动；已同步的任务开启后重新全量同步，或运行数据校验并修复"
	check.SQL = "ALTER DATABASE [" + strings.ReplaceAll(database, "]", "]]") + "] SET ALLOW_SNAPSHOT_ISOLATION ON;"
	return check
}

func mysqlTableKeyCheck(ctx context.Context, db *sql.DB, table sourceRelation) Check {
	check := Check{Name: table.label() + " 非空唯一键"}
	var count int
	err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM (
SELECT s.INDEX_NAME
FROM information_schema.STATISTICS s
JOIN information_schema.COLUMNS c ON c.TABLE_SCHEMA=s.TABLE_SCHEMA AND c.TABLE_NAME=s.TABLE_NAME AND c.COLUMN_NAME=s.COLUMN_NAME
WHERE s.TABLE_SCHEMA=? AND s.TABLE_NAME=? AND s.NON_UNIQUE=0
GROUP BY s.INDEX_NAME
HAVING SUM(CASE WHEN c.IS_NULLABLE='YES' THEN 1 ELSE 0 END)=0
) AS usable_keys`, table.schema, table.name).Scan(&count)
	if err != nil {
		check.Detail = err.Error()
	} else if count == 0 {
		check.Detail = "未发现主键或全部列非空的唯一键，无法稳定定位 UPDATE/DELETE 行"
	} else {
		check.OK, check.Detail = true, fmt.Sprintf("发现 %d 个可用键", count)
	}
	return check
}

func postgresReplicaIdentityChecks(ctx context.Context, db *sql.DB, table sourceRelation) []Check {
	type relationIdentity struct {
		schema, name, kind, identity string
		depth                        int
		partition                    bool
	}
	check := Check{Name: table.label() + " REPLICA IDENTITY"}
	rows, err := db.QueryContext(ctx, `WITH RECURSIVE tree AS (
  SELECT c.oid,c.relkind,c.relreplident,c.relispartition,n.nspname,c.relname,0 AS depth
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
   WHERE n.nspname=$1 AND c.relname=$2 AND c.relkind IN ('r','p')
  UNION ALL
  SELECT child.oid,child.relkind,child.relreplident,child.relispartition,n.nspname,child.relname,parent.depth+1
    FROM tree parent JOIN pg_inherits i ON i.inhparent=parent.oid
    JOIN pg_class child ON child.oid=i.inhrelid JOIN pg_namespace n ON n.oid=child.relnamespace
)
SELECT nspname,relname,relkind::text,relreplident::text,depth,relispartition FROM tree ORDER BY depth,nspname,relname`, table.schema, table.name)
	if err != nil {
		check.Detail = err.Error()
		return []Check{check}
	}
	defer rows.Close()
	var relations []relationIdentity
	for rows.Next() {
		var relation relationIdentity
		if err := rows.Scan(&relation.schema, &relation.name, &relation.kind, &relation.identity, &relation.depth, &relation.partition); err != nil {
			check.Detail = err.Error()
			return []Check{check}
		}
		relations = append(relations, relation)
	}
	if err := rows.Err(); err != nil {
		check.Detail = err.Error()
		return []Check{check}
	}
	if len(relations) == 0 {
		check.Detail = "表不存在或目录不可见"
		return []Check{check}
	}
	if relations[0].partition {
		return []Check{{Name: table.label() + " 分区映射", Detail: "当前对象是子分区；请映射它的分区根表"}}
	}
	partitioned := relations[0].kind == "p"
	var prefix []Check
	if partitioned {
		var version int
		versionCheck := Check{Name: table.label() + " 分区表版本"}
		if err := db.QueryRowContext(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil {
			versionCheck.Detail = err.Error()
		} else if version < 130000 {
			versionCheck.Detail = fmt.Sprintf("PostgreSQL %d.%d 不支持按分区根发布；分区表同步要求 13+", version/10000, version%10000)
		} else {
			versionCheck.OK, versionCheck.Detail = true, "PostgreSQL 13+ 可使用 publish_via_partition_root"
		}
		prefix = append(prefix, versionCheck)
		if !versionCheck.OK {
			return prefix
		}
		check.Detail = fmt.Sprintf("父表与 %d 个子分区均为 FULL", len(relations)-1)
	}
	var missing []string
	var sqls []string
	for _, relation := range relations {
		if relation.identity == "f" {
			continue
		}
		name := sourceRelation{schema: relation.schema, name: relation.name}
		missing = append(missing, name.label())
		sqls = append(sqls, "ALTER TABLE "+name.quoted("postgres")+" REPLICA IDENTITY FULL;")
	}
	if len(missing) > 0 {
		check.Detail = "以下表不是 FULL: " + strings.Join(missing, "、")
		check.SQL = strings.Join(sqls, "\n")
	} else {
		check.OK = true
		if !partitioned {
			check.Detail = "FULL"
		}
	}
	return append(prefix, check)
}
