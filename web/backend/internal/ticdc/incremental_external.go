// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	incrementalSlot   = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)
	incrementalBinlog = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,254}:[0-9]+$`)
	incrementalMSSQL  = regexp.MustCompile(`^[0-9a-f]{20}$`)
	incrementalPG     = regexp.MustCompile(`^[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}$`)
)

func nativeExternalPosition(engine, value string) (string, error) {
	switch engine {
	case "oracle":
		v, err := strconv.ParseUint(value, 10, 48)
		if err != nil || v == 0 {
			return "", errors.New("Oracle SCN 须为正十进制整数，最大 281474976710655")
		}
		return strconv.FormatUint(v, 10), nil
	case "mysql":
		file, offset, _ := strings.Cut(value, ":")
		v, err := strconv.ParseUint(offset, 10, 32)
		if !incrementalBinlog.MatchString(value) || err != nil || v < 4 {
			return "", errors.New("MySQL 位点须为 binlog 文件名:偏移量，偏移量至少为 4")
		}
		return file + ":" + strconv.FormatUint(v, 10), nil
	case "mssql":
		value = strings.TrimPrefix(strings.ToLower(value), "0x")
		if !incrementalMSSQL.MatchString(value) || value == "00000000000000000000" {
			return "", errors.New("SQL Server LSN 须为非零的 20 位十六进制数")
		}
		return value, nil
	case "postgres":
		lsn, err := parseIncrementalLSN(value)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%X/%X", lsn>>32, uint32(lsn)), nil
	default:
		return "", errors.New("该源库不支持仅增量同步")
	}
}

func parseIncrementalLSN(value string) (uint64, error) {
	hi, lo, _ := strings.Cut(value, "/")
	a, _ := strconv.ParseUint(hi, 16, 32)
	b, _ := strconv.ParseUint(lo, 16, 32)
	if !incrementalPG.MatchString(value) || a|b == 0 {
		return 0, errors.New("PostgreSQL LSN 须为非零的十六进制 X/Y")
	}
	return a<<32 | b, nil
}

func validateExternalStart(t Task) error {
	i := t.Incremental
	if i == nil {
		return errors.New("缺少增量配置")
	}
	if t.Engine == "postgres" {
		if !incrementalSlot.MatchString(i.Slot) {
			return errors.New("PostgreSQL 仅增量需要预建专用 pgoutput 逻辑复制槽，名称使用小写字母、数字和下划线")
		}
	} else if i.Slot != "" {
		return errors.New("只有 PostgreSQL 使用复制槽")
	}
	if i.Mode == "position" {
		p, err := nativeExternalPosition(t.Engine, i.Position)
		if err != nil {
			return err
		}
		if i.Resolved != "" && i.Resolved != p {
			return errors.New("已解析的增量起点与指定的原生位点不一致")
		}
	}
	if i.Resolved != "" {
		if _, err := nativeExternalPosition(t.Engine, i.Resolved); err != nil {
			return err
		}
	}
	return nil
}

func externalStartArgs(t Task) ([]string, error) {
	if err := validateExternalStart(t); err != nil {
		return nil, err
	}
	p, err := nativeExternalPosition(t.Engine, t.Incremental.Resolved)
	if err != nil {
		return nil, err
	}
	args := []string{"--snapshot", "none"}
	switch t.Engine {
	case "oracle":
		return append(args, "--start-scn", p, "--oracle-after-scn"), nil
	case "mysql":
		return append(args, "--mysql-start-position", p), nil
	case "mssql":
		return append(args, "--mssql-start-lsn", p), nil
	case "postgres":
		return append(args, "--pg-slot", t.Incremental.Slot, "--pg-start-lsn", p), nil
	}
	return nil, errors.New("不支持的增量源库")
}

func resolveExternalStart(ctx context.Context, t Task, source Endpoint, at time.Time, cdc string) (string, string, error) {
	i := t.Incremental
	var p string
	var err error
	switch {
	case i.Resolved != "":
		p, err = nativeExternalPosition(t.Engine, i.Resolved)
		at = time.Time{} // A preview is immutable; revalidate it without re-seeking.
	case i.Mode == "position":
		p, err = nativeExternalPosition(t.Engine, i.Position)
	case i.Mode == "time" && at.IsZero():
		return "", "", errors.New("缺少起点时间")
	}
	if err != nil {
		return "", "", err
	}
	t.Source = source
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	if t.Engine == "mysql" {
		return resolveMySQLStart(ctx, t, p, at, cdc)
	}
	db, err := openDBWithReadTimeout(ctx, t.Engine, source, 90*time.Second)
	if err != nil {
		return "", "", err
	}
	defer db.Close()
	switch t.Engine {
	case "oracle":
		return resolveOracleStart(ctx, db, t, p, at)
	case "mssql":
		return resolveMSSQLStart(ctx, db, t, p, at)
	case "postgres":
		return resolvePostgresStart(ctx, db, t, p, at)
	}
	return "", "", errors.New("不支持的增量源库")
}

// Keep the binlog protocol and version differences in the MySQL capture driver.
func resolveMySQLStart(ctx context.Context, t Task, p string, at time.Time, cdc string) (string, string, error) {
	dir, err := os.MkdirTemp("", "tibridge-incremental-*")
	if err != nil {
		return "", "", err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "source.pwd")
	if err := os.WriteFile(path, []byte(t.Source.Password), 0600); err != nil {
		return "", "", err
	}
	if !at.IsZero() {
		p = at.UTC().Format(time.RFC3339Nano)
	} else if p == "" {
		p = "current"
	}
	args := append([]string{"source", "mysql", "sync", "--mysql-resolve-start", p}, sourceArgs(t, path)...)
	out, err := exec.CommandContext(ctx, cdc, args...).Output()
	if err != nil {
		if ctx.Err() != nil {
			return "", "", ctx.Err()
		}
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return "", "", fmt.Errorf("MySQL 增量起点核验失败：%s", RedactPublicText(strings.TrimSpace(string(exit.Stderr)), t.Source.Password))
		}
		return "", "", err
	}
	uuid, position, ok := strings.Cut(strings.TrimSpace(string(out)), "\t")
	if !ok || len(uuid) != 36 {
		return "", "", errors.New("引擎未返回有效的 MySQL 源库标识和位点")
	}
	point, err := nativeExternalPosition(t.Engine, position)
	return point, "mysql:" + uuid, err
}

func resolveOracleStart(ctx context.Context, db *sql.DB, t Task, p string, at time.Time) (string, string, error) {
	var dbid, reset, offset, now string
	var head uint64
	err := db.QueryRowContext(ctx, `SELECT TO_CHAR(DBID),TO_CHAR(RESETLOGS_CHANGE#),
 (SELECT MIN(CURRENT_SCN) FROM GV$DATABASE),TO_CHAR(SYSTIMESTAMP,'TZH:TZM'),
 TO_CHAR(SYS_EXTRACT_UTC(SYSTIMESTAMP),'YYYY-MM-DD HH24:MI:SS.FF3') FROM V$DATABASE`).Scan(&dbid, &reset, &head, &offset, &now)
	if err != nil {
		return "", "", err
	}
	if head <= 1 {
		return "", "", errors.New("无法核实 Oracle 当前 SCN")
	}
	id := "oracle:" + dbid + ":" + reset
	if t.Source.PDB != "" {
		var guid string
		if err := db.QueryRowContext(ctx, `SELECT RAWTOHEX(GUID) FROM V$PDBS WHERE NAME=UPPER(:1)`, t.Source.PDB).Scan(&guid); err != nil {
			return "", "", err
		}
		id += ":" + guid
	}
	const layout = "2006-01-02 15:04:05.000"
	if !at.IsZero() {
		if at.UTC().Format(layout) > now {
			return "", "", errors.New("指定时间晚于 Oracle 源库时间")
		}
		zone, err := time.Parse("-07:00", offset)
		if err != nil {
			return "", "", err
		}
		stamp := at.In(zone.Location()).Format(layout)
		err = db.QueryRowContext(ctx, `SELECT TO_CHAR(TIMESTAMP_TO_SCN(TO_TIMESTAMP(:1,'YYYY-MM-DD HH24:MI:SS.FF3'))) FROM DUAL`, stamp).Scan(&p)
		if err != nil {
			return "", "", fmt.Errorf("无法映射 Oracle 时间为 SCN，请检查时间映射的保留范围：%w", err)
		}
	} else if p == "" {
		p = strconv.FormatUint(head-1, 10)
	}
	scn, err := strconv.ParseUint(p, 10, 48)
	if err != nil || scn == 0 || scn >= head {
		return "", "", errors.New("Oracle 起点须小于所有实例的当前 SCN")
	}
	// A RAC start needs a retained redo range on every open thread. Do not
	// use archive history from a previous RESETLOGS incarnation.
	var missing int
	err = db.QueryRowContext(ctx, `WITH boundary AS (SELECT :1 AS scn FROM DUAL)
 SELECT COUNT(*) FROM V$THREAD t CROSS JOIN boundary b
 WHERE t.STATUS='OPEN' AND NOT EXISTS (SELECT 1 FROM V$ARCHIVED_LOG a WHERE a.THREAD#=t.THREAD#
 AND a.RESETLOGS_CHANGE#=(SELECT RESETLOGS_CHANGE# FROM V$DATABASE)
 AND a.STATUS='A' AND a.DELETED='NO' AND a.NAME IS NOT NULL AND a.FIRST_CHANGE#<=b.scn AND a.NEXT_CHANGE#>b.scn)
 AND NOT EXISTS (SELECT 1 FROM V$LOG l WHERE l.THREAD#=t.THREAD# AND l.STATUS IN ('CURRENT','ACTIVE','INACTIVE')
 AND l.FIRST_CHANGE#<=b.scn AND l.NEXT_CHANGE#>b.scn)`, scn).Scan(&missing)
	if err != nil {
		return "", "", err
	}
	if missing > 0 {
		return "", "", errors.New("Oracle 起点 SCN 所需的联机或归档日志已不可用")
	}
	return strconv.FormatUint(scn, 10), id, nil
}

func resolveMSSQLStart(ctx context.Context, db *sql.DB, t Task, p string, at time.Time) (string, string, error) {
	var guid, fork, head string
	var offset int
	err := db.QueryRowContext(ctx, `SELECT CONVERT(varchar(36),database_guid),CONVERT(varchar(36),recovery_fork_guid),
 CONVERT(varchar(20),sys.fn_cdc_get_max_lsn(),2),DATEPART(TZOFFSET,SYSDATETIMEOFFSET())
 FROM sys.database_recovery_status WHERE database_id=DB_ID()`).Scan(&guid, &fork, &head, &offset)
	if err != nil {
		return "", "", fmt.Errorf("无法核实 SQL Server CDC 和恢复分支：%w", err)
	}
	head, err = nativeExternalPosition("mssql", head)
	if err != nil {
		return "", "", errors.New("SQL Server CDC 尚无有效的最大 LSN")
	}
	if !at.IsZero() {
		// CDC stores source-local datetime in ticks of 1/300 second. Match
		// its displayed milliseconds (e.g. .146667 is displayed as .147).
		stamp := at.In(time.FixedZone("", offset*60)).Format("2006-01-02 15:04:05.000")
		err = db.QueryRowContext(ctx, `SELECT TOP (1) CONVERT(varchar(20),start_lsn,2) FROM cdc.lsn_time_mapping
   WHERE CONVERT(char(23),tran_end_time,121)<@p1
   AND EXISTS (SELECT 1 FROM cdc.lsn_time_mapping WHERE start_lsn=sys.fn_cdc_get_max_lsn()
    AND CONVERT(char(23),tran_end_time,121)>=@p1)
   ORDER BY start_lsn DESC`, stamp).Scan(&p)
		if errors.Is(err, sql.ErrNoRows) {
			return "", "", errors.New("指定时间不在 SQL Server CDC 已捕获且保留的时间区间内")
		}
		if err != nil {
			return "", "", err
		}
		p = strings.ToLower(p)
	} else if p == "" {
		p = head
	}
	if p > head {
		return "", "", errors.New("指定 LSN 晚于 SQL Server CDC 当前位点")
	}
	var mapped int
	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM cdc.lsn_time_mapping WHERE start_lsn=CONVERT(binary(10),@p1,2)`, p).Scan(&mapped)
	if err != nil {
		return "", "", err
	}
	if mapped == 0 {
		return "", "", errors.New("指定的 SQL Server LSN 不在 CDC 已保留的提交记录中")
	}
	for _, o := range t.Objects {
		schema, name, ok := strings.Cut(o.Source, ".")
		if !ok {
			return "", "", errors.New("需要 SQL Server 源表的 schema.table")
		}
		var n int
		err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM cdc.change_tables ct
   JOIN sys.tables t ON ct.source_object_id=t.object_id JOIN sys.schemas s ON t.schema_id=s.schema_id
   WHERE s.name=@p1 AND t.name=@p2 AND ct.end_lsn IS NULL
   AND sys.fn_cdc_get_min_lsn(ct.capture_instance) BETWEEN 0x00000000000000000001 AND sys.fn_cdc_increment_lsn(CONVERT(binary(10),@p3,2))`, schema, name, p).Scan(&n)
		if err != nil {
			return "", "", err
		}
		if n == 0 {
			return "", "", fmt.Errorf("%s 缺少可覆盖该起点的 SQL Server CDC 捕获实例", o.Source)
		}
	}
	return p, "mssql:" + guid + ":" + fork, nil
}

func resolvePostgresStart(ctx context.Context, db *sql.DB, t Task, p string, at time.Time) (string, string, error) {
	slot := t.Incremental.Slot
	var sys, oid, confirmed, head string
	var now time.Time
	err := db.QueryRowContext(ctx, `SELECT (SELECT system_identifier::text FROM pg_control_system()),
 datoid::text, confirmed_flush_lsn::text,pg_current_wal_flush_lsn()::text,clock_timestamp()
 FROM pg_replication_slots s WHERE slot_name=$1 AND database=current_database() AND plugin='pgoutput'
 AND NOT active AND NOT temporary AND restart_lsn IS NOT NULL AND confirmed_flush_lsn IS NOT NULL
 AND COALESCE(to_jsonb(s)->>'wal_status','') NOT IN ('lost','unreserved')`, slot).Scan(&sys, &oid, &confirmed, &head, &now)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", errors.New("请提供本库预建、闲置且 WAL 仍可用的专用 pgoutput 复制槽")
	}
	if err != nil {
		return "", "", err
	}
	if at.After(now) {
		return "", "", errors.New("指定时间晚于 PostgreSQL 源库时间")
	}
	if !at.IsZero() {
		for _, o := range t.Objects {
			parts := strings.Split(o.Source, ".")
			if len(parts) < 2 {
				return "", "", errors.New("需要 PostgreSQL 源表的 schema.table")
			}
			var ok bool
			err = db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_publication_tables
    WHERE pubname=$1 AND schemaname=$2 AND tablename=$3)`, slot, parts[len(parts)-2], parts[len(parts)-1]).Scan(&ok)
			if err != nil {
				return "", "", err
			}
			if !ok {
				return "", "", fmt.Errorf("按时间解析需提前在与槽同名的发布中加入 %s", o.Source)
			}
		}
		// peek never advances confirmed_flush_lsn. Read only Commit ('C')
		// messages and use the preceding transaction's end LSN.
		rows, err := db.QueryContext(ctx, `SELECT substring(data FROM 11 FOR 16)
   FROM pg_logical_slot_peek_binary_changes($1, $2::pg_lsn, NULL,'proto_version','1','publication_names',$3)
   WHERE get_byte(data,0)=67`, slot, head, slot)
		if err != nil {
			return "", "", err
		}
		defer rows.Close()
		var prior uint64
		for rows.Next() {
			var data []byte
			if err := rows.Scan(&data); err != nil {
				return "", "", err
			}
			end, commit, err := pgCommitBoundary(data)
			if err != nil {
				return "", "", err
			}
			if !commit.Before(at) {
				break
			}
			prior = end
		}
		if err := rows.Err(); err != nil {
			return "", "", err
		}
		if prior == 0 {
			return "", "", errors.New("复制槽中没有早于指定时间的可核实提交，请使用保留范围内的 LSN")
		}
		p = fmt.Sprintf("%X/%X", prior>>32, uint32(prior))
	} else if p == "" {
		p = head
	}
	low, e1 := parseIncrementalLSN(confirmed)
	high, e2 := parseIncrementalLSN(head)
	start, e3 := parseIncrementalLSN(p)
	if e1 != nil || e2 != nil || e3 != nil || start < low || start > high {
		return "", "", fmt.Errorf("PostgreSQL LSN 须在槽确认位点 %s 与当前 WAL %s 之间", confirmed, head)
	}
	return p, "postgres:" + sys + ":" + oid + ":" + slot, nil
}

func pgCommitBoundary(data []byte) (uint64, time.Time, error) {
	if len(data) != 16 {
		return 0, time.Time{}, errors.New("PostgreSQL pgoutput 提交记录长度异常")
	}
	return binary.BigEndian.Uint64(data[:8]), time.UnixMicro(int64(binary.BigEndian.Uint64(data[8:])) + 946684800000000), nil
}
