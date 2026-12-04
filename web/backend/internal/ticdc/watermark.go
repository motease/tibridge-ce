// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Capture modes of a task. The log mode reads the change log of the source
// (LogMiner, binlog, logical replication, Change Data Capture); the
// watermark mode copies the tables and then polls them for the rows whose
// watermark column grew (cdc source watermark sync), and needs nothing of
// the source but SELECT.
const (
	CaptureModeLog       = "log"
	CaptureModeWatermark = "watermark"
	CaptureModeSnapshot  = "snapshot"
)

// WatermarkConfig tunes the polling of a watermark task.
type WatermarkConfig struct {
	PollIntervalSeconds      int `json:"poll_interval_seconds"`
	MaxPollIntervalSeconds   int `json:"max_poll_interval_seconds"`
	SafetyLagSeconds         int `json:"safety_lag_seconds"`
	WholeReadIntervalSeconds int `json:"whole_read_interval_seconds"`
	FullCompareMaxRows       int `json:"full_compare_max_rows"`
	OpenTxnMaxWaitMinutes    int `json:"open_txn_max_wait_minutes"`
	// FullCompareIntervalHours is how long the scheduled comparisons take
	// to read every row whole: each compares the keys and the rows whose
	// watermark grew (quick), and the next part of every table whole
	// (rolling). 0 makes every comparison full.
	FullCompareIntervalHours int `json:"full_compare_interval_hours"`
	// Fingerprint is the sync-cmp --fingerprint of the full comparisons:
	// auto, which the engine decides by table from the source version, the
	// column types and the rows; on; or off.
	Fingerprint string `json:"fingerprint"`
	// SnapshotFrom and SnapshotTo bound, by their watermarks, the rows the
	// first full copy of the tables takes ("2006-01-02 15:04:05" in the
	// clock of the watermark columns); the polling starts after
	// SnapshotTo, and the comparisons take the rows from SnapshotFrom.
	SnapshotFrom string `json:"snapshot_from,omitempty"`
	SnapshotTo   string `json:"snapshot_to,omitempty"`
	// Handoff hands the tables over to the log capture of the database once
	// the source can be captured from its change log (cdc source watermark
	// sync --wm-handoff): auto, or off to keep polling. The engine tries
	// every HandoffCheckSeconds, and compares the targets of what the polling
	// cannot see before it hands them over (HandoffVerify: auto, keys, full
	// or off). A View task requires an engine whose view-sync command supports
	// the same hand-over flags.
	Handoff             string `json:"handoff,omitempty"`
	HandoffCheckSeconds int    `json:"handoff_check_seconds,omitempty"`
	HandoffVerify       string `json:"handoff_verify,omitempty"`
}

// The hand-over modes of a watermark task (WatermarkConfig.Handoff).
const (
	WatermarkHandoffOff  = "off"
	WatermarkHandoffAuto = "auto"
)

// WatermarkHandoffConfig changes the hand-over of a watermark task.
type WatermarkHandoffConfig struct {
	Handoff             string `json:"handoff"`
	HandoffCheckSeconds int    `json:"handoff_check_seconds"`
	HandoffVerify       string `json:"handoff_verify"`
}

// watermarkHandoff reports whether a watermark task hands its tables over to
// the log capture.
func watermarkHandoff(t Task) bool {
	return taskWatermark(t) && !t.FullSyncOnly && t.Watermark != nil && t.Watermark.Handoff == WatermarkHandoffAuto
}

// validateWatermarkRecovery checks that every object can use the log capture
// that follows schema changes, including Views that otherwise keep polling.
func validateWatermarkRecovery(t Task) error {
	if t.SchemaRecovery != "follow" {
		return nil
	}
	if !watermarkHandoff(t) {
		return errors.New("水位轮询不跟随源库结构变化：开启日志接管后才能自动重建，否则请关闭自动重建")
	}
	return nil
}

// normalizeHandoff fills and checks the hand-over settings of a watermark
// configuration.
func normalizeHandoff(config *WatermarkConfig) error {
	switch config.Handoff {
	case "":
		config.Handoff = WatermarkHandoffOff
	case WatermarkHandoffOff, WatermarkHandoffAuto:
	default:
		return fmt.Errorf("无效日志接管设置: %q", config.Handoff)
	}
	switch config.HandoffVerify {
	case "":
		config.HandoffVerify = "auto"
	case "auto", "keys", "full", "off":
	default:
		return fmt.Errorf("无效接管前校验设置: %q", config.HandoffVerify)
	}
	if config.HandoffCheckSeconds == 0 {
		config.HandoffCheckSeconds = 60
	}
	if config.HandoffCheckSeconds < 5 || config.HandoffCheckSeconds > 3600 {
		return errors.New("日志接管检查间隔必须在 5 到 3600 秒之间")
	}
	return nil
}

// snapshotBoundText normalizes a bound of the full copy: a day, a time with
// or without seconds (as a datetime-local input writes it), or empty.
func snapshotBoundText(name, text string) (string, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return "", nil
	}
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02 15:04", "2006-01-02T15:04", "2006-01-02"} {
		if at, err := time.Parse(layout, text); err == nil {
			return at.Format("2006-01-02 15:04:05"), nil
		}
	}
	return "", fmt.Errorf("%s应为 2025-01-01 或 2025-01-01 08:00:00 格式: %q", name, text)
}

// setCompareRange sets the range of the rows the comparisons of a task
// compare; nil keeps a bound. Only a watermark task has one.
func setCompareRange(t *Task, from, to *string) error {
	if from == nil && to == nil {
		return nil
	}
	f, err := snapshotBoundText("校验起始时间", deref(from, t.CompareFrom))
	if err != nil {
		return err
	}
	e, err := snapshotBoundText("校验截止时间", deref(to, t.CompareTo))
	if err != nil {
		return err
	}
	if (f != "" || e != "") && !taskWatermark(*t) {
		return errors.New("只有水位轮询任务可以按时间范围校验")
	}
	if f != "" && e != "" && f > e {
		return errors.New("校验起始时间不能晚于截止时间")
	}
	t.CompareFrom, t.CompareTo = f, e
	return nil
}

// setCompareRecentDays sets how many of the last days the comparisons
// compare; nil keeps it, 0 compares from the start of the full copy.
func setCompareRecentDays(t *Task, days *int) error {
	if days == nil {
		return nil
	}
	if *days < 0 || *days > 3660 {
		return errors.New("校验最近天数必须在 0 到 3660 之间")
	}
	if *days > 0 && !taskWatermark(*t) {
		return errors.New("只有水位轮询任务可以按时间范围校验")
	}
	t.CompareRecentDays = *days
	return nil
}

// compareFrom is the start of the rows a comparison of a watermark task
// compares at now: CompareFrom, or the last CompareRecentDays days in the
// time zone of the server, which is the clock of most watermark columns
// (a few hours off moves the start, and both sides alike); empty takes the
// start of the full copy.
func compareFrom(t Task, now time.Time) string {
	if t.CompareFrom != "" || t.CompareRecentDays <= 0 {
		return t.CompareFrom
	}
	return now.AddDate(0, 0, -t.CompareRecentDays).Format("2006-01-02 15:04:05")
}

func deref(p *string, current string) string {
	if p == nil {
		return current
	}
	return *p
}

func defaultWatermarkConfig() WatermarkConfig {
	return WatermarkConfig{
		PollIntervalSeconds: 2, MaxPollIntervalSeconds: 2, SafetyLagSeconds: 1,
		WholeReadIntervalSeconds: 60, FullCompareMaxRows: 20000, OpenTxnMaxWaitMinutes: 10,
		FullCompareIntervalHours: 168, Fingerprint: "auto",
		Handoff: WatermarkHandoffOff, HandoffCheckSeconds: 60, HandoffVerify: "auto",
	}
}

// Scopes of a comparison: full reads every row whole; quick, of a watermark
// task, reads the keys of every row from the key index and the rows whose
// watermark grew since the last quick comparison, and small tables without
// a watermark column whole.
const (
	CompareScopeFull  = "full"
	CompareScopeQuick = "quick"
)

// compareScope chooses the scope of a comparison: a scheduled comparison of
// a watermark task is quick, with a rolling part (rollingRuns), unless the
// full comparison interval is 0; a repair repeats the scope that found the
// differences; any other comparison is full.
func compareScope(t Task, trigger string) string {
	if !taskWatermark(t) {
		return CompareScopeFull
	}
	switch trigger {
	case "repair":
		if t.LastCompareScope == CompareScopeQuick {
			return CompareScopeQuick
		}
		return CompareScopeFull
	case "scheduled":
		config := defaultWatermarkConfig()
		if t.Watermark != nil {
			config = *t.Watermark
		}
		if config.FullCompareIntervalHours <= 0 {
			return CompareScopeFull
		}
		return CompareScopeQuick
	}
	return CompareScopeFull
}

// rollingRuns is how many scheduled comparisons of a watermark task read
// every row whole between them, one part each: those in the full
// comparison interval; 0 without a schedule or interval.
func rollingRuns(t Task) int {
	config := defaultWatermarkConfig()
	if t.Watermark != nil {
		config = *t.Watermark
	}
	if !taskWatermark(t) || config.FullCompareIntervalHours <= 0 || t.CompareIntervalMinutes <= 0 {
		return 0
	}
	minutes := config.FullCompareIntervalHours * 60
	if n := (minutes + t.CompareIntervalMinutes - 1) / t.CompareIntervalMinutes; n > 1 {
		return n
	}
	return 1
}

// watermarkSourceArgs are the arguments that name the source of a watermark
// task.
func watermarkSourceArgs(t Task, passwordPath string) []string {
	return append([]string{"--wm-type", t.Engine}, directReadConnectionArgs(t, passwordPath)...)
}

func directReadConnectionArgs(t Task, passwordPath string) []string {
	args := []string{"--wm-address", t.Source.Address, "--wm-user", t.Source.User,
		"--wm-password-file", passwordPath}
	if db := watermarkDatabase(t); db != "" {
		args = append(args, "--wm-database", db)
	}
	if t.Engine == "postgres" {
		args = append(args, "--wm-pg-sslmode", "prefer")
	}
	if (t.Engine == "oracle" || t.Engine == "mysql") && t.OracleQueryTimeoutMin > 0 {
		args = append(args, "--wm-read-timeout", fmt.Sprintf("%dm", t.OracleQueryTimeoutMin))
	}
	return args
}

// quickCompareArgs are the arguments of the quick comparison of the kind of
// objects of a watermark task (cdc source watermark sync-cmp): its output
// directory keeps where the next one starts. Views compare the rows whose
// watermark grew only: the keys of a View that joins or aggregates cost a
// read of all of it.
func quickCompareArgs(t Task, sourcePassword, targetPassword, mapping, outputDir string) []string {
	args := watermarkCompareArgs(t, sourcePassword, targetPassword, mapping, outputDir)
	config := defaultWatermarkConfig()
	if t.Watermark != nil {
		config = *t.Watermark
	}
	return append(args, "--scope", "keys,recent", "--recent-whole-max-rows", strconv.Itoa(config.FullCompareMaxRows))
}

// watermarkCompareArgs are the arguments every comparison of a watermark
// task shares: the source, the target, and the range of the rows, which
// without CompareFrom the engine takes from snapshot_from of the mapping.
func watermarkCompareArgs(t Task, sourcePassword, targetPassword, mapping, outputDir string) []string {
	args := append([]string{"source", "watermark", "sync-cmp"}, watermarkSourceArgs(t, sourcePassword)...)
	args = append(args, "--mapping", mapping,
		"--tidb-address", t.Target.Address, "--tidb-user", t.Target.User, "--tidb-password-file", targetPassword,
		"--time-zone", taskTimeZone(t), "--output-dir", outputDir)
	if from := compareFrom(t, time.Now()); from != "" {
		args = append(args, "--compare-from", from)
	}
	if t.CompareTo != "" {
		args = append(args, "--compare-to", t.CompareTo)
	}
	return args
}

func taskWatermark(t Task) bool { return t.CaptureMode == CaptureModeWatermark }

// A CE snapshot reads ordinary tables directly, including TiDB over its SQL port.
func ordinarySnapshot(t Task) bool {
	return CommunityEdition && t.CaptureMode == CaptureModeSnapshot && !t.SnapshotConsistent && !datafileSnapshotOnly(t)
}

func nativeTiDBTask(t Task) bool { return t.Engine == "tidb" && !ordinarySnapshot(t) }

func snapshotDriver(engine string) string {
	if engine == "tidb" {
		return "mysql"
	}
	return engine
}

func taskSnapshotOnly(t Task) bool { return t.CaptureMode == CaptureModeSnapshot || t.FullSyncOnly }

// Existing shared checkpoints retain their producer. Independent Oracle fusion
// uses an exact snapshot and cannot degrade to a successful one-off copy.
func oracleFixedSCNFusion(t Task) bool {
	return t.Engine == "oracle" && watermarkHandoff(t) &&
		(t.SharedCapture == nil || t.SharedCapture.Mode != sharedModeShared)
}

func supportsWatermark(engine string) bool {
	return engine == "oracle" || engine == "mysql" || engine == "postgres" || engine == "mssql"
}

// validateWatermarkTask normalizes the capture mode and, for a watermark
// task, the settings that apply to it; the log settings stay as they are,
// unused.
func validateWatermarkTask(t *Task) error {
	switch t.CaptureMode {
	case "", CaptureModeLog:
		t.CaptureMode = ""
		t.Watermark = nil
		t.FullSyncOnly, t.FullSyncReason = false, ""
		for _, o := range t.Objects {
			if o.Watermark != "" {
				return fmt.Errorf("对象 %s 指定了水位列，但任务的采集方式不是水位轮询", o.Source)
			}
		}
		return nil
	case CaptureModeWatermark, CaptureModeSnapshot:
	default:
		return fmt.Errorf("无效采集方式: %q", t.CaptureMode)
	}
	if !supportsWatermark(t.Engine) && !(ordinarySnapshot(*t) && t.Engine == "tidb") {
		return fmt.Errorf("%s 不支持直接查询采集", engineLabel(t.Engine))
	}
	if t.Engine == "oracle" && t.Source.PDB != "" && t.Source.PDBService == "" && (!datafileSnapshotOnly(*t) || datafileLoadHasSource(*t)) {
		return errors.New("Oracle 水位轮询直接连接表所在的库：指定 PDB 时必须填写 PDB 服务名")
	}
	if t.ObjectFailurePolicy == "isolate" {
		return errors.New("水位轮询暂不支持逐对象隔离")
	}
	if err := validateWatermarkRecovery(*t); err != nil {
		return err
	}
	if t.CaptureMode == CaptureModeSnapshot {
		t.Watermark = nil
		t.FullSyncOnly = true
		t.FullSyncReason = "用户选择仅全量"
		return nil
	}
	for _, o := range t.Objects {
		if o.Watermark == "" {
			continue
		}
		valid := safeName.MatchString(o.Watermark)
		if t.Engine == "oracle" {
			valid = safeOracleName.MatchString(o.Watermark)
		}
		if !valid {
			return fmt.Errorf("无效水位列: %q", o.Watermark)
		}
	}
	config := defaultWatermarkConfig()
	if t.Watermark != nil {
		config = *t.Watermark
	}
	bounds := []struct {
		value    *int
		def      int
		min, max int
		name     string
	}{
		{&config.PollIntervalSeconds, 2, 1, 3600, "轮询间隔"},
		{&config.MaxPollIntervalSeconds, 2, 1, 3600, "空闲最长轮询间隔"},
		{&config.SafetyLagSeconds, 1, 0, 3600, "安全回退时间"},
		{&config.WholeReadIntervalSeconds, 60, 0, 86400, "小表整读间隔"},
		{&config.FullCompareMaxRows, 20000, 0, 10000000, "小表行数上限"},
		{&config.OpenTxnMaxWaitMinutes, 10, 0, 1440, "未提交事务最长等待"},
		{&config.FullCompareIntervalHours, 168, 0, 744, "全量校验周期"},
	}
	for _, b := range bounds {
		if t.Watermark == nil {
			*b.value = b.def
		}
		if *b.value < b.min || *b.value > b.max {
			return fmt.Errorf("%s必须在 %d 到 %d 之间", b.name, b.min, b.max)
		}
	}
	switch config.Fingerprint {
	case "":
		config.Fingerprint = "auto"
	case "auto", "on", "off":
	default:
		return fmt.Errorf("无效全量校验指纹设置: %q", config.Fingerprint)
	}
	if config.MaxPollIntervalSeconds < config.PollIntervalSeconds {
		return errors.New("空闲最长轮询间隔不能小于轮询间隔")
	}
	if err := normalizeHandoff(&config); err != nil {
		return err
	}
	var err error
	if config.SnapshotFrom, err = snapshotBoundText("全量开始时间", config.SnapshotFrom); err != nil {
		return err
	}
	if config.SnapshotTo, err = snapshotBoundText("全量截止时间", config.SnapshotTo); err != nil {
		return err
	}
	if config.SnapshotFrom != "" && config.SnapshotTo != "" && config.SnapshotFrom > config.SnapshotTo {
		return errors.New("全量开始时间不能晚于截止时间")
	}
	t.Watermark = &config
	if config.Handoff != WatermarkHandoffAuto {
		t.FullSyncOnly, t.FullSyncReason = false, ""
	}
	return nil
}

// watermarkDatabase is the database of the tables that a watermark task
// connects to: an Oracle task connects to the service of the PDB itself.
func watermarkDatabase(t Task) string {
	if t.Engine != "oracle" {
		return t.Source.Database
	}
	if t.Source.PDBService != "" {
		return t.Source.PDBService
	}
	return t.Source.Service
}

// watermarkSyncArgs are the arguments of cdc source watermark sync after the
// command; common are those every sync takes.
func watermarkSyncArgs(t Task, passwordPath string) []string {
	config := defaultWatermarkConfig()
	if t.Watermark != nil {
		config = *t.Watermark
	}
	args := watermarkSourceArgs(t, passwordPath)
	seconds := func(n int) string { return strconv.Itoa(n) + "s" }
	return append(args,
		"--wm-poll-interval", seconds(config.PollIntervalSeconds),
		"--wm-max-poll-interval", seconds(config.MaxPollIntervalSeconds),
		"--wm-safety-lag", seconds(config.SafetyLagSeconds),
		"--wm-whole-read-interval", seconds(config.WholeReadIntervalSeconds),
		"--wm-full-compare-max-rows", strconv.Itoa(config.FullCompareMaxRows),
		"--wm-open-txn-max-wait", fmt.Sprintf("%dm", config.OpenTxnMaxWaitMinutes))
}

func directReadPreflight(ctx context.Context, engine string, e Endpoint, snapshot bool) Preflight {
	if snapshot && engine == "oracle" && e.PDBService != "" {
		e.Service = e.PDBService
	}
	p := Preflight{Checks: []Check{}, Advice: []string{}}
	db, err := openDB(ctx, engine, e)
	if err != nil {
		p.Checks = append(p.Checks, Check{Name: "连接源库", Detail: err.Error()})
		return p
	}
	defer db.Close()
	if snapshot {
		if engine == "mysql" || engine == "tidb" {
			var version string
			err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version)
			if err == nil && strings.Contains(strings.ToLower(version), "tidb") != (engine == "tidb") {
				err = fmt.Errorf("数据库版本 %s 与选择的 %s 源类型不符", version, engineLabel(engine))
			}
			if err != nil {
				p.Checks = append(p.Checks, Check{Name: "源库类型", Detail: err.Error()})
				return p
			}
		}
		p.Checks = append(p.Checks, Check{Name: "连接源库", OK: true, Detail: "连接成功，启动时逐表确认全量读取权限"})
		return p
	}
	p.Checks = append(p.Checks, Check{Name: "连接源库", OK: true, Detail: "连接成功；水位轮询不需要归档、补充日志、binlog、逻辑复制或 CDC"})
	query, grant := "", openTransactionsGrant(engine, e.User)
	switch engine {
	case "oracle":
		query = "SELECT COUNT(*) FROM V$TRANSACTION"
	case "mysql":
		query = "SELECT COUNT(*) FROM information_schema.INNODB_TRX"
	case "postgres":
		query = "SELECT COUNT(*) FROM pg_stat_activity WHERE xact_start IS NOT NULL AND usename IS DISTINCT FROM current_user AND query IS DISTINCT FROM '<insufficient privilege>'"
	case "mssql":
		query = "SELECT COUNT(*) FROM sys.dm_tran_active_transactions"
	}
	if query != "" {
		var n int
		if err := db.QueryRowContext(ctx, query).Scan(&n); err != nil {
			// it starts, but a transaction that commits later than the
			// safety lag after it wrote can be missed
			p.Checks = append(p.Checks, Check{Name: "可见未提交事务", OK: true, Level: CheckWarning, SQL: grant,
				Detail: "可启动，但存在长事务漏采风险：看不到未提交事务，跑批等长事务只靠安全回退时间保护（" + err.Error() + "）"})
			p.Advice = append(p.Advice, "建议由管理员执行 "+grant+"：水位窗口会停在最早的未提交事务之前，长事务提交再晚也不会漏")
		} else {
			p.Checks = append(p.Checks, Check{Name: "可见未提交事务", OK: true, Detail: "可见，长事务提交前窗口不会越过它"})
		}
	}
	if engine == "oracle" {
		p.Checks = append(p.Checks, oracleCurrentSCNCheck(ctx, db, e.User))
	}
	p.Advice = append(p.Advice,
		"每张表需要主键或非空唯一键；水位列应由源库函数写入（如 SYSTIMESTAMP、NOW()、SYSDATETIME()），并在其上建索引",
		"视图使用映射的唯一键；视图水位列应直接取自基表的索引列，计算出的水位列（如 GREATEST）每次探测都要扫描整个视图",
		"水位轮询看不到大表或大视图的删除、移出视图条件的行和不更新水位列的修改；请开启定时比较，由 sync-cmp 修复")
	return p
}

// oracleCurrentSCNGrant lets user read the current SCN of an Oracle database.
func oracleCurrentSCNGrant(user string) string {
	return "GRANT SELECT ON V_$DATABASE TO " + strings.ToUpper(user) + ";"
}

// oracleCurrentSCNCheck checks that the watermark source reads the current
// SCN, where the windows of a table captured by ORA_ROWSCN (no watermark
// column) end, as the engine does: V$DATABASE, else
// DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER. Without either it falls back to
// TIMESTAMP_TO_SCN a minute ago, which lags minutes on Oracle 11g, and the
// rows of the blocks changed all the time stay above the windows.
func oracleCurrentSCNCheck(ctx context.Context, db *sql.DB, user string) Check {
	check := Check{Name: "可读当前 SCN（ORA_ROWSCN 表）", OK: true, Detail: "可读 V$DATABASE，没有水位列的大表按 ORA_ROWSCN 读到当前 SCN"}
	var scn sql.NullString
	if err := db.QueryRowContext(ctx, "SELECT TO_CHAR(CURRENT_SCN) FROM V$DATABASE").Scan(&scn); err == nil {
		return check
	}
	if err := db.QueryRowContext(ctx, "SELECT TO_CHAR(DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER) FROM DUAL").Scan(&scn); err == nil {
		check.Detail = "可执行 DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER，没有水位列的大表按 ORA_ROWSCN 读到当前 SCN"
		return check
	}
	check.Level, check.SQL = CheckWarning, oracleCurrentSCNGrant(user)
	check.Detail = "可启动，但没有水位列的大表（按 ORA_ROWSCN 捕获）会明显滞后：读不到当前 SCN（V$DATABASE 或 DBMS_FLASHBACK），" +
		"窗口上界退到 TIMESTAMP_TO_SCN(当前-60 秒)，Oracle 11g 上可滞后数分钟，频繁修改的数据块中的行可能一直读不到。建议执行 " +
		check.SQL + "，或在映射中为这些表指定有索引的水位列"
	return check
}

// openTransactionsGrant is the statement that lets user see the open
// transactions of the server, with the user quoted for the engine.
func openTransactionsGrant(engine, user string) string {
	switch engine {
	case "oracle":
		return "GRANT SELECT ON V_$TRANSACTION TO " + strings.ToUpper(user) + ";"
	case "mysql":
		return "GRANT PROCESS ON *.* TO '" + strings.ReplaceAll(user, "'", "''") + "'@'%';"
	case "postgres":
		return `GRANT pg_read_all_stats TO "` + strings.ReplaceAll(user, `"`, `""`) + `";`
	case "mssql":
		principal := "[" + strings.ReplaceAll(user, "]", "]]") + "]"
		return "IF CONVERT(int,PARSENAME(CONVERT(varchar(128),SERVERPROPERTY('ProductVersion')),4)) >= 16 " +
			"EXEC(N'GRANT VIEW SERVER PERFORMANCE STATE TO " + principal + ";') ELSE EXEC(N'GRANT VIEW SERVER STATE TO " + principal + ";');"
	}
	return ""
}

// sourceConn is a session of the source in the container of the tables.
func sourceConn(ctx context.Context, db *sql.DB, task Task) (*sql.Conn, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	if task.Engine == "oracle" && task.Source.PDB != "" {
		container, err := oracleContainerIdentifier(task.Source.PDB)
		if err == nil {
			_, err = conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+container)
		}
		if err != nil {
			conn.Close()
			return nil, err
		}
	}
	return conn, nil
}

// lastModifiedNames are the names of the columns the engine takes as the
// last-modified time of a table (watermark.Resolve), matched by inclusion
// with - as _.
var lastModifiedNames = []string{"UPDATE_TIME", "UPDATED_AT", "UPDATETIME", "UPDATED_TIME", "LAST_MODIFIED", "LASTMODIFIED",
	"LAST_UPDATE", "LAST_UPDATED", "MODIFY_TIME", "MODIFIED_AT", "MODIFIED_TIME", "GMT_MODIFIED", "ROW_VERSION", "ROWVERSION",
	"SYS_UPDATE_TIME", "DATA_CHANGE_TIME"}

// watermarkIndexQueries are, by engine, the columns of a table with their
// types, and whether an index of it starts with a column.
var watermarkIndexQueries = map[string][2]string{
	"oracle": {"SELECT COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLUMNS WHERE OWNER = :1 AND TABLE_NAME = :2 ORDER BY COLUMN_ID",
		"SELECT COUNT(*) FROM ALL_IND_COLUMNS WHERE TABLE_OWNER = :1 AND TABLE_NAME = :2 AND COLUMN_NAME = :3 AND COLUMN_POSITION = 1"},
	"mysql": {"SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
		"SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ? AND SEQ_IN_INDEX = 1"},
	"postgres": {"SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
		"SELECT COUNT(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace " +
			"JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = i.indkey[0] WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3"},
	"mssql": {"SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = @p1 AND TABLE_NAME = @p2 ORDER BY ORDINAL_POSITION",
		"SELECT COUNT(*) FROM sys.index_columns ic JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id " +
			"WHERE ic.object_id = OBJECT_ID(QUOTENAME(@p1) + '.' + QUOTENAME(@p2)) AND ic.key_ordinal = 1 AND c.name = @p3"},
}

// timeType reports whether a column type holds times, or is a SQL Server
// rowversion (timestamp in INFORMATION_SCHEMA).
func timeType(dataType string) bool {
	t := strings.ToUpper(dataType)
	return strings.HasPrefix(t, "DATE") || strings.HasPrefix(t, "TIMESTAMP") || strings.HasPrefix(t, "SMALLDATETIME") ||
		t == "ROWVERSION"
}

// watermarkColumnOf picks the watermark column of a table as the engine
// does by name: a SQL Server rowversion, or a time column named as a
// last-modified time; empty when none.
func watermarkColumnOf(engine string, columns [][2]string) string {
	if engine == "mssql" {
		for _, c := range columns {
			if strings.EqualFold(c[1], "timestamp") || strings.EqualFold(c[1], "rowversion") {
				return c[0]
			}
		}
	}
	for _, c := range columns {
		name := strings.ReplaceAll(strings.ToUpper(c[0]), "-", "_")
		for _, n := range lastModifiedNames {
			if strings.Contains(name, n) && timeType(c[1]) {
				return c[0]
			}
		}
	}
	return ""
}

// watermarkIndexCheck tells whether an index serves the watermark column of
// a table: without one, every probe and window of the polling scans it.
func watermarkIndexCheck(ctx context.Context, db *sql.DB, task Task, o Object) (Check, bool) {
	queries, ok := watermarkIndexQueries[task.Engine]
	parts := strings.Split(o.Source, ".")
	if !ok || o.Kind != "table" || len(parts) < 2 {
		return Check{}, false
	}
	relation := sourceRelation{schema: parts[len(parts)-2], name: parts[len(parts)-1]}
	name := "水位列索引 " + o.Source
	conn, err := sourceConn(ctx, db, task)
	if err != nil {
		return Check{Name: name, OK: true, Level: CheckWarning, Detail: "无法检查：" + err.Error()}, true
	}
	defer conn.Close()
	column := o.Watermark
	if column == "" {
		rows, err := conn.QueryContext(ctx, queries[0], relation.schema, relation.name)
		if err != nil {
			return Check{Name: name, OK: true, Level: CheckWarning, Detail: "无法读取列：" + err.Error()}, true
		}
		var columns [][2]string
		for rows.Next() {
			var c [2]string
			if rows.Scan(&c[0], &c[1]) == nil {
				columns = append(columns, c)
			}
		}
		rows.Close()
		if column = watermarkColumnOf(task.Engine, columns); column == "" {
			return Check{Name: name, OK: true, Level: CheckWarning,
				Detail: "未按名称识别到最后修改时间列：小表定期整表读取，大表只能发现新增（数字主键）或依赖定期主键扫描与校验；可在对象中指定水位列"}, true
		}
	}
	var n int
	if err := conn.QueryRowContext(ctx, queries[1], relation.schema, relation.name, column).Scan(&n); err != nil {
		return Check{Name: name, OK: true, Level: CheckWarning, Detail: "无法检查索引：" + err.Error()}, true
	}
	if n > 0 {
		return Check{Name: name, OK: true, Detail: "水位列 " + column + " 有以它开头的索引，轮询只读变化的范围"}, true
	}
	index := "IX_" + strings.ToUpper(relation.name+"_"+column)
	if len(index) > 30 {
		index = index[:30]
	}
	return Check{Name: name, OK: true, Level: CheckWarning, SQL: createIndexSQL(task.Engine, relation, column, index),
		Detail: "水位列 " + column + " 没有以它开头的索引：每轮探测和增量读取都要扫描整表，源库压力随表大小增长；建议由管理员建索引（不会自动执行）"}, true
}

// createIndexSQL is the DDL of an index of a watermark column.
func createIndexSQL(engine string, r sourceRelation, column, index string) string {
	switch engine {
	case "mysql":
		return "CREATE INDEX `" + index + "` ON " + r.quoted(engine) + " (`" + column + "`);"
	case "mssql":
		return "CREATE INDEX [" + index + "] ON " + r.quoted(engine) + " ([" + column + "]);"
	case "oracle":
		return `CREATE INDEX "` + r.schema + `"."` + index + `" ON ` + r.quoted(engine) + ` ("` + column + `");`
	}
	return `CREATE INDEX CONCURRENTLY "` + strings.ToLower(index) + `" ON ` + r.quoted(engine) + ` ("` + column + `");`
}

// watermarkObjectChecks checks that every table is readable through the
// task connection; keys and watermark columns are resolved by the engine
// at start.
func watermarkObjectChecks(ctx context.Context, task Task, source Endpoint) []Check {
	if ordinarySnapshot(task) && task.Engine == "oracle" && source.PDBService != "" {
		source.Service, task.Source.PDB = source.PDBService, ""
	}
	db, err := openDB(ctx, task.Engine, source)
	if err != nil {
		return []Check{{Name: "读取同步表", Detail: err.Error()}}
	}
	defer db.Close()
	return directReadObjectChecks(ctx, db, task)
}

func directReadObjectChecks(ctx context.Context, db *sql.DB, task Task) []Check {
	var checks []Check
	for _, o := range task.Objects {
		parts := strings.Split(o.Source, ".")
		relation := sourceRelation{schema: parts[len(parts)-2], name: parts[len(parts)-1]}
		query := "SELECT 1 FROM " + relation.quoted(task.Engine) + " WHERE 1 = 0"
		name := "读取 " + o.Source
		if taskSnapshotOnly(task) {
			query = "SELECT * FROM " + relation.quoted(task.Engine) + " WHERE 1 = 0"
		}
		if o.Watermark != "" {
			query = "SELECT " + quoteWatermarkColumn(task.Engine, o.Watermark) + " FROM " + relation.quoted(task.Engine) + " WHERE 1 = 0"
			name += "（水位列 " + o.Watermark + "）"
		}
		err := probeQuery(ctx, db, task, query)
		checks = append(checks, Check{Name: name, OK: err == nil, Detail: detailForCheck(err)})
		if err == nil && !taskSnapshotOnly(task) {
			if c, ok := watermarkIndexCheck(ctx, db, task, o); ok {
				checks = append(checks, c)
			}
		}
	}
	return checks
}

func quoteWatermarkColumn(engine, column string) string {
	switch engine {
	case "mysql":
		return "`" + column + "`"
	case "mssql":
		return "[" + column + "]"
	case "oracle":
		return `"` + strings.ToUpper(column) + `"`
	}
	return `"` + column + `"`
}

// probeQuery runs a query that returns no rows, in the PDB of an Oracle
// task.
func probeQuery(ctx context.Context, db *sql.DB, task Task, query string) error {
	conn, err := sourceConn(ctx, db, task)
	if err != nil {
		return err
	}
	defer conn.Close()
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
	}
	return rows.Err()
}

// watermarkBinaryChecks checks that the engine has the watermark source,
// and the sync-cmp of the database, which compares its tables.
func watermarkBinaryChecks(ctx context.Context, binary string, task Task) []Check {
	sync := Check{Name: "TiCDC watermark sync", OK: true, Detail: "命令和必要参数可用"}
	flags := []string{"wm-type", "wm-address", "wm-password-file", "wm-open-txn-max-wait", "mapping", "error-stuck-duration",
		"snapshot-batch-pause", "snapshot-object-pause", "max-inflight-bytes", "snapshot-only"}
	if targetTableMode(task) != TargetTableModeExisting {
		flags = append(flags, "create-target-tables")
	}
	if task.PprofAddr != "" {
		flags = append(flags, "pprof-addr")
	}
	if watermarkHandoff(task) {
		flags = append(flags, "wm-handoff", "wm-handoff-flags", "wm-handoff-verify")
		if oracleFixedSCNFusion(task) {
			flags = append(flags, "fixed-scn-v1")
		}
	}
	if snapshotSliceRowsSet(task) {
		flags = append(flags, "snapshot-slice-rows")
	}
	if err := sourceCommandHelp(ctx, binary, "watermark", "sync", flags...); err != nil {
		sync.OK, sync.Detail = false, "当前 TiCDC 不支持水位轮询，请升级引擎: "+err.Error()
		if watermarkHandoff(task) {
			sync.Detail = "当前 TiCDC 不支持水位轮询或日志接管，请升级引擎或关闭日志接管: " + err.Error()
		}
	}
	compareFlags := map[string][]string{
		"mysql":    {"mysql-address", "mysql-password-file"},
		"postgres": {"pg-address", "pg-database", "pg-password-file"},
		"mssql":    {"mssql-address", "mssql-database", "mssql-password-file"},
		"oracle":   {"oracle-address", "oracle-password-file", "oracle-pdb"},
	}[task.Engine]
	compare := Check{Name: fmt.Sprintf("TiCDC %s sync-cmp", task.Engine), OK: true, Detail: "命令和必要参数可用"}
	compareFlags = append(compareFlags, "mapping", "tidb-address", "tidb-password-file", "fix", "rolling")
	if task.Watermark != nil && task.Watermark.Fingerprint != "off" {
		compareFlags = append(compareFlags, "fingerprint")
	}
	if err := sourceCommandHelp(ctx, binary, task.Engine, "sync-cmp", compareFlags...); err != nil {
		compare.OK, compare.Detail = false, err.Error()
	}
	if taskSnapshotOnly(task) {
		return []Check{sync, compare}
	}
	quick := Check{Name: "TiCDC watermark sync-cmp", OK: true, Detail: "快速校验（主键 + 近期变化行）可用"}
	if err := sourceCommandHelp(ctx, binary, "watermark", "sync-cmp", "wm-type", "scope", "recent-whole-max-rows", "mapping", "fix"); err != nil {
		quick.OK, quick.Detail = false, "当前 TiCDC 不支持快速校验，请升级引擎: "+err.Error()
	}
	out := []Check{sync}
	if task.Engine == "oracle" && watermarkHandoff(task) && (task.OracleFlashback == "on" || task.OracleFlashback == "off") {
		flashback := Check{Name: "Oracle 日志接管闪回读取", OK: true, Detail: "日志接管支持 oracle-flashback"}
		if err := sourceCommandHelp(ctx, binary, task.Engine, "sync", "oracle-flashback"); err != nil {
			flashback.OK, flashback.Detail = false, err.Error()
		}
		out = append(out, flashback)
	}
	if task.Engine == "oracle" && watermarkHandoff(task) && len(txnStateArgs(task, "")) > 0 {
		txnState := Check{Name: "Oracle 日志接管未提交事务落盘", OK: true, Detail: "日志接管支持 logminer-txn-state-dir"}
		if err := sourceCommandHelp(ctx, binary, task.Engine, "sync", "logminer-txn-state-dir"); err != nil {
			txnState.OK, txnState.Detail = false, err.Error()
		}
		out = append(out, txnState)
	}
	return append(out, compare, quick)
}

// watermarkHandoffArgs are the arguments of cdc source watermark sync that
// hand the tables over to the log capture: the log capture takes the
// connection of the watermark source, and an Oracle one the CDB service, the
// PDB and the LogMiner pacing of a log task. verifyDir keeps the statements
// of the comparison before the hand-over; txnStateDir the open transactions
// of the log capture, when the task keeps them.
func watermarkHandoffArgs(t Task, verifyDir, txnStateDir string, view bool) []string {
	config := *t.Watermark
	var flags []string
	if t.Engine == "oracle" {
		flags = append(flags, "--oracle-service", t.Source.Service)
		if t.Source.PDB != "" {
			flags = append(flags, "--oracle-pdb", t.Source.PDB)
		}
		if ref := t.sharedStream; ref != nil && ref.kind == "fusion" {
			// the objects hand over to the shared stream, which its producer
			// mines: no LogMiner pacing or dictionary of their own
			flags = append(flags, sharedHandoffFlags(ref)...)
			if view {
				// the Views read their rows as of the SCNs of the stream
				flags = append(flags, "--oracle-flashback", "on")
			} else if t.OracleFlashback == "on" || t.OracleFlashback == "off" {
				flags = append(flags, "--oracle-flashback", t.OracleFlashback)
			}
			flags = append(flags, oracleReadTimeoutArgs(t)...)
		} else {
			flags = append(flags, logMinerArgs(t, "none")...)
			flags = append(flags, oracleReadTimeoutArgs(t)...)
			flags = append(flags, txnStateArgs(t, txnStateDir)...)
		}
		if t.OracleQueryTimeoutMin != 0 && t.OracleQueryTimeoutMin != 30 {
			// the reads of the copies and View refreshes of the log capture,
			// which a table task does not take from its own flags
			flags = append(flags, "--oracle-snapshot-read-timeout", fmt.Sprintf("%dm", t.OracleQueryTimeoutMin))
		}
	}
	args := []string{"--wm-handoff", WatermarkHandoffAuto,
		"--wm-handoff-check-interval", strconv.Itoa(config.HandoffCheckSeconds) + "s",
		"--wm-handoff-verify", config.HandoffVerify, "--wm-handoff-verify-dir", verifyDir}
	if len(flags) > 0 {
		args = append(args, "--wm-handoff-flags", strings.Join(flags, " "))
	}
	return args
}

// HandoffStatus is where the hand-over of a watermark task is, from the log
// of its tables: waiting, while the log capture cannot start (Detail tells
// why); covering, while the polling covers the rows committed before the
// position the log capture took; comparing, while the targets are compared;
// done, once the log capture took the tables over (Source).
type HandoffStatus struct {
	State  string `json:"state"`
	Source string `json:"source,omitempty"`
	Detail string `json:"detail,omitempty"`
	At     string `json:"at,omitempty"`
}

// latestHandoff returns the hand-over of the last run in the log lines of
// the tables of a watermark task.
func latestHandoff(lines []string) (HandoffStatus, bool) {
	for i := len(lines) - 1; i >= 0; i-- {
		line := lines[i]
		state := ""
		switch {
		case strings.Contains(line, "oracle fusion buffered replay reached its durable capture position"):
			state = "streaming"
		case strings.Contains(line, "oracle fusion snapshot is durable and buffered log replay begins"):
			state = "replaying"
		case strings.Contains(line, "oracle fusion starts fixed SCN capture without watermark polling"):
			state = "replaying"
			if logFields(line)["snapshot"] == "true" {
				state = "snapshot"
			}
		case strings.Contains(line, "watermark applier runs the log-based capture that took its tables over"),
			strings.Contains(line, "watermark applier handed the tables over to the log-based capture"):
			state = "done"
		case strings.Contains(line, "watermark applier compares and repairs the tables before the hand-over"):
			state = "comparing"
		case strings.Contains(line, "the log-based capture took its position"):
			state = "covering"
		case strings.Contains(line, "the log-based capture cannot start yet"):
			state = "waiting"
		case strings.Contains(line, "Welcome to"):
			return HandoffStatus{}, false
		default:
			continue
		}
		fields := logFields(line)
		status := HandoffStatus{State: state, Source: fields["source"], At: logTime(line)}
		if state == "waiting" {
			status.Detail = fields["error"]
		}
		return status, true
	}
	return HandoffStatus{}, false
}

// logTime is the time of a log line, in UTC, or empty.
func logTime(line string) string {
	if stamp := statisticsLogTimestamp.FindStringSubmatch(line); len(stamp) == 2 {
		if at, err := time.Parse("2006/01/02 15:04:05.000 -07:00", stamp[1]); err == nil {
			return at.UTC().Format(time.RFC3339Nano)
		}
	}
	return ""
}
