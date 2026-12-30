// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

type LogFinding struct {
	Kind       string `json:"kind"`
	Severity   string `json:"severity"`
	Code       string `json:"code"`
	View       string `json:"view,omitempty"`
	Reason     string `json:"reason,omitempty"`
	Message    string `json:"message"`
	Advice     string `json:"advice"`
	LastSeenAt string `json:"last_seen_at,omitempty"`
	Count      int    `json:"count"`
}

type LogAnalysis struct {
	State                string                `json:"state"`
	Status               string                `json:"status"`
	Findings             []LogFinding          `json:"findings"`
	SnapshotWriteFailure *SnapshotWriteFailure `json:"snapshot_write_failure,omitempty"`
	TargetWriteFailure   *SnapshotWriteFailure `json:"target_write_failure,omitempty"`
}

type SnapshotWriteFailure struct {
	Object string `json:"object"`
	Column string `json:"column,omitempty"`
	Phase  string `json:"phase,omitempty"`
	Reason string `json:"reason"`
}

var ticdcLogMessage = regexp.MustCompile(`\["([^"]+)"\]`)
var diagnosticLogField = regexp.MustCompile(`\[(view|reason|source|table|phase|target_schema|target_table|target_column)=("(?:\\.|[^"])*"|[^\]]*)\]`)

func logField(line, name string) string {
	for _, match := range diagnosticLogField.FindAllStringSubmatch(line, -1) {
		if match[1] == name {
			if value, err := strconv.Unquote(match[2]); err == nil {
				return value
			}
			return strings.Trim(match[2], `"`)
		}
	}
	return ""
}

func (c *Controller) Diagnose(ctx context.Context, id string) (LogAnalysis, error) {
	task, ok := c.store.get(id)
	if !ok {
		return LogAnalysis{}, os.ErrNotExist
	}
	logs := make(map[string]string)
	for _, kind := range kinds(task) {
		logs[kind] = c.redactTaskSecrets(id, c.diagnosticLog(ctx, task, kind))
	}
	task.Error = c.redactTaskSecrets(id, task.Error)
	analysis := analyzeTiCDCLogs(task, logs)
	rows, err := c.TaskRowErrors(id)
	if err != nil {
		return analysis, err
	}
	if rows.Count > 0 {
		analysis.Findings = append(analysis.Findings, rowErrorFinding(rows))
		if analysis.Status == "healthy" {
			analysis.Status = "warning"
		}
	}
	return analysis, nil
}

// The shared MySQL sink emits this configuration hint even for scalar-only tables.
const vectorSetupNotice = "please set `has-vector-type` to be true if a column is vector type when the downstream is not TiDB or TiDB version less than specify version"

func (c *Controller) diagnosticLog(ctx context.Context, task Task, kind string) string {
	text, _ := tail(c.store.path(task.ID, kind+".log"), 256000)
	return filterVectorSetupNotice(latestTiCDCRun(text), task, func() bool {
		password, err := os.ReadFile(c.store.path(task.ID, "source.pwd"))
		if err != nil {
			return false
		}
		source := task.Source
		source.Password = string(password)
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		db, err := openNativeTaskDB(ctx, source, taskTimeZone(task), 2*time.Second)
		if err != nil {
			return false
		}
		defer db.Close()
		found, err := selectedTiDBVectorColumn(ctx, db, task)
		return err == nil && found
	})
}

func filterVectorSetupNotice(text string, task Task, hasVector func() bool) string {
	if !strings.Contains(text, vectorSetupNotice) {
		return text
	}
	if task.Engine == "tidb" && targetEngine(task) == "tidb" && hasVector() {
		return text
	}
	lines := slices.DeleteFunc(strings.Split(text, "\n"), func(line string) bool {
		line, _ = unwrapObjectWorkerLog(line)
		return isVectorSetupNotice(line)
	})
	return strings.Join(lines, "\n")
}

func isVectorSetupNotice(line string) bool {
	return strings.Contains(line, "[WARN]") && !strings.Contains(line, "[ERROR]") && logMessage(line) == vectorSetupNotice
}

// Native TiDB tasks replicate the complete column set of their selected tables.
func selectedTiDBVectorColumn(ctx context.Context, db *sql.DB, task Task) (bool, error) {
	for batch := range slices.Chunk(task.Objects, 256) {
		args := make([]any, 0, len(batch)*2)
		for _, obj := range batch {
			rel, err := relationFromObject(task, obj)
			if err != nil {
				return false, err
			}
			args = append(args, rel.schema, rel.name)
		}
		pairs := strings.TrimSuffix(strings.Repeat("(?,?),", len(batch)), ",")
		query := "SELECT EXISTS(SELECT 1 FROM information_schema.COLUMNS WHERE DATA_TYPE='vector' AND (TABLE_SCHEMA,TABLE_NAME) IN (" + pairs + "))"
		var found bool
		if err := db.QueryRowContext(ctx, query, args...).Scan(&found); err != nil {
			return false, err
		}
		if found {
			return true, nil
		}
	}
	return false, nil
}

func latestTiCDCRun(log string) string {
	lines := strings.Split(log, "\n")
	start := 0
	for index, line := range lines {
		if strings.Contains(line, `["Welcome to `) || strings.Contains(line, workerLaunchMarker) {
			start = index
		}
	}
	return strings.Join(lines[start:], "\n")
}

func analyzeTiCDCLogs(task Task, logs map[string]string) LogAnalysis {
	out := LogAnalysis{State: task.State, Status: "healthy", Findings: []LogFinding{}}
	if task.State == "failed" && !strings.HasPrefix(task.Error, "启动未完成") {
		failure := latestWriteFailure(logs["table"])
		if failure != nil && failure.Phase != "" {
			out.TargetWriteFailure = failure
		}
		if failure != nil && failure.Phase != "incremental" {
			out.SnapshotWriteFailure = failure
		}
	}
	byKey := make(map[string]int)
	for _, kind := range []string{"table", "view"} {
		for _, line := range strings.Split(logs[kind], "\n") {
			severity, code, advice, message := "", "", "", ""
			view, reason := "", ""
			if logMessageName(line) == "mssql cdc capture job error" {
				severity, code = "error", "mssql_cdc_job_error"
				message = pipelineLogError(line)
				advice = "检查源端 SQL Server Agent 的 CDC 捕获作业历史。源端恢复后，同步会继续使用已有检查点。"
				if strings.HasPrefix(message, "SQL Server CDC job ") && strings.Contains(message, " (error 217):") {
					advice = "源端 CDC 捕获作业触发了 SQL Server 嵌套层数限制。请检查 SQL Server Agent 作业历史和 CDC 扫描会话。如果是 SQL Server 2017 且尚未安装 CU4 修复，请 DBA 核对 KB4073684。"
				}
			}
			if strings.Contains(line, "[WARN]") && strings.Contains(line, "replaced soft deleted conflicting rows") {
				severity, code = "warning", "soft_delete_unique_replaced"
				view = logField(line, "table")
				message = view + " · 已替换占用唯一键的软删除记录"
				advice = "已在同一事务中物理删除冲突的 DELETE 记录并写入新数据；原始日志记录了新行键、被替换行的键和唯一键值。请检查目标表唯一键是否符合业务要求"
			}
			if severity == "" && strings.Contains(line, "[WARN]") && strings.Contains(line, stopTimeoutMarker) {
				severity, code = "warning", "stop_timeout"
				message = "同步进程停止超时（堆栈见日志）"
				advice = "请在同步进度页确认进程退出结果和最后持久化断点。若反复超时，请检查源库网络、会话和大 LOB 读取。"
			}
			if severity == "" && strings.Contains(line, "[WARN]") && strings.Contains(line, "without a snapshot key") {
				severity, code = "warning", "row_key_no_snapshot_key"
				view = logField(line, "source")
				message = view + " · 未设置断点续传列，全量中断后重读整个对象"
				advice = "按整行行键同步的对象没有断点续传列：全量中断或暂停后从头重读该对象（结果仍正确），重复行计数占用内存随行数增长。" +
					"在对象中填写断点续传列（如结算号、时间等，可重复、可为空，但不能是被忽略的列或大字段），重新全量后生效"
			}
			if severity == "" && strings.Contains(line, "[WARN]") && strings.Contains(line, "copies a table keyed by row hash without a gate") {
				severity, code = "warning", "row_key_no_gate"
				view = logField(line, "table")
				message = view + " · 行键表全量复制无闸门，复制期间的变更可能重复"
				if view == "" {
					message = "行键表全量复制无闸门，复制期间的变更可能重复"
				}
				advice = "源库未开启 ALLOW_SNAPSHOT_ISOLATION，按整行行键同步的表在全量复制期间发生的变更可能重复写入目标（无唯一键，无法去重）。" +
					"请执行 ALTER DATABASE [<库名>] SET ALLOW_SNAPSHOT_ISOLATION ON 后重新全量同步，或运行数据校验并修复差异"
			}
			if severity == "" && strings.Contains(line, "[WARN]") && strings.Contains(line, "without a key of its rows") {
				severity, code = "warning", "row_key_copy"
				view, reason = logField(line, "source"), logField(line, "reason")
				message = view + " · 无可靠唯一键，按整行行键同步"
				if view == "" {
					message = "对象无可靠唯一键，按整行行键同步"
				}
				advice = "每行按整行内容哈希生成隐藏主键 _cdc_row_key，源库空值、重复行原样保留；水位轮询与全量同步中该对象只做全量，不跟随增量，" +
					"如需增量请改用日志 CDC，或在对象中指定真正唯一且非空的键，然后重新全量同步"
				if reason != "" {
					advice = "原因：" + reason + "。" + advice
				}
			}
			if severity == "" {
				switch {
				case strings.Contains(line, "[ERROR]"):
					severity = "error"
				case strings.Contains(line, "[WARN]"):
					severity = "warning"
				default:
					continue
				}
				code, advice = classifyTiCDCLog(line)
				message = logMessage(line)
			}
			if message == "" {
				message = strings.TrimSpace(line)
			}
			if len(message) > 500 {
				message = message[:500]
			}
			stamp := ""
			if strings.HasPrefix(line, "[") {
				if end := strings.IndexByte(line, ']'); end > 1 {
					stamp = line[1:end]
				}
			}
			key := kind + ":" + code + ":" + severity + ":" + view
			if index, exists := byKey[key]; exists {
				out.Findings[index].Count++
				out.Findings[index].LastSeenAt = stamp
				out.Findings[index].Message = message
				continue
			}
			byKey[key] = len(out.Findings)
			out.Findings = append(out.Findings, LogFinding{Kind: kind, Severity: severity, Code: code, View: view, Reason: reason, Message: message, Advice: advice, LastSeenAt: stamp, Count: 1})
		}
	}
	if task.State == "failed" {
		out.Status = "error"
		hasError := false
		for _, finding := range out.Findings {
			if finding.Severity == "error" {
				hasError = true
				break
			}
		}
		if !hasError {
			out.Findings = append(out.Findings, LogFinding{Severity: "error", Code: "process_failed", Message: task.Error, Advice: "查看任务原始日志与源库、目标库连接状态", Count: 1})
		}
	} else if len(out.Findings) > 0 {
		out.Status = "warning"
		for _, finding := range out.Findings {
			if finding.Severity == "error" {
				out.Status = "error"
				break
			}
		}
	} else if task.State == "starting" || task.State == "stopped" || task.State == "interrupted" {
		out.Status = "pending"
	}
	return out
}

// Match a structured target error to this worker's terminal error. Older
// workers only reported the table from the snapshot reader.
func latestWriteFailure(log string) *SnapshotWriteFailure {
	lines := strings.Split(latestTiCDCRun(log), "\n")
	terminal := ""
	var legacy *SnapshotWriteFailure
	for i := len(lines) - 1; i >= 0; i-- {
		line := lines[i]
		switch {
		case strings.Contains(logMessageName(line), "applier exited with error"):
			if terminal != "" {
				return nil
			}
			terminal = pipelineLogError(line)
			if terminal == "" {
				return nil
			}
		case terminal != "" && (logMessageName(line) == "target DML write failed" || logMessageName(line) == "target column write failed"):
			reason := pipelineLogError(line)
			schema, table := logField(line, "target_schema"), logField(line, "target_table")
			column, phase := logField(line, "target_column"), logField(line, "phase")
			if reason != "" && schema != "" && table != "" &&
				(phase == "snapshot" || phase == "incremental") && strings.Contains(terminal, reason) {
				return &SnapshotWriteFailure{Object: schema + "." + table, Column: column, Phase: phase, Reason: reason}
			}
		case terminal != "" && strings.HasSuffix(logMessageName(line), "snapshot object read failed") &&
			logFields(line)["phase"] == "flush target":
			reason, object := pipelineLogError(line), logField(line, "table")
			if legacy == nil && reason != "" && object != "" && strings.Contains(terminal, reason) {
				legacy = &SnapshotWriteFailure{Object: object, Reason: reason}
			}
		}
	}
	return legacy
}

func logMessage(line string) string {
	if match := ticdcLogMessage.FindStringSubmatch(line); len(match) == 2 {
		message := match[1]
		prefix := "[error=" + string('"')
		if start := strings.Index(line, prefix); start >= 0 {
			value := line[start+len(prefix):]
			if end := strings.Index(value, string('"')+"]"); end >= 0 {
				return message + ": " + value[:end]
			}
		}
		return message
	}
	return ""
}

func classifyTiCDCLog(line string) (string, string) {
	lower := strings.ToLower(line)
	switch {
	case strings.Contains(lower, "8175") && (strings.Contains(lower, "memory") || strings.Contains(lower, "quota")):
		return "target_memory_quota", "目标内存配额超限（TiDB 8175）；最小分页仍超限时比较会失败，请调整目标内存配额"
	case (strings.Contains(lower, "deadline exceeded") || strings.Contains(lower, "ora-01013")) && (strings.Contains(lower, "snapshot") || strings.Contains(lower, "view")):
		return "oracle_snapshot_timeout", "宽表或复杂视图读取超时；在高级设置中调大 Oracle 全量/校验读取等待时间，再恢复任务"
	case strings.Contains(lower, "enabled redo thread is unavailable"):
		return "oracle_redo_thread_unavailable", "有已启用的 Oracle redo thread 不可用，TiCDC 暂停增量；检查实例与线程状态，恢复 OPEN 后继续"
	case strings.Contains(lower, "rac is not supported") || strings.Contains(lower, "redo threads") && strings.Contains(lower, "not supported"):
		return "oracle_view_redo_threads", "当前视图执行程序不支持此 Oracle 的多个 redo thread；更换兼容的 TiCDC 视图执行程序后重新预检"
	case strings.Contains(lower, "ora-01031") || strings.Contains(lower, "insufficient privileges"):
		return "oracle_privilege", "核对捕获账号的 LogMiner、字典、Flashback 和对象读取权限"
	case strings.Contains(lower, "ora-12514") || strings.Contains(lower, "ora-12154") || strings.Contains(lower, "ora-12541"):
		return "oracle_connection", "核对 Oracle 地址、Service、PDB 服务名和监听器状态"
	case strings.Contains(lower, "ora-00308") || strings.Contains(lower, "ora-01291") || strings.Contains(lower, "archived log") && strings.Contains(lower, "missing"):
		return "oracle_redo_missing", "检查归档日志保留时间；位点丢失时需重新快照"
	case strings.Contains(lower, "ora-00257") || strings.Contains(lower, "ora-19809") || strings.Contains(lower, "ora-19815") || strings.Contains(lower, "archiver error") || strings.Contains(lower, "recovery area") && strings.Contains(lower, "full"):
		return "oracle_archive_full", "Oracle 归档日志区空间不足；由 DBA 清理可删除归档或扩容，恢复归档后检查日志连续性，缺失位点时重新全量"
	case strings.Contains(lower, "no space left on device") || strings.Contains(lower, "disk full") || strings.Contains(lower, "table is full") || strings.Contains(lower, "errno 28"):
		return "storage_full", "磁盘空间不足；暂停新增工作，释放或扩容后确认检查点可写，再从持久化恢复点继续同步"
	case strings.Contains(lower, "access denied") || strings.Contains(lower, "unknown database"):
		return "tidb_access", "核对 TiDB 用户权限、目标 schema 和连接地址"
	case isVectorSetupNotice(line):
		return "vector_type_notice", "所选源表包含 VECTOR 列，请核对目标 TiDB 版本和原生 TiCDC 的 has-vector-type 设置"
	default:
		return "ticdc_log", "查看原始日志及对应进程状态"
	}
}
