// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/lib/pq"
	mssql "github.com/microsoft/go-mssqldb"
	"github.com/sijms/go-ora/v2/network"
)

const maxTargetTableDDLBytes = 256 * 1024

var errManagedOracleTargetDDL = errors.New("Oracle 受管字典任务的结构修复需要恢复完整目标表或显式重新全量同步")
var errPrecreatedTargetDDL = errors.New("当前目标库由用户预建和维护，Web 不执行此项结构修改")

func normalizeTargetTableMode(mode string) string {
	if mode == "" {
		return TargetTableModeAuto
	}
	return mode
}

// Saved SQL takes precedence. Missing SQL falls back to inferred tables;
// explicit existing-table mode remains available when no SQL is supplied.
func targetTableMode(task Task) string {
	mode := normalizeTargetTableMode(task.TargetTableMode)
	if strings.TrimSpace(task.TargetTableDDL) != "" {
		return TargetTableModeManaged
	}
	if task.TargetTableMode == "" && targetEngine(task) != "tidb" {
		return TargetTableModeExisting
	}
	if mode == TargetTableModeManaged {
		return TargetTableModeAuto
	}
	return mode
}

func usesDefaultConversion(task Task) bool {
	// Native TiDB replication reuses and verifies the complete SHOW CREATE TABLE.
	return targetTableMode(task) == TargetTableModeAuto && !(nativeTiDBTask(task) && targetEngine(task) == "tidb")
}

func autoCreateArgs(task Task) []string {
	args := []string{"--create-target-tables"}
	if usesDefaultConversion(task) && task.AllowDefaultLoss {
		args = append(args, "--allow-default-loss")
	}
	return args
}

func validateTargetDDL(engine, mode, ddl string) error {
	mode = normalizeTargetTableMode(mode)
	if mode != TargetTableModeAuto && mode != TargetTableModeExisting && mode != TargetTableModeManaged {
		return errors.New("目标表准备方式只能是 auto、existing 或 managed")
	}
	if len(ddl) > maxTargetTableDDLBytes {
		return errors.New("预置建表 SQL 不能超过 256 KiB")
	}
	if mode != TargetTableModeManaged && strings.TrimSpace(ddl) == "" {
		return nil
	}
	statements, err := splitDialectDDL(ddl, engine)
	if err != nil {
		return err
	}
	if len(statements) == 0 {
		return errors.New("系统执行建表 SQL 模式必须填写 DDL")
	}
	hasTable := false
	for _, statement := range statements {
		normalized := strings.ToUpper(strings.Join(strings.Fields(statement), " "))
		allowed := strings.HasPrefix(normalized, "CREATE DATABASE ") || strings.HasPrefix(normalized, "CREATE SCHEMA ") || strings.HasPrefix(normalized, "CREATE TABLE ") || strings.HasPrefix(normalized, "CREATE INDEX ") || strings.HasPrefix(normalized, "CREATE UNIQUE INDEX ")
		if !allowed {
			return errors.New("预置 SQL 只允许 CREATE DATABASE、CREATE SCHEMA、CREATE TABLE 和 CREATE INDEX")
		}
		if engine == "mssql" && !singleSQLServerCreate(statement) {
			return errors.New("SQL Server 预置 SQL 每条须为独立的普通库、Schema、表或索引定义")
		}
		if strings.HasPrefix(normalized, "CREATE TABLE ") {
			hasTable = true
		}
	}
	if !hasTable {
		return errors.New("预置 SQL 至少需要一条 CREATE TABLE")
	}
	return nil
}

// SQL Server permits multiple statements without a semicolon. Match the outer
// CREATE grammar; the server validates the balanced column/index definitions.
var sqlServerCreateShape = regexp.MustCompile(`(?i)^CREATE\s+(?:(?:DATABASE|SCHEMA)\s+\w+(?:\s+AUTHORIZATION\s+\w+)?|TABLE\s+[\w.]+\s*\(\)|(?:UNIQUE\s+)?INDEX\s+\w+\s+ON\s+[\w.]+\s*\(\)(?:\s+INCLUDE\s*\(\))?)(?:\s+WITH\s*\(\))?(?:\s+ON\s+\w+(?:\s*\(\))?)?\s*$`)

func singleSQLServerCreate(sql string) bool {
	var shape strings.Builder
	var quote byte
	depth := 0
	for i := 0; i < len(sql); i++ {
		ch := sql[i]
		if quote != 0 {
			if ch == quote {
				if i+1 < len(sql) && sql[i+1] == quote {
					i++
				} else {
					quote = 0
				}
			}
			continue
		}
		switch ch {
		case '[', '"', '\'':
			quote = ch
			if ch == '[' {
				quote = ']'
			}
			if depth == 0 {
				shape.WriteString("quoted")
			}
		case '(':
			if depth == 0 {
				shape.WriteString("()")
			}
			depth++
		case ')':
			depth--
			if depth < 0 {
				return false
			}
		default:
			if depth == 0 {
				shape.WriteByte(ch)
			}
		}
	}
	return depth == 0 && quote == 0 && sqlServerCreateShape.MatchString(strings.TrimSpace(shape.String()))
}

func splitDialectDDL(ddl, engine string) ([]string, error) {
	var statements []string
	var quote byte
	start := 0
	for i := 0; i < len(ddl); i++ {
		ch := ddl[i]
		if quote != 0 {
			switch {
			case ch == quote:
				if i+1 < len(ddl) && ddl[i+1] == quote {
					i++ // A doubled delimiter belongs to the quoted name or string.
				} else {
					quote = 0
				}
			case ch == '\\' && quote != '`' && (engine == "mysql" || engine == "tidb"):
				i++ // MySQL strings also allow backslash escapes.
			}
			continue
		}
		switch ch {
		case '\'', '"', '`':
			quote = ch
		case '[':
			if engine == "mssql" {
				quote = ']'
			}
		case ';':
			if statement := strings.TrimSpace(ddl[start:i]); statement != "" {
				statements = append(statements, statement)
			}
			start = i + 1
		default:
			if ch == '#' || strings.HasPrefix(ddl[i:], "--") || strings.HasPrefix(ddl[i:], "/*") || strings.HasPrefix(ddl[i:], "*/") {
				return nil, errors.New("预置建表 SQL 不支持注释，请删除注释后再保存")
			}
		}
	}
	if quote != 0 {
		return nil, errors.New("预置建表 SQL 存在未闭合的引号")
	}
	if statement := strings.TrimSpace(ddl[start:]); statement != "" {
		statements = append(statements, statement)
	}
	if len(statements) > 256 {
		return nil, errors.New("预置建表 SQL 最多包含 256 条语句")
	}
	return statements, nil
}

func (r *runner) prepareTaskCheckpoint(ctx context.Context, t Task) error {
	if r.store.initializeCheckpoint == nil || !usesMySQLCheckpointTable(t) {
		return nil
	}
	password, err := os.ReadFile(r.store.path(t.ID, "target.pwd"))
	if err != nil {
		return err
	}
	return r.store.initializeCheckpoint(ctx, t, string(password))
}

func (r *runner) prepareTargetTables(ctx context.Context, task Task, manual bool) error {
	if targetTableMode(task) != TargetTableModeManaged {
		return nil
	}
	password, err := os.ReadFile(r.store.path(task.ID, "target.pwd"))
	if err != nil {
		return err
	}
	db, err := openTaskTarget(ctx, task, string(password))
	if err != nil {
		return fmt.Errorf("连接目标库失败: %w", redactDBError(err, string(password)))
	}
	defer db.Close()
	return prepareManagedTargetTables(ctx, db, task, string(password), manual)
}

func targetPreparationHasCheckpoint(ctx context.Context, db targetQuerier, task Task) (bool, error) {
	// Check the durable target checkpoint, even if the Web process never
	// recorded a successful start (for example, after a worker crash).
	name := task.ID + "_table"
	query := "SELECT 1 FROM " + checkpointTableSQL(task, "external_source_checkpoint") +
		" WHERE applier_name = " + targetParameter(task, 1)
	args := []any{name}
	if task.Engine == "oracle" && targetEngine(task) == "tidb" {
		// Include the coordinator's child appliers even if isolation was disabled.
		prefix := name + ".oi."
		query += " OR SUBSTR(applier_name, 1, ?) = ?"
		args = append(args, len(prefix), prefix)
	}
	var found int
	err := db.QueryRowContext(ctx, query, args...).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) || targetTableMissing(task, err) {
		return false, nil
	}
	return err == nil, err
}

func prepareManagedTargetTables(ctx context.Context, db *sql.DB, task Task, password string, manual bool) error {
	hasCheckpoint, err := targetPreparationHasCheckpoint(ctx, db, task)
	if err != nil {
		return fmt.Errorf("读取目标恢复点失败: %w", redactDBError(err, password))
	}
	if !hasCheckpoint {
		return executeManagedDDL(ctx, db, task, password)
	}
	missing, err := missingMappedTargetTables(ctx, db, task)
	if err != nil {
		return fmt.Errorf("读取映射目标表失败: %w", redactDBError(err, password))
	}
	if len(missing) > 0 {
		detail := missingMappedTargetTablesDetail(missing) + "；请恢复目标表及其数据，或执行重新全量同步"
		return errors.New(structureFailureSummary([]structureFailure{{"目标恢复点已存在", detail}}))
	}
	if manual {
		return errors.New("目标恢复点已存在，预置建表 SQL 仅在首次启动或重新全量同步时执行")
	}
	return nil
}

func (r *runner) checkInferredTargetPreparation(ctx context.Context, task Task) error {
	password, err := os.ReadFile(r.store.path(task.ID, "target.pwd"))
	if err != nil {
		return err
	}
	db, err := openCheckpointTarget(ctx, task, string(password))
	if err != nil {
		return fmt.Errorf("连接目标库失败: %w", redactDBError(err, string(password)))
	}
	defer db.Close()
	return requireNoInferredTargetCheckpoint(ctx, db, task, string(password))
}

func requireNoInferredTargetCheckpoint(ctx context.Context, db targetQuerier, task Task, password string) error {
	hasCheckpoint, err := targetPreparationHasCheckpoint(ctx, db, task)
	if err != nil {
		return fmt.Errorf("读取目标恢复点失败: %w", redactDBError(err, password))
	}
	if hasCheckpoint {
		return errors.New("目标恢复点已存在，请恢复目标表及其数据，或执行重新全量同步")
	}
	return nil
}

func targetDDLObjectExists(err error) bool {
	var my *mysql.MySQLError
	var pg *pq.Error
	var ms mssql.Error
	var ora *network.OracleError
	switch {
	case errors.As(err, &my):
		return my.Number == 1007 || my.Number == 1050 || my.Number == 1061
	case errors.As(err, &pg):
		return pg.Code == "42P04" || pg.Code == "42P06" || pg.Code == "42P07"
	case errors.As(err, &ms):
		return ms.Number == 1801 || ms.Number == 2714 || ms.Number == 1913
	case errors.As(err, &ora):
		return ora.ErrCode == 955
	}
	return false
}

func executeManagedDDL(ctx context.Context, db *sql.DB, task Task, password string) error {
	if err := validateTargetDDL(targetEngine(task), task.TargetTableMode, task.TargetTableDDL); err != nil {
		return errors.New(structureFailureSummary([]structureFailure{{"预置建表 SQL", err.Error()}}))
	}
	statements, _ := splitDialectDDL(task.TargetTableDDL, targetEngine(task))
	var failures []structureFailure
	for index, statement := range statements {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			if targetDDLObjectExists(err) {
				continue
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failures = append(failures, structureFailure{fmt.Sprintf("第 %d 条预置建表 SQL", index+1), redactDBError(err, password).Error()})
		}
	}
	if len(failures) > 0 {
		return errors.New(structureFailureSummary(failures))
	}
	return nil
}

func targetTableModeCheck(task Task) Check {
	switch targetTableMode(task) {
	case TargetTableModeAuto:
		return Check{Name: "目标表准备方式", OK: true, Detail: "TiCDC 自动创建缺失的目标 Schema 和表"}
	case TargetTableModeExisting:
		return Check{Name: "目标表准备方式", OK: true, Detail: "仅使用用户已创建的目标表，不自动修改表结构"}
	default:
		check := Check{Name: "目标表准备方式", OK: true, Detail: "使用已保存的用户建表 SQL，不再自动推导其他目标表"}
		if views := rowKeyObjects(task); len(views) > 0 && !strings.Contains(strings.ToLower(task.TargetTableDDL), rowKeyColumn) {
			check.OK = false
			check.Detail = "对象 " + strings.Join(views, "、") + " 按整行行键同步，建表 SQL 须为其目标表加上 " + rowKeyColumnDDL + " 并设为主键"
		}
		return check
	}
}

// rowKeyColumn is the hidden key column of the target table of an object
// without a key of its rows: TiCDC keys each row by a hash of its content.
const (
	rowKeyColumn    = "_cdc_row_key"
	rowKeyColumnDDL = "`_cdc_row_key` VARCHAR(64) NOT NULL"
)

// objectRowKey reports whether an object is keyed by the hash of its rows.
func objectRowKey(object Object) bool {
	return keyIsRowKey(object.Key)
}

// keyIsRowKey reports whether a key names the row key alone.
func keyIsRowKey(key []string) bool {
	return len(key) == 1 && strings.EqualFold(strings.TrimSpace(key[0]), rowKeyColumn)
}

// taskHasRowKeyTable reports whether a task keys a table by the hash of its
// rows.
func taskHasRowKeyTable(task Task) bool {
	for _, object := range task.Objects {
		if object.Kind == "table" && objectRowKey(object) {
			return true
		}
	}
	return false
}

// rowKeySupported reports whether the source can use a row hash for a table.
func rowKeySupported(t Task, o Object) bool {
	if o.Kind != "table" {
		return false
	}
	if taskSnapshotOnly(t) || taskWatermark(t) {
		return true
	}
	switch t.Engine {
	case "oracle", "mssql", "mysql", "postgres", "dameng":
		return true
	}
	return false
}

// rowKeyObjects lists the sources of the objects of a task keyed by the hash
// of their rows.
func rowKeyObjects(task Task) []string {
	var out []string
	for _, object := range task.Objects {
		if objectRowKey(object) {
			out = append(out, object.Source)
		}
	}
	return out
}

func tidbTargetTablesCheck(ctx context.Context, target Endpoint, task Task) Check {
	check := Check{Name: "TiDB 目标表"}
	db, err := openDB(ctx, "tidb", target)
	if err != nil {
		check.Detail = redactDBError(err, target.Password).Error()
		return check
	}
	defer db.Close()
	checkedNames := checkInitialTargetNames(task)
	if checkedNames {
		if names := mappedTargetTablesCheck(ctx, db, task, target.Password); !names.OK {
			return names
		}
	}
	var failures []structureFailure
	for _, object := range task.Objects {
		if !checkedNames {
			var count int
			err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?", object.TargetSchema, object.TargetTable).Scan(&count)
			if err != nil {
				check.Detail = redactDBError(err, target.Password).Error()
				return check
			}
			if count == 0 {
				failures = append(failures, structureFailure{object.TargetSchema + "." + object.TargetTable, "缺少目标表"})
				continue
			}
		}
		if !objectRowKey(object) {
			continue
		}
		// TiCDC writes the rows of such an object by their hash key
		var key string
		err = db.QueryRowContext(ctx, `SELECT IFNULL(GROUP_CONCAT(column_name ORDER BY ordinal_position), '') FROM information_schema.key_column_usage
 WHERE table_schema = ? AND table_name = ? AND constraint_name = 'PRIMARY'`, object.TargetSchema, object.TargetTable).Scan(&key)
		if err != nil {
			check.Detail = redactDBError(err, target.Password).Error()
			return check
		}
		if !strings.EqualFold(key, rowKeyColumn) {
			check.SQL = "ALTER TABLE <目标表> ADD COLUMN " + rowKeyColumnDDL + ";\n-- 并把主键改为 (`_cdc_row_key`)；已有数据时建议改用自动建表后重新全量同步"
			failures = append(failures, structureFailure{object.TargetSchema + "." + object.TargetTable, "按整行行键同步的目标表须以 " + rowKeyColumnDDL + " 为主键"})
		}
	}
	if len(failures) > 0 {
		check.Detail = structureFailureSummary(failures)
		return check
	}
	check.OK = true
	check.Detail = fmt.Sprintf("%d 个映射目标表均已存在", len(task.Objects))
	return check
}

func (r *runner) updateTargetTables(id string, config TargetTableConfig) (Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.processes[id]) > 0 || r.preflight[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] {
		return Task{}, errors.New("请先暂停或停止任务，再修改目标表准备方式")
	}
	if err := r.store.update(id, func(task *Task) error {
		if task.Incremental != nil {
			return errors.New("仅增量任务固定使用已有目标表")
		}
		if err := validateTargetDDL(targetEngine(*task), config.Mode, config.DDL); err != nil {
			return err
		}
		if task.State == "running" || task.State == "starting" || task.State == "stopping" || task.State == "pausing" {
			return errors.New("请先暂停或停止任务，再修改目标表准备方式")
		}
		mode := targetTableMode(Task{TargetTableMode: config.Mode, TargetTableDDL: config.DDL})
		if task.oracleDictionaryGeneration == oracleDictionaryManaged && mode == TargetTableModeManaged {
			return errOracleDictionaryRecovery
		}
		if nativeTiDBTask(*task) {
			state, err := readNativeState(r.store.path(id, "tidb-native.json"))
			if err != nil && !os.IsNotExist(err) {
				return err
			}
			if state.StartTS != 0 || state.SnapshotTS != 0 || state.FeedCreationPending || state.Complete {
				if mode != TargetTableModeManaged || targetTableMode(*task) != TargetTableModeManaged || targetEngine(*task) == "tidb" {
					return errors.New("TiDB 原生任务已绑定起点，须保留原建表策略")
				}
				allowed, err := nativeBootstrapCanRetryDDL(filepath.Dir(r.store.path(id, "task.json")), state, *task)
				if err != nil {
					return err
				}
				if !allowed {
					return errors.New("TiDB 原生任务已绑定起点，须保留原建表策略")
				}
				if err := r.requireNoResidualProcesses(*task); err != nil {
					return err
				}
			}
			if len(state.TablePreparation) > 0 && targetTableMode(*task) != mode {
				return errors.New("已有原生建表记录，可修订当前模式的 SQL")
			}
		}
		task.TargetTableMode = mode
		task.TargetTableDDL = strings.TrimSpace(config.DDL)
		task.AllowDefaultLoss = usesDefaultConversion(*task) && config.AllowDefaultLoss
		return validateTaskTarget(*task)
	}); err != nil {
		return Task{}, err
	}
	updated, _ := r.store.get(id)
	return updated, nil
}

func (r *runner) applyTargetTables(ctx context.Context, id string) error {
	r.mu.Lock()
	if len(r.processes[id]) > 0 || r.preflight[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] {
		r.mu.Unlock()
		return errors.New("请先暂停或停止任务，再修复目标表结构")
	}
	task, ok := r.store.get(id)
	if ok {
		if err := validateEditionTask(task); err != nil {
			r.mu.Unlock()
			return err
		}
		if targetEngine(task) != "tidb" && targetTableMode(task) != TargetTableModeManaged {
			r.mu.Unlock()
			return errPrecreatedTargetDDL
		}
		if task.oracleDictionaryGeneration == oracleDictionaryManaged {
			r.mu.Unlock()
			return errManagedOracleTargetDDL
		}
		if nativeTiDBTask(task) {
			r.mu.Unlock()
			return errors.New("TiDB 原生任务在启动时准备目标表")
		}
		if err := r.requireNoResidualProcesses(task); err != nil {
			r.mu.Unlock()
			return err
		}
		if err := r.requireTargetAvailable(task); err != nil {
			r.mu.Unlock()
			return err
		}
		r.preflight[id] = true
	}
	r.mu.Unlock()
	if !ok {
		return os.ErrNotExist
	}
	defer func() {
		r.mu.Lock()
		delete(r.preflight, id)
		r.mu.Unlock()
	}()
	if task.State == "running" || task.State == "starting" || task.State == "stopping" || task.State == "pausing" {
		return errors.New("请先暂停或停止任务，再修复目标表结构")
	}
	switch targetTableMode(task) {
	case TargetTableModeManaged:
		// A saved user definition is authoritative. Do not infer another
		// definition for any table that the SQL was expected to create.
		return r.prepareTargetTables(ctx, task, true)
	case TargetTableModeAuto:
		if err := r.checkInferredTargetPreparation(ctx, task); err != nil {
			return err
		}
		return r.prepareInferredTargetTables(ctx, task)
	default:
		return errors.New("当前任务仅使用用户维护的目标表；请先补充建表 SQL或切换为自动创建")
	}
}

func (r *runner) prepareInferredTargetTables(ctx context.Context, task Task) error {
	for _, kind := range kinds(task) {
		data, err := mapping(task, kind)
		if err != nil {
			return err
		}
		if err := os.WriteFile(r.store.path(task.ID, kind+"s.json"), data, 0600); err != nil {
			return err
		}
		cmd, err := r.command(task, kind, "sync")
		if err != nil {
			return err
		}
		args := append([]string(nil), cmd.Args[1:]...)
		args = append(args, "--prepare-target-tables-only")
		prepare := exec.CommandContext(ctx, cmd.Path, args...)
		prepare.Env = cmd.Env
		// Manual preparation uses the same per-kind log and progress ledger as a worker.
		file, err := os.OpenFile(r.store.path(task.ID, kind+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		writer := &redactingLog{file: file, secrets: taskSecrets(r.store, task.ID)}
		if _, err = fmt.Fprintf(writer, "[%s] [INFO] %s\n", time.Now().Format("2006/01/02 15:04:05.000 -07:00"), structurePreparationMarker); err != nil {
			writer.Close()
			return err
		}
		var output bytes.Buffer
		writer.mirror = &output
		prepare.Stdout, prepare.Stderr = writer, writer
		err = prepare.Run()
		closeErr := writer.Close()
		if err == nil && closeErr != nil {
			return closeErr
		}
		if err != nil {
			detail := strings.TrimSpace(output.String())
			if detail == "" {
				detail = err.Error()
			}
			return fmt.Errorf("自动推导并创建%s目标表失败: %s", map[string]string{"table": "表", "view": "视图"}[kind], detail)
		}
	}
	return nil
}

func (r *runner) repairTargetStructure(id string) error {
	task, ok := r.store.get(id)
	if !ok {
		return os.ErrNotExist
	}
	if err := validateEditionTask(task); err != nil {
		return err
	}
	if targetEngine(task) != "tidb" {
		return errPrecreatedTargetDDL
	}
	// Recreating an empty target under an applied checkpoint would lose the
	// already applied history. Refuse before pausing an active worker.
	if task.oracleDictionaryGeneration == oracleDictionaryManaged {
		return errManagedOracleTargetDDL
	}
	if nativeTiDBTask(task) {
		return errors.New("TiDB 原生任务在启动时准备目标表")
	}
	resumeAfter := task.State == "running" || task.State == "failed" || task.State == "interrupted"
	if task.State == "running" {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		switch targetTableMode(task) {
		case TargetTableModeAuto:
			if err := r.checkInferredTargetPreparation(ctx, task); err != nil {
				return err
			}
		case TargetTableModeManaged:
			return errors.New("运行中的任务须先暂停，再检查目标结构及恢复点")
		default:
			return errors.New("当前任务仅使用用户维护的目标表，请先恢复目标表及其数据")
		}
		if err := r.pause(id); err != nil {
			return fmt.Errorf("自动暂停同步失败: %w", err)
		}
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			current, exists := r.store.get(id)
			if !exists {
				return os.ErrNotExist
			}
			if current.State == "paused" && len(current.PIDs) == 0 {
				break
			}
			if current.State == "failed" {
				return fmt.Errorf("自动暂停同步失败: %s", current.Error)
			}
			time.Sleep(50 * time.Millisecond)
		}
		current, _ := r.store.get(id)
		if current.State != "paused" || len(current.PIDs) != 0 {
			return errors.New("等待同步进程安全暂停超时；任务将保持暂停，请确认进程退出后重试")
		}
	} else if task.State != "paused" && task.State != "stopped" && task.State != "failed" && task.State != "interrupted" {
		return errors.New("当前任务状态不支持修复目标表结构")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := r.applyTargetTables(ctx, id); err != nil {
		return err
	}
	if resumeAfter {
		if err := r.startAttempt(id, false); err != nil {
			return fmt.Errorf("目标表结构已修复，但自动恢复同步失败: %w", err)
		}
	}
	return r.compareWithTrigger(id, "schema-repair", false, nil)
}

// Use the same ordinary-table conversion and catalog comparison as the
// worker. Keep the temporary mapping and log separate from a running task.
func (r *runner) existingStructureCheck(ctx context.Context, task Task) []Check {
	mode := targetTableMode(task)
	checkExisting := mode == TargetTableModeExisting || mode == TargetTableModeManaged && targetEngine(task) != "tidb"
	if !CommunityEdition || !checkExisting || nativeTiDBTask(task) || task.ObjectFailurePolicy == "isolate" || taskWatermark(task) || taskSnapshotOnly(task) && !consistentSnapshotOnly(task) && !ordinarySnapshot(task) || datafileSnapshotOnly(task) {
		return nil
	}
	check := Check{Name: "预建目标表结构"}
	if err := r.checkTableDefinitions(ctx, task, "--validate-target-tables-only"); err != nil {
		check.Detail = err.Error()
	} else {
		check.OK = true
		check.Detail = "映射字段、可写性及行键已通过引擎目录校验"
	}
	return []Check{check}
}

func (r *runner) hasTargetBaseline(ctx context.Context, task Task, password string) (bool, error) {
	if nativeTiDBTask(task) {
		state, err := readNativeState(r.store.path(task.ID, "tidb-native.json"))
		if os.IsNotExist(err) {
			return false, nil
		}
		return state.StartTS != 0, err
	}
	db, err := openCheckpointTarget(ctx, task, password)
	if err != nil {
		return false, err
	}
	defer db.Close()
	return targetPreparationHasCheckpoint(ctx, db, task)
}

func (r *runner) targetDefaultCheck(ctx context.Context, task Task, password string) Check {
	check := Check{Name: "自动建表默认值"}
	found, err := r.hasTargetBaseline(ctx, task, password)
	if err != nil {
		check.Detail = "读取目标恢复点失败：" + redactDBError(err, password).Error()
		return check
	}
	if found {
		check.OK, check.Detail = true, "沿用已有恢复点，本次启动跳过自动建表"
		return check
	}
	if err := r.checkTableDefinitions(ctx, task, "--check-defaults-only"); err != nil {
		check.Detail = err.Error()
		return check
	}
	check.OK, check.Detail = true, "映射后的列默认值检查通过"
	if task.AllowDefaultLoss {
		check.Level, check.Detail = CheckWarning, "本任务已允许自动建表时跳过不兼容的文本默认值或转换空字符串和 UTC 时间默认值"
	}
	return check
}

func (r *runner) checkTableDefinitions(ctx context.Context, task Task, flag string) error {
	if nativeTiDBTask(task) {
		// The cross-database bootstrap reads the TiDB catalog with the MySQL driver.
		task.Engine = "mysql"
	}
	cmd, err := r.command(task, "table", "sync")
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "tibridge-preflight-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "tables.json")
	data, err := mapping(task, "table")
	if err != nil {
		return err
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		return err
	}
	args := append([]string(nil), cmd.Args[1:]...)
	for i := 0; i+1 < len(args); i++ {
		switch args[i] {
		case "--mapping":
			args[i+1] = path
		case "--log-file":
			args[i+1] = filepath.Join(dir, "preflight.log")
		}
	}
	probe := exec.CommandContext(ctx, cmd.Path, append(args, flag)...)
	probe.Env = cmd.Env
	output, err := probe.CombinedOutput()
	if err != nil {
		detail := strings.TrimSpace(RedactPublicText(string(output), taskSecrets(r.store, task.ID)...))
		if summary := engineStructureSummary(detail); summary != "" {
			return errors.New(summary)
		}
		if detail != "" {
			return errors.New(detail)
		}
		return err
	}
	return nil
}
