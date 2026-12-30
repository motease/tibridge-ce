// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

const resyncChallengeTTL = 5 * time.Minute

// ResyncPlan is the server-authoritative impact list shown before a destructive
// full resync. The challenge is short lived, single use and bound to this exact
// task configuration.
type ResyncPlan struct {
	Challenge        string   `json:"challenge"`
	ExpiresAt        string   `json:"expires_at"`
	TaskID           string   `json:"task_id"`
	TaskName         string   `json:"task_name"`
	TargetAddress    string   `json:"target_address"`
	TargetDatabase   string   `json:"target_database,omitempty"`
	TargetObjects    []string `json:"target_objects"`
	ConfirmationText string   `json:"confirmation_text"`
	ResetAction      string   `json:"reset_action"`
}

type ResyncRequest struct {
	Challenge        string `json:"challenge"`
	ConfirmationText string `json:"confirmation_text"`
}

type resyncChallenge struct {
	TaskID      string
	TaskName    string
	Fingerprint string
	ExpiresAt   time.Time
	Targets     []resyncRelation
}

func (c *Controller) PrepareResync(id string) (ResyncPlan, error) {
	group, err := c.runner.resyncGroup(id)
	if err != nil {
		return ResyncPlan{}, err
	}
	task := group.combined
	if err := c.checkResyncMembers(context.Background(), group); err != nil {
		return ResyncPlan{}, err
	}
	targets := resyncTargets(task)
	if targetEngine(task) == "postgres" {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, err := c.openResyncTarget(ctx, task)
		if err != nil {
			return ResyncPlan{}, err
		}
		defer db.Close()
		scope, err := readPostgresResyncScope(ctx, db, targets)
		if err != nil {
			return ResyncPlan{}, fmt.Errorf("读取目标表分区范围失败: %w", err)
		}
		targets = scope.affected
	}
	token, err := randomResyncToken()
	if err != nil {
		return ResyncPlan{}, err
	}
	now := time.Now()
	if c.resyncNow != nil {
		now = c.resyncNow()
	}
	challenge := resyncChallenge{TaskID: id, TaskName: task.Name, Fingerprint: group.fingerprint(), ExpiresAt: now.Add(resyncChallengeTTL), Targets: targets}
	c.resyncMu.Lock()
	if c.resyncChallenges == nil {
		c.resyncChallenges = make(map[string]resyncChallenge)
	}
	for key, candidate := range c.resyncChallenges {
		if !candidate.ExpiresAt.After(now) || candidate.TaskID == id {
			delete(c.resyncChallenges, key)
		}
	}
	c.resyncChallenges[token] = challenge
	c.resyncMu.Unlock()
	database := task.Target.Database
	if targetEngine(task) == "oracle" {
		database = task.Target.Service
	}
	return ResyncPlan{
		Challenge: token, ExpiresAt: challenge.ExpiresAt.UTC().Format(time.RFC3339), TaskID: id,
		TaskName: task.Name, TargetAddress: task.Target.Address, TargetDatabase: database, TargetObjects: resyncNames(targets),
		ConfirmationText: task.Name, ResetAction: group.action(),
	}, nil
}

func (c *Controller) Resync(id string, request ResyncRequest) error {
	if request.Challenge == "" {
		return errors.New("重新同步确认已失效，请重新发起")
	}
	now := time.Now()
	if c.resyncNow != nil {
		now = c.resyncNow()
	}
	c.resyncMu.Lock()
	challenge, ok := c.resyncChallenges[request.Challenge]
	if !ok || challenge.TaskID != id || !challenge.ExpiresAt.After(now) {
		if ok {
			delete(c.resyncChallenges, request.Challenge)
		}
		c.resyncMu.Unlock()
		return errors.New("重新同步确认已失效，请重新发起")
	}
	if request.ConfirmationText != challenge.TaskName {
		c.resyncMu.Unlock()
		return errors.New("请输入完整任务名称以确认重新同步")
	}
	delete(c.resyncChallenges, request.Challenge)
	c.resyncMu.Unlock()

	return c.groupOperation(id, func(_ Task, _ []Task) error {
		group, err := c.runner.resyncGroup(id)
		if err != nil {
			return err
		}
		if group.fingerprint() != challenge.Fingerprint {
			return errors.New("任务配置或状态已变化，请重新确认")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		for _, member := range group.members {
			if member.PGOrderedCommit {
				if err := checkPGOrderedCommitEngine(ctx, c.runner.cdc); err != nil {
					return err
				}
				break
			}
		}
		if err := c.checkResyncMembers(ctx, group); err != nil {
			return err
		}
		if err := c.cleanupMerged(group.combined); err != nil {
			return err
		}
		err = c.executeResync(ctx, group, challenge)
		for _, member := range group.members {
			c.invalidateTaskStatistics(member.ID)
		}
		if err != nil {
			return err
		}
		return c.resumeTableWorkers(c.store.tableWorkers(id))
	})
}

func (c *Controller) checkResyncDDL(ctx context.Context, task Task) error {
	ctx, cancel := context.WithTimeout(ctx, taskPreflightBudget(task))
	defer cancel()
	if usesDefaultConversion(task) {
		if err := c.runner.checkTableDefinitions(ctx, task, "--check-defaults-only"); err != nil {
			return fmt.Errorf("重新全量前无法确认目标表可重建：%w", err)
		}
	}
	if !oracleSQLServerAutoTarget(task) {
		return nil
	}
	password, err := os.ReadFile(c.store.path(task.ID, "source.pwd"))
	if err != nil {
		return err
	}
	source := task.Source
	source.Password = string(password)
	// Every mapped table is recreated, even if it can be used as-is today.
	if check := oracleSQLServerNumericCheck(ctx, task, source, task.Objects); !check.OK {
		return fmt.Errorf("重新全量前无法确认目标表可重建: %s", check.Detail)
	}
	return nil
}

func randomResyncToken() (string, error) {
	data := make([]byte, 32)
	if _, err := rand.Read(data); err != nil {
		return "", err
	}
	return hex.EncodeToString(data), nil
}

func resyncFingerprint(task Task) string {
	data, _ := json.Marshal(struct {
		ID               string
		Name             string
		State            string
		Engine           string
		TargetEngine     string
		Source           Endpoint
		Target           Endpoint
		Objects          []Object
		TargetTableMode  string
		TargetTableDDL   string
		AllowDefaultLoss bool
	}{task.ID, task.Name, task.State, task.Engine, targetEngine(task), task.Source, task.Target, task.Objects, task.TargetTableMode, task.TargetTableDDL, task.AllowDefaultLoss})
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func resyncTargetObjects(task Task) []string {
	return resyncNames(resyncTargets(task))
}

func resyncResetAction(task Task) string {
	if targetTableMode(task) == TargetTableModeExisting {
		return "清空目标表数据并保留用户维护的表结构"
	}
	return "删除目标表，由当前目标表准备方式重新创建"
}

type ResyncProgress struct {
	Stage     string `json:"stage"`
	Detail    string `json:"detail"`
	Completed int    `json:"completed"`
	Total     int    `json:"total"`
	StartedAt string `json:"started_at"`
	UpdatedAt string `json:"updated_at"`
}

func (c *Controller) updateResyncProgress(id, stage, detail string, completed, total int) error {
	return c.store.update(id, func(task *Task) error {
		progress := ResyncProgress{}
		if task.ResyncProgress != nil {
			progress = *task.ResyncProgress
		}
		progress.Stage, progress.Detail = stage, detail
		progress.Completed, progress.Total = completed, total
		progress.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		task.ResyncProgress = &progress
		return nil
	})
}

func (c *Controller) openResyncTarget(ctx context.Context, task Task) (*sql.DB, error) {
	password, err := os.ReadFile(c.store.path(task.ID, "target.pwd"))
	if err != nil {
		return nil, err
	}
	target := task.Target
	target.Password = string(password)
	engine := targetEngine(task)
	if engine == "mysql" || engine == "tidb" {
		// A destination schema may first be created by the replacement copy.
		target.Database = ""
	}
	db, err := openDBWithReadTimeout(ctx, engine, target, 10*time.Minute)
	if err != nil {
		return nil, fmt.Errorf("连接 %s 目标库失败: %w", engineLabel(engine), err)
	}
	return db, nil
}

func (c *Controller) checkResyncSourceIsolation(ctx context.Context, db targetQuerier, task Task, targets []resyncRelation) error {
	overlaps := sourceTargetOverlapsWith(task, targets)
	if len(overlaps) == 0 {
		return nil
	}
	secret, err := os.ReadFile(c.store.path(task.ID, "source.pwd"))
	if err != nil {
		return err
	}
	source := task.Source
	source.Password = string(secret)
	var container string
	if targetEngine(task) == "oracle" {
		container, err = oracleSessionContainer(ctx, db)
		if err != nil {
			return err
		}
	}
	same, err := sourceTargetDatabaseIdentity(ctx, task, source, db, container)
	if err != nil {
		return fmt.Errorf("源表和目标表同名，无法确认源库和目标库是否隔离: %w", redactDBError(err, source.Password))
	}
	if same {
		return fmt.Errorf("源表和目标表重合，无法重新全量: %s", strings.Join(overlaps, "、"))
	}
	return nil
}

func (c *Controller) checkPostgresResyncPeer(ctx context.Context, db targetQuerier, task, peer Task) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	secret, err := os.ReadFile(c.store.path(peer.ID, "target.pwd"))
	if err != nil {
		return false, err
	}
	source := peer.Target
	source.Password = string(secret)
	same, err := sourceTargetDatabaseIdentity(ctx, Task{Engine: "postgres", Target: task.Target}, source, db, "")
	if err != nil {
		return false, redactDBError(err, source.Password)
	}
	return same, nil
}

func (c *Controller) executeResync(ctx context.Context, group resyncGroup, challenge resyncChallenge) error {
	task := group.combined
	db, err := c.openResyncTarget(ctx, task)
	if err != nil {
		return err
	}
	defer db.Close()
	engine := targetEngine(task)
	targets := resyncTargets(task)
	keep, _ := group.splitTargets(targets)
	claims, ddlTargets := targets, targets
	var session resyncSQL
	var tx *sql.Tx
	if engine == "postgres" || engine == "mssql" {
		tx, err = db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		session = tx
	} else {
		conn, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		session = conn
	}
	for _, member := range group.members {
		if engine != "tidb" && targetTableMode(member) == TargetTableModeExisting {
			if check := mappedTargetTablesCheck(ctx, session, member, ""); !check.OK {
				return errors.New(check.Detail)
			}
		}
	}
	if engine == "postgres" {
		scope, err := lockPostgresResyncScope(ctx, tx, task, targets, challenge.Targets)
		if err != nil {
			return err
		}
		if existingRoots, _ := group.splitTargets(scope.roots); len(existingRoots) != len(keep) {
			return errors.New("部分目标表已不存在，请重新核对目标表")
		}
		claims, ddlTargets = scope.claimed, scope.roots
	}
	if err := c.checkResyncSourceIsolation(ctx, session, task, claims); err != nil {
		return err
	}
	if engine == "mysql" {
		var version string
		if err := session.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
			return err
		}
		if strings.Contains(strings.ToLower(version), "tidb") {
			return errors.New("目标是 TiDB 服务，请核对任务的目标库类型")
		}
		if err := checkMySQLResyncForeignKeys(ctx, session, ddlTargets); err != nil {
			return err
		}
	}
	keep, recreate := group.splitTargets(ddlTargets)
	statements, err := resyncTableStatements(ctx, session, task, keep, true)
	if err != nil {
		return err
	}
	drops, err := resyncTableStatements(ctx, session, task, recreate, false)
	if err != nil {
		return err
	}
	statements = append(statements, drops...)

	var resolvePostgresAlias func(Task) (bool, error)
	if engine == "postgres" {
		resolvePostgresAlias = func(peer Task) (bool, error) {
			return c.checkPostgresResyncPeer(ctx, session, task, peer)
		}
	}
	// Reserve the verified physical scope before retiring local recovery state.
	return c.runner.fullResync(ctx, task.ID, challenge.Fingerprint, claims, resolvePostgresAlias, func(ctx context.Context, task Task) error {
		for _, member := range group.members {
			if err := c.resetNativeMember(ctx, member); err != nil {
				return err
			}
		}
		if engine == "tidb" && len(keep) > 0 {
			if _, err := session.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS = 0"); err != nil {
				return fmt.Errorf("关闭目标表外键检查失败: %w", err)
			}
		}
		if err := c.applyResyncReset(ctx, session, group, statements, len(ddlTargets)); err != nil {
			return err
		}
		if tx != nil {
			return tx.Commit()
		}
		return nil
	})
}

type resyncSQL interface {
	targetQuerier
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

type resyncTableStatement struct {
	name string
	sql  string
}

func resyncTableStatements(ctx context.Context, db resyncSQL, task Task, targets []resyncRelation, existing bool) ([]resyncTableStatement, error) {
	engine := targetEngine(task)
	action := "DROP TABLE IF EXISTS "
	if existing {
		action = "TRUNCATE TABLE "
	} else if engine == "oracle" {
		action = "DROP TABLE "
	}
	statements := make([]resyncTableStatement, 0, len(targets))
	relations := make([]string, 0, len(targets))
	for _, target := range targets {
		name := target.name()
		schema, table := target.schema, target.table
		relation := targetTableSQL(task, schema, table)
		if engine == "oracle" {
			schema, table, err := oracleMappedTarget(ctx, db, schema, table)
			if !existing && errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("读取目标表 %s 失败: %w", name, err)
			}
			relation = quoteTargetIdentifier(schema, `"`) + "." + quoteTargetIdentifier(table, `"`)
		}
		if engine == "postgres" {
			if existing {
				var partitioned bool
				err := db.QueryRowContext(ctx, "SELECT relkind = 'p' FROM pg_class WHERE oid = to_regclass($1)", relation).Scan(&partitioned)
				if err != nil {
					return nil, fmt.Errorf("读取目标表 %s 失败: %w", name, err)
				}
				// Clear a partitioned table's storage, but keep independent
				// inheritance children outside an ordinary table's reset.
				if !partitioned {
					relation = "ONLY " + relation
				}
			}
			relations = append(relations, relation)
			continue
		}
		statements = append(statements, resyncTableStatement{name: name, sql: action + relation})
	}
	if len(relations) != 0 {
		// A single statement can handle foreign keys between mapped tables
		// without cascading to a table outside the task.
		statements = append(statements, resyncTableStatement{name: "任务内目标表", sql: action + strings.Join(relations, ", ")})
	}
	return statements, nil
}

func (c *Controller) applyResyncReset(ctx context.Context, db resyncSQL, group resyncGroup, statements []resyncTableStatement, total int) error {
	task := group.combined
	action := group.action()
	for index, stmt := range statements {
		if err := c.updateResyncProgress(task.ID, "targets", "正在准备 "+stmt.name+"；"+action, index, total); err != nil {
			return err
		}
		if _, err := db.ExecContext(ctx, stmt.sql); err != nil {
			if targetEngine(task) == "oracle" && strings.HasPrefix(stmt.sql, "DROP TABLE ") && targetTableMissing(task, err) {
				continue
			}
			return fmt.Errorf("清理目标表 %s 失败: %w", stmt.name, err)
		}
	}
	if err := c.updateResyncProgress(task.ID, "checkpoints", "目标表已准备，正在清理旧断点和读取策略", total, total); err != nil {
		return err
	}
	for _, member := range group.members {
		if err := deleteTaskCheckpoints(ctx, db, member); err != nil {
			return err
		}
	}
	return nil
}

func deleteTaskCheckpoints(ctx context.Context, db resyncSQL, task Task) error {
	if nativeTiDBTask(task) {
		return nil
	}
	if taskUsesPortableTarget(task) {
		return deletePortableTaskCheckpoints(ctx, db, task)
	}
	clauses := make([]string, 0, len(kinds(task)))
	args := make([]interface{}, 0, len(kinds(task))*2)
	appliers := make([]string, 0, len(kinds(task)))
	applierArgs := make([]interface{}, 0, len(kinds(task)))
	for _, kind := range kinds(task) {
		name := task.ID + "_" + kind
		prefix := name + "."
		// Include per-View policy/recovery markers and isolated object tasks,
		// even if isolation was disabled after the previous run.
		match := "(applier_name = ? OR SUBSTR(applier_name, 1, ?) = ?)"
		clauses = append(clauses, "("+match+" AND source_id = ?)")
		args = append(args, name, len(prefix), prefix, task.Engine+":"+task.ID+":"+kind)
		appliers = append(appliers, match)
		applierArgs = append(applierArgs, name, len(prefix), prefix)
	}
	if len(clauses) == 0 {
		return errors.New("任务没有可重新同步的对象")
	}
	_, err := db.ExecContext(ctx, "DELETE FROM tidb_cdc.external_source_checkpoint WHERE "+strings.Join(clauses, " OR "), args...)
	if err != nil && !missingStateTable(err) {
		return fmt.Errorf("清理任务恢复点失败: %w", err)
	}
	// the state of the objects keyed by row hash: the deletes the checkpoint
	// does not cover yet, and the positions that gate the copies of tables
	stateTables := []string{"external_source_row_key_deletes", "external_source_row_key_gates", "external_source_snapshot_progress"}
	if task.Engine == "oracle" {
		// Both Oracle protocol generations survive ordinary restart.
		stateTables = append(stateTables, "external_source_watermarks", oracleDictionaryTable)
	}
	for _, table := range stateTables {
		_, err := db.ExecContext(ctx, "DELETE FROM tidb_cdc."+table+" WHERE "+strings.Join(appliers, " OR "), applierArgs...)
		if err != nil && !missingStateTable(err) {
			return fmt.Errorf("清理任务同步状态 %s 失败: %w", table, err)
		}
	}
	if task.PGOrderedCommit {
		scope, err := pgOrderedCommitScope(task)
		if err != nil {
			return err
		}
		if _, err := db.ExecContext(ctx, "DELETE FROM tidb_cdc.pg_ordered_commit WHERE scope = ?", scope); err != nil && !missingStateTable(err) {
			return fmt.Errorf("清理任务有序提交位点失败: %w", err)
		}
	}
	return nil
}

// Match Engine app.newSink and defaultSlotName. Web task IDs are ASCII,
// limited to 48 bytes and only '$' needs replacing in a PostgreSQL slot.
func pgOrderedCommitScope(task Task) (string, error) {
	data, err := mapping(task, "table")
	if err != nil {
		return "", err
	}
	applier := task.ID + "_table"
	slot := "ticdc_" + strings.ReplaceAll(strings.ToLower(applier), "$", "_")
	identity := strings.Join([]string{"postgres:" + task.ID + ":table", applier, task.Source.Address,
		task.Source.Database, slot, string(data)}, "\x00")
	digest := sha256.Sum256([]byte(identity))
	return hex.EncodeToString(digest[:]), nil
}

func deletePortableTaskCheckpoints(ctx context.Context, db resyncSQL, task Task) error {
	engine := targetEngine(task)
	const checkpoint = "external_source_checkpoint"
	progress := "external_source_snapshot_progress"
	if engine == "oracle" {
		// The Oracle engine uses its 30-character identifier limit here.
		progress = "es_snapshot_progress"
	}
	param := targetParameter(task, 1)
	for _, name := range []string{checkpoint, progress} {
		relation := checkpointTableSQL(task, name)
		var exists bool
		switch engine {
		case "postgres":
			if err := db.QueryRowContext(ctx, "SELECT to_regclass($1) IS NOT NULL", relation).Scan(&exists); err != nil {
				return err
			}
		case "mssql":
			if err := db.QueryRowContext(ctx, "SELECT CASE WHEN OBJECT_ID(@p1, 'U') IS NULL THEN 0 ELSE 1 END", relation).Scan(&exists); err != nil {
				return err
			}
		case "oracle":
			exists = true
		}
		if !exists {
			continue
		}
		for _, kind := range kinds(task) {
			query, args := "DELETE FROM "+relation+" WHERE applier_name = "+param, []any{task.ID + "_" + kind}
			if name == checkpoint {
				query += " AND source_id = " + targetParameter(task, 2)
				args = append(args, task.Engine+":"+task.ID+":"+kind)
			}
			if _, err := db.ExecContext(ctx, query, args...); err != nil {
				if engine == "oracle" && targetTableMissing(task, err) {
					continue
				}
				return fmt.Errorf("清理任务同步状态 %s 失败: %w", relation, err)
			}
		}
	}
	return nil
}

// missingStateTable reports whether an error is that a state table of the
// engine does not exist, which an engine that never wrote it leaves.
func missingStateTable(err error) bool {
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		return mysqlErr.Number == 1049 || mysqlErr.Number == 1146
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "1146") || strings.Contains(message, "doesn't exist")
}

func (r *runner) resyncCandidate(id string) (Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.resyncCandidateLocked(id)
}

func (r *runner) resyncCandidateLocked(id string) (Task, error) {
	task, ok := r.store.get(id)
	if !ok {
		return Task{}, os.ErrNotExist
	}
	if task.joinRecoveryError != "" {
		return Task{}, errors.New(task.joinRecoveryError)
	}
	if err := validateEditionTask(task); err != nil {
		return Task{}, err
	}
	if task.Incremental != nil {
		return Task{}, errors.New("仅增量任务保留原始基线，禁止清表和重新全量")
	}
	if task.Datafile != nil || len(task.Objects) == 0 {
		return Task{}, errors.New("重新全量同步需要在线普通表任务")
	}
	engine := targetEngine(task)
	switch engine {
	case "tidb", "mysql", "postgres", "mssql", "oracle":
	default:
		return Task{}, fmt.Errorf("当前目标库类型不支持重新全量同步: %s", engine)
	}
	for _, object := range task.Objects {
		if object.Kind != "table" {
			return Task{}, errors.New("重新全量同步需要在线普通表任务")
		}
		schema, table := object.TargetSchema, object.TargetTable
		valid := validRelationName(engine, schema) && validRelationName(engine, table)
		if engine == "oracle" {
			valid = safeOracleName.MatchString(schema) && safeOracleName.MatchString(table)
		}
		if !valid {
			return Task{}, fmt.Errorf("无效目标表: %s.%s", schema, table)
		}
		name := strings.ToLower(table)
		if strings.EqualFold(schema, targetCheckpointSchema(task)) && (strings.HasPrefix(name, "external_source_") || engine == "oracle" && name == "es_snapshot_progress") {
			return Task{}, fmt.Errorf("目标表 %s.%s 是内部同步状态表", schema, table)
		}
	}
	switch task.State {
	case "paused", "stopped", "failed", "interrupted", "completed":
	default:
		return Task{}, errors.New("请先暂停或停止同步任务，或等待故障任务退出，再重新全量同步")
	}
	if len(r.processes[id]) > 0 || r.preflight[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] || r.resyncClaims[id] != nil {
		return Task{}, errors.New("任务仍有后台操作，请稍后再试")
	}
	return task, nil
}

// A poll reads the retained log and can recreate its ledger. Retire both under
// the same lock so a poll cannot publish old completion records after reset.
func (s *store) clearResyncLogs(task Task) error {
	s.writeCountersMu.Lock()
	defer s.writeCountersMu.Unlock()
	for _, kind := range kinds(task) {
		for _, suffix := range []string{"-write-counters.json", "-committed-write-counters.json"} {
			if err := os.Remove(s.path(task.ID, kind+suffix)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
		if err := os.WriteFile(s.path(task.ID, kind+".log"), nil, 0600); err != nil {
			return err
		}
	}
	return nil
}

func (r *runner) beginResync(task Task, total int) error {
	return r.store.update(task.ID, func(current *Task) error {
		current.State, current.Error, current.AutoResume = "resetting", "", false
		current.ResyncPending = true
		current.SCNSync = nil
		now := time.Now().UTC().Format(time.RFC3339)
		current.ResyncProgress = &ResyncProgress{Stage: "local", Detail: "正在清理旧的本地基线状态", Total: total, StartedAt: now, UpdatedAt: now}
		if hasExchangeType(task) {
			current.ExchangeTypeResnapshot = true
		}
		current.PID, current.PIDs, current.NextRestartAt = 0, nil, ""
		return nil
	})
}

func (r *runner) finishResync(task Task, resetErr error) error {
	state, message := "stopped", ""
	if resetErr != nil {
		state, message = task.State, "重新全量同步准备失败: "+resetErr.Error()
	}
	return r.store.update(task.ID, func(current *Task) error {
		current.State, current.Error, current.AutoResume = state, message, false
		current.StopResult, current.StopRequestedAt, current.LastExitReason = nil, "", ""
		current.Compare, current.CompareStartedAt, current.LastComparedAt = "", "", ""
		current.LastCompareTrigger, current.NextCompareAt = "", ""
		current.CompareObjects, current.LastCompareObjects = nil, nil
		current.LastCompareSelection, current.LastFullComparedAt = nil, ""
		current.CompareScope, current.LastCompareScope = "", ""
		if resetErr == nil {
			current.ResyncPending = false
			current.merged = nil
			current.ResyncProgress = nil
			current.BaselinePending, current.BaselineSourceTaskID = false, ""
			// a new snapshot tries the capture of changes again: an
			// automatic fall back to a full copy is decided at its start
			current.ViewFullSyncReason = ""
			if current.CaptureMode != CaptureModeSnapshot {
				current.FullSyncOnly, current.FullSyncReason = false, ""
			}
			// the checkpoints are gone: the Views choose their capture
			// anew, on a newer shared stream than the one they left
			current.SharedCapture = resetSharedCapture(current.SharedCapture)
			current.oracleDictionaryGeneration = newOracleDictionaryGeneration(*current)
		}
		if current.CompareIntervalMinutes > 0 {
			current.NextCompareAt = nextCompareTimestamp(time.Now(), current.CompareIntervalMinutes, current.CompareDailyTime)
		}
		current.PID, current.PIDs = 0, nil
		return nil
	})
}

func (r *runner) clearResetArtifacts(task Task) error {
	if err := r.store.clearResyncLogs(task); err != nil {
		return err
	}
	for _, kind := range kinds(task) {
		entries, err := os.ReadDir(r.store.path(task.ID, ""))
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), kind+"-objects.json.") && strings.HasSuffix(entry.Name(), ".mapping.json.excluded.json") {
				if err := os.Remove(r.store.path(task.ID, entry.Name())); err != nil {
					return err
				}
			}
		}
		for _, suffix := range []string{"-objects.json", "-object-retries.json"} {
			if err := os.Remove(r.store.path(task.ID, kind+suffix)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
		if err := os.RemoveAll(r.store.path(task.ID, "diff-"+kind)); err != nil {
			return err
		}
	}
	return nil
}

func (r *runner) reserveResync(ctx context.Context, id, fingerprint string, claims []resyncRelation, resolvePostgresAlias func(Task) (bool, error)) (resyncGroup, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	group, err := r.resyncGroupLocked(id)
	if err != nil {
		return resyncGroup{}, err
	}
	if group.fingerprint() != fingerprint {
		return resyncGroup{}, errors.New("任务配置或状态已变化，请重新确认")
	}
	for _, member := range group.members {
		if err := r.requireNoResidualProcesses(member); err != nil {
			return resyncGroup{}, err
		}
		if hasExchangeType(member) {
			if checks := exchangeBinaryChecks(ctx, r.cdc, member); !allChecksPass(checks) {
				return resyncGroup{}, fmt.Errorf("软删除引擎能力检查失败，未清理目标或检查点: %s", checks[0].Detail)
			}
		}
	}
	if err := r.requireTargetRelationsAvailable(group.combined, claims, resolvePostgresAlias); err != nil {
		return resyncGroup{}, err
	}
	// Mark the parent first. Even a crash between writes then prevents
	// startup of every worker until the user repeats the confirmed reset.
	for i, member := range group.members {
		total := len(member.Objects)
		if i == 0 {
			total = len(group.combined.Objects)
		}
		if err := r.beginResync(member, total); err != nil {
			for j := i - 1; j >= 0; j-- {
				previous := group.members[j]
				delete(r.resyncing, previous.ID)
				err = errors.Join(err, r.finishResync(previous, err))
			}
			return resyncGroup{}, err
		}
		r.resyncing[member.ID] = true
	}
	r.resyncClaims[id] = claims
	return group, nil
}

func (r *runner) fullResync(ctx context.Context, id, fingerprint string, claims []resyncRelation, resolvePostgresAlias func(Task) (bool, error), reset func(context.Context, Task) error) error {
	group, err := r.reserveResync(ctx, id, fingerprint, claims, resolvePostgresAlias)
	if err != nil {
		return err
	}
	defer func() {
		r.mu.Lock()
		delete(r.resyncClaims, id)
		r.mu.Unlock()
	}()

	for _, member := range group.members {
		if err = r.clearSourceState(member); err != nil {
			break
		}
	}
	if err == nil {
		err = reset(ctx, group.combined)
	}
	if err == nil {
		for _, member := range group.members {
			if err = r.clearResetArtifacts(member); err != nil {
				break
			}
		}
	}
	// Finish the parent last. A worker cleanup or persistence failure
	// leaves it pending, so stale checkpoints cannot be resumed.
	r.mu.Lock()
	for i := len(group.members) - 1; i >= 0; i-- {
		member := group.members[i]
		delete(r.resyncing, member.ID)
		if updateErr := r.finishResync(member, err); updateErr != nil {
			err = errors.Join(err, updateErr)
		}
	}
	r.mu.Unlock()
	if err != nil {
		return err
	}
	if err := r.start(id); err != nil {
		_ = r.store.update(id, func(current *Task) error {
			current.State, current.Error, current.AutoResume = "stopped", "目标已清理，但重新启动失败: "+err.Error(), false
			return nil
		})
		return err
	}
	return nil
}
