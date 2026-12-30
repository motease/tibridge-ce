// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"
)

func engineLabel(engine string) string {
	switch engine {
	case "tidb":
		return "TiDB"
	case "mysql":
		return "MySQL"
	case "postgres":
		return "PostgreSQL"
	case "mssql":
		return "SQL Server"
	case "oracle":
		return "Oracle"
	default:
		return engine
	}
}

func taskBinaryChecks(ctx context.Context, binary string, task Task) (checks []Check) {
	defer func() { checks = append(checks, exchangeBinaryChecks(ctx, binary, task)...) }()
	compareTargetFlags := []string{"tidb-address", "tidb-password-file"}
	if taskUsesPortableTarget(task) {
		compareTargetFlags = []string{"target-uri", "target-password-file"}
	}
	if ordinarySnapshot(task) {
		check := Check{Name: "普通表全量同步引擎", OK: true, Detail: "支持一次全量复制和目标准备"}
		flags := []string{"wm-password-file", "mapping", "create-target-tables", "txn-split-rows"}
		if task.SnapshotConcurrency > 1 {
			flags = append(flags, snapshotWorkerFlag(task.Engine, "snapshot"))
		}
		if err := sourceCommandOptions(ctx, binary, snapshotDriver(task.Engine), "snapshot", flags...); err != nil {
			check.OK, check.Detail = false, err.Error()
		}
		return []Check{check}
	}
	if nativeTiDBTask(task) {
		c := Check{Name: "TiDB 原生 CDC 与 SQL 比较能力", OK: true, Detail: "原生 TiCDC API 采集，MySQL 协议只用于快照与比较"}
		required := []string{"mysql-password-file", "fix"}
		if taskUsesPortableTarget(task) {
			required = append(required, compareTargetFlags...)
		}
		if err := sourceCommandHelp(ctx, binary, "mysql", "sync-cmp", required...); err != nil {
			c.OK = false
			c.Detail = err.Error()
		}
		if nativeUsesBootstrap(task) {
			flags := []string{"snapshot-speed-file"}
			if task.Incremental != nil {
				flags = []string{"incremental-only", "check-only"}
			}
			if task.SnapshotConcurrency > 1 {
				flags = append(flags, "snapshot-concurrency")
			}
			if err := nativeBootstrapHelp(ctx, binary, flags...); err != nil {
				return []Check{c, {Name: "TiDB 跨库全量读取参数", Detail: err.Error()}}
			}
		}
		return []Check{c}
	}
	if taskWatermark(task) || taskSnapshotOnly(task) {
		return watermarkBinaryChecks(ctx, binary, task)
	}
	flags := map[string]struct {
		sync    []string
		compare []string
	}{
		"mysql": {
			sync: []string{"mysql-address", "mysql-password-file", "mapping"},

			compare: []string{"mysql-address", "mysql-password-file", "mapping", "fix"},
		},
		"postgres": {
			sync: []string{"pg-address", "pg-database", "pg-password-file", "mapping"},

			compare: []string{"pg-address", "pg-database", "pg-password-file", "mapping", "fix"},
		},
		"mssql": {
			sync: []string{"mssql-address", "mssql-database", "mssql-password-file", "mapping"},

			compare: []string{"mssql-address", "mssql-database", "mssql-password-file", "mapping", "fix"},
		},
		"oracle": {
			sync: []string{"source", "oracle-address", "oracle-password-file", "oracle-pdb", "mapping"},

			compare: []string{"oracle-address", "oracle-password-file", "oracle-pdb", "mapping", "fix"},
		},
	}
	required, ok := flags[task.Engine]
	if !ok {
		return []Check{{Name: "TiCDC 命令能力", Detail: "不支持的源库类型 " + task.Engine}}
	}
	required.compare = append(required.compare, compareTargetFlags...)
	if targetEngine(task) != "tidb" {
		required.sync = append(required.sync, "sink-uri")
		if targetEngine(task) == "oracle" {
			required.sync = append(required.sync, "checkpoint-schema")
		}
	}
	required.sync = append(required.sync, "error-stuck-duration")
	if task.PGOrderedCommit {
		required.sync = append(required.sync, pgOrderedCommitFlags...)
	}
	if task.Engine == "mysql" && (CommunityEdition && taskHasKind(task, "table") || task.MySQLFailoverServerUUIDs != "") {
		required.sync = append(required.sync, "mysql-consistent-snapshot")
		if task.MySQLFailoverServerUUIDs != "" {
			required.sync = append(required.sync, "mysql-failover-server-uuids", "mysql-gtid-state-dir")
		}
	}

	if task.ObjectFailurePolicy == "isolate" {
		required.sync = append(required.sync, "object-failure-policy", "object-state-file", "object-retry-file")

	}
	if targetTableMode(task) != TargetTableModeExisting {
		required.sync = append(required.sync, "create-target-tables")

	}
	required.sync = append(required.sync, "snapshot-batch-pause", "snapshot-object-pause", "max-inflight-bytes")

	if task.SnapshotConcurrency > 1 {
		required.sync = append(required.sync, snapshotWorkerFlag(task.Engine, "sync"))

	}
	if task.SchemaRecovery == "follow" {
		required.sync = append(required.sync, "schema-recovery", "schema-recovery-target")

	}
	if task.Engine == "mssql" && task.MSSQLRetireOwnedCDC {
		required.sync = append(required.sync, "mssql-retire-owned-cdc")

	}
	if task.Engine == "mssql" && taskHasKind(task, "table") {
		required.sync = append(required.sync, "mssql-added-columns")
	}
	if task.Engine == "oracle" {
		if task.OracleFlashback == "on" || task.OracleFlashback == "off" {
			required.sync = append(required.sync, "oracle-flashback")

		}
		if len(txnStateArgs(task, "")) > 0 {
			required.sync = append(required.sync, "logminer-txn-state-dir")

		}
		required.sync = append(required.sync, "logminer-duty", "logminer-max-delay", "logminer-lag", "logminer-continuous")
		if task.Datafile != nil {
			required.sync = append(required.sync, "datafile-dir")
		}
	}
	if task.PprofAddr != "" {
		required.sync = append(required.sync, "pprof-addr")
	}
	check := func(command string, requiredFlags []string) Check {
		name := fmt.Sprintf("TiCDC %s %s", task.Engine, command)
		probe := sourceCommandHelp
		if task.Engine == "oracle" || (task.PGOrderedCommit && command == "sync") {
			probe = sourceCommandOptions
		}
		if err := probe(ctx, binary, task.Engine, command, requiredFlags...); err != nil {
			return Check{Name: name, Detail: err.Error()}
		}
		return Check{Name: name, OK: true, Detail: "命令和必要参数可用"}
	}
	out := []Check{check("sync", required.sync)}
	out = append(out, check("sync-cmp", required.compare))
	return out
}

func (r *runner) defaultTaskPreflight(ctx context.Context, task Task) (Preflight, error) {
	if err := validateEditionTask(task); err != nil {
		return Preflight{}, err
	}
	if targetEngine(task) != "tidb" {
		if err := validateTaskTarget(task); err != nil {
			return Preflight{}, err
		}
	}
	if task.SnapshotConsistent && !datafileSnapshotOnly(task) {
		task.CaptureMode, task.FullSyncOnly = CaptureModeLog, false
		task.OracleFlashback, task.SchemaRecovery, task.SelfHealMode = "on", "off", "off"
		independent := false
		task.OracleSharedCapture = &independent
	}

	ctx = context.WithValue(ctx, preflightTaskIDKey{}, task.ID)
	file, err := os.OpenFile(r.store.path(task.ID, "preflight.log"), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return Preflight{}, err
	}
	defer file.Close()
	ctx = context.WithValue(ctx, preflightLoggerKey{}, log.New(file, "", log.LstdFlags|log.Lmicroseconds))
	metadataCtx, cancel := context.WithTimeout(ctx, taskPreflightBudget(task))
	defer cancel()
	metadataCtx = context.WithValue(metadataCtx, preflightBudgetKey{}, taskPreflightBudget(task))
	started := time.Now()
	result, err := r.capturePreflight(metadataCtx, task)
	if err == nil {
		err = metadataCtx.Err()
	}
	logPreflightStage(metadataCtx, "", "metadata", started, err, "")
	if err != nil {
		result.Checks = append(result.Checks, preflightErrorCheck(metadataCtx, "常规预检", err))
		result.FallbackMode, result.FallbackReason = "", ""
	}
	return result, nil
}

func (r *runner) capturePreflight(ctx context.Context, task Task) (Preflight, error) {
	if datafileSnapshotOnly(task) {
		return r.datafileLoadPreflight(ctx, task)
	}
	result := Preflight{Checks: taskBinaryChecks(ctx, r.cdc, task), Advice: []string{}}
	if task.PprofAddr != "" {
		check := Check{Name: "运行时分析端口", OK: true, Detail: task.PprofAddr + " 可用于当前任务"}
		for _, other := range r.store.list() {
			if other.ID == task.ID || other.PprofAddr != task.PprofAddr {
				continue
			}
			if other.State == "running" || other.State == "starting" || (other.State == "interrupted" && other.AutoResume) {
				check.OK = false
				check.Detail = fmt.Sprintf("地址 %s 已被任务 %s 使用", task.PprofAddr, other.Name)
				break
			}
		}
		result.Checks = append(result.Checks, check)
	}
	sourcePassword, err := os.ReadFile(r.store.path(task.ID, "source.pwd"))
	if err != nil {
		return Preflight{}, err
	}
	source := task.Source
	source.Password = string(sourcePassword)
	var sourceResult Preflight
	if taskWatermark(task) || taskSnapshotOnly(task) {
		sourceResult = directReadPreflight(ctx, task.Engine, source, taskSnapshotOnly(task))
	} else {
		sourceResult = sourcePreflight(ctx, task, source)
	}
	result.oracleReadOnlyStandby = sourceResult.oracleReadOnlyStandby
	redactChecks(sourceResult.Checks, source.Password)
	result.Checks = append(result.Checks, sourceResult.Checks...)
	result.Advice = append(result.Advice, sourceResult.Advice...)
	if watermarkHandoff(task) {
		logResult := preflight(ctx, task.Engine, source)
		for i := range logResult.Checks {
			logResult.Checks[i].Name = "日志接管 · " + logResult.Checks[i].Name
		}
		redactChecks(logResult.Checks, source.Password)
		result.Checks = append(result.Checks, logResult.Checks...)
		result.Advice = append(result.Advice, logResult.Advice...)
	}
	targetPassword, err := os.ReadFile(r.store.path(task.ID, "target.pwd"))
	if err != nil {
		return Preflight{}, err
	}
	if allChecksPass(sourceResult.Checks) {
		if task.Engine == "postgres" && task.LastStartedAt != "" && !taskSnapshotOnly(task) && !taskWatermark(task) {
			if positions, err := checkpoints(ctx, task, string(targetPassword)); err == nil {
				task.pgStreaming = postgresTableStreaming(positions)
			}
		}
		var objectChecks []Check
		switch {
		case taskWatermark(task), taskSnapshotOnly(task):
			objectChecks = watermarkObjectChecks(ctx, task, source)
		default:
			objectChecks = engineObjectChecks(ctx, task, source, r.cdc)
		}
		redactChecks(objectChecks, source.Password)
		objectChecks = supersedeCheck(result.Checks, objectChecks, oracleRedoThreadCheckName)
		result.Checks = append(result.Checks, objectChecks...)
		if watermarkHandoff(task) {
			logObjectChecks := engineObjectChecks(ctx, task, source, r.cdc)
			for i := range logObjectChecks {
				logObjectChecks[i].Name = "日志接管 · " + logObjectChecks[i].Name
			}
			redactChecks(logObjectChecks, source.Password)
			logObjectChecks = supersedeCheck(result.Checks, logObjectChecks, "日志接管 · "+oracleRedoThreadCheckName)
			result.Checks = append(result.Checks, logObjectChecks...)
		}
	}

	applySnapshotFallback(&result, task)

	if nativeTiDBTask(task) {
		check, info := tiDBNativePreflight(ctx, task, source)
		result.Checks = append(result.Checks, check)
		result.TiDBNative = info
	}
	target := task.Target
	target.Password = string(targetPassword)
	if targetEngine(task) != "tidb" {
		result.Checks = append(result.Checks, targetTableModeCheck(task))
		result.Checks = append(result.Checks, checkNonTiDBTarget(ctx, task, source, target.Password, result.Checks)...)
		result.Checks = append(result.Checks, r.existingStructureCheck(ctx, task)...)
	} else {
		result.Checks = append(result.Checks, tidbTargetCheck(ctx, target))
		if ordinarySnapshot(task) && task.Engine == "tidb" {
			if overlaps := sourceTargetOverlaps(task); len(overlaps) > 0 {
				result.Checks = append(result.Checks, snapshotTiDBOverlapCheck(ctx, source, target, overlaps))
			}
		}
		if nativeTiDBTask(task) {
			var sourceClusterID uint64
			if result.TiDBNative != nil {
				sourceClusterID = result.TiDBNative.SourceClusterID
			}
			result.Checks = append(result.Checks, tiDBTargetClusterCheck(ctx, task, target, sourceClusterID, r.store.path(task.ID, "tidb-native.json")))
		}
		result.Checks = append(result.Checks, targetTableModeCheck(task))
		if targetTableMode(task) == TargetTableModeExisting && task.ObjectFailurePolicy != "isolate" {
			result.Checks = append(result.Checks, tidbTargetTablesCheck(ctx, target, task))
			result.Checks = append(result.Checks, r.existingStructureCheck(ctx, task)...)
		}
		result.Checks = append(result.Checks, exchangeTargetChecks(ctx, target, task)...)
		result.Checks = append(result.Checks, quickTargetColumnChecks(ctx, target, task, result.Checks)...)
	}
	if nativeTiDBTask(task) && task.Incremental != nil && allChecksPass(result.Checks) {
		if check := r.nativeIncrementalCheck(ctx, task, source.Password, target.Password, result.TiDBNative); check != nil {
			result.Checks = append(result.Checks, *check)
		}
	}
	if usesDefaultConversion(task) && allChecksPass(result.Checks) {
		result.Checks = append(result.Checks, r.targetDefaultCheck(ctx, task, target.Password))
	}
	redactChecks(result.Checks, target.Password)
	return result, nil
}

func applySnapshotFallback(result *Preflight, task Task) {
	if oracleFixedSCNFusion(task) {
		result.FallbackMode, result.FallbackReason = "", ""
		return
	}
	if !watermarkHandoff(task) {
		return
	}
	// An incomplete proof is not a permanent capability failure. Never turn a
	// timeout, cancellation, query failure or invalid key into a successful copy.
	for i := range result.Checks {
		check := &result.Checks[i]
		if check.OK {
			continue
		}
		kind := check.FailureKind
		if kind == "" {
			kind = preflightErrorKind(context.Background(), errors.New(check.Detail))
			if kind != preflightQuery {
				check.FailureKind = kind
			}
		}
		if kind == preflightTimeout || kind == preflightCanceled || check.FailureKind == preflightQuery || kind == preflightInvalidKey {
			result.FallbackMode, result.FallbackReason = "", ""
			return
		}
	}
	var reasons []string
	for i := range result.Checks {
		check := &result.Checks[i]
		logOnly := strings.HasPrefix(check.Name, "日志接管 · ") || strings.Contains(check.Name, "View 融合接管")
		if check.OK || !logOnly {
			continue
		}
		reasons = append(reasons, check.Name+"："+check.Detail)
		check.OK = true
		check.Level = CheckWarning
		check.Detail += "；所选对象仍可直接读取，本次自动降级为仅全量"
	}
	if len(reasons) == 0 {
		return
	}
	result.FallbackMode = CaptureModeSnapshot
	result.FallbackReason = strings.Join(reasons, "；")
	result.Checks = append(result.Checks, Check{Name: "融合采集自动降级", OK: true, Level: CheckWarning,
		Detail: result.FallbackReason + "；将完整拉取所选普通表，checkpoint 持久化后正常完成"})
	result.Advice = append(result.Advice, "若要继续增量同步，请按具体降级原因处理权限、定义或列类型限制后重新启动；参与关联、过滤、计算及身份键的不支持字段不能忽略，应调整源模型/视图或使用受支持类型的中间表")
}

// supersedeCheck puts the check named name of updates in place of the one
// checks already holds and returns the other updates: the redo thread check
// of a task knows its View applier, the source's saw no task.
func supersedeCheck(checks, updates []Check, name string) []Check {
	for i, update := range updates {
		if update.Name != name {
			continue
		}
		for j := range checks {
			if checks[j].Name == name {
				checks[j] = update
				return append(updates[:i:i], updates[i+1:]...)
			}
		}
	}
	return updates
}

// engineObjectChecks checks the objects of a log capture task.
func engineObjectChecks(ctx context.Context, task Task, source Endpoint, binary string) []Check {
	var objectChecks []Check
	switch task.Engine {
	case "oracle":
		objectChecks = append(objectChecks, datafileTaskChecks(ctx, task, source, binary)...)
		if task.ObjectFailurePolicy == "isolate" {
			// The engine's coordinator classifies each object's catalog,
			// compilation and target errors and persists them individually.
			// Shared source/target/privilege checks above still block startup.
			objectChecks = append(objectChecks, Check{Name: "Oracle 逐对象初始化", OK: true, Detail: "由引擎逐对象检查、记录失败并继续同步其余对象；请在运行监控查看结果"})
		} else {
			objectChecks = append(objectChecks, oracleObjectChecks(ctx, task, source)...)
		}
	case "mysql", "postgres", "mssql", "tidb":
		objectChecks = relationalObjectChecks(ctx, task, source)
	}
	return objectChecks
}

func redactChecks(checks []Check, password string) {
	for i := range checks {
		checks[i].Detail = redactDBError(errors.New(checks[i].Detail), password).Error()
	}
}

func tidbTargetCheck(ctx context.Context, target Endpoint) Check {
	check := Check{Name: "连接 TiDB 目标库"}
	db, err := openDB(ctx, "tidb", target)
	if err != nil {
		check.Detail = redactDBError(err, target.Password).Error()
		return check
	}
	defer db.Close()
	var version string
	if err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		check.Detail = redactDBError(err, target.Password).Error()
		return check
	}
	if !strings.Contains(strings.ToLower(version), "tidb") {
		check.Detail = "目标连接成功，但服务不是 TiDB: " + version
		return check
	}
	check.OK = true
	check.Detail = "连接成功: " + version
	return check
}
