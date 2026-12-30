// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

var (
	errTaskStartInProgress   = errors.New("任务启动预检正在运行")
	errTaskAlreadyRunning    = errors.New("任务正在运行")
	errTaskCompareInProgress = errors.New("任务校验正在运行")
)

// scnOwner coordinates SCN repair with the optional hot management process.
type scnOwner interface {
	maintenance() bool
	ownerAction(id, action string, body any) error
	resumeOwner(Task) error
}

type runner struct {
	finishJoin      func(Task) error
	hotOwner        scnOwner
	scnExecutable   string
	scnSlots        chan struct{}
	mu              sync.Mutex
	store           *store
	cdc             string
	processes       map[string]map[string]*exec.Cmd
	nativePauses    map[string]*nativePause
	stopping        map[string]bool
	pausing         map[string]bool
	shuttingDown    map[string]bool
	comparing       map[string]bool
	preflight       map[string]bool
	restarting      map[string]bool
	scnChecking     map[string]bool
	baselineChecked map[string]time.Time
	resyncing       map[string]bool
	resyncClaims    map[string][]resyncRelation
	failures        map[string]string
	closing         bool
	reconcileEvery  time.Duration
	// stopTermAfter and stopKillAfter bound a pause or stop (escalateStop).
	stopTermAfter, stopKillAfter time.Duration
	stopMethods                  map[string]string
	earlyPause                   map[string]<-chan struct{}
	stopCheckpoints              func(context.Context, Task) ([]Checkpoint, error)
	restartBase                  time.Duration
	restartMax                   time.Duration
	stableAfter                  time.Duration
	compareHeartbeat             time.Duration
	preflightTask                func(context.Context, Task) (Preflight, error)
	startGuard                   func() error
	reserveWorkflowStart         func(string) (func(), error)
	objectEditCheckpoints        func(context.Context, Task, string) ([]Checkpoint, error)
	runnerDatafile
	findTaskProcesses func(Task) ([]taskProcess, error)
	lifecycleContext  context.Context
	lifecycleCancel   context.CancelFunc

	runnerSharedCapture
}

func newRunner(s *store, cdc string) *runner {
	r := &runner{store: s, cdc: cdc, processes: make(map[string]map[string]*exec.Cmd), stopping: make(map[string]bool), pausing: make(map[string]bool), shuttingDown: make(map[string]bool), comparing: make(map[string]bool), preflight: make(map[string]bool), restarting: make(map[string]bool), resyncing: make(map[string]bool), failures: make(map[string]string), reconcileEvery: 5 * time.Second, restartBase: 5 * time.Second, restartMax: time.Minute, stableAfter: time.Minute, compareHeartbeat: 10 * time.Second,
		stopTermAfter: 100 * time.Second, stopKillAfter: 10 * time.Second}
	r.scnSlots = make(chan struct{}, 2)
	r.stopMethods = make(map[string]string)
	r.earlyPause = make(map[string]<-chan struct{})
	r.stopCheckpoints = r.readStoppedCheckpoints
	r.resyncClaims = make(map[string][]resyncRelation)
	r.scnChecking = make(map[string]bool)
	r.baselineChecked = make(map[string]time.Time)
	r.preflightTask = r.defaultTaskPreflight
	r.objectEditCheckpoints = persistedTaskCheckpoints
	r.initDatafile()
	r.lifecycleContext, r.lifecycleCancel = context.WithCancel(context.Background())
	r.initSharedCapture()
	r.findTaskProcesses = func(t Task) ([]taskProcess, error) {
		return findTaskSourceProcesses(r.cdc, r.store.dir, t)
	}
	return r
}

func cloneObjects(objects []Object) []Object {
	cloned := make([]Object, len(objects))
	for i, object := range objects {
		cloned[i] = object
		cloned[i].ExchangeType = cloneExchangeType(object.ExchangeType)
		cloned[i].Key = append([]string(nil), object.Key...)
		cloned[i].SnapshotKey = append([]string(nil), object.SnapshotKey...)
		cloned[i].IgnoreColumns = append([]string(nil), object.IgnoreColumns...)
		cloned[i].IgnoreTargetColumns = append([]string(nil), object.IgnoreTargetColumns...)

		cloned[i].Columns = cloneLabels(object.Columns)
		cloned[i].ColumnTypes = cloneLabels(object.ColumnTypes)
	}
	return cloned
}

func (r *runner) taskHasStartArtifacts(id string) (bool, error) {
	for _, name := range []string{"tables.json", "views.json", "table.log", "view.log"} {
		if _, err := os.Stat(r.store.path(id, name)); err == nil {
			return true, nil
		} else if !os.IsNotExist(err) {
			return false, err
		}
	}
	return false, nil
}

func kinds(t Task) []string {
	if taskHasTable(t) {
		return []string{"table"}
	}
	return nil
}

func mapping(t Task, kind string) ([]byte, error) {
	if err := validateEditionWorker(t, kind); err != nil {
		return nil, err
	}
	type item struct {
		ExchangeType        *ExchangeType     `json:"exchange_type,omitempty"`
		Source              string            `json:"source"`
		TargetSchema        string            `json:"target_schema"`
		TargetTable         string            `json:"target_table"`
		Key                 []string          `json:"key,omitempty"`
		Columns             map[string]string `json:"columns,omitempty"`
		IgnoreColumns       []string          `json:"ignore_columns,omitempty"`
		IgnoreTargetColumns []string          `json:"ignore_target_columns,omitempty"`

		ColumnTypes map[string]string `json:"column_types,omitempty"`
		Watermark   string            `json:"watermark,omitempty"`
		SnapshotKey []string          `json:"snapshot_key,omitempty"`

		// the range of the full copy of a watermark task, which its
		// comparisons start from too
		SnapshotFrom string `json:"snapshot_from,omitempty"`
		SnapshotTo   string `json:"snapshot_to,omitempty"`
	}
	var out struct {
		Tables       []item `json:"tables"`
		ExactNumbers *bool  `json:"exact_numbers,omitempty"`
	}
	out.ExactNumbers = t.ExactNumbers
	for _, o := range t.Objects {
		if o.Kind == kind {
			it := item{ExchangeType: o.ExchangeType, Source: o.Source, TargetSchema: o.TargetSchema, TargetTable: o.TargetTable, Key: o.Key, Columns: o.Columns,
				IgnoreColumns: o.IgnoreColumns, IgnoreTargetColumns: o.IgnoreTargetColumns, ColumnTypes: o.ColumnTypes, Watermark: o.Watermark, SnapshotKey: o.SnapshotKey}
			if taskWatermark(t) && t.Watermark != nil && kind == "table" {
				it.SnapshotFrom, it.SnapshotTo = t.Watermark.SnapshotFrom, t.Watermark.SnapshotTo
			}
			if ordinarySnapshot(t) && t.Engine == "oracle" && t.Source.PDB != "" {
				_, it.Source, _ = strings.Cut(it.Source, ".")
			}
			out.Tables = append(out.Tables, it)
		}
	}
	return json.MarshalIndent(out, "", "  ")
}

func sinkURI(t Task, password string) string {
	if targetEngine(t) != "tidb" {
		u := targetSinkURL(t)
		u.User = url.UserPassword(t.Target.User, password)
		return u.String()
	}
	scheme := "mysql"
	if t.oracleDictionaryGeneration == oracleDictionaryManaged {
		scheme = "tidb"
	}
	u := &url.URL{Scheme: scheme, Host: t.Target.Address, Path: "/", User: url.UserPassword(t.Target.User, password)}
	q := u.Query()
	q.Set("time-zone", taskTimeZone(t))
	workers, maxTxnRows, _ := sinkWriteProfile(t.SnapshotSpeed)
	q.Set("worker-count", strconv.Itoa(workers))
	q.Set("max-txn-row", strconv.Itoa(maxTxnRows))
	u.RawQuery = q.Encode()
	return u.String()
}

// logMinerArgs pace the LogMiner capture of an Oracle task.
func logMinerArgs(t Task, dictionary string) []string {
	duty, maxDelay, lag := 0.1, 5.0, 5.0
	if t.LogMinerDuty != nil {
		duty = *t.LogMinerDuty
	}
	if t.LogMinerMaxDelaySec != nil {
		maxDelay = *t.LogMinerMaxDelaySec
	}
	if t.LogMinerLagSec != nil {
		lag = *t.LogMinerLagSec
	}
	continuous := t.LogMinerContinuous == nil || *t.LogMinerContinuous
	var args []string
	if dictionary != "" {
		args = append(args, "--logminer-dictionary", dictionary)
	}
	args = append(args,
		"--logminer-duty", strconv.FormatFloat(duty, 'f', -1, 64),
		"--logminer-max-delay", (time.Duration(maxDelay * float64(time.Second))).String(),
		"--logminer-lag", (time.Duration(lag * float64(time.Second))).String(),
		fmt.Sprintf("--logminer-continuous=%t", continuous),
	)
	if t.OracleFlashback == "on" || t.OracleFlashback == "off" {
		args = append(args, "--oracle-flashback", t.OracleFlashback)
	}
	return args
}

func (r *runner) checkOracleFlashback(t Task, command string) error {
	switch t.OracleFlashback {
	case "", "auto":
		// Keep the engine default for older distributions and task files.
	case "on", "off":
		if err := sourceCommandHelp(context.Background(), r.cdc, t.Engine, command, "oracle-flashback"); err != nil {
			return fmt.Errorf("当前 TiCDC 不支持配置 Oracle 闪回读取: %w", err)
		}
	default:
		return errors.New("Oracle 闪回读取只能为 auto、on 或 off")
	}
	return nil
}

// txnStateArgs keep the open LogMiner transactions and collection position
// of one process of an Oracle task in dir, so that a restart resumes near the
// target acknowledgement instead of from the oldest open transaction.
func txnStateArgs(t Task, dir string) []string {
	if t.Engine != "oracle" || t.LogMinerTxnState == nil || !*t.LogMinerTxnState {
		return nil
	}
	return []string{"--logminer-txn-state-dir", dir}
}

func (r *runner) checkOracleTxnState(t Task, command string) error {
	if len(txnStateArgs(t, "")) == 0 {
		return nil
	}
	if err := sourceCommandHelp(context.Background(), r.cdc, t.Engine, command, "logminer-txn-state-dir"); err != nil {
		return fmt.Errorf("当前 TiCDC 不支持未提交事务落盘，请升级引擎或关闭该选项: %w", err)
	}
	return nil
}

// oracleReadTimeoutArgs is independent of snapshot, comparison and watermark reads.
func oracleReadTimeoutArgs(t Task) []string {
	if t.Engine != "oracle" {
		return nil
	}
	minutes := t.OracleReadTimeoutMin
	if minutes == 0 {
		minutes = 6
	}
	return []string{"--oracle-read-timeout", fmt.Sprintf("%dm", minutes)}
}

func (r *runner) checkOracleReadTimeout(t Task, command string) error {
	if t.Engine != "oracle" || t.OracleReadTimeoutMin == 0 || t.OracleReadTimeoutMin == 6 {
		return nil
	}
	if err := sourceCommandHelp(context.Background(), r.cdc, t.Engine, command, "oracle-read-timeout"); err != nil {
		return fmt.Errorf("当前 TiCDC 不支持自定义日志采集读取等待时间: %w", err)
	}
	return nil
}

func sourceArgs(t Task, passwordPath string) []string {
	switch t.Engine {
	case "mysql":
		return []string{"--mysql-address", t.Source.Address, "--mysql-user", t.Source.User, "--mysql-password-file", passwordPath}
	case "postgres":
		return []string{"--pg-address", t.Source.Address, "--pg-database", t.Source.Database, "--pg-user", t.Source.User, "--pg-password-file", passwordPath}
	case "mssql":
		return []string{"--mssql-address", t.Source.Address, "--mssql-database", t.Source.Database, "--mssql-user", t.Source.User, "--mssql-password-file", passwordPath}
	default:
		a := []string{"--oracle-address", t.Source.Address, "--oracle-service", t.Source.Service, "--oracle-user", t.Source.User, "--oracle-password-file", passwordPath}
		if t.Source.PDB != "" {
			a = append(a, "--oracle-pdb", t.Source.PDB)
		}
		return a
	}
}

func sinkEnv(engine string) string {
	switch engine {
	case "mysql":
		return "MYSQL_APPLIER_SINK_URI"
	case "postgres":
		return "POSTGRES_APPLIER_SINK_URI"
	case "mssql":
		return "MSSQL_APPLIER_SINK_URI"
	default:
		return "ORACLE_APPLIER_SINK_URI"
	}
}

func snapshotSpeedArgs(t Task) []string {
	speed := t.SnapshotSpeed
	var args []string
	if t.PGOrderedCommit {
		args = []string{"--pg-ordered-commit", "--txn-split-rows", "0", "--txn-split-bytes", "0"}
	} else {
		_, _, splitRows := sinkWriteProfile(speed)
		args = []string{"--txn-split-rows", strconv.Itoa(splitRows)}
	}
	switch speed {
	case "low":
		return append(args, "--snapshot-batch-pause", "250ms", "--snapshot-object-pause", "2s", "--max-inflight-bytes", "67108864")
	case "high":
		return append(args, "--snapshot-batch-pause", "0s", "--snapshot-object-pause", "0s", "--max-inflight-bytes", "268435456")
	default:
		return append(args, "--snapshot-batch-pause", "75ms", "--snapshot-object-pause", "500ms", "--max-inflight-bytes", "134217728")
	}
}

func snapshotWorkerFlag(engine, command string) string {
	switch {
	case engine == "mysql" && command == "sync":
		return "mysql-snapshot-workers"
	case engine == "postgres":
		return "pg-snapshot-workers"
	default:
		return "snapshot-concurrency"
	}
}

func snapshotConcurrencyArgs(t Task, flag string) []string {
	if t.SnapshotConcurrency <= 1 {
		return nil
	}
	return []string{"--" + flag, strconv.Itoa(t.SnapshotConcurrency)}
}

// snapshotSliceRowsArgs bounds source SQL ranges of Oracle snapshots.
// Only explicit values are passed, preserving older engine compatibility.
func snapshotSliceRowsArgs(t Task) []string {
	if !snapshotSliceRowsSet(t) {
		return nil
	}
	return []string{"--snapshot-slice-rows", strconv.FormatInt(*t.SnapshotSliceRows, 10)}
}

func snapshotSliceRowsSet(t Task) bool {
	return t.SnapshotSliceRows != nil && t.Engine == "oracle" &&
		taskWatermark(t) && t.SnapshotConcurrency > 1
}

func (r *runner) checkSnapshotSliceRows(t Task, engine, command string) error {
	if !snapshotSliceRowsSet(t) {
		return nil
	}
	if err := sourceCommandHelp(context.Background(), r.cdc, engine, command, "snapshot-slice-rows"); err != nil {
		return fmt.Errorf("当前 TiCDC 不支持全量每页行数，请升级引擎或恢复默认值: %w", err)
	}
	return nil
}

// sinkWriteProfile keeps a single-node TiDB responsive when a View refresh
// emits wide rows. The sink's TiDB default is 64 concurrent workers; combined
// with 1,024-row external-source transactions that can put close to a gigabyte
// of prepared statements in flight before the byte limiter sees completion.
func sinkWriteProfile(speed string) (workers, maxTxnRows, splitRows int) {
	switch speed {
	case "low":
		return 4, 64, 64
	case "high":
		return 16, 128, 256
	default:
		return 8, 64, 128
	}
}

func consistentSnapshotOnly(t Task) bool {
	return taskSnapshotOnly(t) && t.SnapshotConsistent && !datafileSnapshotOnly(t)
}

// Command flags and live policy must describe the same snapshot protocol.
// Copy a saved policy before normalizing it; callers may share its pointer.
func consistentSnapshotConfig(t Task) Task {
	if !consistentSnapshotOnly(t) {
		return t
	}
	t.OracleFlashback, t.SchemaRecovery, t.SelfHealMode = "on", "off", "off"
	t.SelfHealIntervalMin = 0
	independent := false
	t.OracleSharedCapture = &independent
	if t.RuntimePolicy != nil {
		policy := *t.RuntimePolicy
		policy.Policy.SelfHealMode, policy.Policy.SelfHealIntervalMS = "off", 0
		t.RuntimePolicy = &policy
	}
	return t
}

func (r *runner) command(t Task, kind, operation string) (*exec.Cmd, error) {
	if err := validateEditionWorker(t, kind); err != nil {
		return nil, err
	}
	managedDictionary := operation == "sync" && t.oracleDictionaryGeneration == oracleDictionaryManaged
	if managedDictionary && (kind != "table" || !managedOracleDictionaryCandidate(t)) {
		return nil, errOracleDictionaryRecovery
	}
	if operation == "sync" && consistentSnapshotOnly(t) {
		copy := consistentSnapshotConfig(t)
		copy.CaptureMode, copy.FullSyncOnly, copy.SnapshotConsistent = CaptureModeLog, false, false
		cmd, err := r.command(copy, kind, operation)
		if err == nil {
			cmd.Args = append(cmd.Args, "--snapshot-only")
		}
		return cmd, err
	}

	if ordinarySnapshot(t) {
		if operation == "sync" {
			return r.watermarkCommand(t, kind)
		}
		t.Engine = snapshotDriver(t.Engine)
	}
	if nativeTiDBTask(t) {
		if operation == "sync" {
			exe, err := os.Executable()
			if err != nil {
				return nil, err
			}
			args := []string{"tidb-worker", "--task-file", r.store.path(t.ID, "task.json"), "--mapping", r.store.path(t.ID, "tables.json"), "--applier-name", t.ID + "_table", "--source-id", "tidb:" + t.ID + ":table"}
			if nativeUsesBootstrap(t) {
				args = append(args, "--cdc-binary", r.cdc)
			}
			return exec.Command(exe, args...), nil
		}
		t.Engine = "mysql" // SQL-only comparison; capture always uses the native API.
	}
	if datafileSnapshotOnly(t) {
		return r.datafileCommand(t, kind, operation)
	}
	if (taskWatermark(t) || taskSnapshotOnly(t)) && operation == "sync" {
		return r.watermarkCommand(t, kind)
	}
	args := []string{"source", t.Engine, operation}
	if t.Engine == "oracle" && operation == "sync" {
		if err := r.checkOracleFlashback(t, args[2]); err != nil {
			return nil, err
		}
		if err := r.checkOracleTxnState(t, args[2]); err != nil {
			return nil, err
		}
		if err := r.checkOracleReadTimeout(t, args[2]); err != nil {
			return nil, err
		}
		args = append(args, oracleReadTimeoutArgs(t)...)
		args = append(args, "--source", "logminer")
	}
	args = append(args, sourceArgs(t, r.store.path(t.ID, "source.pwd"))...)
	// A wide or aggregating View may not return a row before the default
	// read deadline. Keep capture polling on its separate, short timeout.
	if t.Engine == "oracle" && t.OracleQueryTimeoutMin != 0 && t.OracleQueryTimeoutMin != 30 {
		flag := "oracle-read-timeout"
		if operation == "sync" {
			flag = "oracle-snapshot-read-timeout"
		}
		if err := sourceCommandHelp(context.Background(), r.cdc, t.Engine, args[2], flag); err != nil {
			return nil, fmt.Errorf("当前 TiCDC 不支持自定义读取等待时间: %w", err)
		}
		args = append(args, "--"+flag, fmt.Sprintf("%dm", t.OracleQueryTimeoutMin))
	}
	args = append(args, "--mapping", r.store.path(t.ID, kind+"s.json"))
	if operation == "sync" {
		if t.Incremental != nil {
			startArgs, err := externalStartArgs(t)
			if err != nil {
				return nil, err
			}
			args = append(args, startArgs...)
		} else {
			args = append(args, datafileSnapshotArgs(t, kind)...)
		}
		if t.ObjectFailurePolicy == "isolate" {
			if err := sourceCommandHelp(context.Background(), r.cdc, t.Engine, args[2], "object-failure-policy", "object-state-file", "object-retry-file"); err != nil {
				return nil, fmt.Errorf("当前 TiCDC 不支持逐对象隔离，请升级引擎: %w", err)
			}
			args = append(args, "--object-failure-policy", "isolate", "--object-state-file", r.store.path(t.ID, kind+"-objects.json"), "--object-retry-file", r.store.path(t.ID, kind+"-object-retries.json"))
		}
		if targetTableMode(t) == TargetTableModeAuto {
			args = append(args, autoCreateArgs(t)...)
		}
		args = append(args, "--progress-interval", "5s",
			"--error-stuck-duration", fmt.Sprintf("%dm", t.ErrorStuckMinutes),
			"--source-id", t.Engine+":"+t.ID+":"+kind, "--applier-name", t.ID+"_"+kind,
			"--log-file", r.store.path(t.ID, kind+".log"))
		args = append(args, r.committedWriteCounterArgs(t, kind, args[1], args[2])...)
		if targetEngine(t) == "oracle" {
			args = append(args, "--checkpoint-schema", targetCheckpointSchema(t))
		}
		args = append(args, snapshotSpeedArgs(t)...)
		if t.Incremental == nil {
			args = append(args, snapshotConcurrencyArgs(t, snapshotWorkerFlag(t.Engine, "sync"))...)
		}
		if t.Incremental == nil && CommunityEdition && kind == "table" {
			// The core appliers own the snapshot and its matching log start.
			// Use that path for CE ordinary-table initialization by default.
			switch t.Engine {
			case "mysql":
				args = append(args, "--mysql-consistent-snapshot")
			case "postgres":
				args = append(args, "--pg-consistent-snapshot")
			}
		}
		if t.Engine == "mysql" && t.MySQLFailoverServerUUIDs != "" && kind == "table" {
			if !CommunityEdition {
				args = append(args, "--mysql-consistent-snapshot")
			}
			args = append(args, "--mysql-failover-server-uuids", t.MySQLFailoverServerUUIDs,
				"--mysql-gtid-state-dir", r.store.path(t.ID, "mysql-gtid-"+kind))
		}
		if t.Engine == "oracle" {
			dictionary := "none"
			if managedDictionary {
				dictionary = ""
				args = append(args, "--"+oracleDictionaryFlag)
			} else if CommunityEdition && kind == "table" {
				// Resolve Oracle PDB table identifiers when parsing redo changes.
				dictionary = "online"
			}
			args = append(args, logMinerArgs(t, dictionary)...)
			args = append(args, txnStateArgs(t, r.store.path(t.ID, "txn-state-"+kind))...)
		}
		if !managedDictionary {
			recovery, err := r.schemaRecoveryArgs(t, t.Engine, args[2])
			if err != nil {
				return nil, err
			}
			args = append(args, recovery...)
		}
		if t.Engine == "mssql" && t.MSSQLRetireOwnedCDC {
			args = append(args, "--mssql-retire-owned-cdc")
		}
		if t.Engine == "mssql" && kind == "table" {
			mode := t.MSSQLAddedColumns
			if mode == "" {
				mode = "follow"
			}
			args = append(args, "--mssql-added-columns", mode)
		}

		if t.PprofAddr != "" && t.PprofKind == kind {
			args = append(args, "--pprof-addr", t.PprofAddr)
		}
	} else {
		passwordFile := r.store.path(t.ID, "target.pwd")
		if taskUsesPortableTarget(t) {
			args = append(args, "--target-uri", targetSinkURL(t).String(), "--target-password-file", passwordFile)
		} else {
			args = append(args, "--tidb-address", t.Target.Address, "--tidb-user", t.Target.User, "--tidb-password-file", passwordFile)
		}
		args = append(args, "--time-zone", taskTimeZone(t), "--output-dir", r.store.path(t.ID, "diff-"+kind))
	}
	cmd := exec.Command(r.cdc, exchangeCommandArgs(t, args)...)
	if operation == "sync" {
		password, err := os.ReadFile(r.store.path(t.ID, "target.pwd"))
		if err != nil {
			return nil, err
		}
		cmd.Env = append(os.Environ(), sinkEnv(t.Engine)+"="+sinkURI(t, string(password)))
	} else {
		cmd.Env = os.Environ()
	}
	return cmd, nil
}

// engineKeepsTargetsHelp is in the help of --schema-recovery-target of an
// engine whose schema recovery empties the targets it does not create
// (truncate) and follows schema changes after a watermark hand-over.
const engineKeepsTargetsHelp = "truncate empties target tables"

const fingerprintSelfHealHelp = "fixed SCN fingerprints"

// schemaRecoveryArgs are the schema recovery flags of command of engine for
// t: the targets the applier creates are rebuilt as the task chose, those
// it does not create (an existing or managed target table mode) are emptied
// and filled again in their structure. A watermark task follows schema
// changes once its log-based capture took the objects over.
func (r *runner) schemaRecoveryArgs(t Task, engine, command string) ([]string, error) {
	var modeArgs []string
	// The CE ordinary-table command leaves self-healing disabled by default.
	inactiveCE := CommunityEdition && engine == "oracle" && command == "sync" && t.SelfHealMode == "off" && t.SelfHealIntervalMin == 0
	if t.Engine == "oracle" && t.SelfHealMode != "" && t.SelfHealMode != "legacy" && !inactiveCE {
		if err := sourceCommandHelp(context.Background(), r.cdc, engine, command, "self-heal-mode"); err != nil {
			return nil, fmt.Errorf("当前 TiCDC 不支持仅增量自愈开关，请先升级引擎: %w", err)
		}
		modeArgs = []string{"--self-heal-mode", t.SelfHealMode}
	}
	if t.SelfHealMode == "auto" {
		if err := sourceCommandHelp(context.Background(), r.cdc, engine, command, fingerprintSelfHealHelp); err != nil {
			return nil, fmt.Errorf("当前 TiCDC 不支持按 SCN 指纹补差自愈，请先升级引擎: %w", err)
		}
		if t.SelfHealIntervalMin > 0 {
			modeArgs = append(modeArgs, "--self-heal-interval", fmt.Sprintf("%dm", t.SelfHealIntervalMin))
		}
	}

	if t.SchemaRecovery != "follow" || taskWatermark(t) && !watermarkHandoff(t) {
		return modeArgs, nil
	}
	target := t.SchemaRecoveryTarget
	keeps := targetTableMode(t) != TargetTableModeAuto
	if keeps {
		target = "truncate"
	}
	if keeps || taskWatermark(t) {
		if err := sourceCommandHelp(context.Background(), r.cdc, engine, command, engineKeepsTargetsHelp); err != nil {
			what := "使用已有表时"
			if !keeps {
				what = "水位同步日志接管后"
			}
			return nil, fmt.Errorf("当前 TiCDC 不支持%s的结构自动恢复，请升级引擎或关闭结构自动恢复: %w", what, err)
		}
	}
	args := append(modeArgs, "--schema-recovery", "follow", "--schema-recovery-target", target)
	if t.SelfHealMode != "off" && t.SchemaRecoveryFallback > 0 {
		if err := sourceCommandHelp(context.Background(), r.cdc, engine, command, "schema-recovery-fallback"); err != nil {
			return nil, fmt.Errorf("当前 TiCDC 不支持持续失败兜底: %w", err)
		}
		args = append(args, "--schema-recovery-fallback", fmt.Sprintf("%dm", t.SchemaRecoveryFallback))
	}
	if t.SelfHealMode != "off" && t.SelfHealMode != "auto" && t.SelfHealIntervalMin > 0 {
		if err := sourceCommandHelp(context.Background(), r.cdc, engine, command, "self-heal-interval"); err != nil {
			return nil, fmt.Errorf("当前 TiCDC 不支持数据漂移自愈: %w", err)
		}
		args = append(args, "--self-heal-interval", fmt.Sprintf("%dm", t.SelfHealIntervalMin))
	}
	return args, nil
}

// watermarkCommand runs cdc source watermark sync for the tables of a
// watermark task. The source and applier identities are those of a log
// capture, so the processes, checkpoints and logs of the task are found
// alike; the comparison keeps the sync-cmp of the database.
func (r *runner) watermarkCommand(t Task, kind string) (*exec.Cmd, error) {
	if err := validateEditionWorker(t, kind); err != nil {
		return nil, err
	}
	if !taskSnapshotOnly(t) {
		// Also validate saved tasks, which may predate these checks. A
		// deliberate snapshot-only fallback never enters the log capture.
		if err := validateWatermarkRecovery(t); err != nil {
			return nil, err
		}
	}
	if kind == "table" && t.Watermark != nil && (t.Watermark.SnapshotFrom != "" || t.Watermark.SnapshotTo != "") {
		if err := sourceCommandHelp(context.Background(), r.cdc, "watermark", "sync", "wm-snapshot-from"); err != nil {
			return nil, fmt.Errorf("当前 TiCDC 不支持按时间范围全量，请升级引擎或清空全量开始/截止时间: %w", err)
		}
	}
	if watermarkHandoff(t) {
		engine, command := "watermark", "sync"
		if err := sourceCommandHelp(context.Background(), r.cdc, engine, command, "wm-handoff"); err != nil {
			return nil, fmt.Errorf("当前 TiCDC 不支持水位同步后日志接管，请升级引擎或关闭日志接管: %w", err)
		}
		if t.Engine == "oracle" {
			logCommand := "sync"
			if err := r.checkOracleFlashback(t, logCommand); err != nil {
				return nil, err
			}
			if err := r.checkOracleTxnState(t, logCommand); err != nil {
				return nil, err
			}
			if err := r.checkOracleReadTimeout(t, logCommand); err != nil {
				return nil, err
			}
		}
	}
	if err := r.checkSnapshotSliceRows(t, "watermark", "sync"); err != nil {
		return nil, err
	}
	args := []string{"source", "watermark", "sync"}
	if ordinarySnapshot(t) {
		args = []string{"source", snapshotDriver(t.Engine), "snapshot"}
	}
	sourcePassword := r.store.path(t.ID, "source.pwd")
	if ordinarySnapshot(t) {
		args = append(args, directReadConnectionArgs(t, sourcePassword)...)
		args = append(args, "--mapping", r.store.path(t.ID, kind+"s.json"))
		if targetEngine(t) == "oracle" {
			args = append(args, "--checkpoint-schema", targetCheckpointSchema(t))
		}
	} else {
		args = append(args, watermarkSyncArgs(t, sourcePassword)...)
		args = append(args, "--mapping", r.store.path(t.ID, kind+"s.json"), "--snapshot", "auto")
		if taskSnapshotOnly(t) {
			args = append(args, "--snapshot-only")
		}
	}
	if targetTableMode(t) == TargetTableModeAuto {
		args = append(args, autoCreateArgs(t)...)
	}
	args = append(args, "--progress-interval", "5s",
		"--error-stuck-duration", fmt.Sprintf("%dm", t.ErrorStuckMinutes),
		"--source-id", t.Engine+":"+t.ID+":"+kind, "--applier-name", t.ID+"_"+kind,
		"--log-file", r.store.path(t.ID, kind+".log"))
	args = append(args, r.committedWriteCounterArgs(t, kind, args[1], args[2])...)
	args = append(args, snapshotSpeedArgs(t)...)
	args = append(args, snapshotConcurrencyArgs(t, snapshotWorkerFlag(args[1], args[2]))...)
	args = append(args, snapshotSliceRowsArgs(t)...)
	if kind == "table" && watermarkHandoff(t) {
		args = append(args, watermarkHandoffArgs(t, r.store.path(t.ID, "handoff-verify"), r.store.path(t.ID, "txn-state-table"), false)...)
		recovery, err := r.schemaRecoveryArgs(t, "watermark", "sync")
		if err != nil {
			return nil, err
		}
		args = append(args, recovery...)
	}
	if t.PprofAddr != "" && t.PprofKind == kind {
		args = append(args, "--pprof-addr", t.PprofAddr)
	}
	password, err := os.ReadFile(r.store.path(t.ID, "target.pwd"))
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(r.cdc, exchangeCommandArgs(t, args)...)
	cmd.Env = append(os.Environ(), "WATERMARK_APPLIER_SINK_URI="+sinkURI(t, string(password)))
	return cmd, nil
}

func (r *runner) committedWriteCounterArgs(task Task, kind, engine, command string) []string {
	if kind != "table" || len(kinds(task)) != 1 || task.ObjectFailurePolicy == "isolate" || watermarkHandoff(task) {
		return nil
	}
	switch targetEngine(task) {
	case "mysql", "tidb", "postgres":
	default:
		return nil
	}
	const flag = "committed-write-counters-file"
	help, err := sourceCommandHelpOutput(context.Background(), r.cdc, engine, command)
	if err != nil || checkDeclaredOptions(help, command, flag) != nil {
		return nil
	}
	args := []string{"--" + flag, r.store.path(task.ID, kind+"-committed-write-counters.json")}
	const sinceFlag = "committed-write-counters-since"
	if task.FirstStartedAt != "" && task.LastStartedAt == "" && checkDeclaredOptions(help, command, sinceFlag) == nil {
		args = append(args, "--"+sinceFlag, task.FirstStartedAt)
	}
	return args
}

func (r *runner) start(id string) (retErr error) {
	err := r.startAttempt(id, false)
	if errors.Is(err, errTaskStartInProgress) || errors.Is(err, errTaskAlreadyRunning) {
		return nil
	}
	return err
}

func (r *runner) startAttempt(id string, automatic bool) (retErr error) {
	if r.startGuard != nil {
		if err := r.startGuard(); err != nil {
			return err
		}
	}
	var release func()
	if r.reserveWorkflowStart != nil {
		var err error
		release, err = r.reserveWorkflowStart(id)
		if err != nil {
			return err
		}
	}
	t, err := r.reserveStart(id)
	if release != nil {
		release()
	}
	if err != nil {
		return err
	}
	if err := validateEditionTask(t); err != nil {
		r.mu.Lock()
		delete(r.preflight, id)
		r.mu.Unlock()
		return err
	}
	defer func() {
		r.mu.Lock()
		delete(r.preflight, id)
		r.mu.Unlock()
		if retErr != nil && !errors.Is(retErr, errForcedCheckpoint) && !errors.Is(retErr, errUnverifiedExit) {
			clean := RedactPublicText(retErr.Error(), taskSecrets(r.store, id)...)
			_ = r.store.update(id, func(current *Task) error {
				if len(current.PIDs) == 0 {
					current.State = "failed"
					current.Error = "启动未完成: " + clean
					current.AutoResume = automatic && !needsTaskCorrection(clean)
					if !current.AutoResume {
						current.NextRestartAt = ""
					}
				}
				return nil
			})
		}
	}()
	ctx, cancel := context.WithTimeout(r.lifecycleContext, TaskStartBudget(t))
	defer cancel()
	if err := r.recheckForcedStop(t); err != nil {
		return err
	}
	if err := r.recordPreflight(t.ID, Preflight{Status: "running", Checks: []Check{}}); err != nil {
		return err
	}
	preflightRecorded := false
	defer func() {
		if retErr != nil && !preflightRecorded {
			_ = r.recordPreflight(t.ID, Preflight{Status: "failed", Checks: []Check{preflightErrorCheck(ctx, "启动准备", retErr)}})
		}
	}()
	prepareCtx, prepareCancel := context.WithTimeout(ctx, taskPreflightBudget(t))
	defer prepareCancel()
	// Check before target setup, which can execute user-provided DDL.
	if err := r.checkIncrementalStart(prepareCtx, t); err != nil {
		return fmt.Errorf("[manual_recovery_required] %w", err)
	}
	if t.PGOrderedCommit {
		if err := checkPGOrderedCommitEngine(prepareCtx, r.cdc); err != nil {
			return err
		}
	}
	rowLimit, rowDetail, err := r.mysqlRowPreflight(prepareCtx, t)
	if err != nil {
		return fmt.Errorf("[manual_recovery_required] 大行预检失败: %w", err)
	}
	if err := r.prepareTaskCheckpoint(prepareCtx, t); err != nil {
		return err
	}
	if !nativeTiDBTask(t) {
		if err := r.prepareTargetTables(prepareCtx, t, false); err != nil {
			return fmt.Errorf("目标表准备失败: %w", err)
		}
	}
	if err := r.resolveDatafile(prepareCtx, &t); err != nil {
		return err
	}
	prepareCancel()
	result, err := r.preflightTask(ctx, t)
	if err != nil {
		return err
	}
	if rowLimit > 0 {
		result.Checks = append(result.Checks, Check{Name: "MySQL → TiDB 单行大小", OK: true, Detail: rowDetail})
	}
	result.Status = "passed"
	if !allChecksPass(result.Checks) {
		result.Status = "failed"
	}
	if err := r.recordPreflight(t.ID, result); err != nil {
		return err
	}
	preflightRecorded = true
	if result.FallbackMode == CaptureModeSnapshot {
		if t.Incremental != nil {
			return errors.New("仅增量任务禁止降级全量")
		}
		t.FullSyncOnly = true
		t.FullSyncReason = result.FallbackReason
	}
	var failedChecks []string
	for _, check := range result.Checks {
		if !check.OK {
			failedChecks = append(failedChecks, check.Name+"："+check.Detail)
		}
	}
	if len(failedChecks) > 0 {
		return fmt.Errorf("%s 启动预检失败：%s", engineLabel(t.Engine), strings.Join(failedChecks, "\n"))
	}
	if err := r.prepareOracleDictionary(ctx, &t, result.oracleReadOnlyStandby); err != nil {
		return err
	}
	dictionaryGeneration := t.oracleDictionaryGeneration
	sharedCtx, sharedCancel := context.WithTimeout(ctx, taskPreflightBudget(t))
	t.oracleIndependentCapture = result.OracleIndependentCapture
	defer sharedCancel()
	if err := r.prepareSharedCapture(sharedCtx, &t); err != nil {
		return err
	}
	sharedCancel()
	// Preflight may take minutes. Do not launch on a checkpoint removed or
	// changed during that time. Keep database reads outside the runner lock.
	if err := r.recheckForcedStop(t); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing {
		return errors.New("后台服务正在停止")
	}
	if len(r.processes[id]) > 0 {
		return errTaskAlreadyRunning
	}
	if r.comparing[id] {
		return errTaskCompareInProgress
	}
	if !r.tableParentActive(t) {
		return errors.New("原任务已停止，新增表未启动")
	}
	// Preflight may take minutes. Recheck before clearing persisted PIDs or
	// launching anything; another service's surviving applier must still block.
	if err := r.requireNoResidualProcesses(t); err != nil {
		return err
	}
	for _, kind := range kinds(t) {
		data, err := captureMapping(t, kind)
		if err != nil {
			return err
		}
		if err := os.WriteFile(r.store.path(id, kind+"s.json"), data, 0600); err != nil {
			return err
		}
	}
	started := make(map[string]*exec.Cmd)
	defer func() {
		if retErr == nil {
			return
		}
		rollbackStarted(started)
		clean := RedactPublicText(retErr.Error(), taskSecrets(r.store, id)...)
		_ = r.store.update(id, func(t *Task) error { t.State = "failed"; t.Error = clean; t.PID = 0; t.PIDs = nil; return nil })
	}()
	startedAt := time.Now().UTC().Format(time.RFC3339Nano)
	if err := r.store.update(id, func(current *Task) error {
		if current.FirstStartedAt == "" && current.LastStartedAt == "" {
			current.FirstStartedAt = startedAt
		}
		t.FirstStartedAt = current.FirstStartedAt
		current.State = "starting"
		current.Error = ""
		current.PID = 0
		current.PIDs = nil
		current.AutoResume = automatic
		current.oracleDictionaryGeneration = dictionaryGeneration
		current.FullSyncOnly = taskSnapshotOnly(*current) || result.FallbackMode == CaptureModeSnapshot
		if result.FallbackMode == CaptureModeSnapshot {
			current.FullSyncReason = result.FallbackReason
		}
		return nil
	}); err != nil {
		return err
	}
	for _, kind := range kinds(t) {
		cmd, err := r.command(t, kind, "sync")
		if err != nil {
			return err
		}
		if kind == "table" && rowLimit > 0 {
			limit := strconv.FormatInt(rowLimit, 10)
			cmd.Args = append(cmd.Args, "--max-row-bytes", limit, "--txn-split-bytes", limit)
		}
		if err := r.attachRuntimePolicy(t, kind, cmd); err != nil {
			return err
		}
		if err := r.attachSourceState(t, cmd); err != nil {
			return err
		}
		if kind == "table" {
			if err := r.store.attachLiveJoin(t, cmd); err != nil {
				return err
			}
		}
		logfile, err := os.OpenFile(r.store.path(id, kind+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		writer := &redactingLog{file: logfile, secrets: taskSecrets(r.store, id)}
		if _, err := fmt.Fprintf(writer, "[%s] [INFO] %s\n", time.Now().Format("2006/01/02 15:04:05.000 -07:00"), workerLaunchMarker); err != nil {
			writer.Close()
			return err
		}
		cmd.Stdout, cmd.Stderr = writer, writer
		attachWorkerStop(cmd, r.store.path(id, ""))
		if err := cmd.Start(); err != nil {
			writer.Close()
			return err
		}
		started[kind] = cmd
		if err := r.store.update(id, func(t *Task) error {
			if t.PIDs == nil {
				t.PIDs = make(map[string]int)
			}
			t.PIDs[kind] = cmd.Process.Pid
			t.PID = cmd.Process.Pid
			return nil
		}); err != nil {
			return err
		}
	}
	if err := r.store.update(id, func(t *Task) error {
		now := time.Now().UTC().Format(time.RFC3339)
		t.State, t.Error = "running", ""
		if t.StopResult != nil {
			t.LastExitReason = ""
		}
		t.StopRequestedAt, t.StopResult = "", nil
		t.KeepAlive, t.AutoResume = true, true
		if t.FullSyncOnly {
			t.AutoResume = false
		}
		t.LastStartedAt, t.NextRestartAt = startedAt, ""
		if automatic {
			t.RestartCount++
			t.LastRestartAt = now
		}
		t.PIDs = make(map[string]int, len(started))
		for kind, cmd := range started {
			t.PIDs[kind] = cmd.Process.Pid
		}
		t.PID = 0
		for _, kind := range kinds(*t) {
			if pid := t.PIDs[kind]; pid > 0 {
				t.PID = pid
				break
			}
		}
		return nil
	}); err != nil {
		return err
	}
	r.processes[id] = started
	r.stopping[id] = false
	r.pausing[id] = false
	delete(r.failures, id)
	for kind, cmd := range started {
		go r.wait(id, kind, cmd)
	}
	return nil
}

func (r *runner) reserveStart(id string) (Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing {
		return Task{}, errors.New("后台服务正在停止")
	}
	t, ok := r.store.get(id)
	if !ok {
		return Task{}, os.ErrNotExist
	}
	if t.joinRecoveryError != "" {
		return Task{}, errors.New(t.joinRecoveryError)
	}
	if !r.tableParentActive(t) {
		return Task{}, errors.New("原任务未运行，不能启动新增表")
	}
	if t.SCNSync != nil && t.SCNSync.Mode == "result" {
		return Task{}, errors.New("任务已使用 SCN 结果同步，请使用手动补差或智能同步继续；重新全量会清除该基线")
	}
	if r.preflight[id] {
		return Task{}, errTaskStartInProgress
	}
	if sr := t.StopResult; sr.requiresCheck() && sr.CheckpointStatus != "confirmed" {
		return Task{}, sr.blockedError()
	}
	if len(r.processes[id]) > 0 {
		return Task{}, errTaskAlreadyRunning
	}
	if r.comparing[id] {
		return Task{}, errTaskCompareInProgress
	}
	if r.resyncing[id] {
		return Task{}, errors.New("任务正在重新全量同步")
	}
	if t.BaselinePending {
		return Task{}, errors.New("基线导入尚未完成，请完成导入或重新全量同步")
	}
	if t.ResyncPending || t.State == "resetting" {
		return Task{}, errors.New("重新全量同步尚未完成，请重新发起重新全量同步，不能沿用旧断点启动")
	}
	if t.oracleDictionaryGeneration == oracleDictionaryManaged && !managedOracleDictionaryCandidate(t) {
		return Task{}, errOracleDictionaryRecovery
	}
	if t.State == "interrupted" {
		pids := t.PIDs
		if len(pids) == 0 && t.PID > 0 {
			pids = map[string]int{"legacy": t.PID}
		}
		if len(pids) == 0 && !t.AutoResume {
			return Task{}, errors.New("上次启动中断且未记录 PID，请先人工确认没有残留同步进程")
		}
	}
	// Recovery failures change interrupted to failed. The live-process guard
	// must apply to every state, including legacy stopped/paused records.
	if err := r.requireNoResidualProcesses(t); err != nil {
		return Task{}, err
	}
	if err := r.requireTargetAvailable(t); err != nil {
		return Task{}, err
	}
	r.preflight[id] = true
	return t, nil
}

func rollbackStarted(started map[string]*exec.Cmd) {
	if len(started) == 0 {
		return
	}
	for _, cmd := range started {
		_ = cmd.Process.Signal(os.Interrupt)
	}
	done := make(chan struct{})
	go func() {
		var wg sync.WaitGroup
		for _, cmd := range started {
			wg.Add(1)
			go func(cmd *exec.Cmd) {
				defer wg.Done()
				_ = cmd.Wait()
				if closer, ok := cmd.Stdout.(*redactingLog); ok {
					_ = closer.Close()
				}
			}(cmd)
		}
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		for _, cmd := range started {
			_ = cmd.Process.Kill()
		}
		<-done
	}
}

func (r *runner) wait(id, kind string, cmd *exec.Cmd) {
	err := cmd.Wait()
	defer clearWorkerStop(cmd)
	if closer, ok := cmd.Stdout.(*redactingLog); ok {
		_ = closer.Close()
	}
	offlineFailure := ""
	if task, ok := r.store.get(id); ok && err != nil && datafileSnapshotOnly(task) {
		// the reason the load logged, not "exit status 1"
		if output, readErr := tail(r.store.path(id, kind+".log"), 1<<20); readErr == nil {
			offlineFailure = datafileLoadFailure(output)
			if strings.Contains(offlineFailure, "cannot be read without the database") && !strings.Contains(offlineFailure, "broken chain") {
				offlineFailure += "。处理：若导出前已没有写入（只是刚做过大批量改动），请 DBA 用 run-clean 重新导出；若确认拷贝期间这些表没有事务，可在任务配置中勾选“按已提交导入”"
			} else if strings.Contains(offlineFailure, "broken chain") {
				offlineFailure += "。处理：拷贝期间这些表有写入，迁移或行链的各段拷贝时刻不同；请在没有写入时重新导出，或改用“数据文件全量 + 日志 CDC”"
			}
			if strings.Contains(offlineFailure, "--lob-max-bytes") {
				offlineFailure += "。处理：在任务配置“本地数据文件导入”中调大单个 LOB 上限后重新启动（单行仍受 TiDB txn-entry-size-limit 限制），或在字段映射中忽略该列"
			}
		}
	}
	// cdc-source logs this before its stacks when it exits on its own after
	// an interrupt it could not honour in time (ts-ticdc #114).
	stopTimedOut := false
	correctionFailure := ""
	if err != nil {
		if output, readErr := tail(r.store.path(id, kind+".log"), 8<<20); readErr == nil {
			stopTimedOut = strings.Contains(latestTiCDCRun(output), stopTimeoutMarker)
			correctionFailure = RedactPublicText(taskCorrectionFromLog(output), taskSecrets(r.store, id)...)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	// Cross-target bootstrap owns the Engine state lock until its child exits.
	// Confirm the remote pause here even if the worker was forcibly killed.
	var pauseErr error
	if task, ok := r.store.get(id); ok && nativeTiDBTask(task) && nativeUsesBootstrap(task) &&
		(r.stopping[id] || r.pausing[id] || r.shuttingDown[id]) {
		early := r.earlyPause[id]
		delete(r.earlyPause, id)
		r.mu.Unlock()
		// An earlier stop request must not outlive this run and pause a
		// subsequent resume. Always recheck the feed after worker exit.
		if early != nil {
			<-early
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		pauseErr = pauseTiDBTask(ctx, task, r.store.path(id, "tidb-native.json"))
		cancel()
		r.mu.Lock()
	}
	if task, ok := r.store.get(id); ok && nativeTiDBTask(task) {
		if task.parentID == "" {
			r.detachNativeMonitors(task)
		} else if err == nil && r.acceptNativeMonitor(task, cmd.Process.Pid) {
			delete(r.processes, id)
			return
		}
	}
	if w, ok := r.store.get(id); ok && r.finishJoin != nil && r.store.hasJoined(w) {
		if joinErr := r.finishJoin(w); joinErr == nil {
			delete(r.processes, id)
			delete(r.stopping, id)
			delete(r.pausing, id)
			delete(r.shuttingDown, id)
			delete(r.failures, id)
			delete(r.stopMethods, id)
			return
		} else {
			err = joinErr
		}
	}
	stopped := r.stopping[id] || r.pausing[id] || r.shuttingDown[id]
	var stopResult *StopResult
	if r.stopping[id] || r.pausing[id] {
		if stopTimedOut && r.stopMethods[id] != "forced" {
			r.stopMethods[id] = "timeout"
		} else if err != nil && r.stopMethods[id] == "" {
			r.stopMethods[id] = "abnormal"
		}
		// Hold the start reservation until the final worker exits and we
		// have read the durable checkpoint. Never block unrelated tasks on SQL.
		if len(r.processes[id]) == 1 && pauseErr == nil {
			task, ok := r.store.get(id)
			if ok {
				method, pause := r.stopMethods[id], r.pausing[id]
				r.mu.Unlock()
				stopResult = r.confirmStop(task, method, pause)
				r.mu.Lock()
			}
		}
	}
	delete(r.processes[id], kind)
	if !stopped && r.failures[id] == "" {
		if offlineFailure != "" {
			r.failures[id] = "本地数据文件导入失败：" + offlineFailure
		} else if strings.Contains(correctionFailure, structureFailureTitle) {
			r.failures[id] = correctionFailure
		} else if strings.Contains(correctionFailure, "Binlog prefix ") {
			r.failures[id] = kind + ": " + correctionFailure + "；已停止自动重试，请保留断点并核对源库增量日志"
		} else if correctionFailure != "" {
			r.failures[id] = kind + ": " + correctionFailure + "；请修正任务配置或目标表后手动开启，已停止自动重试"
		} else if err != nil {
			r.failures[id] = kind + ": " + err.Error()
		} else if task, ok := r.store.get(id); !ok || !taskSnapshotOnly(task) {
			r.failures[id] = kind + ": 同步进程已退出"
		}
	}
	_ = r.store.update(id, func(t *Task) error {
		delete(t.PIDs, kind)
		t.PID = 0
		for _, pid := range t.PIDs {
			t.PID = pid
			break
		}
		if r.failures[id] != "" {
			t.State, t.Error = "failed", r.failures[id]
		}
		return nil
	})
	if len(r.processes[id]) > 0 {
		if r.failures[id] != "" && !r.stopping[id] && !r.pausing[id] && !r.shuttingDown[id] {
			for _, p := range r.processes[id] {
				_ = p.Process.Signal(os.Interrupt)
			}
		}
		return
	}
	delete(r.processes, id)
	method := r.stopMethods[id]
	delete(r.stopMethods, id)
	stop, pause, shutdown, failure := r.stopping[id], r.pausing[id], r.shuttingDown[id], r.failures[id]
	delete(r.stopping, id)
	delete(r.pausing, id)
	delete(r.shuttingDown, id)
	delete(r.failures, id)
	current, _ := r.store.get(id)
	remaining, inspectErr := r.residualTaskPIDs(current)
	_ = r.store.update(id, func(t *Task) error {
		t.PID, t.PIDs = 0, nil
		if (pause || stop) && (inspectErr != nil || len(remaining) > 0 || pauseErr != nil || failure != "") {
			// Neither a successful local kill nor a checkpoint read proves
			// that all local and remote writers are gone.
			t.StopResult = unverifiedExit(stopResult, method, pause)
		}
		if inspectErr != nil || len(remaining) > 0 {
			operation := "停止"
			if pause {
				operation = "暂停"
			}
			residualErr := residualProcessError(operation, remaining, inspectErr).Error()
			t.State, t.Error = "failed", residualErr
			t.PIDs = residualPIDMap(remaining)
			if pause || stop || needsTaskCorrection(failure) {
				t.LastExitReason = residualErr
				if needsTaskCorrection(failure) {
					t.Error = failure + "\n" + residualErr
					t.LastExitReason = failure
				}
				t.AutoResume, t.NextRestartAt = false, ""
			} else {
				// An unexpected coordinator exit can leave its workers alive for a
				// short time. Keep the user's keep-alive intent while the residual
				// guard prevents duplicate writers. The scheduler will retry after
				// the workers disappear and resume from the durable checkpoint.
				t.AutoResume = true
				t.LastExitReason = failure
				if t.LastExitReason == "" {
					t.LastExitReason = residualErr
				}
				t.RestartStreak++
				t.NextRestartAt = time.Now().Add(r.restartDelay(t.RestartStreak)).UTC().Format(time.RFC3339)
			}
		} else if pauseErr != nil {
			t.State, t.Error, t.AutoResume, t.NextRestartAt = "failed", pauseErr.Error(), false, ""
			t.LastExitReason = t.Error
		} else if (pause || stop) && failure != "" {
			t.State, t.Error, t.AutoResume, t.NextRestartAt = "failed", failure, false, ""
			t.LastExitReason = failure
		} else if shutdown {
			t.State, t.Error, t.AutoResume = "interrupted", "", true
		} else if pause && failure == "" {
			t.State, t.Error, t.AutoResume, t.NextRestartAt = "paused", "", false, ""
			t.StopResult, t.LastExitReason = stopResult, stopResult.summary()
		} else if stop && failure == "" {
			t.State, t.Error, t.AutoResume, t.NextRestartAt = "stopped", "", false, ""
			t.StopResult, t.LastExitReason = stopResult, stopResult.summary()
		} else if failure == "" && taskSnapshotOnly(*t) {
			t.State, t.Error, t.KeepAlive, t.AutoResume, t.NextRestartAt = "completed", "", false, false, ""
			t.LastExitReason = "全量同步完成"
			if datafileSnapshotOnly(*t) && t.Datafile.CompletedAt == "" {
				t.Datafile.CompletedAt = time.Now().UTC().Format(time.RFC3339)
			}
			t.RestartStreak = 0
		} else if datafileSnapshotOnly(*t) {
			// the same copies fail the same way: no automatic retry
			t.State, t.Error, t.AutoResume, t.NextRestartAt = "failed", failure, false, ""
			t.LastExitReason = failure
		} else if needsTaskCorrection(failure) {
			// Re-reading the same snapshot cannot fix an incompatible target or
			// a configured memory ceiling. Preserve the durable checkpoint and
			// require a manual start after the configuration/data is corrected.
			t.State, t.Error, t.AutoResume, t.NextRestartAt = "failed", failure, false, ""
			t.LastExitReason = failure
		} else {
			t.State, t.Error, t.AutoResume = "failed", failure, true
			t.LastExitReason = failure
			t.RestartStreak++
			t.NextRestartAt = time.Now().Add(r.restartDelay(t.RestartStreak)).UTC().Format(time.RFC3339)
		}
		return nil
	})
}

func (r *runner) stop(id string) error {
	return r.stopAs(id, false)
}

func (r *runner) pause(id string) error {
	return r.stopAs(id, true)
}

func (r *runner) stopAs(id string, pause bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	task, ok := r.store.get(id)
	if !ok {
		return os.ErrNotExist
	}
	if nativeTiDBTask(task) && (!nativeUsesBootstrap(task) || len(r.processes[id]) == 0) {
		if err := r.pauseNativeLocked(task); err != nil {
			return err
		}
		// The monitor may have exited while the HTTP request was in flight.
		task, ok = r.store.get(id)
		if !ok {
			return os.ErrNotExist
		}
	}
	if nativeAttached(task) {
		return r.store.update(id, func(t *Task) error {
			t.State, t.AutoResume = "stopped", false
			if pause {
				t.State = "paused"
			}
			return nil
		})
	}
	remaining, inspectErr := r.residualTaskPIDs(task)
	if inspectErr != nil {
		return residualProcessError("暂停或停止", nil, inspectErr)
	}
	if len(r.processes[id]) == 0 && len(remaining) > 0 {
		err := residualProcessError("暂停或停止", remaining, nil)
		_ = r.store.update(id, func(t *Task) error {
			t.State, t.Error, t.AutoResume, t.NextRestartAt = "failed", err.Error(), false, ""
			t.PIDs = residualPIDMap(remaining)
			return nil
		})
		return err
	}
	if pause && (task.State == "pausing" || task.State == "paused" && len(r.processes[id]) == 0) {
		return nil
	}
	if !pause && (task.State == "stopping" || task.State == "stopped") {
		return nil
	}
	if task.State == "pausing" || task.State == "stopping" {
		return errors.New("任务正在执行另一项启停操作")
	}
	ps := r.processes[id]
	if len(ps) == 0 {
		// A failed process can still have an automatic restart pending.
		// Stopping it must cancel that intent even when no PID remains.
		if (!pause || nativeTiDBTask(task)) && (task.State == "failed" || task.State == "interrupted") {
			if r.preflight[id] || r.restarting[id] {
				return errors.New("任务正在恢复，请稍后再停止")
			}
			return r.store.update(id, func(t *Task) error {
				t.State, t.AutoResume, t.NextRestartAt = "stopped", false, ""
				if t.LastStartedAt != "" && t.StopResult == nil {
					t.StopRequestedAt = time.Now().UTC().Format(time.RFC3339Nano)
					t.StopResult = &StopResult{Operation: "stop", Method: "abnormal", CheckpointStatus: "pending", Reason: "unobserved"}
					if pause {
						t.StopResult.Operation = "pause"
					}
				}
				if t.StopResult != nil && t.StopResult.Reason == "interrupted" {
					t.Error = ""
					t.LastExitReason = t.StopResult.summary()
				}
				if t.StopResult.requiresCheck() {
					// Repeating stop only verifies process exit. It must not
					// replace the original kill or unlock a missing checkpoint.
					result := *t.StopResult
					result.Operation = "stop"
					if pause {
						result.Operation = "pause"
					}
					t.StopResult, t.Error, t.LastExitReason = &result, "", result.summary()
				}
				if pause {
					t.State, t.Error = "paused", ""
				}
				return nil
			})
		}
		return errors.New("任务未运行")
	}
	if err := r.store.update(id, func(t *Task) error {
		if pause {
			t.State = "pausing"
		} else {
			t.State = "stopping"
		}
		t.StopRequestedAt = time.Now().UTC().Format(time.RFC3339Nano)
		t.StopResult, t.LastExitReason = nil, ""
		t.AutoResume, t.NextRestartAt = false, ""
		for kind, pid := range residualPIDMap(remaining) {
			if t.PIDs == nil {
				t.PIDs = make(map[string]int)
			}
			t.PIDs[kind] = pid
		}
		return nil
	}); err != nil {
		return err
	}
	if pause {
		r.pausing[id] = true
	} else {
		r.stopping[id] = true
	}
	if nativeTiDBTask(task) && nativeUsesBootstrap(task) {
		// A wedged local bootstrap worker does not stop the remote writer.
		// Only touch a fully bound generation here. The exit path owns
		// any unfinished handoff and the authoritative stop result.
		done := make(chan struct{})
		r.earlyPause[id] = done
		go func() {
			defer close(done)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			pauseBoundFeed(ctx, task, r.store.path(id, "tidb-native.json"))
		}()
	}
	var first error
	for kind, p := range ps {
		if err := interruptWorker(p); err != nil && !errors.Is(err, os.ErrProcessDone) && first == nil {
			first = err
		}
		term, kill := workerStopTimeouts(r.stopTermAfter, r.stopKillAfter)
		go r.escalateStop(id, kind, p, term, kill)
	}
	return first
}

const stopTimeoutMarker = "did not stop in time after it was asked to"

// escalateStop gives a paused or stopped sync process that has not exited
// termAfter after its interrupt SIGTERM, then SIGKILL killAfter later.
// Signal only this run. wait owns the final result, after actual exit.
func (r *runner) escalateStop(id, kind string, cmd *exec.Cmd, termAfter, killAfter time.Duration) {
	stillStopping := func() bool {
		return r.processes[id][kind] == cmd && (r.pausing[id] || r.stopping[id])
	}
	time.Sleep(termAfter)
	r.mu.Lock()
	if !stillStopping() {
		r.mu.Unlock()
		return
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	r.mu.Unlock()
	time.Sleep(killAfter)
	r.mu.Lock()
	defer r.mu.Unlock()
	if !stillStopping() {
		return
	}
	if err := cmd.Process.Kill(); err == nil {
		r.stopMethods[id] = "forced"
		// Persist the kill before wait reads the checkpoint or inventories
		// the remaining workers. Neither step may complete before a restart.
		_ = r.store.update(id, func(t *Task) error {
			op := "stop"
			if r.pausing[id] {
				op = "pause"
			}
			t.StopResult = &StopResult{Operation: op, Method: "forced", CheckpointStatus:"pending", Reason:"unobserved"}
			return nil
		})
	} else if !errors.Is(err, os.ErrProcessDone) {
		_ = r.store.update(id, func(t *Task) error {
			t.Error = "强制结束进程失败，等待确认退出，请检查工作进程"
			return nil
		})
	}
}

func (r *runner) delete(id string) error {
	return r.deleteWithCleanup(id, nil)
}

func (r *runner) deleteWithCleanup(id string, cleanup func(Task) error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.processes[id]) > 0 || r.preflight[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] {
		return errors.New("请先停止任务并等待后台操作完成")
	}
	task, ok := r.store.get(id)
	if !ok {
		return os.ErrNotExist
	}
	if task.State == "running" || task.State == "starting" || task.State == "stopping" {
		return errors.New("运行中的任务不能删除")
	}
	if err := r.requireNoResidualProcesses(task); err != nil {
		return err
	}
	for _, peer := range r.store.list() {
		if peer.ReverseOf == id {
			return fmt.Errorf("请先删除关联反向任务 %s", peer.ID)
		}
	}
	if cleanup != nil {
		if err := cleanup(task); err != nil {
			return err
		}
	}
	return r.store.delete(id)
}

func (r *runner) updateRecovery(id string, config RecoveryConfig) (Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.processes[id]) > 0 || r.preflight[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] {
		return Task{}, errors.New("请先暂停或停止任务，再修改自动恢复设置")
	}
	task, ok := r.store.get(id)
	if !ok {
		return Task{}, os.ErrNotExist
	}
	if task.State == "starting" || task.State == "running" || task.State == "stopping" || task.State == "pausing" {
		return Task{}, errors.New("请先暂停或停止任务，再修改自动恢复设置")
	}
	err := r.store.update(id, func(current *Task) error {
		if current.Incremental != nil && (config.SchemaRecovery == "follow" || config.MSSQLAddedColumns == "follow" || config.SelfHealMode != nil && *config.SelfHealMode == "auto") {
			return errors.New("仅增量任务不可启用自动重建或自愈")
		}
		current.ErrorStuckMinutes = config.ErrorStuckMinutes
		if nativeTiDBTask(*current) {
			if config.SchemaRecovery == "follow" {
				return errors.New("原生 TiCDC 管理增量 DDL")
			}
			return validateRecoveryConfig(current)
		}
		if config.SnapshotSpeed != "" {
			current.SnapshotSpeed = config.SnapshotSpeed
		}
		current.SchemaRecovery = config.SchemaRecovery
		current.SchemaRecoveryTarget = config.SchemaRecoveryTarget
		current.SchemaRecoveryFallback = config.SchemaRecoveryFallback
		current.SelfHealIntervalMin = config.SelfHealIntervalMin
		if config.SelfHealMode != nil {
			current.SelfHealMode = *config.SelfHealMode
		}
		current.MSSQLRetireOwnedCDC = config.MSSQLRetireOwnedCDC
		current.MSSQLAddedColumns = config.MSSQLAddedColumns
		if err := validateRecoveryConfig(current); err != nil {
			return err
		}
		refreshStoredRuntimePolicy(current, task)
		return nil
	})
	if err != nil {
		return Task{}, err
	}
	updated, _ := r.store.get(id)
	return updated, nil
}

func (r *runner) updatePerformance(id string, config PerformanceConfig) (Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.processes[id]) > 0 || r.preflight[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] {
		return Task{}, errors.New("请先暂停或停止任务，再修改性能与诊断设置")
	}
	task, ok := r.store.get(id)
	if !ok {
		return Task{}, os.ErrNotExist
	}
	if nativeTiDBTask(task) {
		return Task{}, errors.New("TiDB 原生链路不使用外部源性能参数")
	}
	if task.State == "starting" || task.State == "running" || task.State == "stopping" || task.State == "pausing" {
		return Task{}, errors.New("请先暂停或停止任务，再修改性能与诊断设置")
	}
	err := r.store.update(id, func(current *Task) error {
		if config.PreflightTimeoutMin != nil {
			if *config.PreflightTimeoutMin < 1 || *config.PreflightTimeoutMin > 120 {
				return errors.New("常规预检预算必须为 1-120 分钟")
			}
			current.PreflightTimeoutMin = *config.PreflightTimeoutMin
		}

		if config.LogMinerDuty != nil {
			current.LogMinerDuty = config.LogMinerDuty
		}
		if config.LogMinerMaxDelaySec != nil {
			current.LogMinerMaxDelaySec = config.LogMinerMaxDelaySec
		}
		if config.LogMinerLagSec != nil {
			current.LogMinerLagSec = config.LogMinerLagSec
		}
		if config.LogMinerContinuous != nil {
			current.LogMinerContinuous = config.LogMinerContinuous
		}
		if config.OracleFlashback != "" {
			current.OracleFlashback = config.OracleFlashback
		}
		if config.LogMinerTxnState != nil {
			current.LogMinerTxnState = config.LogMinerTxnState
		}
		if config.OracleSharedCapture != nil {
			if err := validateNewSharedCapture(config.OracleSharedCapture); err != nil {
				return err
			}
			if current.Engine != "oracle" {
				return errors.New("共享日志采集仅适用于 Oracle")
			}
			current.OracleSharedCapture = config.OracleSharedCapture
		}
		if config.OracleReadTimeoutMin != nil {
			if current.Engine != "oracle" {
				return errors.New("日志采集读取等待设置仅适用于 Oracle")
			}
			if *config.OracleReadTimeoutMin < 1 || *config.OracleReadTimeoutMin > 120 {
				return errors.New("日志采集读取等待时间必须为 1-120 分钟")
			}
			current.OracleReadTimeoutMin = *config.OracleReadTimeoutMin
		}
		if config.OracleQueryTimeoutMin != nil {
			if *config.OracleQueryTimeoutMin < 1 || *config.OracleQueryTimeoutMin > 120 {
				return errors.New("全量与校验的读取等待时间必须为 1-120 分钟")
			}
			current.OracleQueryTimeoutMin = *config.OracleQueryTimeoutMin
		}
		current.PprofKind = strings.TrimSpace(config.PprofKind)
		current.PprofAddr = strings.TrimSpace(config.PprofAddr)
		if err := validatePerformanceConfig(*current); err != nil {
			return err
		}
		refreshStoredRuntimePolicy(current, task)
		return nil
	})
	if err != nil {
		return Task{}, err
	}
	updated, _ := r.store.get(id)
	return updated, nil
}

const objectsReducedReason = "已调整同步范围，等待手动启动"

func canReduceFailedScope(t Task) bool {
	// Native feeds and isolated workers bind their durable state to their original mapping.
	if nativeTiDBTask(t) || t.ObjectFailurePolicy == "isolate" || t.ResyncPending || targetTableMode(t) == TargetTableModeManaged {
		return false
	}
	return t.State == "failed" && (t.LastStartedAt == "" || strings.Contains(t.Error, structureFailureTitle)) ||
		t.State == "stopped" && t.LastExitReason == objectsReducedReason
}

func (r *runner) updateObjects(ctx context.Context, id string, config TaskObjectsConfig) (Task, error) {
	r.mu.Lock()
	task, ok := r.store.get(id)
	if !ok {
		r.mu.Unlock()
		return Task{}, os.ErrNotExist
	}
	if task.Incremental != nil {
		r.mu.Unlock()
		return Task{}, errors.New("仅增量任务不能更换已确认的表映射")
	}
	removing := config.RemoveSource != ""
	if removing && (config.Objects != nil || !canReduceFailedScope(task)) {
		r.mu.Unlock()
		return Task{}, errors.New("仅可从初始结构或启动预检失败的普通表任务中移除表")
	}
	if (!removing && task.State != "stopped") || len(r.processes[id]) > 0 || r.stopping[id] || r.pausing[id] || r.preflight[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] {
		r.mu.Unlock()
		return Task{}, errors.New("仅未运行且已停止、无后台操作的任务可以修改同步对象")
	}
	if !removing && task.LastStartedAt != "" {
		r.mu.Unlock()
		return Task{}, errors.New("任务曾经成功启动，不能直接修改同步对象；请使用重新全量同步或重建任务")
	}
	if removing {
		if err := r.requireNoResidualProcesses(task); err != nil {
			r.mu.Unlock()
			return Task{}, err
		}
	} else {
		startArtifacts, err := r.taskHasStartArtifacts(id)
		if err != nil {
			r.mu.Unlock()
			return Task{}, fmt.Errorf("无法确认任务是否曾经运行，已拒绝修改同步对象: %w", err)
		}
		if startArtifacts {
			r.mu.Unlock()
			return Task{}, errors.New("任务存在历史启动痕迹，不能安全确认其从未运行；请使用重新全量同步或重建任务")
		}
	}
	r.preflight[id] = true
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.preflight, id)
		r.mu.Unlock()
	}()

	sourcePassword, err := os.ReadFile(r.store.path(id, "source.pwd"))
	if err != nil {
		return Task{}, err
	}
	targetPassword, err := os.ReadFile(r.store.path(id, "target.pwd"))
	if err != nil {
		return Task{}, err
	}
	candidate := task
	if removing {
		candidate.Objects = nil
		for _, object := range task.Objects {
			if object.Kind == "table" && object.Source == config.RemoveSource {
				continue
			}
			candidate.Objects = append(candidate.Objects, object)
		}
		if len(candidate.Objects) == len(task.Objects) {
			return Task{}, errors.New("该表已移除或不在任务中，请刷新任务配置")
		}
		if len(candidate.Objects) == 0 {
			return Task{}, errors.New("任务至少需要保留一个同步对象")
		}
		candidate.CompareFilters = cloneCompareFilters(task.CompareFilters)
		delete(candidate.CompareFilters, config.RemoveSource)
	} else {
		candidate.Objects = cloneObjects(config.Objects)
	}
	candidate.Source.Password = string(sourcePassword)
	candidate.Target.Password = string(targetPassword)
	if err := validateTask(&candidate); err != nil {
		return Task{}, err
	}
	candidate.Source.Password, candidate.Target.Password = "", ""

	stored, err := r.objectEditCheckpoints(ctx, task, string(targetPassword))
	if err != nil {
		return Task{}, fmt.Errorf("无法确认任务是否存在持久化检查点，已拒绝修改同步对象: %w", err)
	}
	if len(stored) > 0 {
		return Task{}, errors.New("任务已存在持久化同步检查点，不能直接修改同步对象；请使用重新全量同步或重建任务")
	}
	// Structural configuration and checkpoint safety were validated above.
	// Source permission and data checks run once when this task starts.

	r.mu.Lock()
	defer r.mu.Unlock()
	current, ok := r.store.get(id)
	if !ok {
		return Task{}, os.ErrNotExist
	}
	if current.State != task.State || current.LastStartedAt != task.LastStartedAt || (removing && !canReduceFailedScope(current)) || len(r.processes[id]) > 0 || r.stopping[id] || r.pausing[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] {
		return Task{}, errors.New("任务状态在检查期间发生变化，未保存同步对象；请刷新后重试")
	}
	if err := r.store.update(id, func(saved *Task) error {
		saved.Objects = cloneObjects(candidate.Objects)
		if removing {
			saved.CompareFilters = cloneCompareFilters(saved.CompareFilters)
			delete(saved.CompareFilters, config.RemoveSource)
			saved.State, saved.Error, saved.LastExitReason = "stopped", "", objectsReducedReason
			saved.AutoResume, saved.NextRestartAt = false, ""
		}
		return nil
	}); err != nil {
		return Task{}, err
	}
	updated, _ := r.store.get(id)
	return updated, nil
}

// updateWatermarkHandoff changes the hand-over of a stopped or paused
// watermark task, which its next start takes.
func (r *runner) updateWatermarkHandoff(id string, config WatermarkHandoffConfig) (Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.processes[id]) > 0 || r.preflight[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] {
		return Task{}, errors.New("请先暂停或停止任务，再修改日志接管设置")
	}
	task, ok := r.store.get(id)
	if !ok {
		return Task{}, os.ErrNotExist
	}
	if !taskWatermark(task) {
		return Task{}, errors.New("只有水位轮询任务可以设置日志接管")
	}
	if err := validateEditionTask(task); err != nil {
		return Task{}, err
	}
	if task.State == "starting" || task.State == "running" || task.State == "stopping" || task.State == "pausing" {
		return Task{}, errors.New("请先暂停或停止任务，再修改日志接管设置")
	}
	err := r.store.update(id, func(current *Task) error {
		watermark := defaultWatermarkConfig()
		if current.Watermark != nil {
			watermark = *current.Watermark
		}
		watermark.Handoff, watermark.HandoffCheckSeconds, watermark.HandoffVerify =
			config.Handoff, config.HandoffCheckSeconds, config.HandoffVerify
		if err := normalizeHandoff(&watermark); err != nil {
			return err
		}
		current.Watermark = &watermark
		return nil
	})
	if err != nil {
		return Task{}, err
	}
	updated, _ := r.store.get(id)
	return updated, nil
}

func (r *runner) updateSnapshotSpeed(id string, config SnapshotSpeedConfig) (Task, error) {
	if err := validateSnapshotSpeed(config.Speed); err != nil {
		return Task{}, err
	}
	r.mu.Lock()
	busy := r.preflight[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id]
	r.mu.Unlock()
	if busy {
		return Task{}, errors.New("任务正在执行其他后台操作，请稍后再调整速度")
	}
	task, ok := r.store.get(id)
	if !ok {
		return Task{}, os.ErrNotExist
	}
	currentConcurrency := task.SnapshotConcurrency
	if currentConcurrency == 0 {
		currentConcurrency = 1
	}
	concurrency := currentConcurrency
	if config.Concurrency != nil {
		concurrency = *config.Concurrency
	}
	if err := validateSnapshotConcurrency(concurrency); err != nil {
		return Task{}, err
	}
	sliceRows := task.SnapshotSliceRows
	if config.SliceRows != nil {
		sliceRows = nil
		if *config.SliceRows >= 0 {
			value := *config.SliceRows
			sliceRows = &value
		}
		probe := task
		probe.SnapshotSliceRows = sliceRows
		if err := validateSnapshotSliceRows(probe); err != nil {
			return Task{}, err
		}
	}
	sameSliceRows := sliceRows == nil && task.SnapshotSliceRows == nil ||
		sliceRows != nil && task.SnapshotSliceRows != nil && *sliceRows == *task.SnapshotSliceRows
	if task.SnapshotSpeed == config.Speed && currentConcurrency == concurrency && sameSliceRows {
		return task, nil
	}
	if task.State == "resetting" {
		return Task{}, errors.New("重新同步正在清理目标表，请等待全量复制启动后再调整速度")
	}
	checkConcurrencyChange := func(current Task) error {
		if concurrency != max(1, current.SnapshotConcurrency) {
			switch current.State {
			case "running", "starting", "stopping", "pausing", "resetting":
				return errors.New("全量并行数在新快照开始时确定；请先暂停或停止任务，再保存并行数；已进入增量的任务需重新全量同步")
			}
		}
		return nil
	}
	if err := checkConcurrencyChange(task); err != nil {
		return Task{}, err
	}
	if task.State == "running" && !nativeTiDBTask(task) {
		if !sameSliceRows {
			return Task{}, errors.New("全量分片行数需停止任务后修改")
		}
		v := runtimePolicyFor(task)
		v.Policy.SnapshotSpeed = config.Speed
		if _, err := r.updateRuntimePolicy(id, v); err != nil {
			return Task{}, err
		}
		updated, _ := r.store.get(id)
		return updated, nil
	}
	if nativeTiDBTask(task) {
		if err := r.store.update(id, func(t *Task) error {
			if err := checkConcurrencyChange(*t); err != nil {
				return err
			}
			if targetEngine(*t) != "tidb" && t.SnapshotSpeed != config.Speed {
				path := r.store.path(t.ID, "tidb-native.json")
				state, err := readNativeState(path)
				if err != nil && !os.IsNotExist(err) {
					return err
				}
				if err == nil && !state.Complete && state.BootstrapSinkSpeed == nil {
					if t.State == "running" || t.State == "starting" || t.State == "stopping" || t.State == "pausing" {
						return errors.New("旧版引导正在运行，请先暂停一次以保存原有目标连接参数")
					}
					state.BootstrapSinkSpeed = &t.SnapshotSpeed
					if err := writeNativeState(path, state); err != nil {
						return err
					}
				}
			}
			t.SnapshotSpeed, t.SnapshotConcurrency = config.Speed, concurrency
			return nil
		}); err != nil {
			return Task{}, err
		}
		updated, _ := r.store.get(id)
		return updated, nil
	}
	if task.State == "starting" || task.State == "stopping" || task.State == "pausing" {
		return Task{}, errors.New("任务正在执行启停操作，请稍后再调整速度")
	}
	if err := r.store.update(id, func(current *Task) error {
		if err := checkConcurrencyChange(*current); err != nil {
			return err
		}
		current.SnapshotSpeed, current.SnapshotConcurrency, current.SnapshotSliceRows = config.Speed, concurrency, sliceRows
		if err := validateSnapshotSpeed(current.SnapshotSpeed); err != nil {
			return err
		}
		if err := validateSnapshotConcurrency(current.SnapshotConcurrency); err != nil {
			return err
		}
		if err := validateSnapshotSliceRows(*current); err != nil {
			return err
		}
		refreshStoredRuntimePolicy(current, task)
		return nil
	}); err != nil {
		return Task{}, err
	}
	updated, _ := r.store.get(id)
	return updated, nil
}

func (r *runner) updateCompareSchedule(id string, config CompareScheduleConfig) (Task, error) {
	if err := validateCompareInterval(config.IntervalMinutes); err != nil {
		return Task{}, err
	}
	now := time.Now()
	workers := r.store.tableWorkers(id)
	err := r.store.update(id, func(task *Task) error {
		if config.CompareFilters != nil {
			if err := validateCompareFilters(withTableWorkers(*task, workers), *config.CompareFilters); err != nil {
				return err
			}
			task.CompareFilters = cloneCompareFilters(*config.CompareFilters)
		}
		task.CompareIntervalMinutes = config.IntervalMinutes
		task.CompareDailyTime = config.DailyTime
		if err := setCompareRange(task, config.CompareFrom, config.CompareTo); err != nil {
			return err
		}
		if err := setCompareRecentDays(task, config.CompareRecentDays); err != nil {
			return err
		}
		if err := normalizeCompareSchedule(task); err != nil {
			return err
		}
		if config.IntervalMinutes == 0 {
			task.NextCompareAt = ""
			return nil
		}
		task.NextCompareAt = nextCompareTimestamp(now, task.CompareIntervalMinutes, task.CompareDailyTime)
		return nil
	})
	if err != nil {
		return Task{}, err
	}
	updated, _ := r.store.get(id)
	return updated, nil
}

// killChild terminates only a child process started and still owned by this
// runner. It never accepts a caller supplied PID.
func (r *runner) killChild(id, kind string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	processes := r.processes[id]
	if len(processes) == 0 {
		return errors.New("任务未运行")
	}
	if kind == "" {
		for _, candidate := range kindsMustExist(processes) {
			kind = candidate
			break
		}
	}
	cmd := processes[kind]
	if cmd == nil || cmd.Process == nil {
		return fmt.Errorf("任务没有运行中的 %s 子进程", kind)
	}
	return cmd.Process.Kill()
}

func kindsMustExist(processes map[string]*exec.Cmd) []string {
	out := make([]string, 0, len(processes))
	for kind := range processes {
		out = append(out, kind)
	}
	sort.Strings(out)
	return out
}

// compareCommands are the comparisons of the kind of objects of a task: the
// full one, or the quick one followed by the rolling full one, which
// compares one part of every table read whole per run (rollingRuns).
func setCommandFlag(args []string, name, value string) {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == name {
			args[i+1] = value
			return
		}
	}
}

func (r *runner) compareCommands(t Task, kind, scope string) ([]*exec.Cmd, error) {
	return r.compareCommandsWithMapping(t, kind, scope, r.store.path(t.ID, kind+"s.json"))
}

func (r *runner) compareCommandsWithMapping(t Task, kind, scope, mappingPath string) ([]*exec.Cmd, error) {
	if hasCompareFilters(t) {
		cmd, err := r.command(t, kind, "sync-cmp")
		if err != nil {
			return nil, err
		}
		setCommandFlag(cmd.Args, "--mapping", mappingPath)
		path, err := r.compareFilterFile(t, kind)
		if err != nil {
			return nil, err
		}
		if path != "" {
			cmd.Args = append(cmd.Args, "--compare-filters", path)
		}
		return []*exec.Cmd{cmd}, nil
	}
	if datafileOfflineCompare(t) {
		// the copies are compared whole, in one pass over them
		cmd, err := r.command(t, kind, "sync-cmp")
		if err == nil {
			setCommandFlag(cmd.Args, "--mapping", mappingPath)
		}
		return []*exec.Cmd{cmd}, err
	}
	if taskWatermark(t) && sourceCommandHelp(context.Background(), r.cdc, "watermark", "sync-cmp", "compare-from") == nil {
		return r.watermarkCompareCommands(t, kind, scope, mappingPath), nil
	}
	if scope != CompareScopeQuick {
		cmd, err := r.command(t, kind, "sync-cmp")
		if err == nil {
			setCommandFlag(cmd.Args, "--mapping", mappingPath)
		}
		if err == nil && taskWatermark(t) && t.Watermark != nil && t.Watermark.Fingerprint != "" && t.Watermark.Fingerprint != "off" {
			cmd.Args = append(cmd.Args, "--fingerprint", t.Watermark.Fingerprint)
		}
		return []*exec.Cmd{cmd}, err
	}
	quick, err := r.quickCompareCommand(t, kind)
	if err != nil {
		return nil, err
	}
	setCommandFlag(quick.Args, "--mapping", mappingPath)
	cmds := []*exec.Cmd{quick}
	if n := rollingRuns(t); n > 0 {
		rolling, err := r.command(t, kind, "sync-cmp")
		if err != nil {
			return nil, err
		}
		setCommandFlag(rolling.Args, "--mapping", mappingPath)
		rolling.Args = append(rolling.Args, "--rolling", strconv.Itoa(n))
		cmds = append(cmds, rolling)
	}
	return cmds, nil
}

// watermarkCompareCommands are the comparisons of a watermark task: all of
// them run cdc source watermark sync-cmp, which needs nothing but SELECT on
// the source and compares the rows of the range of the task (the start of
// its full copy, or CompareFrom and CompareTo); a quick one has a rolling
// part.
func (r *runner) watermarkCompareCommands(t Task, kind, scope, mappingPath string) []*exec.Cmd {
	base := func() []string {
		return watermarkCompareArgs(t, r.store.path(t.ID, "source.pwd"), r.store.path(t.ID, "target.pwd"),
			mappingPath, r.store.path(t.ID, "diff-"+kind))
	}
	command := func(args []string) *exec.Cmd {
		cmd := exec.Command(r.cdc, exchangeCommandArgs(t, args)...)
		cmd.Env = os.Environ()
		return cmd
	}
	if scope != CompareScopeQuick {
		args := append(base(), "--scope", "full")
		if t.Watermark != nil && t.Watermark.Fingerprint != "" && t.Watermark.Fingerprint != "off" {
			args = append(args, "--fingerprint", t.Watermark.Fingerprint)
		}
		return []*exec.Cmd{command(args)}
	}
	quick := quickCompareArgs(t, r.store.path(t.ID, "source.pwd"), r.store.path(t.ID, "target.pwd"),
		r.store.path(t.ID, kind+"s.json"), r.store.path(t.ID, "diff-"+kind))
	cmds := []*exec.Cmd{command(quick)}
	if n := rollingRuns(t); n > 0 {
		cmds = append(cmds, command(append(base(), "--scope", "full", "--rolling", strconv.Itoa(n))))
	}
	return cmds
}

// quickCompareCommand is the quick comparison of the kind of objects of a
// watermark task.
func (r *runner) quickCompareCommand(t Task, kind string) (*exec.Cmd, error) {
	args := quickCompareArgs(t, r.store.path(t.ID, "source.pwd"), r.store.path(t.ID, "target.pwd"),
		r.store.path(t.ID, kind+"s.json"), r.store.path(t.ID, "diff-"+kind))
	cmd := exec.Command(r.cdc, exchangeCommandArgs(t, args)...)
	cmd.Env = os.Environ()
	return cmd, nil
}

func (r *runner) compare(id string) error {
	return r.compareWithTrigger(id, "manual", false, nil)
}

func (r *runner) compareSelected(id string, objects []CompareObjectRef) error {
	return r.compareWithTrigger(id, "manual", false, objects)
}

func (r *runner) repair(id string) error {
	task, ok := r.store.get(id)
	if !ok {
		return os.ErrNotExist
	}
	if task.Compare != "different" {
		return errors.New("最近一次校验未确认数据差异，请先执行数据校验")
	}
	if datafileOfflineCompare(task) {
		return errors.New("按导出数据文件的离线校验不自动修复：请执行校验差异中的修复 SQL，或重新全量同步（重新导入）")
	}
	if task.State != "running" && task.State != "paused" && task.State != "stopped" && task.State != "completed" {
		return errors.New("仅支持运行中、已暂停、已停止或全量已完成的任务执行差异修复")
	}
	return r.compareWithTrigger(id, "repair", true, task.LastCompareObjects)
}

func compareCommandFlag(args []string, name, fallback string) string {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == name {
			return args[i+1]
		}
	}
	return fallback
}

func startCompareHeartbeat(w io.Writer, interval time.Duration, fix bool, kind string, step, total int, args []string) func(error) {
	operation, object := "数据校验", "表"
	if fix {
		operation = "差异修复"
	}
	started := time.Now()
	write := func(state string) {
		_, _ = fmt.Fprintf(w, "[web] %s %s%s：对象=%s，命令=%d/%d，分片行数=%s，并发线程=%s，已用时=%s\n",
			time.Now().Format(time.RFC3339), operation, state, object, step+1, total,
			compareCommandFlag(args, "--chunk-rows", "100000"), compareCommandFlag(args, "--threads", "4"),
			time.Since(started).Round(time.Second))
	}
	write("开始")
	finish := func(runErr error) {
		state := "完成"
		if runErr != nil {
			state = "结束，正在判定结果"
		}
		write(state)
	}
	if interval <= 0 {
		return finish
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				write("仍在运行")
			}
		}
	}()
	return func(runErr error) {
		close(done)
		wg.Wait()
		finish(runErr)
	}
}

func selectCompareObjects(t Task, requested []CompareObjectRef) (Task, error) {
	if requested == nil {
		return t, nil
	}
	if len(requested) == 0 {
		return Task{}, errors.New("请选择至少一个源表或源视图")
	}
	available := make(map[string]Object, len(t.Objects))
	for _, object := range t.Objects {
		available[object.Kind+"\x00"+object.Source] = object
	}
	selected := make([]Object, 0, len(requested))
	seen := make(map[string]bool, len(requested))
	for _, ref := range requested {
		key := ref.Kind + "\x00" + ref.Source
		object, ok := available[key]
		if !ok {
			return Task{}, fmt.Errorf("校验对象不属于当前任务: %s (%s)", ref.Source, ref.Kind)
		}
		if seen[key] {
			return Task{}, fmt.Errorf("校验对象重复: %s (%s)", ref.Source, ref.Kind)
		}
		seen[key] = true
		selected = append(selected, object)
	}
	t.Objects = selected
	filters := make(map[string][]CompareFilter, len(selected))
	for _, object := range selected {
		if list, ok := t.CompareFilters[object.Source]; ok {
			filters[object.Source] = list
		}
	}
	t.CompareFilters = cloneCompareFilters(filters)
	return t, nil
}

func compareObjectRefs(objects []Object) []CompareObjectRef {
	refs := make([]CompareObjectRef, len(objects))
	for i, object := range objects {
		refs[i] = CompareObjectRef{Source: object.Source, Kind: object.Kind}
	}
	return refs
}

func cloneCompareObjectRefs(objects []CompareObjectRef) []CompareObjectRef {
	if objects == nil {
		return nil
	}
	return append([]CompareObjectRef(nil), objects...)
}

func (r *runner) compareWithTrigger(id, trigger string, fix bool, requested []CompareObjectRef) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.preflight[id] {
		return errors.New("任务启动预检正在运行")
	}
	if r.comparing[id] {
		return errors.New("校验正在运行")
	}
	if r.resyncing[id] {
		return errors.New("任务正在重新全量同步")
	}
	t, ok := r.store.get(id)
	if !ok {
		return os.ErrNotExist
	}
	if err := validateEditionTask(t); err != nil {
		return err
	}
	if trigger == "manual" && t.Compare == "repaired" {
		trigger = "recheck"
	}
	if t.BaselinePending || t.ResyncPending {
		return errors.New("基线导入或重新全量尚未完成，请先完成恢复操作")
	}
	if fix && t.SCNSync != nil && t.SCNSync.Mode == "result" {
		return errors.New("任务已使用 SCN 结果基线，请使用 SCN 补差修复目标")
	}
	workers := r.store.tableWorkers(id)
	if len(workers) > 0 && fix {
		originalCompareScope(&t)
		requested = t.LastCompareObjects
	}
	parent := t
	t = withTableWorkers(t, workers)
	if fix && t.LastCompareSelection != nil {
		t.CompareFilters = cloneCompareFilters(t.LastCompareSelection.Filters)
		t.CompareFrom, t.CompareTo, t.CompareRecentDays = t.LastCompareSelection.From, t.LastCompareSelection.To, 0
	}
	t.CompareFrom, t.CompareRecentDays = compareFrom(t, time.Now()), 0
	compareTask, err := selectCompareObjects(t, requested)
	if err != nil {
		return err
	}
	if fix {
		if t.State != "running" && t.State != "paused" && t.State != "stopped" && t.State != "completed" {
			return errors.New("仅支持运行中、已暂停、已停止或全量已完成的任务执行差异修复")
		}
		if t.Compare != "different" {
			return errors.New("最近一次校验未确认数据差异，请先执行数据校验")
		}
		if err := r.checkRepairWriters(parent, workers, compareTask.Objects); err != nil {
			return err
		}
	}
	started := time.Now().UTC()
	scope := compareScope(t, trigger)
	if hasCompareFilters(compareTask) {
		scope = CompareScopeFull
	}
	compareKinds := kinds(compareTask)
	for _, kind := range compareKinds {
		if err := os.RemoveAll(r.store.path(id, "diff-"+kind)); err != nil {
			return err
		}
		if err := os.WriteFile(r.store.path(id, "compare-"+kind+".log"), nil, 0600); err != nil {
			return err
		}
	}
	allObjects := len(compareTask.Objects) == len(t.Objects)
	if err := r.store.update(id, func(t *Task) error {
		if fix {
			t.Compare = "repairing"
		} else {
			t.Compare = "running"
		}
		t.CompareStartedAt = started.Format(time.RFC3339)
		t.CompareCurrentKind = ""
		t.CompareCompletedKinds = 0
		t.CompareTotalKinds = len(compareKinds)
		t.CompareObjects = compareObjectRefs(compareTask.Objects)
		if allObjects && len(workers) == 0 {
			t.CompareObjects = nil
		}
		t.LastCompareSelection = &CompareSelection{Filters: cloneCompareFilters(compareTask.CompareFilters), From: compareTask.CompareFrom, To: compareTask.CompareTo}
		t.LastCompareTrigger = trigger
		t.CompareScope = scope
		return nil
	}); err != nil {
		return err
	}
	r.comparing[id] = true
	go func() {
		result := "equal"
		for index, kind := range compareKinds {
			_ = r.store.update(id, func(current *Task) error {
				current.CompareCurrentKind = kind
				current.CompareCompletedKinds = index
				return nil
			})
			data, err := mapping(compareTask, kind)
			if err != nil {
				result = "failed: " + err.Error()
				break
			}
			mappingPath := r.store.path(id, "compare-"+kind+"s.json")
			if err := os.WriteFile(mappingPath, data, 0600); err != nil {
				result = "failed: " + err.Error()
				break
			}
			if err := os.MkdirAll(r.store.path(id, "diff-"+kind), 0700); err != nil {
				result = "failed: " + err.Error()
				break
			}
			cmds, err := r.compareCommandsWithMapping(compareTask, kind, scope, mappingPath)
			if err != nil {
				result = "failed: " + err.Error()
				break
			}
			logPath := r.store.path(id, "compare-"+kind+".log")
			failed := false
			for step, cmd := range cmds {
				// Smaller chunks activate the command's existing compare workers for
				// medium-size tables instead of processing the whole table in one
				// serial chunk. Repair rereads source values before each write batch
				// without stopping capture or changing its checkpoint.
				cmd.Args = append(cmd.Args, "--chunk-rows", "10000")
				if fix {
					cmd.Args = append(cmd.Args, "--fix", "--recheck", "0")
					// TiBridge CE verifies ordinary-table repairs against the source.
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
				c := exec.CommandContext(ctx, cmd.Path, cmd.Args[1:]...)
				c.Env = cmd.Env
				flags := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
				if step > 0 {
					flags = os.O_CREATE | os.O_WRONLY | os.O_APPEND
				}
				logFile, openErr := os.OpenFile(logPath, flags, 0600)
				if openErr != nil {
					cancel()
					result, failed = "failed: "+openErr.Error(), true
					break
				}
				start, _ := logFile.Seek(0, io.SeekEnd)
				writer := &redactingLog{file: logFile, secrets: taskSecrets(r.store, id)}
				c.Stdout, c.Stderr = writer, writer
				stopHeartbeat := startCompareHeartbeat(writer, r.compareHeartbeat, fix, kind, step, len(cmds), c.Args)
				err = c.Run()
				stopHeartbeat(err)
				closeErr := writer.Close()
				cancel()
				output, readErr := os.ReadFile(logPath)
				if err == nil && closeErr != nil {
					err = closeErr
				}
				if err == nil && readErr != nil {
					err = readErr
				}
				if int(start) <= len(output) {
					output = output[start:]
				}
				outcome := compareOutcome(output, err)
				if strings.HasPrefix(outcome, "failed:") {
					result, failed = outcome, true
					break
				}
				if outcome == "different" || (outcome == "changing" && result == "equal") {
					result = outcome
				}
			}
			if failed {
				break
			}
			_ = r.store.update(id, func(current *Task) error {
				current.CompareCompletedKinds = index + 1
				return nil
			})
		}
		if fix && result == "equal" {
			result = "repaired"
		}

		finished := time.Now()
		_ = r.store.update(id, func(t *Task) error {
			t.Compare = result
			t.CompareCurrentKind = ""
			t.LastCompareObjects = cloneCompareObjectRefs(t.CompareObjects)
			t.CompareObjects = nil
			t.LastComparedAt = finished.UTC().Format(time.RFC3339)
			t.CompareScope, t.LastCompareScope = "", scope
			if !fix && !hasCompareFilters(compareTask) && scope == CompareScopeFull && allObjects && !strings.HasPrefix(result, "failed") {
				t.LastFullComparedAt = t.LastComparedAt
			}
			if t.CompareIntervalMinutes > 0 {
				t.NextCompareAt = nextCompareTimestamp(finished, t.CompareIntervalMinutes, t.CompareDailyTime)
			} else {
				t.NextCompareAt = ""
			}
			return nil
		})
		r.mu.Lock()
		delete(r.comparing, id)
		r.mu.Unlock()
	}()
	return nil
}

// sync-cmp exits 0 for equal, 1 for differences/in-flight rows, and 2 for errors.
func compareOutcome(output []byte, err error) string {
	text := string(output)
	if strings.Contains(text, "8175") && (strings.Contains(strings.ToLower(text), "memory") || strings.Contains(text, "quota")) {
		return "failed: 目标内存配额超限（TiDB 8175），请调整目标内存配额；最小分页仍超限时不会自动重试"
	}
	if err == nil {
		return "equal"
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		lines := strings.Split(text, "\n")
		for i := len(lines) - 1; i >= 0; i-- {
			if _, detail, ok := strings.Cut(lines[i], ": ERROR "); ok && strings.TrimSpace(detail) != "" {
				return "failed: " + strings.TrimSpace(detail)
			}
			trimmed := strings.TrimSpace(lines[i])
			if prefixEnd := strings.Index(trimmed, "-diff: "); prefixEnd >= 0 && !strings.Contains(trimmed, " progress ") {
				if detail := strings.TrimSpace(trimmed[prefixEnd+len("-diff: "):]); detail != "" {
					return "failed: " + detail
				}
			}
		}
		return "failed: " + err.Error()
	}
	if strings.Contains(text, ": DIFFERENT,") {
		return "different"
	}
	if strings.Contains(text, ": CHANGING,") {
		return "changing"
	}
	// A repair can successfully apply MaxDiffs rows and return 1 because
	// more rows remain outside that pass. It is a remaining difference, not
	// a command failure. Newer TiCDC builds continue such passes themselves;
	// keep this compatible with older binaries and interrupted upgrades.
	if strings.Contains(text, ": REPAIRED ") {
		return "different"
	}
	return "failed: sync-cmp returned 1 without a difference summary"
}

// schedule starts a baseline comparison when needed and repeats it at the
// configured interval while the sync task is running.
func (r *runner) schedule(ctx context.Context) {
	r.resumeInterrupted()
	ticker := time.NewTicker(r.reconcileEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			r.shutdownAll()
			return
		case <-ticker.C:
			r.reconcileSharedProducers()
			for _, t := range r.store.list() {
				if t.Engine == "oracle" {
					r.mu.Lock()
					if !r.scnChecking[t.ID] && !r.preflight[t.ID] && (intelligentConfig(t).Enabled || t.SCNSync != nil || time.Since(r.baselineChecked[t.ID]) >= time.Minute) {
						r.baselineChecked[t.ID] = time.Now()
						r.scnChecking[t.ID] = true
						go func(t Task) {
							defer func() { r.mu.Lock(); delete(r.scnChecking, t.ID); r.mu.Unlock() }()
							r.reconcileIntelligentSync(t)
						}(t)
					}
					r.mu.Unlock()
				}
				if nativeAttached(t) {
					r.checkNativeMonitor(t)
					continue
				}
				if r.restartDue(t) {
					r.queueRestart(t.ID)
					continue
				}
				if t.State == "running" && t.RestartStreak > 0 && stableSince(t.LastStartedAt, r.stableAfter) {
					_ = r.store.update(t.ID, func(current *Task) error { current.RestartStreak = 0; return nil })
				}
				if t.State != "running" || t.CompareIntervalMinutes == 0 {
					continue
				}
				due, err := time.Parse(time.RFC3339, t.NextCompareAt)
				if err != nil {
					due = time.Now()
				}
				if !time.Now().Before(due) {
					_ = r.compareWithTrigger(t.ID, "scheduled", false, nil)
				}
			}
		}
	}
}

func (r *runner) tableParentActive(t Task) bool {
	if t.parentID == "" {
		return true
	}
	parent, ok := r.store.get(t.parentID)
	return ok && parent.parentID == "" && parent.State == "running"
}

func (r *runner) resumeInterrupted() {
	tasks := r.store.list()
	sort.SliceStable(tasks, func(i, j int) bool { return tasks[i].parentID == "" && tasks[j].parentID != "" })
	for _, task := range tasks {
		if !r.tableParentActive(task) {
			continue
		}
		if r.reconcileSCNResultWorker(task) {
			continue
		}
		if task.State == "interrupted" {
			if err := r.startAttempt(task.ID, true); err != nil {
				r.recordRestartFailure(task.ID, err)
			}
		}
	}
}

func (r *runner) restartDue(task Task) bool {
	if !task.KeepAlive || !task.AutoResume || !r.tableParentActive(task) || (task.State != "failed" && task.State != "interrupted") {
		return false
	}
	if task.State == "failed" && (needsTaskCorrection(task.LastExitReason) || needsTaskCorrection(task.Error)) {
		return false
	}
	if task.NextRestartAt == "" {
		return true
	}
	next, err := time.Parse(time.RFC3339, task.NextRestartAt)
	return err != nil || !time.Now().Before(next)
}

func (r *runner) queueRestart(id string) {
	r.mu.Lock()
	if r.closing || r.restarting[id] || r.preflight[id] || r.comparing[id] || r.resyncing[id] || len(r.processes[id]) > 0 {
		r.mu.Unlock()
		return
	}
	r.restarting[id] = true
	r.mu.Unlock()
	go func() {
		err := r.startAttempt(id, true)
		r.mu.Lock()
		delete(r.restarting, id)
		r.mu.Unlock()
		if err != nil {
			r.recordRestartFailure(id, err)
		}
	}()
}

func (r *runner) recordRestartFailure(id string, err error) {
	if err == nil || errors.Is(err, errTaskStartInProgress) || errors.Is(err, errTaskAlreadyRunning) || errors.Is(err, errTaskCompareInProgress) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	// A concurrent manual start/chaos recovery may have already restored the
	// task. A delayed automatic attempt must not overwrite its newer state.
	if r.closing || len(r.processes[id]) > 0 || r.preflight[id] {
		return
	}
	clean := RedactPublicText(err.Error(), taskSecrets(r.store, id)...)
	_ = r.store.update(id, func(task *Task) error {
		if (task.State == "paused" || task.State == "stopped") && !task.AutoResume {
			return nil
		}
		task.State, task.Error = "failed", "自动恢复失败: "+clean
		task.KeepAlive, task.AutoResume = true, true
		task.LastExitReason = clean
		task.RestartStreak++
		task.NextRestartAt = time.Now().Add(r.restartDelay(task.RestartStreak)).UTC().Format(time.RFC3339)
		if needsTaskCorrection(clean) {
			task.AutoResume, task.NextRestartAt = false, ""
		}
		return nil
	})
}

func (r *runner) restartDelay(streak int) time.Duration {
	if streak < 1 {
		streak = 1
	}
	delay := r.restartBase
	for i := 1; i < streak && delay < r.restartMax; i++ {
		delay *= 2
	}
	if delay > r.restartMax {
		return r.restartMax
	}
	return delay
}

func stableSince(value string, threshold time.Duration) bool {
	started, err := time.Parse(time.RFC3339, value)
	return err == nil && time.Since(started) >= threshold
}

func (r *runner) shutdownAll() {
	// the producers stop after the View appliers that consume them
	defer r.stopSharedProducers()
	r.mu.Lock()
	r.closing = true
	r.lifecycleCancel()
	for id, processes := range r.processes {
		// A concurrent manual stop must survive a service restart.
		if !r.pausing[id] && !r.stopping[id] {
			r.shuttingDown[id] = true
			_ = r.store.update(id, func(task *Task) error {
				task.State, task.Error, task.AutoResume = "interrupted", "", true
				return nil
			})
		}
		for _, process := range processes {
			_ = interruptWorker(process)
		}
	}
	r.mu.Unlock()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		remaining := len(r.processes) + len(r.preflight)
		r.mu.Unlock()
		if remaining == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	r.mu.Lock()
	for id, processes := range r.processes {
		for _, process := range processes {
			if err := process.Process.Kill(); err == nil && (r.stopping[id] || r.pausing[id]) {
				r.stopMethods[id] = "forced"
			}
		}
	}
	r.mu.Unlock()
	// Wait reaps children and persists their final state. Do not release the
	// controller lock immediately after Kill and let a new backend race them.
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		remaining := len(r.processes) + len(r.preflight)
		r.mu.Unlock()
		if remaining == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (r *runner) diffFiles(id string) ([]string, error) {
	names := []string{}
	entries, err := os.ReadDir(r.store.path(id, "diff-table"))
	if os.IsNotExist(err) {
		return names, nil
	}
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		// sync-cmp writes its own diagnostic *.log next to repair
		// artifacts. The API returns diagnostic output separately, so only
		// expose actual difference artifacts in the downloadable list.
		if !e.IsDir() && !strings.HasSuffix(strings.ToLower(e.Name()), ".log") && !strings.HasPrefix(e.Name(), ".") {
			names = append(names, "diff-table/"+e.Name())
		}
	}
	sort.Strings(names)
	return names, nil
}
