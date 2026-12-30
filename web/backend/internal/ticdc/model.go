// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var safeName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$]{0,63}$`)
var mysqlRelationName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$-]{0,63}$`)
var safeOracleName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$#]{0,127}$`)

func validRelationName(engine, name string) bool {
	if engine == "mysql" || engine == "tidb" {
		return mysqlRelationName.MatchString(name)
	}
	return safeName.MatchString(name)
}

func ValidTaskID(id string) bool { return safeName.MatchString(id) && len(id) <= 48 }

type Endpoint struct {
	Address    string `json:"address"`
	Database   string `json:"database,omitempty"`
	Service    string `json:"service,omitempty"`
	PDB        string `json:"pdb,omitempty"`
	PDBService string `json:"pdb_service,omitempty"`
	User       string `json:"user"`
	Password   string `json:"password,omitempty"`
	Instance   string `json:"instance,omitempty"`
}

// ExchangeType uses the engine's fixed INSERT/UPDATE/DELETE/ADDHIS values.
type ExchangeType struct {
	Column     string `json:"column"`
	SoftDelete *bool  `json:"soft_delete,omitempty"`
}

type Object struct {
	ExchangeType        *ExchangeType     `json:"exchange_type,omitempty"`
	Source              string            `json:"source" public:"identifier"`
	Kind                string            `json:"kind" public:"identifier"`
	TargetSchema        string            `json:"target_schema" public:"identifier"`
	TargetTable         string            `json:"target_table" public:"identifier"`
	Key                 []string          `json:"key,omitempty"`
	Columns             map[string]string `json:"columns,omitempty"`
	IgnoreColumns       []string          `json:"ignore_columns,omitempty"`
	IgnoreTargetColumns []string          `json:"ignore_target_columns,omitempty"`

	ColumnTypes map[string]string `json:"column_types,omitempty"`
	// Watermark names the watermark column of a table of a watermark task;
	// empty lets the engine choose one.
	Watermark string `json:"watermark,omitempty"`
	// SnapshotKey orders the copy of an object keyed by the hash of its
	// rows (Key _cdc_row_key), so that a copy that stops resumes after the
	// last rows it wrote: source columns, not necessarily unique.
	SnapshotKey []string `json:"snapshot_key,omitempty"`
}

type CompareObjectRef struct {
	Source string `json:"source" public:"identifier"`
	Kind   string `json:"kind" public:"identifier"`
}

type CompareRequest struct {
	Objects *[]CompareObjectRef `json:"objects"`
}

type Task struct {
	Incremental       *IncrementalStart `json:"incremental,omitempty"`
	ReverseOf         string            `json:"reverse_of,omitempty" public:"identifier"`
	ReverseGeneration string            `json:"reverse_generation,omitempty"`
	// The persisted relationship is private. AddedTables is a read-only projection.
	parentID                string
	merged                  []mergedTable
	joinRecoveryError       string // startup quarantine only, never persisted
	pgStreaming             bool   // set only on the copy used for capture preflight
	existingTargets         []string
	AddedTables             []AddedTable `json:"added_tables,omitempty"`
	CanAddTable             bool         `json:"can_add_table,omitempty"`
	CanRemoveFailedTable    bool         `json:"can_remove_failed_table,omitempty"`
	CanEditTargetNames      bool         `json:"can_edit_target_names,omitempty"`
	CanEditIncrementalStart bool         `json:"can_edit_incremental_start,omitempty"`
	// Internal creation hint: allocate an automatic quality name under the store lock.
	qualityDefaultName bool
	QualityReportID    string                 `json:"quality_report_id,omitempty"`
	IntelligentSync    *IntelligentSyncConfig `json:"intelligent_sync,omitempty"`
	SCNSync            *SCNSyncState          `json:"scn_sync,omitempty"`

	CompareFilters       map[string][]CompareFilter `json:"compare_filters,omitempty"`
	LastCompareSelection *CompareSelection          `json:"last_compare_selection,omitempty"`
	// ExchangeTypeResnapshot survives explicit resets that delete source checkpoints.
	ExchangeTypeResnapshot bool             `json:"exchange_type_resnapshot,omitempty"`
	ObjectFailurePolicy    string           `json:"object_failure_policy,omitempty"`
	ID                     string           `json:"id" public:"identifier"`
	Name                   string           `json:"name"`
	Engine                 string           `json:"engine"`
	TargetEngine           string           `json:"target_engine,omitempty"`
	CaptureMode            string           `json:"capture_mode,omitempty"`
	Watermark              *WatermarkConfig `json:"watermark,omitempty"`
	// FullSyncOnly is the effective runtime mode. It is true for an explicit
	// snapshot task and when a hybrid task falls back after CDC preflight or
	// View compilation cannot use the source catalog. ViewFullSyncReason
	// tells that the Views of a task with tables were copied once, without
	// their changes, as the engine could not read their definitions; the
	// tables go on as configured.
	SnapshotConsistent     bool           `json:"snapshot_consistent,omitempty"`
	FullSyncOnly           bool           `json:"full_sync_only,omitempty"`
	FullSyncReason         string         `json:"full_sync_reason,omitempty"`
	ViewFullSyncReason     string         `json:"view_full_sync_reason,omitempty"`
	TiDBCDCAddress         string         `json:"tidb_cdc_address,omitempty"`
	TiDBPDAddress          string         `json:"tidb_pd_address,omitempty"`
	TiDBTimeZone           string         `json:"tidb_time_zone,omitempty"`
	TiDBChangefeedID       string         `json:"tidb_changefeed_id,omitempty"`
	SourceDataSourceID     string         `json:"source_data_source_id,omitempty"`
	TargetDataSourceID     string         `json:"target_data_source_id,omitempty"`
	SourceOverrideFields   []string       `json:"source_override_fields,omitempty"`
	TargetOverrideFields   []string       `json:"target_override_fields,omitempty"`
	Source                 Endpoint       `json:"source"`
	Target                 Endpoint       `json:"target"`
	Objects                []Object       `json:"objects"`
	CreatedAt              string         `json:"created_at"`
	State                  string         `json:"state"`
	Error                  string         `json:"error,omitempty"`
	PID                    int            `json:"pid,omitempty"`
	PIDs                   map[string]int `json:"pids,omitempty"`
	Compare                string         `json:"compare,omitempty"`
	CompareIntervalMinutes int            `json:"compare_interval_minutes,omitempty"`
	CompareDailyTime       string         `json:"compare_daily_time,omitempty"`

	MySQLFailoverServerUUIDs string `json:"mysql_failover_server_uuids,omitempty"`

	// CompareFrom and CompareTo bound, by their watermarks, the rows the
	// comparisons of a watermark task compare; an empty CompareFrom takes
	// the start of the full copy (WatermarkConfig.SnapshotFrom).
	CompareFrom string `json:"compare_from,omitempty"`
	CompareTo   string `json:"compare_to,omitempty"`
	// CompareRecentDays, without CompareFrom, compares the rows of the last
	// so many days, from each comparison's start.
	CompareRecentDays     int                `json:"compare_recent_days,omitempty"`
	ExactNumbers          *bool              `json:"exact_numbers,omitempty"`
	CompareStartedAt      string             `json:"compare_started_at,omitempty"`
	CompareCurrentKind    string             `json:"compare_current_kind,omitempty"`
	CompareCompletedKinds int                `json:"compare_completed_kinds,omitempty"`
	CompareTotalKinds     int                `json:"compare_total_kinds,omitempty"`
	CompareObjects        []CompareObjectRef `json:"compare_objects,omitempty"`
	LastComparedAt        string             `json:"last_compared_at,omitempty"`
	LastCompareTrigger    string             `json:"last_compare_trigger,omitempty"`
	LastCompareObjects    []CompareObjectRef `json:"last_compare_objects,omitempty"`
	CompareScope          string             `json:"compare_scope,omitempty"`
	LastCompareScope      string             `json:"last_compare_scope,omitempty"`
	LastFullComparedAt    string             `json:"last_full_compared_at,omitempty"`
	NextCompareAt         string             `json:"next_compare_at,omitempty"`
	TestOnly              bool               `json:"test_only,omitempty"`
	ChaosProxies          map[string]string  `json:"chaos_proxies,omitempty"`
	AutoResume            bool               `json:"auto_resume,omitempty"`
	BaselineSourceTaskID  string             `json:"baseline_source_task_id,omitempty"`
	BaselinePending       bool               `json:"baseline_pending,omitempty"`
	ResyncPending         bool               `json:"resync_pending,omitempty"`
	ResyncProgress        *ResyncProgress    `json:"resync_progress,omitempty"`
	KeepAlive             bool               `json:"keep_alive"`
	RestartCount          int                `json:"restart_count,omitempty"`
	RestartStreak         int                `json:"restart_streak,omitempty"`
	FirstStartedAt        string             `json:"first_started_at,omitempty"`
	LastStartedAt         string             `json:"last_started_at,omitempty"`
	LastRestartAt         string             `json:"last_restart_at,omitempty"`
	LastExitReason        string             `json:"last_exit_reason,omitempty"`
	// StopRequestedAt is when the current pause or stop interrupted the
	// sync processes; the UI tells a slow exit from it.
	StopRequestedAt     string      `json:"stop_requested_at,omitempty"`
	StopResult          *StopResult `json:"stop_result,omitempty"`
	NextRestartAt       string      `json:"next_restart_at,omitempty"`
	ErrorStuckMinutes   int         `json:"error_stuck_minutes"`
	SnapshotSpeed       string      `json:"snapshot_speed"`
	PGOrderedCommit     bool        `json:"pg_ordered_commit,omitempty"`
	SnapshotConcurrency int         `json:"snapshot_concurrency"`
	// SnapshotSliceRows pages the slices of an Oracle watermark View without
	// a key of its rows (--snapshot-slice-rows); nil keeps the engine default.
	SnapshotSliceRows *int64 `json:"snapshot_slice_rows,omitempty"`
	// Datafile loads the tables of an Oracle log task from the datafile
	// copies a DBA exported, instead of querying them (datafile.go).
	Datafile               *DatafileSnapshot  `json:"datafile,omitempty"`
	SchemaRecovery         string             `json:"schema_recovery"`
	SchemaRecoveryTarget   string             `json:"schema_recovery_target"`
	SchemaRecoveryFallback int                `json:"schema_recovery_fallback_minutes"`
	SelfHealMode           string             `json:"self_heal_mode,omitempty"`
	RuntimePolicy          *RuntimePolicyFile `json:"runtime_policy,omitempty"`
	SelfHealIntervalMin    int                `json:"self_heal_interval_minutes"`
	MSSQLRetireOwnedCDC    bool               `json:"mssql_retire_owned_cdc,omitempty"`
	MSSQLAddedColumns      string             `json:"mssql_added_columns,omitempty"`
	TargetTableMode        string             `json:"target_table_mode"`
	TargetTableDDL         string             `json:"target_table_ddl,omitempty"`
	AllowDefaultLoss       bool               `json:"allow_default_loss,omitempty"`
	LogMinerDuty           *float64           `json:"logminer_duty"`
	LogMinerMaxDelaySec    *float64           `json:"logminer_max_delay_seconds"`
	LogMinerLagSec         *float64           `json:"logminer_lag_seconds"`
	LogMinerContinuous     *bool              `json:"logminer_continuous"`
	OracleFlashback        string             `json:"oracle_flashback,omitempty"`
	LogMinerTxnState       *bool              `json:"logminer_txn_state,omitempty"`
	// OracleSharedCapture runs the Views of an Oracle log task on the shared
	// LogMiner producer of its source (shared_capture.go). New Oracle tasks
	// take it; nil, as in a task created before it, keeps its own capture.
	OracleSharedCapture *bool `json:"oracle_shared_capture,omitempty"`
	// SharedCapture is how the Views of the task are captured: on which
	// shared stream, or why on their own LogMiner.
	SharedCapture         *SharedCaptureStatus `json:"shared_capture,omitempty"`
	OracleQueryTimeoutMin int                  `json:"oracle_query_timeout_minutes"`
	OracleReadTimeoutMin  int                  `json:"oracle_read_timeout_minutes,omitempty"`
	PreflightTimeoutMin   int                  `json:"preflight_timeout_minutes,omitempty"`

	PprofKind string `json:"pprof_kind,omitempty"`
	PprofAddr string `json:"pprof_addr,omitempty"`

	// datafileActive tells that this start of the table applier reads the
	// datafile copies (runner.resolveDatafile); datafileViewActive that the
	// View applier loads the Views from the view export. They are not saved.
	datafileActive     bool
	datafileViewActive bool
	// sharedStream is the shared stream this start of the View applier
	// consumes (runner.prepareSharedCapture); nil runs its own LogMiner.
	sharedStream *sharedStreamRef
	// Set only by this start's compiler-backed preflight, never by user JSON.
	oracleIndependentCapture   bool
	oracleDictionaryGeneration string
}

// storedTask is the owner's persisted format. API inputs and outputs use Task.
type storedTask struct {
	ExistingTargets []string      `json:"existing_targets,omitempty"`
	Merged          []mergedTable `json:"merged_tables,omitempty"`
	ParentID        string        `json:"table_parent_id,omitempty"`
	*Task
	OracleDictionaryGeneration string `json:"oracle_dictionary_generation,omitempty"`
}

func decodeStoredTask(data []byte, task *Task) error {
	onDisk := storedTask{Task: task}
	if err := json.Unmarshal(data, &onDisk); err != nil {
		return err
	}
	task.parentID = onDisk.ParentID
	task.merged = onDisk.Merged
	task.existingTargets = onDisk.ExistingTargets
	task.oracleDictionaryGeneration = onDisk.OracleDictionaryGeneration
	return nil
}

const (
	TargetTableModeAuto     = "auto"
	TargetTableModeExisting = "existing"
	TargetTableModeManaged  = "managed"
)

type TargetTableConfig struct {
	Mode             string `json:"mode"`
	DDL              string `json:"ddl,omitempty"`
	AllowDefaultLoss bool   `json:"allow_default_loss,omitempty"`
}

type RecoveryConfig struct {
	ErrorStuckMinutes      int     `json:"error_stuck_minutes"`
	SnapshotSpeed          string  `json:"snapshot_speed"`
	SchemaRecovery         string  `json:"schema_recovery"`
	SchemaRecoveryTarget   string  `json:"schema_recovery_target"`
	SchemaRecoveryFallback int     `json:"schema_recovery_fallback_minutes"`
	SelfHealMode           *string `json:"self_heal_mode,omitempty"`
	SelfHealIntervalMin    int     `json:"self_heal_interval_minutes"`
	MSSQLRetireOwnedCDC    bool    `json:"mssql_retire_owned_cdc,omitempty"`
	MSSQLAddedColumns      string  `json:"mssql_added_columns,omitempty"`
}

type PerformanceConfig struct {
	PreflightTimeoutMin   *int     `json:"preflight_timeout_minutes,omitempty"`
	LogMinerDuty          *float64 `json:"logminer_duty,omitempty"`
	LogMinerMaxDelaySec   *float64 `json:"logminer_max_delay_seconds,omitempty"`
	LogMinerLagSec        *float64 `json:"logminer_lag_seconds,omitempty"`
	LogMinerContinuous    *bool    `json:"logminer_continuous,omitempty"`
	OracleFlashback       string   `json:"oracle_flashback,omitempty"`
	LogMinerTxnState      *bool    `json:"logminer_txn_state,omitempty"`
	OracleSharedCapture   *bool    `json:"oracle_shared_capture,omitempty"`
	OracleQueryTimeoutMin *int     `json:"oracle_query_timeout_minutes,omitempty"`
	OracleReadTimeoutMin  *int     `json:"oracle_read_timeout_minutes,omitempty"`
	PprofKind             string   `json:"pprof_kind,omitempty"`
	PprofAddr             string   `json:"pprof_addr,omitempty"`
}

type TiDBTimeZoneConfig struct {
	TimeZone string `json:"tidb_time_zone"`
}

type SnapshotSpeedConfig struct {
	Speed       string `json:"speed"`
	Concurrency *int   `json:"concurrency,omitempty"`
	// SliceRows sets Task.SnapshotSliceRows; a negative value restores the
	// engine default.
	SliceRows *int64 `json:"slice_rows,omitempty"`
}

type TaskObjectsConfig struct {
	RemoveSource string   `json:"remove_source,omitempty"`
	Objects      []Object `json:"objects"`
}

type CompareScheduleConfig struct {
	CompareFilters  *map[string][]CompareFilter `json:"compare_filters,omitempty"`
	IntervalMinutes int                         `json:"interval_minutes"`
	DailyTime       string                      `json:"daily_time,omitempty"`
	// CompareFrom and CompareTo set Task.CompareFrom and CompareTo; nil
	// keeps them.
	CompareFrom       *string `json:"compare_from,omitempty"`
	CompareTo         *string `json:"compare_to,omitempty"`
	CompareRecentDays *int    `json:"compare_recent_days,omitempty"`
}

type TestCloneConfig struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	TargetSchema string `json:"target_schema"`
}

type CloneTaskConfig struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	TargetSchema string   `json:"target_schema"`
	Objects      []Object `json:"objects,omitempty"`
}

type store struct {
	writeCountersMu      sync.Mutex // Serializes progress ledger updates with full resync log retirement.
	initializeCheckpoint func(context.Context, Task, string) error
	hot                  bool
	mu                   sync.Mutex
	dir                  string
	tasks                map[string]*Task
	onTransition         func(Task, Task)
}

func newStore(dir string) (*store, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	s := &store{dir: dir, tasks: make(map[string]*Task)}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if !e.IsDir() || !safeName.MatchString(e.Name()) {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name(), "task.json"))
		if err != nil {
			continue
		}
		var t Task
		if err := decodeStoredTask(data, &t); err != nil || t.ID != e.Name() {
			continue
		}
		restoreManualStop(&t)
		if t.State == "starting" || t.State == "running" {
			t.State = "interrupted"
			t.AutoResume = true
		}
		if t.State == "resetting" {
			t.State, t.Error, t.AutoResume, t.ResyncPending = "stopped", "重新全量同步被管理服务重启中断，请重新发起重新全量同步", false, true
		}
		if t.Compare == "running" || t.Compare == "repairing" {
			t.Compare = "failed: 管理服务重启中断了校验或修复，请重新执行"
		}
		// A key change is repeatable: each target table either still has its
		// old key or has the new one, which its task object already names.
		// Older management builds classified a successful, size-limited repair
		// pass as a command failure. Preserve the remaining work as a confirmed
		// difference so the user can resume repair after an upgrade.
		if t.Compare == "failed: sync-cmp returned 1 without a difference summary" {
			t.Compare = "different"
		}
		// Keep-alive is a platform invariant. Older task files predate this
		// field, so enable it while loading them as a migration.
		t.KeepAlive = true
		if t.SchemaRecovery == "" {
			t.SchemaRecovery = "off"
		}
		// Preserve the behavior of tasks created before snapshot throttling was
		// configurable. New tasks use the safer medium default during validation.
		if t.SnapshotSpeed == "" {
			t.SnapshotSpeed = "high"
		}
		if t.SnapshotConcurrency == 0 {
			t.SnapshotConcurrency = 1
		}
		if t.SchemaRecoveryTarget == "" {
			t.SchemaRecoveryTarget = "archive"
		}
		if t.Engine == "mssql" && t.MSSQLAddedColumns == "" {
			t.MSSQLAddedColumns = defaultMSSQLAddedColumns(t)
		}
		if t.Engine == "tidb" && t.TiDBTimeZone == "" {
			t.TiDBTimeZone = "UTC"
		}
		t.TargetTableMode = targetTableMode(t)
		normalizePerformanceConfig(&t)
		if t.CompareIntervalMinutes == 1440 && t.CompareDailyTime == "" {
			if due, err := time.Parse(time.RFC3339, t.NextCompareAt); err == nil {
				t.CompareDailyTime = due.In(time.Local).Format("15:04")
			} else {
				t.CompareDailyTime = "02:00"
			}
		}
		if t.CompareIntervalMinutes == 1440 {
			t.NextCompareAt = nextCompareTimestamp(time.Now(), t.CompareIntervalMinutes, t.CompareDailyTime)
		}
		if t.CompareIntervalMinutes > 0 && t.NextCompareAt == "" {
			base := time.Now()
			if last, err := time.Parse(time.RFC3339, t.LastComparedAt); err == nil {
				base = last
			}
			t.NextCompareAt = nextCompareTimestamp(base, t.CompareIntervalMinutes, t.CompareDailyTime)
		}
		s.restoreSCNEngineBaseline(&t)
		s.tasks[t.ID] = &t
	}
	return s, nil
}

func (s *store) path(id, name string) string { return filepath.Join(s.dir, id, name) }

func (s *store) saveLocked(t *Task) error {
	if s.hot {
		return s.saveHotTaskLocked(t)
	}
	data, err := json.MarshalIndent(storedTask{Task: t, ParentID: t.parentID, Merged: t.merged, ExistingTargets: t.existingTargets, OracleDictionaryGeneration: t.oracleDictionaryGeneration}, "", "  ")
	if err != nil {
		return err
	}
	name := s.path(t.ID, "task.json")
	tmp := name + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		return err
	}
	return os.Rename(tmp, name)
}

func (s *store) update(id string, fn func(*Task) error) error {
	s.mu.Lock()
	var previous, next Task
	changed := false
	defer func() {
		s.mu.Unlock()
		if changed && s.onTransition != nil {
			s.onTransition(previous, next)
		}
	}()
	if s.hot {
		s.loadHotTaskLocked(id)
	}
	t := s.tasks[id]
	if t == nil {
		return os.ErrNotExist
	}
	next = *t
	if len(t.PIDs) > 0 {
		next.PIDs = make(map[string]int, len(t.PIDs))
		for kind, pid := range t.PIDs {
			next.PIDs[kind] = pid
		}
	}
	if len(t.ChaosProxies) > 0 {
		next.ChaosProxies = make(map[string]string, len(t.ChaosProxies))
		for endpoint, controlURL := range t.ChaosProxies {
			next.ChaosProxies[endpoint] = controlURL
		}
	}
	if err := fn(&next); err != nil {
		return err
	}
	if err := s.saveLocked(&next); err != nil {
		return err
	}
	previous = *t
	*t = next
	changed = previous.State != next.State
	return nil
}

func (s *store) get(id string) (Task, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hot {
		s.loadHotTaskLocked(id)
	}
	t := s.tasks[id]
	if t == nil {
		return Task{}, false
	}
	return *t, true
}

func (s *store) list() []Task {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hot {
		s.listHotTasksLocked()
	}
	out := make([]Task, 0, len(s.tasks))
	for _, t := range s.tasks {
		out = append(out, *t)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt == out[j].CreatedAt {
			return out[i].ID < out[j].ID
		}
		return out[i].CreatedAt > out[j].CreatedAt
	})
	return out
}

func (s *store) create(t Task) (Task, error) {
	return s.createWithBaseline(t, "", false)
}

func (s *store) createWithBaseline(t Task, origin string, reset bool) (Task, error) {
	t.AddedTables, t.CanAddTable = nil, false
	t.merged = nil
	t.joinRecoveryError = ""
	t.existingTargets = nil
	if err := validateNewSharedCapture(t.OracleSharedCapture); err != nil {
		return Task{}, err
	}
	if err := validateTask(&t); err != nil {
		return Task{}, err
	}
	if s.initializeCheckpoint != nil && origin == "" {
		if err := s.initializeCheckpoint(context.Background(), t, t.Target.Password); err != nil {
			return Task{}, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tasks[t.ID]; ok {
		return Task{}, errors.New("任务 ID 已存在")
	}
	if t.QualityReportID != "" && origin == "" {
		existing := make([]Task, 0, len(s.tasks))
		for _, task := range s.tasks {
			existing = append(existing, *task)
		}
		if err := qualityTargetConflict(t, existing); err != nil {
			return Task{}, err
		}
	}
	if t.qualityDefaultName {
		names := make(map[string]bool, len(s.tasks))
		for _, existing := range s.tasks {
			names[strings.TrimSpace(existing.Name)] = true
		}
		t.Name = qualityAvailableTaskName(t.Name, names)
		t.qualityDefaultName = false
	}
	path := filepath.Join(s.dir, t.ID)
	if err := os.Mkdir(path, 0700); err != nil {
		return Task{}, err
	}
	created := false
	defer func() {
		if !created {
			_ = os.RemoveAll(path)
		}
	}()
	files := map[string]string{"source.pwd": t.Source.Password, "target.pwd": t.Target.Password}
	for name, secret := range files {
		if err := os.WriteFile(filepath.Join(path, name), []byte(secret), 0600); err != nil {
			return Task{}, err
		}
	}
	if nativeTiDBTask(t) {
		t.TiDBChangefeedID = nativeFeedID(s.path(t.ID, "task.json"))
	} else {
		t.TiDBChangefeedID = ""
	}
	t.Source.Password, t.Target.Password = "", ""
	t.CreatedAt = time.Now().UTC().Format(time.RFC3339)
	t.State, t.ResyncPending = "stopped", reset
	t.CanEditTargetNames = false
	t.CanEditIncrementalStart = false
	t.FirstStartedAt, t.LastStartedAt = "", ""
	t.AutoResume, t.NextRestartAt = false, ""
	t.StopResult, t.StopRequestedAt = nil, ""
	t.SCNSync = nil
	t.ResyncProgress = nil
	t.BaselineSourceTaskID, t.BaselinePending = origin, origin != "" && !reset
	t.KeepAlive = true
	if t.CompareIntervalMinutes > 0 {
		t.NextCompareAt = nextCompareTimestamp(time.Now(), t.CompareIntervalMinutes, t.CompareDailyTime)
	}
	if t.SchemaRecovery == "" {
		t.SchemaRecovery = "off"
	}
	if t.SchemaRecoveryTarget == "" {
		t.SchemaRecoveryTarget = "archive"
	}
	if t.Engine == "mssql" && t.MSSQLAddedColumns == "" {
		t.MSSQLAddedColumns = defaultMSSQLAddedColumns(t)
	}
	defaultSharedCapture(&t)
	t.SharedCapture = nil
	t.TargetTableMode = targetTableMode(t)
	normalizePerformanceConfig(&t)
	t.oracleDictionaryGeneration = ""
	if origin == "" && !reset {
		t.oracleDictionaryGeneration = newOracleDictionaryGeneration(t)
	}
	if err := s.saveLocked(&t); err != nil {
		return Task{}, err
	}
	s.tasks[t.ID] = &t
	created = true
	return t, nil
}

func (s *store) delete(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tasks[id] == nil {
		return os.ErrNotExist
	}
	if err := os.RemoveAll(s.path(id, "")); err != nil {
		return err
	}
	delete(s.tasks, id)
	return nil
}

func validateEndpoint(e Endpoint, engine string, source bool) error {
	if e.User == "" {
		return errors.New("用户名必填")
	}
	if source && e.Password == "" {
		return errors.New("用户名和密码必填")
	}
	if _, _, err := net.SplitHostPort(e.Address); err != nil {
		return fmt.Errorf("地址必须为 host:port: %w", err)
	}
	if source && (engine == "postgres" || engine == "mssql") && e.Database == "" {
		return fmt.Errorf("%s 数据库名必填", map[string]string{"postgres": "PostgreSQL", "mssql": "SQL Server"}[engine])
	}
	if source && engine == "oracle" && e.Service == "" {
		return errors.New("Oracle 服务名必填")
	}
	if e.Database != "" && !validRelationName(engine, e.Database) {
		return fmt.Errorf("无效数据库或 PDB 名: %q", e.Database)
	}
	if e.PDB != "" && !safeName.MatchString(e.PDB) {
		return fmt.Errorf("无效数据库或 PDB 名: %q", e.PDB)
	}
	if e.PDBService != "" && (len(e.PDBService) > 255 || strings.ContainsAny(e.PDBService, " \t\r\n/\\")) {
		return errors.New("无效 PDB 服务名")
	}
	if e.PDBService != "" && e.PDB == "" {
		return errors.New("指定 PDB 服务名时必须填写 PDB")
	}
	return nil
}

func validateTask(t *Task) error {
	if t.Incremental != nil && t.Engine == "mssql" && t.MSSQLAddedColumns == "" {
		t.MSSQLAddedColumns = "stop"
	}
	if err := validateEditionTask(*t); err != nil {
		return err
	}
	if err := validateMySQLFailover(t); err != nil {
		return err
	}
	if t.IntelligentSync != nil {
		if err := validateIntelligentSync(*t.IntelligentSync); err != nil {
			return err
		}
	}
	if t.SnapshotConsistent && t.Watermark != nil && (t.Watermark.SnapshotFrom != "" || t.Watermark.SnapshotTo != "") {
		return errors.New("一致性 SCN 全量不能使用部分水位范围")
	}
	if t.SnapshotConsistent && (t.Engine != "oracle" || !taskSnapshotOnly(*t) || t.ObjectFailurePolicy == "isolate") {
		return errors.New("一致性 SCN 全量仅支持 Oracle 独立表/视图任务")
	}

	if err := validateCompareFilters(*t, t.CompareFilters); err != nil {
		return err
	}
	if err := validateCompareInterval(t.CompareIntervalMinutes); err != nil {
		return err
	}
	if err := normalizeCompareSchedule(t); err != nil {
		return err
	}
	if !safeName.MatchString(t.ID) || len(t.ID) > 48 {
		return errors.New("任务 ID 只能含字母、数字、下划线和 $，且以字母或下划线开头")
	}
	if strings.TrimSpace(t.Name) == "" {
		return errors.New("任务名必填")
	}
	if t.Engine != "mysql" && t.Engine != "postgres" && t.Engine != "oracle" && t.Engine != "mssql" && t.Engine != "tidb" {
		return errors.New("仅支持 mysql、postgres、oracle、mssql、tidb")
	}
	if t.ObjectFailurePolicy == "" {
		t.ObjectFailurePolicy = "stop"
	}
	if t.ObjectFailurePolicy != "stop" && t.ObjectFailurePolicy != "isolate" {
		return errors.New("对象失败处理只能为 stop 或 isolate")
	}
	if t.ObjectFailurePolicy == "isolate" && t.Engine != "oracle" {
		return errors.New("当前引擎对象隔离仅支持 Oracle LogMiner 表和视图")
	}
	// an offline load reads the export directory, not the source database;
	// a source given to it is only for the comparisons
	if !datafileSnapshotOnly(*t) || datafileLoadHasSource(*t) {
		if err := validateEndpoint(t.Source, t.Engine, true); err != nil {
			return fmt.Errorf("源库: %w", err)
		}
	}
	if t.TargetEngine != "" {
		t.TargetEngine = targetEngine(*t)
	}
	if targetEngine(*t) != "tidb" && t.TargetTableMode == "" {
		t.TargetTableMode = TargetTableModeExisting
	}
	if err := validateTaskTarget(*t); err != nil {
		return err
	}
	if t.Engine != "tidb" && t.TiDBTimeZone != "" {
		return errors.New("同步时区设置仅适用于 TiDB 原生链路")
	}
	if nativeTiDBTask(*t) {
		zone, err := validateTiDBTimeZone(t.TiDBTimeZone)
		if err != nil {
			return err
		}
		t.TiDBTimeZone = zone
		if err := validateTiDBSourceTask(*t); err != nil {
			return err
		}
	}
	if len(t.ChaosProxies) > 0 && !t.TestOnly {
		return errors.New("故障代理只允许 test_only 任务配置")
	}
	for endpoint, controlURL := range t.ChaosProxies {
		if endpoint != "source" && endpoint != "target" {
			return fmt.Errorf("无效故障代理端点: %q", endpoint)
		}
		if err := validateChaosProxyURL(controlURL); err != nil {
			return fmt.Errorf("%s 故障代理: %w", endpoint, err)
		}
	}
	if len(t.Objects) == 0 {
		return errors.New("至少选择一张表或视图")
	}
	sourceNames, targetNames := safeName, safeName
	switch t.Engine {
	case "mysql":
		sourceNames = mysqlRelationName
		if engine := targetEngine(*t); engine == "tidb" || engine == "mysql" {
			targetNames = mysqlRelationName
		}
	case "oracle":
		sourceNames = safeOracleName
	}
	seen := make(map[string]bool)
	for _, o := range t.Objects {
		if o.Kind != "table" {
			return fmt.Errorf("不支持的对象类型 %q，仅支持普通表", o.Kind)
		}
		if targetEngine(*t) == "tidb" && strings.EqualFold(o.TargetSchema, "tidb_cdc") && strings.EqualFold(o.TargetTable, "pg_ordered_commit") {
			return errors.New("tidb_cdc.pg_ordered_commit 是内部同步状态表，不能作为目标表")
		}
		if ordinarySnapshot(*t) && (o.ExchangeType != nil || objectRowKey(o) || o.Watermark != "" || len(o.SnapshotKey) != 0) {
			return fmt.Errorf("仅全量普通表无需配置删除策略、整行键、断点列或水位列：%s", o.Source)
		}
		parts := strings.Split(o.Source, ".")
		want := 2
		if t.Engine == "postgres" || (t.Engine == "oracle" && t.Source.PDB != "") {
			want = 3
		}
		if len(parts) != want {
			return fmt.Errorf("源对象 %q 应有 %d 段名称", o.Source, want)
		}
		for _, n := range parts {
			if !sourceNames.MatchString(n) {
				return fmt.Errorf("无效源对象: %q", o.Source)
			}
		}
		if t.Engine == "oracle" && isOracleCaptureControlObject(t.Source.User, o.Source) {
			return fmt.Errorf("源对象 %s 是捕获账号内部控制表；捕获账号内部控制表不能同步，请从任务对象移除", o.Source)
		}
		if !targetNames.MatchString(o.TargetSchema) || !targetNames.MatchString(o.TargetTable) {
			return fmt.Errorf("无效目标表: %s.%s", o.TargetSchema, o.TargetTable)
		}
		key := strings.ToLower(o.TargetSchema + "." + o.TargetTable)
		if seen[key] {
			return fmt.Errorf("重复目标表: %s", key)
		}
		seen[key] = true
		for _, k := range o.Key {
			if strings.EqualFold(strings.TrimSpace(k), rowKeyColumn) && len(o.Key) > 1 {
				return fmt.Errorf("对象 %s 的行键 %s 不能和其他键列一起使用", o.Source, rowKeyColumn)
			}
		}
		if t.Engine == "oracle" && o.Kind == "table" && len(o.Key) > 0 && !objectRowKey(o) && !taskWatermark(*t) && !taskSnapshotOnly(*t) {
			return fmt.Errorf("Oracle 表 %s 使用源库主键或非空唯一键，不需覆盖 key", o.Source)
		}
		for _, k := range o.Key {
			if !safeName.MatchString(k) {
				return fmt.Errorf("无效键列: %q", k)
			}
		}
		for source, target := range o.Columns {
			if !safeName.MatchString(source) || !safeName.MatchString(target) {
				return fmt.Errorf("无效列映射: %q -> %q", source, target)
			}
		}
		ignored := make(map[string]bool, len(o.IgnoreColumns))
		for _, column := range o.IgnoreColumns {
			if !safeName.MatchString(column) || ignored[strings.ToUpper(column)] {
				return fmt.Errorf("无效或重复的忽略列: %q", column)
			}
			ignored[strings.ToUpper(column)] = true
		}
		for _, keyColumn := range o.Key {
			if ignored[strings.ToUpper(keyColumn)] {
				return fmt.Errorf("键列不能被忽略: %q", keyColumn)
			}
		}
		if len(o.SnapshotKey) > 0 && !objectRowKey(o) {
			return fmt.Errorf("对象 %s 未按整行行键同步，不需要断点续传列", o.Source)
		}
		seenSnapshot := make(map[string]bool, len(o.SnapshotKey))
		for _, column := range o.SnapshotKey {
			upper := strings.ToUpper(column)
			switch {
			case !safeName.MatchString(column) || seenSnapshot[upper] || strings.EqualFold(column, rowKeyColumn):
				return fmt.Errorf("对象 %s 的断点续传列无效或重复: %q", o.Source, column)
			case ignored[upper]:
				return fmt.Errorf("对象 %s 的断点续传列不能被忽略: %q；目标表须保存它", o.Source, column)
			}
			seenSnapshot[upper] = true
		}
		for column, typ := range o.ColumnTypes {
			if !safeName.MatchString(column) || !safeTiDBColumnType(typ) {
				return fmt.Errorf("无效目标列类型: %q -> %q", column, typ)
			}
		}
	}
	if err := validateExchangeTypes(t); err != nil {
		return err
	}
	if err := validateIgnoreTargetColumns(*t); err != nil {
		return err
	}
	if err := validateWatermarkTask(t); err != nil {
		return err
	}
	for _, o := range t.Objects {
		if objectRowKey(o) && !rowKeySupported(*t, o) {
			return fmt.Errorf("对象 %s 按整行行键 %s 同步只支持日志 CDC（Oracle、SQL Server、MySQL、PostgreSQL 的表与视图，达梦的表）、全量同步、水位轮询和融合采集；融合采集不能交接 Oracle PDB 直读的视图", o.Source, rowKeyColumn)
		}
	}
	if err := validateRecoveryConfig(t); err != nil {
		return err
	}
	if err := validateDatafileSnapshot(t); err != nil {
		return err
	}
	normalizePerformanceConfig(t)
	if err := validatePerformanceConfig(*t); err != nil {
		return err
	}
	if err := validateTargetDDL(targetEngine(*t), t.TargetTableMode, t.TargetTableDDL); err != nil {
		return err
	}
	t.TargetTableMode = targetTableMode(*t)
	return validateIncremental(*t)
}

func normalizePerformanceConfig(t *Task) {
	if t.PreflightTimeoutMin == 0 {
		t.PreflightTimeoutMin = 10
	}
	if t.Engine == "oracle" && t.OracleReadTimeoutMin == 0 {
		t.OracleReadTimeoutMin = 6
	}
	if t.Engine == "oracle" && t.OracleFlashback == "" {
		t.OracleFlashback = "auto"
	}
	if t.OracleQueryTimeoutMin == 0 {
		t.OracleQueryTimeoutMin = 30
	}
	if t.LogMinerDuty == nil {
		duty := 0.1
		t.LogMinerDuty = &duty
	}
	if t.LogMinerMaxDelaySec == nil {
		seconds := 5.0
		t.LogMinerMaxDelaySec = &seconds
	}
	if t.LogMinerLagSec == nil {
		seconds := 5.0
		t.LogMinerLagSec = &seconds
	}
	if t.LogMinerContinuous == nil {
		enabled := true
		t.LogMinerContinuous = &enabled
	}
}

func validatePerformanceConfig(config Task) error {
	if config.PreflightTimeoutMin < 0 || config.PreflightTimeoutMin > 120 {
		return errors.New("常规预检预算必须为 1-120 分钟")
	}
	if config.OracleReadTimeoutMin != 0 && config.Engine != "oracle" {
		return errors.New("日志采集读取等待设置仅适用于 Oracle")
	}
	if config.OracleReadTimeoutMin < 0 || config.OracleReadTimeoutMin > 120 {
		return errors.New("日志采集读取等待时间必须为 1-120 分钟")
	}
	if config.OracleFlashback != "" && config.Engine != "oracle" {
		return errors.New("闪回读取设置仅适用于 Oracle")
	}
	if config.LogMinerTxnState != nil && *config.LogMinerTxnState && config.Engine != "oracle" {
		return errors.New("未提交事务落盘仅适用于 Oracle")
	}
	switch config.OracleFlashback {
	case "", "auto", "on", "off":
	default:
		return errors.New("Oracle 闪回读取只能为 auto、on 或 off")
	}
	if config.OracleQueryTimeoutMin < 0 || config.OracleQueryTimeoutMin > 120 {
		return errors.New("全量与校验的读取等待时间必须为 1-120 分钟")
	}
	if config.LogMinerDuty != nil && (math.IsNaN(*config.LogMinerDuty) || math.IsInf(*config.LogMinerDuty, 0) || *config.LogMinerDuty <= 0 || *config.LogMinerDuty > 1) {
		return errors.New("增量采集占空比必须大于 0 且不超过 1")
	}
	if config.LogMinerMaxDelaySec != nil && (math.IsNaN(*config.LogMinerMaxDelaySec) || math.IsInf(*config.LogMinerMaxDelaySec, 0) || *config.LogMinerMaxDelaySec <= 0 || *config.LogMinerMaxDelaySec > 3600) {
		return errors.New("采集最长等待时间必须大于 0 且不超过 3600 秒")
	}
	if config.LogMinerLagSec != nil && (math.IsNaN(*config.LogMinerLagSec) || math.IsInf(*config.LogMinerLagSec, 0) || *config.LogMinerLagSec <= 0 || *config.LogMinerLagSec > 3600) {
		return errors.New("日志安全等待时间必须大于 0 且不超过 3600 秒")
	}
	addr := strings.TrimSpace(config.PprofAddr)
	kind := strings.TrimSpace(config.PprofKind)
	if addr == "" {
		if kind != "" {
			return errors.New("启用运行时分析时必须填写监听地址")
		}
		return nil
	}
	if kind != "table" {
		return errors.New("运行时分析进程只能是 table")
	}
	if !taskHasKind(config, kind) {
		return fmt.Errorf("任务没有 %s 同步进程，不能在该进程开启运行时分析", kind)
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || port == "" {
		return errors.New("运行时分析地址必须为 host:port")
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return errors.New("运行时分析端口必须为 1-65535")
	}
	if !strings.EqualFold(host, "localhost") {
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			return errors.New("运行时分析地址只能监听本机 loopback 地址")
		}
	}
	return nil
}

func taskHasKind(t Task, kind string) bool {
	for _, object := range t.Objects {
		if object.Kind == kind {
			return true
		}
	}
	return false
}

func validateCompareInterval(minutes int) error {
	if minutes < 0 || (minutes > 0 && minutes < 5) {
		return errors.New("定时校验间隔须为 0 或至少 5 分钟")
	}
	if minutes > 31*24*60 {
		return errors.New("定时校验间隔不能超过 31 天")
	}
	return nil
}

func normalizeCompareSchedule(t *Task) error {
	if t.CompareIntervalMinutes != 1440 {
		t.CompareDailyTime = ""
		return nil
	}
	if t.CompareDailyTime == "" {
		t.CompareDailyTime = "02:00"
	}
	if _, err := time.Parse("15:04", t.CompareDailyTime); err != nil || len(t.CompareDailyTime) != 5 {
		return errors.New("每天校验时间须为 HH:mm 格式")
	}
	return nil
}

func nextCompareTimestamp(now time.Time, intervalMinutes int, dailyTime string) string {
	if intervalMinutes == 1440 && dailyTime != "" {
		hourMinute, err := time.Parse("15:04", dailyTime)
		if err == nil {
			localNow := now.In(time.Local)
			next := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), hourMinute.Hour(), hourMinute.Minute(), 0, 0, time.Local)
			if !next.After(localNow) {
				next = next.AddDate(0, 0, 1)
			}
			return next.UTC().Format(time.RFC3339)
		}
	}
	return now.UTC().Add(time.Duration(intervalMinutes) * time.Minute).Format(time.RFC3339)
}

func validateRecoveryConfig(t *Task) error {
	if err := validatePGOrderedCommit(*t); err != nil {
		return err
	}
	if t.Engine == "mssql" {
		if t.MSSQLAddedColumns == "" {
			t.MSSQLAddedColumns = defaultMSSQLAddedColumns(*t)
		}
		if t.MSSQLAddedColumns != "follow" && t.MSSQLAddedColumns != "stop" {
			return errors.New("SQL Server 加列处理只能是 follow 或 stop")
		}
		if t.MSSQLAddedColumns == "stop" && t.SchemaRecovery == "follow" {
			return errors.New("SQL Server 加列时停止需要关闭结构自动恢复；结构自动恢复会重新全量跟随加列")
		}
		if t.MSSQLRetireOwnedCDC && t.MSSQLAddedColumns != "follow" && t.SchemaRecovery != "follow" {
			return errors.New("进程自行清理 CDC 实例需要启用加列跟随或结构自动恢复")
		}
	} else if t.MSSQLAddedColumns != "" {
		return errors.New("加列处理仅适用于 SQL Server")
	}
	if t.SnapshotSpeed == "" {
		t.SnapshotSpeed = "medium"
	}
	if t.SnapshotSpeed != "low" && t.SnapshotSpeed != "medium" && t.SnapshotSpeed != "high" {
		return errors.New("全量同步速度只能是 low、medium 或 high")
	}
	if t.SnapshotConcurrency == 0 {
		t.SnapshotConcurrency = 1
	}
	if err := validateSnapshotConcurrency(t.SnapshotConcurrency); err != nil {
		return err
	}
	if err := validateSnapshotSliceRows(*t); err != nil {
		return err
	}
	if t.SchemaRecovery == "" {
		t.SchemaRecovery = "off"
	}
	if t.SchemaRecovery != "off" && t.SchemaRecovery != "follow" {
		return errors.New("结构恢复策略只能是 off 或 follow")
	}
	if t.SchemaRecoveryTarget == "" {
		t.SchemaRecoveryTarget = "archive"
	}
	if t.SchemaRecoveryTarget != "archive" && t.SchemaRecoveryTarget != "overwrite" {
		return errors.New("目标表恢复方式只能是 archive 或 overwrite")
	}
	if taskWatermark(*t) {
		if err := validateWatermarkRecovery(*t); err != nil {
			return err
		}
	}
	if t.SchemaRecoveryFallback < 0 || t.SchemaRecoveryFallback > 1440 || (t.SchemaRecoveryFallback > 0 && t.SchemaRecoveryFallback < 5) {
		return errors.New("持续失败兜底时间须为 0 或 5-1440 分钟")
	}
	if t.SchemaRecoveryFallback > 0 && t.SchemaRecovery != "follow" {
		return errors.New("持续失败兜底仅在结构恢复为自动重新全量时可用")
	}
	if t.SelfHealMode != "" && t.SelfHealMode != "legacy" && t.SelfHealMode != "off" && t.SelfHealMode != "auto" {
		return errors.New("自愈模式必须为 off、auto 或 legacy")
	}
	if t.SelfHealMode == "auto" {
		if reason := runtimeSCNRepairUnsupported(*t); reason != "" {
			return errors.New(reason)
		}
	}
	if t.SelfHealIntervalMin < 0 {
		return errors.New("数据漂移自愈间隔不能为负数")
	}
	if t.SelfHealMode != "off" && t.SelfHealMode != "auto" && t.SelfHealIntervalMin > 0 && t.SchemaRecovery != "follow" {
		return errors.New("数据漂移自愈仅在结构恢复为自动重新全量时可用")
	}
	if nativeTiDBTask(*t) && t.ErrorStuckMinutes > 0 && t.ErrorStuckMinutes < 30 {
		return errors.New("原生 TiCDC 的持续错误重试窗口至少为 30 分钟，0 表示持续重试")
	}
	if t.ErrorStuckMinutes < 0 || t.ErrorStuckMinutes > 1440 || (t.ErrorStuckMinutes > 0 && t.ErrorStuckMinutes < 5) {
		return errors.New("持续错误退出时间须为 0 或 5-1440 分钟")
	}
	if t.MSSQLRetireOwnedCDC && (t.Engine != "mssql" || t.SchemaRecovery != "follow") {
		return errors.New("清理旧 CDC 实例仅适用于启用结构自动恢复的 SQL Server 任务")
	}
	if t.SchemaRecovery == "follow" {
		targetSchema := ""
		for _, object := range t.Objects {
			if targetSchema == "" {
				targetSchema = object.TargetSchema
			}
			if !strings.EqualFold(targetSchema, object.TargetSchema) {
				return errors.New("结构自动恢复要求任务内对象使用同一个专用 TiDB Schema")
			}
		}
	}
	return nil
}

func validateSnapshotSpeed(speed string) error {
	if speed != "low" && speed != "medium" && speed != "high" {
		return errors.New("全量同步速度只能是 low、medium 或 high")
	}
	return nil
}

func validateSnapshotConcurrency(concurrency int) error {
	if concurrency != 1 && concurrency != 2 && concurrency != 4 && concurrency != 8 {
		return errors.New("全量并行数只能是 1、2、4 或 8")
	}
	return nil
}

// maxSnapshotSliceRows bounds a page well below a whole View read.
const maxSnapshotSliceRows = 1000000

func validateSnapshotSliceRows(t Task) error {
	if t.SnapshotSliceRows == nil {
		return nil
	}
	if t.Engine != "oracle" || !taskWatermark(t) {
		return errors.New("全量每页行数仅适用于 Oracle 水位同步任务")
	}
	if *t.SnapshotSliceRows < 0 || *t.SnapshotSliceRows > maxSnapshotSliceRows {
		return fmt.Errorf("全量每页行数应在 0 到 %d 之间（0 表示每片一次读完）", maxSnapshotSliceRows)
	}
	return nil
}

func validateChaosProxyURL(value string) error {
	u, err := url.Parse(value)
	if err != nil || u.Scheme != "http" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return errors.New("控制地址必须为 loopback HTTP 根地址")
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil || port == "" {
		return errors.New("控制地址必须包含端口")
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return errors.New("控制地址只能使用 loopback IP")
	}
	return nil
}

var tidbColumnType = regexp.MustCompile(`^(?i:(?:TINYINT|SMALLINT|MEDIUMINT|INT|INTEGER|BIGINT)(?: UNSIGNED)?|DECIMAL\([0-9]{1,2},[0-9]{1,2}\)|(?:FLOAT|DOUBLE|DATE|DATETIME|TIMESTAMP|TEXT|LONGTEXT|BLOB|LONGBLOB)|(?:CHAR|VARCHAR|BINARY|VARBINARY)\([0-9]{1,5}\))$`)

func safeTiDBColumnType(typ string) bool {
	return tidbColumnType.MatchString(strings.TrimSpace(typ))
}
