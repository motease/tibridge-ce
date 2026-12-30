// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Controller owns sync task state and invokes the external cdc binary.
type Controller struct {
	workflowMu sync.Mutex
	controllerEdition
	qualityMu          sync.Mutex
	qualityTaskOpenDB  func(context.Context, string, Endpoint, time.Duration) (*sql.DB, error)
	store              *store
	dataSources        *dataSourceStore
	groupOperations    sync.Map
	dataSourceRefMu    sync.Mutex
	captureMu          sync.Mutex
	runner             *runner
	ownership          *dataDirOwnership
	prometheus         string
	metricsMu          sync.RWMutex
	metricsConfigMu    sync.Mutex
	statisticsMu       sync.Mutex
	statisticsSlots    chan struct{}
	statisticsFailures map[string]int
	statisticsRetryAt  map[string]time.Time
	statisticsRun      map[string]chan struct{}
	statistics         map[string]TaskStatistics
	statisticsAt       map[string]time.Time
	statisticsEpoch    map[string]uint64
	statisticsFn       func(context.Context, Task) TaskStatistics
	statisticsNow      func() time.Time
	historyMu          sync.Mutex
	historyNow         func() time.Time
	client             *http.Client
	oracleMetrics      Endpoint
	oraclePositionMu   sync.Mutex
	oraclePositions    map[string]*oraclePositionTimes
	resyncMu           sync.Mutex
	resyncChallenges   map[string]resyncChallenge
	resyncNow          func() time.Time
	baselineProbe      func(context.Context, Task) (baselineEvidence, error)
}

func NewController(binary, dir, prometheus string) (*Controller, error) {
	if binary == "" {
		return nil, errors.New("TiCDC binary is not configured")
	}
	absoluteBinary, err := filepath.Abs(binary)
	if err != nil {
		return nil, err
	}
	if info, err := os.Stat(absoluteBinary); err != nil || info.IsDir() || info.Mode()&0111 == 0 {
		return nil, errors.New("TiCDC binary is not executable")
	}
	absoluteDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	ownership, err := acquireDataDirOwnership(absoluteDir)
	if err != nil {
		return nil, err
	}
	owned := true
	defer func() {
		if owned {
			_ = ownership.close()
		}
	}()
	s, err := newStore(absoluteDir)
	if err != nil {
		return nil, err
	}
	dataSources, err := newDataSourceStore(absoluteDir)
	if err != nil {
		return nil, err
	}
	dataSourcesOwned := true
	defer func() {
		if dataSourcesOwned {
			_ = dataSources.close()
		}
	}()
	configuredURL, err := validatePrometheusURL(prometheus)
	if err != nil {
		return nil, err
	}
	if data, err := os.ReadFile(filepath.Join(absoluteDir, "metrics.json")); err == nil {
		var saved struct {
			URL string `json:"url"`
		}
		if err := json.Unmarshal(data, &saved); err != nil {
			return nil, err
		}
		configuredURL, err = validatePrometheusURL(saved.URL)
		if err != nil {
			return nil, err
		}
	}
	oracleMetrics, err := loadOracleMetricsEndpointFromEnv()
	if err != nil {
		return nil, err
	}
	c := &Controller{store: s, dataSources: dataSources, runner: newRunner(s, absoluteBinary), ownership: ownership, prometheus: configuredURL, oracleMetrics: oracleMetrics, statisticsRun: make(map[string]chan struct{}), statistics: make(map[string]TaskStatistics), statisticsAt: make(map[string]time.Time), client: &http.Client{Timeout: 8 * time.Second, Transport: prometheusTransport(), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, resyncChallenges: make(map[string]resyncChallenge), resyncNow: time.Now}
	s.initializeCheckpoint = initializeTaskCheckpoint
	c.runner.configureSharedCapture(c)
	c.runner.finishJoin = c.finishJoin
	if err := c.recoverJoins(); err != nil {
		log.Printf("isolated tasks with incomplete table handoffs: %v", err)
	}

	if err := c.initializeEditionRuntime(absoluteDir); err != nil {
		return nil, err
	}
	owned = false
	dataSourcesOwned = false
	return c, nil
}

func (c *Controller) Schedule(ctx context.Context) {
	var workers sync.WaitGroup
	workers.Add(6)
	go func() { defer workers.Done(); c.scheduleNativeWrites(ctx) }()
	go func() { defer workers.Done(); c.scheduleJoinCleanup(ctx) }()
	go func() {
		defer workers.Done()
		// Old, never-started tasks may have an uninitialized target.
		for _, t := range c.store.list() {
			if ctx.Err() != nil {
				return
			}
			if t.LastStartedAt == "" && t.State == "stopped" && usesMySQLCheckpointTable(t) {
				if err := c.runner.prepareTaskCheckpoint(ctx, t); err != nil {
					log.Printf("task %s: %v", t.ID, err)
				}
			}
		}
	}()
	go func() {
		defer workers.Done()
		c.runner.schedule(ctx)
	}()
	go func() {
		defer workers.Done()
		c.scheduleMetricHistory(ctx)
	}()
	go func() {
		defer workers.Done()
		c.scheduleMSSQLCaptures(ctx)
	}()
	c.scheduleEditionRuntime(ctx, &workers)
	workers.Wait()
}
func (c *Controller) Close() error {
	if c.dataSources != nil {
		_ = c.dataSources.close()
	}
	return c.ownership.close()
}
func (c *Controller) List() []Task {
	tasks := c.store.visibleTasks()
	for i := range tasks {
		tasks[i].CanRemoveFailedTable = canReduceFailedScope(tasks[i])
		tasks[i].CanEditTargetNames = c.runner.canEditTargetNames(tasks[i])
		tasks[i].Error = c.redactTaskSecrets(tasks[i].ID, tasks[i].Error)
		tasks[i].LastExitReason = c.redactTaskSecrets(tasks[i].ID, tasks[i].LastExitReason)
		tasks[i].Compare = c.redactTaskSecrets(tasks[i].ID, tasks[i].Compare)
	}
	return tasks
}
func (c *Controller) Get(id string) (Task, bool) {
	t, workers, ok := c.store.groupSnapshot(id)
	if !ok || t.parentID != "" {
		return Task{}, false
	}
	t.CanAddTable = canAddTable(t)
	for _, child := range workers {
		t.AddedTables = append(t.AddedTables, c.tableStatus(child))
	}
	if len(t.AddedTables) > 0 {
		originalCompareScope(&t)
	}
	t.CanRemoveFailedTable = canReduceFailedScope(t)
	t.CanEditTargetNames = c.runner.canEditTargetNames(t)
	// A local hint for the detail page only. Preview and save both check the
	// live cluster, absence of the feed and all direction guards independently.
	if editableStartTask(t) == nil {
		_, err := editableNativeState(c.store.path(id, ""), t)
		t.CanEditIncrementalStart = err == nil
	}
	t.Error = c.redactTaskSecrets(id, t.Error)
	t.LastExitReason = c.redactTaskSecrets(id, t.LastExitReason)
	t.Compare = c.redactTaskSecrets(id, t.Compare)
	return t, true
}
func (c *Controller) Create(t Task) (Task, error) {
	c.dataSourceRefMu.Lock()
	defer c.dataSourceRefMu.Unlock()
	var err error
	if t.SourceDataSourceID != "" {
		t.Source, err = c.resolveDataSourceEndpoint(t.SourceDataSourceID, t.Engine, t.Source, t.SourceOverrideFields)
		if err != nil {
			return Task{}, fmt.Errorf("源库数据源: %w", err)
		}
	}
	if t.TargetDataSourceID != "" {
		t.Target, err = c.resolveDataSourceEndpoint(t.TargetDataSourceID, targetEngine(t), t.Target, t.TargetOverrideFields)
		if err != nil {
			return Task{}, fmt.Errorf("目标库数据源: %w", err)
		}
	}
	t.SourceOverrideFields, t.TargetOverrideFields = nil, nil
	t.ReverseGeneration = ""
	if t.Incremental != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := c.prepareIncremental(ctx, &t); err != nil {
			return Task{}, err
		}
	}
	return c.store.create(t)
}
func (c *Controller) CloneTestTask(sourceID string, config TestCloneConfig) (Task, error) {
	c.dataSourceRefMu.Lock()
	defer c.dataSourceRefMu.Unlock()
	source, workers, ok := c.store.groupSnapshot(sourceID)
	if !ok || source.parentID != "" {
		return Task{}, os.ErrNotExist
	}
	source = withTableWorkers(source, workers)
	if err := c.validateTaskDataSourceReferences(source); err != nil {
		return Task{}, err
	}
	sourcePassword, err := os.ReadFile(c.store.path(sourceID, "source.pwd"))
	if err != nil {
		return Task{}, err
	}
	targetPassword, err := os.ReadFile(c.store.path(sourceID, "target.pwd"))
	if err != nil {
		return Task{}, err
	}
	clone := Task{

		ID: config.ID, Name: strings.TrimSpace(config.Name), Engine: source.Engine,
		SourceDataSourceID: source.SourceDataSourceID, TargetDataSourceID: source.TargetDataSourceID,
		MySQLFailoverServerUUIDs: source.MySQLFailoverServerUUIDs,
		PGOrderedCommit:          source.PGOrderedCommit,
		Source:                   source.Source, Target: source.Target, TargetEngine: source.TargetEngine, TestOnly: true,
		CompareIntervalMinutes: 0, ExactNumbers: source.ExactNumbers,
		ErrorStuckMinutes: source.ErrorStuckMinutes, SnapshotSpeed: source.SnapshotSpeed, SnapshotConcurrency: source.SnapshotConcurrency, SnapshotSliceRows: source.SnapshotSliceRows, SchemaRecovery: source.SchemaRecovery,
		SchemaRecoveryTarget: source.SchemaRecoveryTarget, SchemaRecoveryFallback: source.SchemaRecoveryFallback, SelfHealIntervalMin: source.SelfHealIntervalMin, SelfHealMode: source.SelfHealMode,
		MSSQLRetireOwnedCDC: source.MSSQLRetireOwnedCDC, MSSQLAddedColumns: source.MSSQLAddedColumns,
		TargetTableMode: TargetTableModeAuto,
		LogMinerDuty:    source.LogMinerDuty, LogMinerMaxDelaySec: source.LogMinerMaxDelaySec,
		LogMinerLagSec: source.LogMinerLagSec, LogMinerContinuous: source.LogMinerContinuous,
		OracleQueryTimeoutMin: source.OracleQueryTimeoutMin,
		OracleReadTimeoutMin:  source.OracleReadTimeoutMin,
		PreflightTimeoutMin:   source.PreflightTimeoutMin,
	}
	clone.Source.Password = string(sourcePassword)
	clone.Target.Password = string(targetPassword)
	clone.Objects = cloneObjects(source.Objects)
	for i := range clone.Objects {
		clone.Objects[i].TargetSchema = config.TargetSchema
	}
	return c.store.create(clone)
}

func (c *Controller) CloneTask(sourceID string, config CloneTaskConfig) (Task, error) {
	c.dataSourceRefMu.Lock()
	defer c.dataSourceRefMu.Unlock()
	source, workers, ok := c.store.groupSnapshot(sourceID)
	if !ok || source.parentID != "" {
		return Task{}, os.ErrNotExist
	}
	source = withTableWorkers(source, workers)
	if err := c.validateTaskDataSourceReferences(source); err != nil {
		return Task{}, err
	}
	sourcePassword, err := os.ReadFile(c.store.path(sourceID, "source.pwd"))
	if err != nil {
		return Task{}, err
	}
	targetPassword, err := os.ReadFile(c.store.path(sourceID, "target.pwd"))
	if err != nil {
		return Task{}, err
	}
	clone := source
	clone.AllowDefaultLoss = false
	clone.SCNSync = nil
	clone.ExchangeTypeResnapshot = false
	clone.ID = config.ID
	clone.Name = strings.TrimSpace(config.Name)
	clone.State, clone.Error, clone.Compare = "", "", ""
	clone.PID, clone.PIDs, clone.ChaosProxies = 0, nil, nil
	clone.CreatedAt, clone.LastStartedAt, clone.LastRestartAt, clone.LastExitReason, clone.NextRestartAt = "", "", "", "", ""
	clone.FirstStartedAt = ""
	clone.RestartCount, clone.RestartStreak = 0, 0
	clone.CompareStartedAt, clone.CompareCurrentKind, clone.CompareCompletedKinds, clone.CompareTotalKinds = "", "", 0, 0
	clone.LastComparedAt, clone.LastCompareTrigger, clone.NextCompareAt = "", "", ""
	clone.CompareObjects, clone.LastCompareObjects = nil, nil
	clone.LastCompareSelection = nil
	clone.CompareScope, clone.LastCompareScope, clone.LastFullComparedAt = "", "", ""
	clone.TestOnly = source.TestOnly
	clone.AutoResume = false
	clone.PprofKind, clone.PprofAddr = "", ""
	clone.Source.Password = string(sourcePassword)
	clone.Target.Password = string(targetPassword)
	objects := source.Objects
	configurationChanged := len(config.Objects) > 0 || len(workers) > 0 || len(source.existingTargets) > 0
	if len(config.Objects) > 0 {
		objects = config.Objects
	}
	clone.Objects = cloneObjects(objects)
	clone.CompareFilters = make(map[string][]CompareFilter)
	schema := strings.TrimSpace(config.TargetSchema)
	for i, object := range objects {
		if schema != "" {
			if !strings.EqualFold(object.TargetSchema, schema) {
				configurationChanged = true
			}
			clone.Objects[i].TargetSchema = schema
		}
		if filters := source.CompareFilters[object.Source]; len(filters) > 0 {
			clone.CompareFilters[object.Source] = filters
		}
	}
	clone.CompareFilters = cloneCompareFilters(clone.CompareFilters)
	if configurationChanged && clone.TargetTableMode == TargetTableModeManaged {
		clone.TargetTableMode = TargetTableModeAuto
		clone.TargetTableDDL = ""
	}
	return c.store.create(clone)
}

func (c *Controller) validateTaskDataSourceReferences(task Task) error {
	if task.SourceDataSourceID != "" {
		if _, err := c.resolveDataSourceEndpoint(task.SourceDataSourceID, task.Engine, Endpoint{}, nil); err != nil {
			return fmt.Errorf("源库数据源: %w", err)
		}
	}
	if task.TargetDataSourceID != "" {
		if _, err := c.resolveDataSourceEndpoint(task.TargetDataSourceID, targetEngine(task), Endpoint{}, nil); err != nil {
			return fmt.Errorf("目标库数据源: %w", err)
		}
	}
	return nil
}

// SetStartGuard must be called before Schedule or any task starts. The same
// admission check applies to user actions and background checkpoint recovery.
func (c *Controller) SetStartGuard(guard func() error) { c.runner.startGuard = guard }

func (c *Controller) startOne(id string) error {
	if handled, err := c.setCompletedSCNSchedule(id, true); handled {
		return err
	}
	return c.runner.start(id)
}
func (c *Controller) pauseOne(id string) error {
	if handled, err := c.setCompletedSCNSchedule(id, false); handled {
		return err
	}
	return c.runner.pause(id)
}
func (c *Controller) Resume(id string) error { return c.Start(id) }
func (c *Controller) deleteOne(id string) error {
	task, ok := c.store.get(id)
	if !ok {
		return os.ErrNotExist
	}
	if nativeTiDBTask(task) {
		return c.runner.deleteWithCleanup(id, func(current Task) error {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			return deleteTiDBFeed(ctx, current, c.store.path(id, "tidb-native.json"))
		})
	}
	if task.Engine != "mssql" || !mssqlReadsChangeTables(task) {
		return c.runner.delete(id)
	}
	c.captureMu.Lock()
	defer c.captureMu.Unlock()
	var candidates []mssqlDeletedCapture
	var source Task
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	if err := c.runner.deleteWithCleanup(id, func(current Task) error {
		secret, err := os.ReadFile(c.store.path(id, "source.pwd"))
		if err != nil {
			return err
		}
		source = current
		source.Source.Password = string(secret)
		candidates, err = c.removeMSSQLCaptureTaskRows(ctx, current)
		return err
	}); err != nil {
		return err
	}
	for _, candidate := range candidates {
		group := c.mssqlSourceTasks(source)
		if err := c.retireMSSQLCapture(ctx, source, group, candidate.mssqlCaptureCandidate, "task deleted; no managed consumer remains", candidate.StartLSN); err != nil {
			_ = c.auditMSSQLCapture("task.delete.retire_failed", mssqlSourceKey(source), candidate.SourceTable, candidate.Instance, err.Error())
		}
	}
	return nil
}
func (c *Controller) Compare(id string) error { return c.runner.compare(id) }
func (c *Controller) CompareSelected(id string, objects []CompareObjectRef) error {
	return c.runner.compareSelected(id, objects)
}
func (c *Controller) Repair(id string) error { return c.runner.repair(id) }
func (c *Controller) UpdateCompareSchedule(id string, config CompareScheduleConfig) (Task, error) {
	return c.runner.updateCompareSchedule(id, config)
}
func (c *Controller) UpdateRecovery(id string, config RecoveryConfig) (Task, error) {
	return c.runner.updateRecovery(id, config)
}
func (c *Controller) UpdateTiDBTimeZone(id string, config TiDBTimeZoneConfig) (Task, error) {
	return c.runner.updateTiDBTimeZone(id, config)
}
func (c *Controller) UpdatePerformance(id string, config PerformanceConfig) (Task, error) {
	return c.runner.updatePerformance(id, config)
}
func (c *Controller) UpdateWatermarkHandoff(id string, config WatermarkHandoffConfig) (Task, error) {
	return c.runner.updateWatermarkHandoff(id, config)
}
func (c *Controller) UpdateSnapshotSpeed(id string, config SnapshotSpeedConfig) (Task, error) {
	return c.runner.updateSnapshotSpeed(id, config)
}
func (c *Controller) UpdateTargetTables(id string, config TargetTableConfig) (Task, error) {
	return c.runner.updateTargetTables(id, config)
}
func (c *Controller) PrepareTargetTables(ctx context.Context, id string) error {
	return c.runner.applyTargetTables(ctx, id)
}
func (c *Controller) RepairTargetStructure(id string) error {
	return c.runner.repairTargetStructure(id)
}
func (c *Controller) UpdateObjects(ctx context.Context, id string, config TaskObjectsConfig) (Task, error) {
	task, err := c.runner.updateObjects(ctx, id, config)
	if err == nil {
		task.CanRemoveFailedTable = canReduceFailedScope(task)
		c.invalidateTaskStatistics(id)
	}
	return task, err
}
func (c *Controller) DiffFiles(id string) ([]string, error) {
	return c.runner.diffFiles(id)
}

func (c *Controller) Catalog(ctx context.Context, engine string, source Endpoint) ([]CatalogObject, error) {
	if engine == "dameng" || engine == "yashandb" || engine == "oceanbase" {
		return c.relayCatalog(ctx, engine, source)
	}
	if err := validateEngine(engine); err != nil {
		return nil, err
	}
	if err := validateEndpoint(source, engine, true); err != nil {
		return nil, err
	}
	objects, err := catalog(ctx, engine, source)
	return objects, redactDBError(err, source.Password)
}

func (c *Controller) CaptureCatalog(ctx context.Context, engine string, source Endpoint, mode string) ([]CatalogObject, error) {
	if mode != CaptureModeSnapshot || engine != "oracle" || source.PDB == "" || source.PDBService == "" {
		return c.Catalog(ctx, engine, source)
	}
	pdb := source.PDB
	source.Service, source.PDB = source.PDBService, ""
	objects, err := c.Catalog(ctx, engine, source)
	for i := range objects {
		objects[i].Name = pdb + "." + objects[i].Name
	}
	return objects, err
}

func (c *Controller) TaskCatalog(ctx context.Context, id string) ([]CatalogObject, error) {
	task, ok := c.store.get(id)
	if !ok {
		return nil, os.ErrNotExist
	}
	password, err := os.ReadFile(c.store.path(id, "source.pwd"))
	if err != nil {
		return nil, err
	}
	source := task.Source
	source.Password = string(password)
	return c.CaptureCatalog(ctx, task.Engine, source, task.CaptureMode)
}

func (c *Controller) Preflight(ctx context.Context, engine string, source Endpoint) Preflight {
	if err := validateEngine(engine); err != nil {
		return Preflight{Checks: []Check{{Name: "源库类型", OK: false, Detail: err.Error()}}, Advice: []string{}}
	}
	if err := validateEndpoint(source, engine, true); err != nil {
		return Preflight{Checks: []Check{{Name: "源库配置", OK: false, Detail: err.Error()}}, Advice: []string{}}
	}
	result := preflight(ctx, engine, source)
	for i := range result.Checks {
		result.Checks[i].Detail = redactDBError(errors.New(result.Checks[i].Detail), source.Password).Error()
	}
	return result
}

// PreflightCapture checks a source for a capture mode: a watermark task
// needs no change log.
func (c *Controller) PreflightCapture(ctx context.Context, engine, mode string, source Endpoint) Preflight {
	if mode != CaptureModeWatermark && mode != CaptureModeSnapshot {
		return c.Preflight(ctx, engine, source)
	}
	if !supportsWatermark(engine) && !(mode == CaptureModeSnapshot && engine == "tidb") {
		return Preflight{Checks: []Check{{Name: "采集方式", OK: false, Detail: engineLabel(engine) + " 不支持水位轮询采集"}}, Advice: []string{}}
	}
	if err := validateEndpoint(source, engine, true); err != nil {
		return Preflight{Checks: []Check{{Name: "源库配置", OK: false, Detail: err.Error()}}, Advice: []string{}}
	}
	result := directReadPreflight(ctx, engine, source, mode == CaptureModeSnapshot)
	redactChecks(result.Checks, source.Password)
	return result
}

func (c *Controller) TaskPreflight(ctx context.Context, id string) (Preflight, error) {
	_, ok := c.store.get(id)
	if !ok {
		return Preflight{}, os.ErrNotExist
	}
	return c.runner.readPreflight(id)
}

func (c *Controller) OraclePDBs(ctx context.Context, source Endpoint) ([]OraclePDB, error) {
	if err := validateEndpoint(source, "oracle", true); err != nil {
		return nil, err
	}
	pdbs, err := oraclePDBs(ctx, source)
	return pdbs, redactDBError(err, source.Password)
}

func (c *Controller) Progress(ctx context.Context, id string) (map[string]interface{}, error) {
	t, workers, _ := c.store.groupSnapshot(id)
	return readStableGroup(c.store, t, workers, func(parent Task, members []Task) (map[string]interface{}, error) {
		return c.groupProgress(ctx, parent, members)
	})
}

func (c *Controller) groupProgress(ctx context.Context, t Task, workers []Task) (map[string]interface{}, error) {
	// A handoff can consume the remaining checkpoint query budget. Rebuild
	// from local logs in that case, while respecting client cancellation.
	if ctx.Err() == context.Canceled {
		return nil, ctx.Err()
	}
	out, err := c.workerProgress(ctx, t)
	if err != nil {
		return nil, err
	}
	for _, worker := range workers {
		if len(worker.Objects) != 1 {
			continue
		}
		part, err := c.workerProgress(ctx, worker)
		if err != nil {
			return nil, err
		}
		out.include(worker.Objects[0].Source, part)
	}
	var frontier *NativeFrontier
	if len(workers) == 0 && len(out.ck) == 1 && out.message == "" {
		frontier = out.ck[0].nativeFrontier
	}
	return map[string]interface{}{"native_frontier": frontier, "stages": out.stages, "state": t.State, "checkpoints": out.ck, "last_progress": out.last, "phases": out.phases, "snapshot_watch": out.watches, "checkpoint_error": out.message, "object_status": out.runtime, "handoff": out.handoff, "logminer": out.logMiner}, nil
}

func (c *Controller) workerProgress(ctx context.Context, t Task) (progressDisplay, error) {
	id := t.ID
	var ck []Checkpoint
	message := ""
	if ctx.Err() == nil {
		pw, err := os.ReadFile(c.store.path(id, "target.pwd"))
		if err != nil {
			return progressDisplay{}, err
		}
		ck, err = c.readMonitoringCheckpoints(ctx, t, string(pw))
		if err != nil {
			message = c.redactTaskSecrets(id, err.Error())
		}
	}
	if ctx.Err() == context.Canceled {
		return progressDisplay{}, ctx.Err()
	}
	if ctx.Err() == context.DeadlineExceeded && (message != "" || len(ck) == 0) {
		message = "读取同步位点超时，当前显示本地进度"
	}
	last := make(map[string]string)
	phases := make(map[string]SyncProgress)
	watches := make(map[string]SnapshotWatch)
	var handoff *HandoffStatus
	var logMiner *LogMinerProgress
	for _, kind := range kinds(t) {
		text, _ := tail(c.store.path(id, kind+".log"), 50000)
		lines := normalizedSyncLogLines(text)
		if t.Engine == "oracle" && kind == "table" && !taskSnapshotOnly(t) && t.ObjectFailurePolicy != "isolate" {
			logMiner = latestLogMinerProgress(lines, ck, t.State == "running", time.Now())
		}
		if phase, ok := latestSyncProgress(lines); ok {
			phases[kind] = phase
		}
		if watch, ok := latestSnapshotWatch(lines); ok {
			watches[kind] = watch
		}
		if taskWatermark(t) && watermarkHandoff(t) {
			if status, ok := latestHandoff(lines); ok {
				status.Detail = c.redactTaskSecrets(id, status.Detail)
				handoff = &status
			}
		}
		for i := len(lines) - 1; i >= 0; i-- {
			if _, ok := parseSyncProgress(lines[i]); ok {
				last[kind] = c.redactTaskSecrets(id, lines[i])
				break
			}
		}

	}
	var native nativeState
	if nativeTiDBTask(t) {
		native, _ = readNativeState(c.store.path(id, "tidb-native.json"))
	}
	stats := c.taskLogStatistics(t)
	stages := taskStageProgress(t, stats, phases, native, ck...)
	secrets := taskSecrets(c.store, id)
	for source, result := range stages.Results {
		result.Reason = RedactPublicText(result.Reason, secrets...)
		for i, reason := range result.Warnings {
			result.Warnings[i] = RedactPublicText(reason, secrets...)
		}
		stages.Results[source] = result
	}
	return progressDisplay{runtime: stats.runtime, stages: stages, phases: phases, watches: watches, last: last, ck: ck, message: message, handoff: handoff, logMiner: logMiner}, nil
}

func (c *Controller) Logs(id string) (string, error) {
	t, ok := c.store.get(id)
	if !ok {
		return "", os.ErrNotExist
	}
	var b strings.Builder
	for _, kind := range kinds(t) {
		text, _ := tail(c.store.path(id, kind+".log"), 64000)
		b.WriteString("[" + kind + "]\n" + text + "\n")
		if t.SCNSync != nil {
			if scn, err := tail(c.store.path(id, "scn-"+kind+".log"), 32000); err == nil {
				b.WriteString("[SCN " + kind + "]\n" + scn + "\n")
			}
		}
	}
	return c.redactTaskSecrets(id, b.String()), nil
}

func (c *Controller) redactTaskSecrets(id, value string) string {
	return RedactPublicText(value, taskSecrets(c.store, id)...)
}

func (c *Controller) Diff(id string) (map[string]interface{}, error) {
	t, ok := c.store.get(id)
	if !ok {
		return nil, os.ErrNotExist
	}
	if len(c.store.tableWorkers(id)) > 0 {
		originalCompareScope(&t)
	}
	files, err := c.runner.diffFiles(id)
	if err != nil {
		return nil, err
	}
	var b strings.Builder
	var runtimeProgress *compareRuntimeProgress
	for _, kind := range kinds(t) {
		text, _ := tail(c.store.path(id, "compare-"+kind+".log"), 30000)
		b.WriteString("[" + kind + "]\n" + text + "\n")
		if kind == t.CompareCurrentKind {
			runtimeProgress = latestCompareRuntimeProgress(text)
		}
	}

	result := map[string]interface{}{
		"files":           files,
		"log":             c.redactTaskSecrets(id, b.String()),
		"status":          t.Compare,
		"trigger":         t.LastCompareTrigger,
		"started_at":      t.CompareStartedAt,
		"finished_at":     t.LastComparedAt,
		"current_kind":    t.CompareCurrentKind,
		"completed_kinds": t.CompareCompletedKinds,
		"total_kinds":     t.CompareTotalKinds,
		"objects":         t.LastCompareObjects,

		"runtime_progress": runtimeProgress,
	}
	if t.Compare == "running" || t.Compare == "repairing" {
		result["objects"] = t.CompareObjects
	}
	return result, nil
}

func (c *Controller) DiffFile(id, name string) (string, error) {
	if _, ok := c.store.get(id); !ok {
		return "", os.ErrNotExist
	}
	parts := strings.Split(name, "/")
	if len(parts) != 2 || (parts[0] != "diff-table" && parts[0] != "diff-view") || parts[1] == "" || parts[1] == "." || parts[1] == ".." || strings.ContainsAny(parts[1], "\\\x00") {
		return "", errors.New("invalid diff filename")
	}
	files, err := c.runner.diffFiles(id)
	if err != nil {
		return "", err
	}
	found := false
	for _, file := range files {
		if file == name {
			found = true
			break
		}
	}
	if !found {
		return "", errors.New("diff artifact not found")
	}
	value, err := tail(c.store.path(id, name), 100000)
	return c.redactTaskSecrets(id, value), err
}

func (c *Controller) Metrics(ctx context.Context, id string) map[string]interface{} {
	t, ok := c.store.get(id)
	if !ok {
		return nil
	}
	source := interface{}(c.hostMetrics(ctx, t.Source))
	if t.Engine == "oracle" {
		endpoint := t.Source
		if password, err := os.ReadFile(c.store.path(t.ID, "source.pwd")); err == nil {
			endpoint.Password = string(password)
			source = oracleSQLHostMetric(ctx, endpoint)
		}
	}
	telemetry, _ := c.TaskTelemetry(ctx, id)
	return map[string]interface{}{"source": source, "target": c.hostMetrics(ctx, t.Target), "ticdc": telemetry}
}

func (c *Controller) hostMetrics(ctx context.Context, e Endpoint) map[string]string {
	instance := e.Instance
	if instance == "" {
		u, err := url.Parse("tcp://" + e.Address)
		if err != nil {
			return nil
		}
		instance = u.Hostname() + ":9100"
	}
	out := map[string]string{"instance": instance, "cpu": "—", "memory": "—", "io": "—"}
	if c.metricsURL() == "" {
		return out
	}
	label := strconv.Quote(instance)
	queries := map[string]string{
		"cpu":    "100 * (1 - avg(rate(node_cpu_seconds_total{mode=\"idle\",instance=" + label + "}[5m])))",
		"memory": "100 * (1 - node_memory_MemAvailable_bytes{instance=" + label + "} / node_memory_MemTotal_bytes{instance=" + label + "})",
		"io":     "sum(rate(node_disk_read_bytes_total{instance=" + label + "}[5m]) + rate(node_disk_written_bytes_total{instance=" + label + "}[5m]))",
	}
	for name, query := range queries {
		if value, ok := c.promValue(ctx, query); ok {
			if name == "io" {
				out[name] = strconv.FormatFloat(value/1048576, 'f', 1, 64) + " MiB/s"
			} else {
				out[name] = strconv.FormatFloat(value, 'f', 1, 64) + "%"
			}
		}
	}
	return out
}

func (c *Controller) promValue(ctx context.Context, query string) (float64, bool) {
	u, err := url.Parse(c.metricsURL() + "/api/v1/query")
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return 0, false
	}
	q := u.Query()
	q.Set("query", query)
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return 0, false
	}
	res, err := c.client.Do(req)
	if err != nil {
		return 0, false
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return 0, false
	}
	var body struct {
		Data struct {
			Result []struct {
				Value []interface{} `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&body) != nil || len(body.Data.Result) == 0 || len(body.Data.Result[0].Value) < 2 {
		return 0, false
	}
	v, err := strconv.ParseFloat(toString(body.Data.Result[0].Value[1]), 64)
	return v, err == nil
}

func toString(v interface{}) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func tail(path string, n int64) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return "", err
	}
	truncated := st.Size() > n
	if truncated {
		if _, err := f.Seek(-n, io.SeekEnd); err != nil {
			return "", err
		}
	}
	b, err := io.ReadAll(io.LimitReader(f, n))
	if truncated {
		// A byte-based tail can start in the middle of a very long SQL log
		// entry. Drop that fragment so the UI starts at a complete event.
		if lineEnd := bytes.IndexByte(b, '\n'); lineEnd >= 0 {
			b = b[lineEnd+1:]
		}
	}
	return string(b), err
}

func validateEngine(engine string) error {
	if engine != "mysql" && engine != "postgres" && engine != "oracle" && engine != "mssql" && engine != "tidb" {
		return errors.New("unsupported source engine")
	}
	return nil
}
