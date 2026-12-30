// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"strings"
)

// A new table starts with a private snapshot and checkpoint. It remains
// here until a durable handoff to the original reader has completed.
type AddedTable struct {
	Object     Object `json:"object"`
	State      string `json:"state"`
	Error      string `json:"error,omitempty"`
	Phase      string `json:"phase,omitempty"`
	RowsRead   int64  `json:"rows_read,omitempty"`
	CanDiscard bool   `json:"can_discard,omitempty"`
}

func canAddTable(t Task) bool {
	return t.parentID == "" && t.Incremental == nil && t.ReverseOf == "" && t.State == "running" && !t.FullSyncOnly &&
		(t.CaptureMode == "" || t.CaptureMode == CaptureModeLog) &&
		t.Datafile == nil && !t.BaselinePending && !t.ResyncPending &&
		t.SCNSync == nil && len(t.Objects) > 0
}

// list snapshots both halves under the same lock as commitJoin. Reading
// the parent separately can lose the table if a handoff commits in between.
func (s *store) groupSnapshot(id string) (Task, []Task, bool) {
	var parent Task
	var workers []Task
	for _, t := range s.list() {
		if t.ID == id {
			parent = t
		} else if t.parentID == id && id != "" {
			workers = append(workers, t)
		}
	}
	return parent, workers, parent.ID != ""
}

func (s *store) tableWorkers(id string) []Task {
	_, workers, _ := s.groupSnapshot(id)
	return workers
}

// Logical operations use a copy so the running worker's mapping never
// changes. The caller must keep the original tasks for checkpoint actions.
func withTableWorkers(parent Task, workers []Task) Task {
	if len(workers) == 0 {
		return parent
	}
	objects := cloneObjects(parent.Objects)
	for _, w := range workers {
		objects = append(objects, cloneObjects(w.Objects)...)
	}
	parent.Objects = objects
	return parent
}

// Legacy "all" referred to the original mapping. Grouped comparisons always
// record explicit references so later additions cannot expand a repair.
func originalCompareScope(t *Task) {
	if t.LastCompareObjects == nil && (t.LastComparedAt != "" || t.Compare == "different" || t.Compare == "repaired") {
		t.LastCompareObjects = compareObjectRefs(t.Objects)
	}
	if t.CompareObjects == nil && (t.Compare == "running" || t.Compare == "repairing") {
		t.CompareObjects = compareObjectRefs(t.Objects)
	}
}

// Keep workers visible to the scheduler, ownership checks and cleanup,
// but present a single logical task in lists, counts and selectors.
func (s *store) visibleTasks() []Task {
	all := s.list()
	byParent := make(map[string][]AddedTable)
	for _, t := range all {
		if t.parentID != "" && len(t.Objects) == 1 {
			o := t.Objects[0]
			byParent[t.parentID] = append(byParent[t.parentID], AddedTable{
				Object: Object{Source: o.Source, Kind: o.Kind, TargetSchema: o.TargetSchema, TargetTable: o.TargetTable}, State: t.State,
			})
		}
	}
	out := all[:0]
	for _, t := range all {
		if t.parentID == "" {
			t.CanAddTable = canAddTable(t)
			t.AddedTables = byParent[t.ID]
			if len(t.AddedTables) > 0 {
				originalCompareScope(&t)
			}
			out = append(out, t)
		}
	}
	return out
}

func addedTableFailed(t Task) bool {
	for _, table := range t.AddedTables {
		if table.State == "failed" || table.State == "interrupted" {
			return true
		}
	}
	return false
}

func (c *Controller) tableStatus(t Task) AddedTable {
	status := AddedTable{State: t.State, Error: c.redactTaskSecrets(t.ID, t.Error)}
	if len(t.Objects) == 1 {
		status.Object = t.Objects[0]
	}
	if t.State == "running" {
		log, _ := tail(c.store.path(t.ID, "table.log"), 50000)
		status.Phase, status.RowsRead = addedTableProgress(t, latestTiCDCRun(log))
	}
	status.CanDiscard = t.State == "failed" && t.FirstStartedAt == "" && t.LastStartedAt == ""
	return status
}

// A consistent snapshot may already have a live WAL/binlog reader buffering
// changes. A connected reader alone does not mean the snapshot is durable.
func addedTableProgress(t Task, log string) (string, int64) {
	p, ok := latestSyncProgress(normalizedSyncLogLines(log))
	if !ok || p.CaptureStopped {
		return "", 0
	}
	if p.SnapshotComplete || strings.Contains(log, "snapshot checkpoint persisted") ||
		p.TotalChangeRowsWritten != nil && *p.TotalChangeRowsWritten > 0 ||
		p.WrittenChangeRows != nil && *p.WrittenChangeRows > 0 {
		return "incremental", 0
	}
	if p.Phase == "snapshot" || p.Phase == "snapshot_preparing" || strings.HasPrefix(p.CheckpointPosition, "snapshot") ||
		strings.Contains(log, "[resumePosition=snapshot") && !snapshotWritesComplete(t, "table", log) && p.CheckpointPosition == "" {
		return "snapshot", p.RowsRead
	}
	if p.IncrementalReady || p.Phase == "incremental" || p.Phase == "writing" && p.CheckpointPosition != "" {
		return "incremental", 0
	}
	return "", 0
}

// Serialize manual operations per logical task, without holding runner.mu
// over DB access or blocking unrelated tasks during a long preflight.
func (c *Controller) groupOperation(id string, fn func(Task, []Task) error) error {
	if _, busy := c.groupOperations.LoadOrStore(id, true); busy {
		return errors.New("任务正在执行启停或加表操作，请稍后重试")
	}
	defer c.groupOperations.Delete(id)
	parent, workers, ok := c.store.groupSnapshot(id)
	if !ok || parent.parentID != "" {
		return os.ErrNotExist
	}
	return fn(parent, workers)
}

func (c *Controller) Start(id string) error {
	return c.groupOperation(id, func(parent Task, workers []Task) error {
		if err := c.startOne(id); err != nil {
			return err
		}
		return c.resumeTableWorkers(workers)
	})
}

func (c *Controller) resumeTableWorkers(workers []Task) error {
	var failures []error
	for _, w := range workers {
		if w.State == "running" || w.State == "starting" {
			continue
		}
		if err := c.startTableWorker(w); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", w.Name, err))
		}
	}
	return errors.Join(failures...)
}

func (c *Controller) Stop(id string) error  { return c.stopGroup(id, false) }
func (c *Controller) Pause(id string) error { return c.stopGroup(id, true) }

func (c *Controller) stopGroup(id string, pause bool) error {
	return c.groupOperation(id, func(_ Task, _ []Task) error {
		var err error
		if pause {
			err = c.pauseOne(id)
		} else {
			err = c.runner.stop(id)
		}
		if err != nil {
			return err
		}
		// Refresh after the parent transition so a restart cannot race past it.
		workers := c.store.tableWorkers(id)
		return stopTableWorkers(workers, func(w Task) error {
			switch w.State {
			case "stopped", "paused":
				return nil
			case "failed", "interrupted":
				// A local monitor failure says nothing about the remote writer.
				// Cancel automatic restarts even if TiCDC is unreachable.
				if err := c.store.update(w.ID, func(t *Task) error {
					t.AutoResume, t.NextRestartAt = false, ""
					return nil
				}); err != nil {
					return err
				}
				if !nativeTiDBTask(w) {
					return nil
				}
			}
			return c.runner.stopAs(w.ID, pause)
		})
	})
}

func (c *Controller) Delete(id string) error {
	return c.groupOperation(id, func(parent Task, workers []Task) error {
		if len(workers) > 0 || len(parent.merged) > 0 {
			if err := c.runner.checkGroupDeletion(append(workers, parent)); err != nil {
				return err
			}
			if err := c.cleanupMerged(parent); err != nil {
				return err
			}
			for _, w := range workers {
				if err := c.deleteOne(w.ID); err != nil {
					return err
				}
			}
		}
		return c.deleteOne(id)
	})
}

func (r *runner) checkGroupDeletion(tasks []Task) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, task := range tasks {
		id := task.ID
		if len(r.processes[id]) > 0 || r.preflight[id] || r.restarting[id] || r.resyncing[id] || r.comparing[id] ||
			task.State == "running" || task.State == "starting" || task.State == "stopping" || task.State == "pausing" || task.AutoResume {
			return errors.New("请先停止任务和新增表并等待后台操作完成")
		}
		if err := r.requireNoResidualProcesses(task); err != nil {
			return err
		}
	}
	return nil
}

func (c *Controller) newTableWorker(parent Task, workers []Task, object Object) (Task, error) {
	if !canAddTable(parent) || c.store.hot {
		return Task{}, errors.New("仅运行中的在线日志增量任务支持动态加表")
	}
	if object.Kind != "table" {
		return Task{}, errors.New("仅支持新增普通表")
	}
	check := withTableWorkers(parent, workers)
	for _, o := range check.Objects {
		if strings.EqualFold(o.Source, object.Source) {
			return Task{}, fmt.Errorf("源表 %s 已在任务中", object.Source)
		}
		if strings.EqualFold(o.TargetSchema, object.TargetSchema) && strings.EqualFold(o.TargetTable, object.TargetTable) {
			return Task{}, errors.New("目标表已在任务中使用")
		}
	}
	check.Objects = append(check.Objects[:len(check.Objects):len(check.Objects)], object)
	if targetEndpointKey(parent.Source) == targetEndpointKey(parent.Target) && len(sourceTargetOverlaps(check)) > 0 &&
		(parent.Engine != "postgres" && parent.Engine != "mssql" || strings.EqualFold(parent.Source.Database, parent.Target.Database)) {
		return Task{}, errors.New("新增映射与同库同步对象重叠")
	}
	if strings.EqualFold(object.TargetSchema, targetCheckpointSchema(parent)) && (strings.HasPrefix(strings.ToLower(object.TargetTable), "external_source_") || strings.EqualFold(object.TargetTable, "es_snapshot_progress")) {
		return Task{}, errors.New("不能写入内部同步状态表")
	}
	// Use an allowlist. In particular, do not copy PIDs, checkpoints, custom
	// DDL, profiling ports, scheduled repairs or any baseline import state.
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return Task{}, err
	}
	w := Task{
		ID: fmt.Sprintf("add_%x", nonce), parentID: parent.ID, Name: parent.Name + " / " + object.Source,
		Source: parent.Source, Target: parent.Target, Engine: parent.Engine, TargetEngine: parent.TargetEngine,
		SourceDataSourceID: parent.SourceDataSourceID, TargetDataSourceID: parent.TargetDataSourceID,
		Objects: []Object{object}, TestOnly: parent.TestOnly, TargetTableMode: targetTableMode(parent),
		SnapshotConcurrency: 1, SnapshotSpeed: parent.SnapshotSpeed, ExactNumbers: parent.ExactNumbers,
		ErrorStuckMinutes: parent.ErrorStuckMinutes, PreflightTimeoutMin: parent.PreflightTimeoutMin,
		MySQLFailoverServerUUIDs: parent.MySQLFailoverServerUUIDs, PGOrderedCommit: parent.PGOrderedCommit,
		MSSQLAddedColumns: parent.MSSQLAddedColumns, MSSQLRetireOwnedCDC: parent.MSSQLRetireOwnedCDC,
		LogMinerDuty: parent.LogMinerDuty, LogMinerMaxDelaySec: parent.LogMinerMaxDelaySec,
		LogMinerLagSec: parent.LogMinerLagSec, LogMinerContinuous: parent.LogMinerContinuous,
		OracleFlashback: parent.OracleFlashback, OracleReadTimeoutMin: parent.OracleReadTimeoutMin,
		OracleQueryTimeoutMin: parent.OracleQueryTimeoutMin, LogMinerTxnState: parent.LogMinerTxnState,
		TiDBCDCAddress: parent.TiDBCDCAddress, TiDBPDAddress: parent.TiDBPDAddress, TiDBTimeZone: parent.TiDBTimeZone,
	}
	if w.TargetTableMode == TargetTableModeManaged {
		w.TargetTableMode = TargetTableModeExisting
	}
	for _, peer := range c.store.list() {
		if overlappingTargets(w, peer) {
			return Task{}, errors.New("目标表已被其他任务映射，请使用独立目标表")
		}
	}
	for file, endpoint := range map[string]*Endpoint{"source.pwd": &w.Source, "target.pwd": &w.Target} {
		pw, err := os.ReadFile(c.store.path(parent.ID, file))
		if err != nil {
			return Task{}, err
		}
		endpoint.Password = string(pw)
	}
	return c.store.create(w)
}

func (c *Controller) AddTable(id string, object Object) error {
	return c.groupOperation(id, func(parent Task, workers []Task) error {
		w, err := c.newTableWorker(parent, workers, object)
		if err != nil {
			return err
		}
		return c.startTableWorker(w)
	})
}

func (c *Controller) startTableWorker(w Task) error {
	if err := c.runner.start(w.ID); err != nil {
		// Admission can fail before the runner records a preflight failure.
		message := c.redactTaskSecrets(w.ID, err.Error())
		_ = c.store.update(w.ID, func(t *Task) error {
			if t.State == "stopped" {
				t.State, t.Error = "failed", message
			}
			return nil
		})
		return fmt.Errorf("新增表未启动，可在原任务中重试: %s", message)
	}
	return nil
}

func (c *Controller) ManageAddedTable(id, source string, discard bool) error {
	return c.groupOperation(id, func(parent Task, workers []Task) error {
		for _, w := range workers {
			if len(w.Objects) != 1 || w.Objects[0].Source != source {
				continue
			}
			if discard {
				if !c.tableStatus(w).CanDiscard {
					return errors.New("仅可取消从未启动的失败加表")
				}
				if err := c.deleteOne(w.ID); err != nil {
					return err
				}
				return c.store.update(parent.ID, func(task *Task) error {
					task.CompareFilters = cloneCompareFilters(task.CompareFilters)
					delete(task.CompareFilters, source)
					return nil
				})
			}
			if !canAddTable(parent) || (w.State != "failed" && w.State != "interrupted" && w.State != "stopped" && w.State != "paused") {
				return errors.New("请在原任务运行时重试未运行的新增表")
			}
			return c.startTableWorker(w)
		}
		return errors.New("未找到当前任务的新增表")
	})
}
