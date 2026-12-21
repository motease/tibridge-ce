// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// A merged table belongs to Objects. This private receipt retains only
// the worker's historical counters and its replay boundary, never a PID.
type mergedTable struct {
	ID       string
	Source   string
	Target   string
	OID      uint32
	End      uint64
	Written  objectWriteCounts
	Partial  bool
	Released bool
}

var joinWorkerName = regexp.MustCompile("^add_[0-9a-f]{24}$")

func (s *store) joinRoot(id string) string { return s.path(id, "source-state/table-joins") }

func (s *store) attachLiveJoin(t Task, cmd *exec.Cmd) error {
	// Never inherit another process's join scope.
	env := cmd.Env[:0]
	for _, kv := range cmd.Env {
		if !strings.HasPrefix(kv, "TIBRIDGE_PG_JOIN_") && !strings.HasPrefix(kv, "TIBRIDGE_JOIN_") {
			env = append(env, kv)
		}
	}
	cmd.Env = env
	prefix := "TIBRIDGE_JOIN_"
	switch t.Engine {
	case "postgres":
		prefix = "TIBRIDGE_PG_JOIN_"
	case "mysql", "mssql", "oracle", "tidb":
	default:
		return nil
	}
	if t.PGOrderedCommit || t.FullSyncOnly || taskSnapshotOnly(t) || taskWatermark(t) || t.Datafile != nil || s.hot {
		return nil
	}
	id := t.ID
	if t.parentID != "" {
		parent, ok := s.get(t.parentID)
		if !ok || !hasTableStream(parent) || !joinWorkerName.MatchString(t.ID) || len(t.Objects) != 1 || parent.Engine != t.Engine || parent.Source != t.Source || parent.Target != t.Target || targetEngine(parent) != targetEngine(t) || !compatibleJoinMode(parent, t) || parent.PGOrderedCommit {
			return nil
		}
		id = t.parentID
	}
	root := s.joinRoot(id)
	if err := os.MkdirAll(root, 0700); err != nil {
		return err
	}
	if t.parentID == "" {
		for _, m := range t.merged {
			if _, err := os.Stat(filepath.Join(root, m.ID, "joined")); err != nil {
				return fmt.Errorf("缺少已合并表 %s 的交接记录: %w", m.Source, err)
			}
		}
	}
	cmd.Env = append(cmd.Env, prefix+"ROOT="+root)
	if t.parentID != "" {
		if t.Engine == "tidb" {
			for _, name := range []string{"native.claim", "native.ready", "native.failed"} {
				if err := os.Remove(filepath.Join(root, t.ID, name)); err != nil && !os.IsNotExist(err) {
					return err
				}
			}
		}
		cmd.Env = append(cmd.Env, prefix+"WORKER="+t.ID)
	}
	return nil
}

// Managed DDL covers only the original tables. The engine validates
// the pre-existing destination of each new table before claiming it.
func compatibleJoinMode(parent, worker Task) bool {
	p, w := targetTableMode(parent), targetTableMode(worker)
	return p == w || p == TargetTableModeManaged && w == TargetTableModeExisting
}

// Preserve the fixed-SCN mapping digest. The engine restores joined
// routes from durable receipts when it reopens the pipeline.
func captureMapping(t Task, kind string) ([]byte, error) {
	if t.Engine == "oracle" && kind == "table" && len(t.merged) > 0 {
		joined := make(map[string]bool)
		for _, m := range t.merged {
			joined[m.Source] = true
		}
		objects := make([]Object, 0, len(t.Objects))
		for _, obj := range t.Objects {
			if !joined[obj.Source] {
				objects = append(objects, obj)
			}
		}
		t.Objects = objects
	}
	return mapping(t, kind)
}

func hasTableStream(task Task) bool {
	for _, o := range task.Objects {
		if o.Kind == "table" {
			return true
		}
	}
	return false
}

func (s *store) hasJoined(worker Task) bool {
	if worker.Engine == "tidb" || worker.parentID == "" || !joinWorkerName.MatchString(worker.ID) {
		return false
	}
	_, err := os.Stat(filepath.Join(s.joinRoot(worker.parentID), worker.ID, "joined"))
	return err == nil
}

// Commit the expanded mapping and counter offsets together, then retire
// the hidden task. Replaying after either disk operation is idempotent.
func (c *Controller) finishJoin(worker Task) error {
	if len(worker.Objects) != 1 || !c.store.hasJoined(worker) {
		return fmt.Errorf("missing handoff receipt")
	}
	o := worker.Objects[0]
	var receipt struct {
		Engine   string
		Position struct {
			File   string
			Offset uint64
		}
		Instance string
		Rule     Object
		End      uint64
		OID      uint32
	}
	dir := filepath.Join(c.store.joinRoot(worker.parentID), worker.ID)
	raw, err := os.ReadFile(filepath.Join(dir, "joined"))
	if err != nil {
		return err
	}
	if json.Unmarshal(raw, &receipt) != nil || receipt.End == 0 || (worker.Engine == "postgres" && receipt.OID == 0) || (worker.Engine != "postgres" && (receipt.Engine != worker.Engine || receipt.Position.File == "" || receipt.Instance == "")) || receipt.Rule.Source != o.Source || receipt.Rule.TargetSchema != o.TargetSchema || receipt.Rule.TargetTable != o.TargetTable {
		return fmt.Errorf("invalid handoff record for %s", worker.ID)
	}
	stats := c.taskLogStatistics(worker)
	full, reported := stats.snapshotWritten["table"]
	m := mergedTable{Released: worker.Engine != "postgres", ID: worker.ID, Source: o.Source, Target: o.TargetSchema + "." + o.TargetTable, OID: receipt.OID, End: receipt.End, Written: objectWriteCounts{Snapshot: full, Change: stats.incrementalRows["table"]}, Partial: !reported || stats.partialWrites["table"]}
	if err := c.store.commitJoin(worker, m, dir); err != nil {
		return err
	}
	c.invalidateTaskStatistics(worker.ID)
	c.invalidateTaskStatistics(worker.parentID)
	log.Printf("task %s: %s joined the existing %s stream at %d", worker.parentID, o.Source, worker.Engine, receipt.End)
	return nil
}

func (s *store) commitJoin(worker Task, m mergedTable, dir string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	parent := s.tasks[worker.parentID]
	if parent == nil {
		return os.ErrNotExist
	}
	already := false
	for _, item := range parent.merged {
		if item.ID == m.ID {
			if item.Source != m.Source || item.Target != m.Target || item.End != m.End || item.OID != m.OID {
				return fmt.Errorf("conflicting table handoff receipt")
			}
			already = true
		}
	}
	if !already {
		for _, o := range parent.Objects {
			if strings.EqualFold(o.Source, m.Source) {
				return fmt.Errorf("table %s already belongs to parent", m.Source)
			}
		}
		next := *parent
		originalCompareScope(&next)
		next.Objects = append(cloneObjects(parent.Objects), worker.Objects[0])
		if targetTableMode(*parent) == TargetTableModeManaged {
			next.existingTargets = append(append([]string(nil), parent.existingTargets...), m.Target)
		}
		next.merged = append(append([]mergedTable(nil), parent.merged...), m)
		if err := s.saveLocked(&next); err != nil {
			return err
		}
		*parent = next
	}
	// Never leave a discoverable task.json behind after retiring a worker.
	// The receipt is needed for crash recovery only until the move is durable.
	if err := syncJoinPaths(s.path(parent.ID, "task.json"), s.path(parent.ID, "")); err != nil {
		return err
	}
	if s.tasks[worker.ID] == nil {
		return nil
	}
	retired := filepath.Join(dir, "retired")
	for _, name := range []string{"source.pwd", "target.pwd"} {
		if err := os.Remove(s.path(worker.ID, name)); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove joined worker credentials: %w", err)
		}
	}
	if err := syncJoinPaths(s.path(worker.ID, "")); err != nil {
		return err
	}
	if err := os.Rename(s.path(worker.ID, ""), retired); err != nil {
		return fmt.Errorf("retire joined worker: %w", err)
	}
	if err := syncJoinPaths(dir, s.dir); err != nil {
		return err
	}
	delete(s.tasks, worker.ID)
	// Both names are outside the active task directory. A prior history
	// must never prevent retirement or be overwritten.
	if err := os.Rename(retired, filepath.Join(dir, "history")); err != nil {
		log.Printf("task %s: kept joined worker logs in %s: %v", parent.ID, retired, err)
	}
	return nil
}

func syncJoinPaths(paths ...string) error {
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		err = f.Sync()
		f.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *Controller) recoverJoins() error {
	var failures []error
	// Complete every independent handoff before quarantining failed groups.
	// Do not persist the quarantine over the original restart intent.
	blocked := map[string]string{}
	for _, w := range c.store.list() {
		if w.Engine == "tidb" || w.parentID == "" || !joinWorkerName.MatchString(w.ID) {
			continue
		}
		_, err := os.Stat(filepath.Join(c.store.joinRoot(w.parentID), w.ID, "joined"))
		if os.IsNotExist(err) {
			continue
		}
		if err == nil {
			err = c.finishJoin(w)
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("%s/%s: %w", w.parentID, w.ID, err))
			message := "新增表交接记录异常，请修复后重新加载任务"
			if len(w.Objects) == 1 {
				message = w.Objects[0].Source + " " + message
			}
			blocked[w.parentID], blocked[w.ID] = message, message
		}
	}
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	for id, message := range blocked {
		if task := c.store.tasks[id]; task != nil {
			task.joinRecoveryError = message
			task.State, task.AutoResume, task.NextRestartAt, task.Error = "failed", false, "", message
		}
	}
	return errors.Join(failures...)
}

func addMergedCounters(t Task, stats *taskLogStats) {
	for _, m := range t.merged {
		stats.fullRows[canonicalObjectName(t, m.Source)] = m.Written.Snapshot
		stats.snapshotWritten["table"] += m.Written.Snapshot
		stats.incrementalRows["table"] += m.Written.Change
		if m.Partial {
			stats.partialWrites["table"] = true
		}
		report := stats.objectWrites["table"]
		if report.counts == nil {
			report.counts = map[string]objectWriteCounts{}
			report.partial = true
		}
		count := report.counts[m.Target]
		count.Snapshot += m.Written.Snapshot
		count.Change += m.Written.Change
		report.counts[m.Target] = count
		stats.objectWrites["table"] = report
	}
}

// Only retire generated worker slots, never the parent or an externally
// named slot. A failed cleanup is retried without touching the live reader.
func (c *Controller) releaseJoinResources(ctx context.Context, t Task, m mergedTable) error {
	if !joinWorkerName.MatchString(m.ID) || m.OID == 0 || t.Engine != "postgres" {
		return fmt.Errorf("unexpected table worker identity")
	}
	pw, err := os.ReadFile(c.store.path(t.ID, "source.pwd"))
	if err != nil {
		return err
	}
	source := t.Source
	source.Password = string(pw)
	db, err := openPostgresDB(ctx, source)
	if err != nil {
		return err
	}
	defer db.Close()
	name := "ticdc_" + m.ID + "_table"
	var unsafe bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS (
 SELECT 1 FROM pg_replication_slots WHERE slot_name=$1 AND (active OR database IS DISTINCT FROM current_database() OR plugin IS DISTINCT FROM 'pgoutput')
 UNION ALL
 SELECT 1 FROM pg_publication p WHERE p.pubname=$1 AND (p.puballtables
 OR (SELECT count(*) FROM pg_publication_rel WHERE prpubid=p.oid)<>1
 OR NOT EXISTS (SELECT 1 FROM pg_publication_rel WHERE prpubid=p.oid AND prrelid=$2::oid)))`, name, int64(m.OID)).Scan(&unsafe); err != nil {
		return err
	}
	if unsafe {
		return fmt.Errorf("worker slot still active or publication identity changed")
	}
	if _, err := db.ExecContext(ctx, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1 AND database=current_database() AND plugin='pgoutput' AND NOT active", name); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, "DROP PUBLICATION IF EXISTS "+name); err != nil {
		return err
	}
	return c.store.update(t.ID, func(task *Task) error {
		task.merged = append([]mergedTable(nil), task.merged...)
		for i := range task.merged {
			if task.merged[i].ID == m.ID {
				task.merged[i].Released = true
			}
		}
		return nil
	})
}

func (c *Controller) cleanupMerged(t Task) error {
	for _, m := range t.merged {
		if worker, ok := c.store.get(m.ID); ok && worker.parentID == t.ID {
			return fmt.Errorf("新增表 %s 尚未完成交接，无法清理交接记录", m.Source)
		}
		if !m.Released {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			err := c.releaseJoinResources(ctx, t, m)
			cancel()
			if err != nil {
				return fmt.Errorf("清理新增表临时复制资源失败: %w", err)
			}
		}
	}
	return nil
}

func (c *Controller) scheduleJoinCleanup(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for _, task := range c.store.list() {
			for _, m := range task.merged {
				if m.Released {
					continue
				}
				work, cancel := context.WithTimeout(ctx, 4*time.Second)
				err := c.releaseJoinResources(work, task, m)
				cancel()
				if err != nil && ctx.Err() == nil {
					log.Printf("task %s: retrying temporary PostgreSQL slot cleanup: %v", task.ID, err)
				}
			}
		}
	}
}
