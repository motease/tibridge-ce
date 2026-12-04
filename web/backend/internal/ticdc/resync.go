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
	"sort"
	"strings"
	"time"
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
}

func (c *Controller) PrepareResync(id string) (ResyncPlan, error) {
	task, err := c.runner.resyncCandidate(id)
	if err != nil {
		return ResyncPlan{}, err
	}
	token, err := randomResyncToken()
	if err != nil {
		return ResyncPlan{}, err
	}
	now := time.Now()
	if c.resyncNow != nil {
		now = c.resyncNow()
	}
	challenge := resyncChallenge{TaskID: id, TaskName: task.Name, Fingerprint: resyncFingerprint(task), ExpiresAt: now.Add(resyncChallengeTTL)}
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
	return ResyncPlan{
		Challenge: token, ExpiresAt: challenge.ExpiresAt.UTC().Format(time.RFC3339), TaskID: id,
		TaskName: task.Name, TargetAddress: task.Target.Address, TargetObjects: resyncTargetObjects(task),
		ConfirmationText: task.Name, ResetAction: resyncResetAction(task),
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

	task, ok := c.store.get(id)
	if !ok {
		return os.ErrNotExist
	}
	if resyncFingerprint(task) != challenge.Fingerprint {
		return errors.New("任务配置或状态已变化，请重新确认")
	}
	reset := c.resyncReset
	if reset == nil {
		reset = c.resetTargetForFullSync
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if err := c.runner.fullResync(ctx, id, reset); err != nil {
		return err
	}
	c.invalidateTaskStatistics(id)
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
		ID              string
		Name            string
		State           string
		Target          Endpoint
		Objects         []Object
		TargetTableMode string
		TargetTableDDL  string
	}{task.ID, task.Name, task.State, task.Target, task.Objects, task.TargetTableMode, task.TargetTableDDL})
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func resyncTargetObjects(task Task) []string {
	seen := make(map[string]string)
	for _, object := range task.Objects {
		name := object.TargetSchema + "." + object.TargetTable
		seen[strings.ToLower(name)] = name
	}
	out := make([]string, 0, len(seen))
	for _, name := range seen {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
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

func (c *Controller) resetTargetForFullSync(ctx context.Context, task Task) error {
	if err := c.updateResyncProgress(task.ID, "connecting", "正在连接目标库，准备重新全量", 0, len(resyncTargetObjects(task))); err != nil {
		return err
	}
	if nativeTiDBTask(task) {
		if err := deleteTiDBFeed(ctx, task, c.store.path(task.ID, "tidb-native.json")); err != nil {
			return err
		}
		if err := os.Remove(c.store.path(task.ID, "tidb-native.json")); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	password, err := os.ReadFile(c.store.path(task.ID, "target.pwd"))
	if err != nil {
		return err
	}
	target := task.Target
	target.Password = string(password)
	// Target DDL can wait on TiDB schema synchronization. Use the bounded
	// resync budget rather than the 10-second catalog socket timeout: a DDL
	// may otherwise succeed on TiDB after the client has already given up.
	db, err := openDBWithReadTimeout(ctx, "tidb", target, 10*time.Minute)
	if err != nil {
		return fmt.Errorf("连接 TiDB 失败: %w", err)
	}
	defer db.Close()
	if targetTableMode(task) == TargetTableModeExisting {
		if _, err := db.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS = 0"); err != nil {
			return fmt.Errorf("关闭目标表外键检查失败: %w", err)
		}
	}
	targets := resyncTargetObjects(task)
	for index, name := range targets {
		schema, table, ok := strings.Cut(name, ".")
		if !ok || !validRelationName("tidb", schema) || !validRelationName("tidb", table) {
			return fmt.Errorf("无效目标表: %s", name)
		}
		target := targetTableSQL(task, schema, table)
		statement := "DROP TABLE IF EXISTS " + target
		if targetTableMode(task) == TargetTableModeExisting {
			statement = "TRUNCATE TABLE " + target
		}
		if err := c.updateResyncProgress(task.ID, "targets", "正在准备目标表 "+name+"；"+resyncResetAction(task), index, len(targets)); err != nil {
			return err
		}
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("清理目标表 %s 失败: %w", name, err)
		}
	}
	if err := c.updateResyncProgress(task.ID, "checkpoints", "目标表已准备，正在清理旧断点和读取策略", len(targets), len(targets)); err != nil {
		return err
	}
	if err := deleteTaskCheckpoints(ctx, db, task); err != nil {
		return err
	}
	return nil
}

func deleteTaskCheckpoints(ctx context.Context, db *sql.DB, task Task) error {
	if nativeTiDBTask(task) {
		return nil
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
	return nil
}

// missingStateTable reports whether an error is that a state table of the
// engine does not exist, which an engine that never wrote it leaves.
func missingStateTable(err error) bool {
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "1146") || strings.Contains(message, "doesn't exist")
}

func (r *runner) resyncCandidate(id string) (Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	task, ok := r.store.get(id)
	if !ok {
		return Task{}, os.ErrNotExist
	}
	if err := validateEditionTask(task); err != nil {
		return Task{}, err
	}
	if targetEngine(task) != "tidb" {
		return Task{}, errPrecreatedTargetDDL
	}
	if task.State != "paused" && task.State != "stopped" && task.State != "failed" && task.State != "completed" {
		return Task{}, errors.New("请先暂停或停止同步任务，或等待故障任务退出，再重新全量同步")
	}
	if len(r.processes[id]) > 0 || r.preflight[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] {
		return Task{}, errors.New("任务仍有后台操作，请稍后再试")
	}
	return task, nil
}

func (r *runner) fullResync(ctx context.Context, id string, reset func(context.Context, Task) error) error {
	r.mu.Lock()
	task, ok := r.store.get(id)
	if !ok {
		r.mu.Unlock()
		return os.ErrNotExist
	}
	if err := validateEditionTask(task); err != nil {
		r.mu.Unlock()
		return err
	}
	if targetEngine(task) != "tidb" {
		r.mu.Unlock()
		return errPrecreatedTargetDDL
	}
	if task.State != "paused" && task.State != "stopped" && task.State != "failed" && task.State != "completed" {
		r.mu.Unlock()
		return errors.New("请先暂停或停止同步任务，或等待故障任务退出，再重新全量同步")
	}
	if len(r.processes[id]) > 0 || r.preflight[id] || r.restarting[id] || r.comparing[id] || r.resyncing[id] {
		r.mu.Unlock()
		return errors.New("任务仍有后台操作，请稍后再试")
	}
	if err := r.requireNoResidualProcesses(task); err != nil {
		r.mu.Unlock()
		return err
	}
	if hasExchangeType(task) {
		if checks := exchangeBinaryChecks(ctx, r.cdc, task); !allChecksPass(checks) {
			r.mu.Unlock()
			return fmt.Errorf("软删除引擎能力检查失败，未清理目标或检查点: %s", checks[0].Detail)
		}
	}
	if err := r.requireTargetAvailable(task); err != nil {
		r.mu.Unlock()
		return err
	}
	previousState := task.State
	r.resyncing[id] = true
	if err := r.store.update(id, func(current *Task) error {
		current.State, current.Error, current.AutoResume = "resetting", "", false
		current.ResyncPending = true
		current.SCNSync = nil
		now := time.Now().UTC().Format(time.RFC3339)
		current.ResyncProgress = &ResyncProgress{Stage: "local", Detail: "正在清理旧的本地基线状态", Total: len(resyncTargetObjects(task)), StartedAt: now, UpdatedAt: now}
		if hasExchangeType(task) {
			current.ExchangeTypeResnapshot = true
		}
		current.PID, current.PIDs, current.NextRestartAt = 0, nil, ""
		return nil
	}); err != nil {
		delete(r.resyncing, id)
		r.mu.Unlock()
		return err
	}
	r.mu.Unlock()

	// This durable reset intent blocks normal/automatic starts if cleanup or
	// target reset is interrupted. Discard local baselines before target DDL.
	resetErr := r.clearSourceState(task)
	if resetErr == nil {
		resetErr = reset(ctx, task)
	}
	if resetErr == nil {
		for _, kind := range kinds(task) {
			// Remove prior isolation ledgers even when the current task no
			// longer uses isolation. They belong to the retired snapshot.
			for _, suffix := range []string{"-objects.json", "-object-retries.json"} {
				if err := os.Remove(r.store.path(id, kind+suffix)); err != nil && !os.IsNotExist(err) {
					resetErr = err
					break
				}
			}
			if resetErr != nil {
				break
			}
			_ = os.Remove(r.store.path(id, kind+"-write-counters.json"))
			if err := os.WriteFile(r.store.path(id, kind+".log"), nil, 0600); err != nil {
				resetErr = err
				break
			}
			if err := os.RemoveAll(r.store.path(id, "diff-"+kind)); err != nil {
				resetErr = err
				break
			}
		}
	}
	r.mu.Lock()
	delete(r.resyncing, id)
	state := "stopped"
	message := ""
	if resetErr != nil {
		state, message = previousState, "重新全量同步准备失败: "+resetErr.Error()
	}
	updateErr := r.store.update(id, func(current *Task) error {
		current.State, current.Error, current.AutoResume = state, message, false
		current.Compare, current.CompareStartedAt, current.LastComparedAt = "", "", ""
		current.LastCompareTrigger, current.NextCompareAt = "", ""
		current.CompareObjects, current.LastCompareObjects = nil, nil
		if resetErr == nil {
			current.ResyncPending = false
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
	r.mu.Unlock()
	if resetErr != nil {
		return resetErr
	}
	if updateErr != nil {
		return updateErr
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
