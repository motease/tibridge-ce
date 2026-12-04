// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// IntelligentSyncConfig is opt in. A quiet row counter is not a trigger: the
// scheduler watches the durable capture frontier, including idle heartbeats.
type IntelligentSyncConfig struct {
	Enabled             bool `json:"enabled"`
	Paused              bool `json:"paused,omitempty"`
	IntervalMinutes     int  `json:"interval_minutes"`
	LagThresholdMinutes int  `json:"lag_threshold_minutes"`
	CooldownMinutes     int  `json:"cooldown_minutes"`
}

type SCNSyncState struct {
	Compatibility  bool              `json:"compatibility,omitempty"`
	FallbackReason string            `json:"fallback_reason,omitempty"`
	ID             string            `json:"id,omitempty"`
	Mode           string            `json:"mode,omitempty"`
	PlannedMode    string            `json:"planned_mode,omitempty"`
	State          string            `json:"state,omitempty"`
	Trigger        string            `json:"trigger,omitempty"`
	Error          string            `json:"error,omitempty"`
	StartedAt      string            `json:"started_at,omitempty"`
	FinishedAt     string            `json:"finished_at,omitempty"`
	LastSuccessAt  string            `json:"last_success_at,omitempty"`
	NextCheckAt    string            `json:"next_check_at,omitempty"`
	Observed       string            `json:"observed,omitempty"`
	UnchangedSince string            `json:"unchanged_since,omitempty"`
	Lower          map[string]string `json:"lower,omitempty"`
	Upper          map[string]string `json:"upper,omitempty"`
	Baseline       map[string]string `json:"baseline,omitempty"`
	Generations    map[string]string `json:"generations,omitempty"`
	Counters       *SCNWriteCounters `json:"counters,omitempty"`
}

type IntelligentSyncReport struct {
	Baselines map[string]SnapshotBaseline `json:"baselines"`
	Config    IntelligentSyncConfig       `json:"config"`
	Status    SCNSyncState                `json:"status"`
	Eligible  bool                        `json:"eligible"`
	Reason    string                      `json:"reason,omitempty"`
	Mode      string                      `json:"mode,omitempty"`
	ModeHint  string                      `json:"mode_hint,omitempty"`
}

func intelligentConfig(t Task) IntelligentSyncConfig {
	if t.IntelligentSync != nil {
		return *t.IntelligentSync
	}
	return IntelligentSyncConfig{IntervalMinutes: 15, LagThresholdMinutes: 15, CooldownMinutes: 15}
}

func intelligentBaseline(t Task, points []Checkpoint) error {
	if t.oracleDictionaryGeneration == oracleDictionaryManaged {
		return errOracleDictionaryRecovery
	}
	if t.Engine != "oracle" {
		return errors.New("SCN 补差适用于 Oracle 源任务")
	}
	if t.Watermark != nil && (t.Watermark.SnapshotFrom != "" || t.Watermark.SnapshotTo != "") {
		for _, object := range t.Objects {
			if object.Kind == "table" && (strings.TrimSpace(object.Watermark) == "" || strings.EqualFold(object.Watermark, "auto")) {
				return fmt.Errorf("%s 的全量范围需要明确水位列，避免补差超出原同步范围", object.Source)
			}
		}
	}
	if t.Compare == "running" || t.Compare == "repairing" {
		return errors.New("任务正在校验或修复，请等待完成")
	}
	if t.BaselinePending || t.ResyncPending {
		return errors.New("首次全量或重新全量尚未完成，不能触发 SCN 补差")
	}
	if t.State == "starting" || t.State == "resetting" || t.State == "pausing" || t.State == "stopping" || t.LastStartedAt == "" {
		return errors.New("首次全量尚未完成，不能触发 SCN 补差")
	}
	for _, kind := range kinds(t) {
		found := false
		for _, p := range points {
			if p.Kind != kind {
				continue
			}
			if p.CommitSeq == 0 || (p.PositionFile != "wm" && p.PositionFile != "scn") {
				return fmt.Errorf("%s 首次全量尚未全部完成，不能触发 SCN 补差", kind)
			}
			found = true
		}
		if !found {
			return fmt.Errorf("%s 首次全量尚未完成或无法确认完成检查点，不能触发 SCN 补差", kind)
		}
	}
	if len(kinds(t)) == 0 {
		return errors.New("任务没有同步对象")
	}
	// A completed snapshot can be scanned independently. Native tasks retain
	// their owner protocol and its open-transaction restart floor.
	if taskSnapshotOnly(t) && t.State == "running" {
		return errors.New("首次全量进程尚未退出，不能触发 SCN 补差")
	}
	if !taskSnapshotOnly(t) && t.State != "running" && !scnResultPolling(t) && t.State != "completed" && t.State != "paused" && t.State != "stopped" && t.State != "failed" && t.State != "interrupted" {
		return errors.New("任务状态尚不能执行 SCN 补差")
	}
	return nil
}

func (r *runner) intelligentPoints(ctx context.Context, t Task) ([]Checkpoint, error) {
	password, err := os.ReadFile(r.store.path(t.ID, "target.pwd"))
	if err != nil {
		return nil, err
	}
	points, err := r.objectEditCheckpoints(ctx, t, string(password))
	if err != nil {
		return nil, err
	}
	allowed := map[string]bool{}
	for _, kind := range kinds(t) {
		allowed[kind] = true
	}
	filtered := make([]Checkpoint, 0, len(points))
	for _, point := range points {
		if allowed[point.Kind] {
			filtered = append(filtered, point)
		}
	}
	return r.validateSCNCompletionEvidence(t, filtered)
}

func (c *Controller) IntelligentSync(ctx context.Context, id string) (IntelligentSyncReport, error) {
	t, ok := c.store.get(id)
	if !ok {
		return IntelligentSyncReport{}, os.ErrNotExist
	}
	report := IntelligentSyncReport{Config: intelligentConfig(t), Mode: scnExecutionMode(t)}
	if report.Mode == "result" && !taskSnapshotOnly(t) {
		report.ModeHint = "此任务使用结果补差兼容模式：补差前暂停原增量写入，由智能同步继续按间隔更新；保留原检查点，不直接从旧检查点重放。"
	}
	if t.SCNSync != nil {
		report.Status = *t.SCNSync
		if report.Status.PlannedMode != "" {
			report.Status.Mode = report.Status.PlannedMode
		}
		report.Status.Counters = c.runner.scnWriteCounters(t)
	}
	points, err := c.runner.intelligentPoints(ctx, t)
	report.Baselines = c.runner.snapshotBaselines(t, points, err == nil)
	if err == nil {
		err = intelligentBaseline(t, points)
	}
	if err == nil && (report.Status.State == "running" || report.Status.State == "requested") {
		err = errors.New("已有 SCN 补差正在执行")
	}
	if err != nil {
		report.Reason = c.redactTaskSecrets(id, err.Error())
	} else {
		report.Eligible = true
	}
	return report, nil
}

func validateIntelligentSync(cfg IntelligentSyncConfig) error {
	if cfg.IntervalMinutes < 1 || cfg.IntervalMinutes > 10080 || cfg.LagThresholdMinutes < 1 || cfg.LagThresholdMinutes > 10080 || cfg.CooldownMinutes < 1 || cfg.CooldownMinutes > 10080 {
		return errors.New("同步间隔、落后阈值及冷却时间须为 1～10080 分钟")
	}
	return nil
}

func (c *Controller) UpdateIntelligentSync(id string, cfg IntelligentSyncConfig) error {
	if err := validateIntelligentSync(cfg); err != nil {
		return err
	}
	c.runner.mu.Lock()
	defer c.runner.mu.Unlock()
	return c.store.update(id, func(t *Task) error {
		if t.Engine != "oracle" {
			return errors.New("SCN 补差适用于 Oracle 源任务")
		}
		if err := validateEditionTask(*t); err != nil {
			return err
		}
		if cfg.Enabled && t.oracleDictionaryGeneration == oracleDictionaryManaged {
			return errOracleDictionaryRecovery
		}
		cfg.Paused = !cfg.Enabled && (cfg.Paused || intelligentConfig(*t).Enabled || intelligentConfig(*t).Paused)
		t.IntelligentSync = &cfg
		if t.SCNSync != nil {
			v := *t.SCNSync
			v.NextCheckAt = ""
			t.SCNSync = &v
		}
		return nil
	})
}

func (c *Controller) TriggerSCNSync(ctx context.Context, id string) error {
	if c.runner.hotOwner != nil && c.runner.hotOwner.maintenance() {
		return errors.New("Web 正在更新，当前轮完成后再接受新的补差请求；已保存的策略保持不变")
	}
	return c.runner.triggerSCNSync(ctx, id, "manual")
}

func (c *Controller) setCompletedSCNSchedule(id string, enabled bool) (bool, error) {
	task, ok := c.store.get(id)
	if !ok || task.Engine != "oracle" || !scnScheduleOwned(task) || task.IntelligentSync == nil && task.SCNSync == nil {
		return false, nil
	}
	cfg := intelligentConfig(task)
	cfg.Enabled, cfg.Paused = enabled, !enabled
	return true, c.UpdateIntelligentSync(id, cfg)
}

// triggerSCNSync reserves the same lifecycle/target ownership as start and fix.
func (r *runner) triggerSCNSync(ctx context.Context, id, trigger string) (retErr error) {
	if r.hotOwner != nil && r.hotOwner.maintenance() {
		return errors.New("Web 更新期间暂不开始新的补差，已保存的策略保持不变")
	}
	if r.startGuard != nil {
		if err := r.startGuard(); err != nil {
			return err
		}
	}
	r.mu.Lock()
	t, ok := r.store.get(id)
	if !ok {
		r.mu.Unlock()
		return os.ErrNotExist
	}
	if trigger == "scheduled" && !intelligentConfig(t).Enabled {
		r.mu.Unlock()
		return nil
	}
	if t.oracleDictionaryGeneration == oracleDictionaryManaged {
		r.mu.Unlock()
		return errOracleDictionaryRecovery
	}
	if err := validateEditionTask(t); err != nil {
		r.mu.Unlock()
		return err
	}
	if r.closing || r.preflight[id] || r.resyncing[id] || r.comparing[id] || r.restarting[id] || r.stopping[id] || r.pausing[id] || t.SCNSync != nil && (t.SCNSync.State == "running" || t.SCNSync.State == "requested") {
		r.mu.Unlock()
		return errors.New("任务已有后台操作或 SCN 补差，请等待完成")
	}
	if err := r.requireTargetAvailable(t); err != nil {
		r.mu.Unlock()
		return err
	}
	if r.hotOwner == nil || t.State != "running" {
		if err := r.requireNoResidualProcesses(t); err != nil {
			r.mu.Unlock()
			return err
		}
	}
	r.preflight[id] = true
	r.mu.Unlock()
	launched := false
	defer func() {
		if !launched {
			r.mu.Lock()
			delete(r.preflight, id)
			r.mu.Unlock()
		}
	}()
	points, err := r.intelligentPoints(ctx, t)
	if err != nil {
		return err
	}
	if err = intelligentBaseline(t, points); err != nil {
		return err
	}
	if trigger == "scheduled" {
		previous := SCNSyncState{}
		if t.SCNSync != nil {
			previous = cloneSCNSync(*t.SCNSync)
		}
		if !observeSCNSync(t, points, &previous, time.Now().UTC()) {
			return nil
		}
	}
	if r.scnExecutable == "" {
		if err := sourceCommandHelp(ctx, r.cdc, "oracle", "scn-sync", "writers-stopped", "completion-proof", "task-scope"); err != nil {
			return fmt.Errorf("当前引擎尚未提供 SCN 补差命令，请使用配套引擎版本: %w", err)
		}
	}
	r.snapshotBaselines(t, points, true)
	idRun, err := randomResyncToken()
	if err != nil {
		return err
	}
	idRun = idRun[:32]
	state := SCNSyncState{ID: idRun, PlannedMode: scnExecutionMode(t), State: "requested", Trigger: trigger, StartedAt: time.Now().UTC().Format(time.RFC3339), Lower: map[string]string{}, Upper: map[string]string{}, Generations: map[string]string{}}
	state.Counters = r.scnWriteCounters(t)
	if t.SCNSync != nil {
		state.Mode, state.Compatibility = t.SCNSync.Mode, t.SCNSync.Compatibility
		state.LastSuccessAt = t.SCNSync.LastSuccessAt
		state.Baseline = maps.Clone(t.SCNSync.Baseline)
	}
	for _, p := range points {
		if p.PositionFile == "scn" {
			state.Lower[p.Kind] = strconv.FormatUint(p.CommitSeq>>16, 10)
		} else {
			state.Lower[p.Kind] = "目标现有结果（历史 SCN 未记录）"
		}
	}
	if state.PlannedMode == "result" {
		for k, v := range state.Baseline {
			state.Lower[k] = v
		}
	}
	r.mu.Lock()
	current, ok := r.store.get(id)
	if !ok || current.State != t.State || r.closing || r.stopping[id] || r.pausing[id] {
		r.mu.Unlock()
		return errors.New("准入期间任务状态发生变化，请刷新重试")
	}
	err = r.store.update(id, func(t *Task) error { v := cloneSCNSync(state); t.SCNSync = &v; return nil })
	r.mu.Unlock()
	if err != nil {
		return err
	}
	launched = true
	go r.executeSCNSync(t, state)
	return nil
}

func cloneSCNSync(s SCNSyncState) SCNSyncState {
	s.Lower = maps.Clone(s.Lower)
	s.Upper = maps.Clone(s.Upper)
	s.Baseline = maps.Clone(s.Baseline)
	s.Generations = maps.Clone(s.Generations)
	s.Counters = cloneSCNWriteCounters(s.Counters)
	return s
}

func (r *runner) scnWorkerPath() string {
	if r.scnExecutable != "" {
		return r.scnExecutable
	}
	return r.cdc
}

func (r *runner) scnWorkerCommand(t Task, kind, mode, id string) *exec.Cmd {
	args := append([]string{"source", "oracle", "scn-sync", "--writers-stopped", "--mode", mode, "--request-id", id}, sourceArgs(t, r.store.path(t.ID, "source.pwd"))...)
	args = append(args, "--mapping", r.store.path(t.ID, kind+"s.json"), "--applier-name", t.ID+"_"+kind, "--source-id", "oracle:"+t.ID+":"+kind,
		"--task-scope", scnEngineTaskScope(t),
		"--state-dir", r.store.path(t.ID, "source-state"), "--result-file", r.store.path(t.ID, "scn-"+kind+"-"+id+".json"),
		"--tidb-address", t.Target.Address, "--tidb-user", t.Target.User, "--tidb-password-file", r.store.path(t.ID, "target.pwd"), "--time-zone", taskTimeZone(t),
		"--output-dir", r.store.path(t.ID, "scn-diff-"+kind), "--oracle-read-timeout", "10m")
	if mode == "full" {
		args = append(args, "--completion-proof", r.store.path(t.ID, "scn-"+kind+"-"+id+"-proof.json"))
		if len(scnRangeFilters(t, kind)) > 0 {
			args = append(args, "--compare-filters", r.store.path(t.ID, "scn-"+kind+"-"+id+"-filters.json"))
		}
	}
	return exec.Command(r.scnWorkerPath(), args...)
}

type scnWorkerResult struct {
	ID          string           `json:"id"`
	SCN         string           `json:"scn"`
	Generation  string           `json:"generation"`
	Lower       string           `json:"lower"`
	CompletedAt string           `json:"completed_at"`
	Counters    SCNWriteCounters `json:"-"`
}

func (r *runner) executeSCNSync(t Task, state SCNSyncState) {
	var runErr error
	mode := scnRunMode(state)
	if mode == "" {
		mode = scnExecutionMode(t)
	}
	// Mode identifies the established owner, not the queued plan. Retain it
	// until the engine has published a repair journal or verified result.
	state.Mode, state.Compatibility = "", false
	if t.SCNSync != nil {
		state.Mode, state.Compatibility = t.SCNSync.Mode, t.SCNSync.Compatibility
	}
	state.PlannedMode = mode
	secrets := taskSecrets(r.store, t.ID)
	nativeStarted, skipped := false, false
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.preflight, t.ID)
		if nativeStarted {
			return
		} // The engine journal, not process exit, completes native repair.
		_ = r.store.update(t.ID, func(current *Task) error {
			v := cloneSCNSync(state)
			v.PlannedMode = ""
			v.FinishedAt = time.Now().UTC().Format(time.RFC3339)
			v.State = "completed"
			if skipped {
				v.State, v.FinishedAt = "waiting", ""
			} else if runErr != nil {
				v.State = "failed"
				v.Error = RedactPublicText(runErr.Error(), secrets...)
			} else {
				v.LastSuccessAt = v.FinishedAt
				v.Baseline = maps.Clone(v.Upper)
			}
			current.SCNSync = &v
			if !skipped && mode == "result" {
				// A failed/lost receipt can still leave a durable pending or
				// completed engine result. Only that evidence changes ownership.
				r.store.restoreSCNEngineBaseline(current)
			}
			return nil
		})
	}()
	// The HTTP process only schedules. Bound independently executing children
	// across tasks, and recheck automatic admission after waiting for a slot.
	select {
	case r.scnSlots <- struct{}{}:
		defer func() { <-r.scnSlots }()
	case <-r.lifecycleContext.Done():
		runErr = r.lifecycleContext.Err()
		return
	}
	current, ok := r.store.get(t.ID)
	if !ok || current.State != t.State || intelligentConfig(current).Paused && !intelligentConfig(t).Paused {
		skipped = true
		return
	}
	if state.Trigger == "scheduled" {
		current, ok := r.store.get(t.ID)
		if !ok || !intelligentConfig(current).Enabled {
			skipped = true
			return
		}
		if !taskSnapshotOnly(t) && !scnResultPolling(t) {
			points, err := r.intelligentPoints(r.lifecycleContext, current)
			if err != nil {
				runErr = err
				return
			}
			observation := SCNSyncState{}
			if t.SCNSync != nil {
				observation = cloneSCNSync(*t.SCNSync)
			}
			if !observeSCNSync(current, points, &observation, time.Now().UTC()) {
				skipped = true
				return
			}
		}
	}
	if mode == "native" {
		if err := r.preflightRuntimeRepair(t); err != nil {
			mode, state.PlannedMode = "result", "result"
			state.FallbackReason = RedactPublicText(err.Error(), secrets...)
		}
	}
	if t.State == "running" {
		if r.hotOwner != nil {
			runErr = r.hotOwner.ownerAction(t.ID, "pause", nil)
		} else {
			runErr = r.pause(t.ID)
		}
		if runErr != nil {
			return
		}
		deadline := time.NewTimer(2 * time.Minute)
		defer deadline.Stop()
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
	waitOwner:
		for {
			select {
			case <-r.lifecycleContext.Done():
				runErr = errors.New("Web 停止，补差未执行")
				return
			case <-deadline.C:
				runErr = errors.New("原增量进程尚未完全退出，未开始补差")
				return
			case <-tick.C:
				r.mu.Lock()
				stopped := len(r.processes[t.ID]) == 0
				if r.hotOwner != nil {
					current, _ := r.store.get(t.ID)
					stopped = current.State == "paused" && r.requireNoResidualProcesses(current) == nil
				}
				r.mu.Unlock()
				if stopped {
					break waitOwner
				}
			}
		}
		points, err := r.intelligentPoints(r.lifecycleContext, t)
		if err != nil {
			runErr = err
			return
		}
		if runErr = intelligentBaseline(t, points); runErr != nil {
			return
		}
		for _, p := range points {
			if p.PositionFile == "scn" {
				state.Lower[p.Kind] = strconv.FormatUint(p.CommitSeq>>16, 10)
			}
		}
	}
	// Persist the plan while retaining the existing owner until engine evidence.
	if err := r.store.update(t.ID, func(current *Task) error { v := cloneSCNSync(state); current.SCNSync = &v; return nil }); err != nil {
		runErr = err
		return
	}
	state.State = "running"
	for _, kind := range kinds(t) {
		commandMode := "full"
		if mode == "native" {
			commandMode = "request-native"
		}
		receipt, err := r.runSCNWorker(t, state, kind, commandMode)
		if state.Counters == nil {
			state.Counters = &SCNWriteCounters{}
		}
		state.Counters.add(receipt.Counters)
		if err != nil {
			runErr = err
			return
		}
		state.Mode, state.Compatibility = mode, mode == "result" && !taskSnapshotOnly(t)
		if mode == "native" {
			state.Generations[kind] = receipt.Generation
		} else {
			state.Upper[kind] = receipt.SCN
			if receipt.Lower != "" {
				state.Lower[kind] = receipt.Lower
			}
			// Each engine owner has verified and durably published this
			// frontier, even if a later owner in this task fails.
			if state.Baseline == nil {
				state.Baseline = map[string]string{}
			}
			state.Baseline[kind] = receipt.SCN
		}
		if err := r.store.update(t.ID, func(current *Task) error { v := cloneSCNSync(state); current.SCNSync = &v; return nil }); err != nil {
			runErr = err
			return
		}
	}
	if mode == "native" {
		if runErr = r.resumeSCNOwner(t); runErr != nil {
			return
		}
		nativeStarted = true
		// The native owner does the expensive work after journal submission.
		// Retain the slot until its durable completion is observed.
		r.mu.Lock()
		delete(r.preflight, t.ID)
		r.mu.Unlock()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-r.lifecycleContext.Done():
				return
			case <-ticker.C:
				current, ok := r.store.get(t.ID)
				if !ok || current.SCNSync == nil || current.SCNSync.ID != state.ID || current.SCNSync.State != "running" && current.SCNSync.State != "requested" {
					return
				}
			}
		}
	}
}

func (r *runner) runSCNWorker(t Task, state SCNSyncState, kind, mode string) (result scnWorkerResult, resultErr error) {
	r.mu.Lock()
	current, _ := r.store.get(t.ID)
	if r.closing || r.stopping[t.ID] || r.pausing[t.ID] || current.SCNSync == nil || current.SCNSync.ID != state.ID {
		r.mu.Unlock()
		return scnWorkerResult{}, errors.New("SCN 补差已取消")
	}
	if err := r.requireNoResidualProcesses(current); err != nil {
		r.mu.Unlock()
		return scnWorkerResult{}, err
	}
	if mode == "full" {
		defer os.Remove(r.store.path(t.ID, "scn-"+kind+"-"+state.ID+"-proof.json"))
		defer os.Remove(r.store.path(t.ID, "scn-"+kind+"-"+state.ID+"-filters.json"))
		if err := r.writeSCNCompletionProof(t, state, kind); err != nil {
			r.mu.Unlock()
			return result, err
		}
	}
	cmd := r.scnWorkerCommand(t, kind, mode, state.ID)
	f, err := os.OpenFile(r.store.path(t.ID, "scn-"+kind+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		r.mu.Unlock()
		return scnWorkerResult{}, err
	}
	writer := &redactingLog{file: f, secrets: taskSecrets(r.store, t.ID)}
	start, _ := f.Seek(0, io.SeekEnd)
	defer func() {
		if log, err := os.Open(r.store.path(t.ID, "scn-"+kind+".log")); err == nil {
			defer log.Close()
			if info, err := log.Stat(); err == nil && info.Size() >= start {
				result.Counters = readSCNWriteCounters(io.NewSectionReader(log, start, info.Size()-start))
			}
		}
	}()
	cmd.Stdout, cmd.Stderr = writer, writer
	if err = cmd.Start(); err != nil {
		writer.Close()
		r.mu.Unlock()
		return scnWorkerResult{}, err
	}
	r.processes[t.ID] = map[string]*exec.Cmd{"scn-" + kind: cmd}
	err = r.store.update(t.ID, func(t *Task) error {
		v := cloneSCNSync(state)
		t.SCNSync = &v
		t.PID = cmd.Process.Pid
		t.PIDs = map[string]int{"scn-" + kind: cmd.Process.Pid}
		return nil
	})
	r.mu.Unlock()
	if err != nil {
		_ = cmd.Process.Kill()
	}
	waitErr := cmd.Wait()
	_ = writer.Close()
	r.mu.Lock()
	delete(r.processes, t.ID)
	cancelled := r.stopping[t.ID] || r.pausing[t.ID] || r.closing
	_ = r.store.update(t.ID, func(t *Task) error {
		t.PID, t.PIDs = 0, nil
		if r.stopping[t.ID] {
			t.State = "stopped"
		}
		if r.pausing[t.ID] {
			t.State = "paused"
		}
		return nil
	})
	delete(r.stopping, t.ID)
	delete(r.pausing, t.ID)
	delete(r.shuttingDown, t.ID)
	r.mu.Unlock()
	if err != nil {
		return scnWorkerResult{}, err
	}
	if cancelled {
		return scnWorkerResult{}, errors.New("补差已中断；成功基线未推进，下次重新核对目标现有结果")
	}
	if waitErr != nil {
		return scnWorkerResult{}, fmt.Errorf("%s 补差未完成：%w；详见 scn-%s.log", kind, waitErr, kind)
	}
	data, err := os.ReadFile(r.store.path(t.ID, "scn-"+kind+"-"+state.ID+".json"))
	var receipt scnWorkerResult
	if err == nil {
		err = json.Unmarshal(data, &receipt)
	}
	if err != nil {
		return receipt, err
	}
	if receipt.ID != state.ID || mode == "full" && receipt.SCN == "" || mode == "request-native" && receipt.Generation == "" {
		return receipt, errors.New("SCN 结果回执不完整")
	}
	return receipt, nil
}

// Restart only this task, with its original mapping and engine. Its existing
// supervisor resumes the durable repair before it starts any CDC writer.
func (r *runner) resumeSCNOwner(t Task) (retErr error) {
	if t.oracleDictionaryGeneration == oracleDictionaryManaged {
		return errOracleDictionaryRecovery
	}
	if r.hotOwner != nil {
		return r.hotOwner.resumeOwner(t)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	current, _ := r.store.get(t.ID)
	if r.closing || r.stopping[t.ID] || r.pausing[t.ID] {
		return errors.New("任务已停止，保留补差记录供恢复")
	}
	if err := r.requireNoResidualProcesses(current); err != nil {
		return err
	}
	t.SelfHealMode = "auto"
	started := map[string]*exec.Cmd{}
	defer func() {
		if retErr != nil {
			rollbackStarted(started)
		}
	}()
	for _, kind := range kinds(t) {
		cmd, err := r.command(t, kind, "sync")
		if err != nil {
			return err
		}
		if err = r.attachRuntimePolicy(t, kind, cmd); err != nil {
			return err
		}
		if err = r.attachSourceState(t, cmd); err != nil {
			return err
		}
		f, err := os.OpenFile(r.store.path(t.ID, kind+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			return err
		}
		w := &redactingLog{file: f, secrets: taskSecrets(r.store, t.ID)}
		cmd.Stdout, cmd.Stderr = w, w
		if err = cmd.Start(); err != nil {
			w.Close()
			return err
		}
		started[kind] = cmd
	}
	if err := r.store.update(t.ID, func(t *Task) error {
		t.State, t.Error, t.AutoResume, t.NextRestartAt = "running", "", true, ""
		t.PIDs = map[string]int{}
		for kind, cmd := range started {
			t.PIDs[kind] = cmd.Process.Pid
			t.PID = cmd.Process.Pid
		}
		return nil
	}); err != nil {
		return err
	}
	r.processes[t.ID] = started
	for kind, cmd := range started {
		go r.wait(t.ID, kind, cmd)
	}
	return nil
}

type scnNativeIntent struct {
	Generation, Phase string
	Checkpoint        struct{ CommitSeq uint64 }
}

func (r *runner) nativeSCNProgress(ctx context.Context, t Task, state *SCNSyncState) (bool, error) {
	password, err := os.ReadFile(r.store.path(t.ID, "target.pwd"))
	if err != nil {
		return false, err
	}
	endpoint := t.Target
	endpoint.Password = string(password)
	db, err := openDB(ctx, "tidb", endpoint)
	if err != nil {
		return false, err
	}
	defer db.Close()
	all := true
	for _, kind := range kinds(t) {
		var raw string
		err := db.QueryRowContext(ctx, "SELECT watermark FROM tidb_cdc.external_source_watermarks WHERE applier_name=? AND source_table=?", t.ID+"_"+kind, "__oracle_fingerprint_heal_v1__").Scan(&raw)
		if err == sql.ErrNoRows {
			all = false
			continue
		}
		if err != nil {
			return false, err
		}
		var intent scnNativeIntent
		if err = json.Unmarshal([]byte(raw), &intent); err != nil {
			return false, err
		}
		if state.Generations[kind] == "" || intent.Generation != state.Generations[kind] {
			return false, errors.New("引擎补差代次不匹配，未推进 Web 基线")
		}
		if intent.Phase != "done" {
			all = false
			continue
		}
		if intent.Checkpoint.CommitSeq == 0 {
			return false, errors.New("引擎补差缺少完成检查点")
		}
		if state.Upper == nil {
			state.Upper = map[string]string{}
		}
		state.Upper[kind] = strconv.FormatUint(intent.Checkpoint.CommitSeq>>16, 10)
	}
	return all, nil
}

func (r *runner) reconcileIntelligentSync(t Task) {
	if r.reconcileSCNResultWorker(t) {
		return
	}
	cfg := intelligentConfig(t)
	now := time.Now().UTC()
	state := SCNSyncState{}
	if t.SCNSync != nil {
		state = cloneSCNSync(*t.SCNSync)
	}
	ctx, cancel := context.WithTimeout(r.lifecycleContext, 30*time.Second)
	defer cancel()
	if state.State == "requested" || state.State == "running" || state.Mode == "native" && state.State == "failed" && t.State == "running" && len(state.Generations) > 0 {
		if scnRunMode(state) != "native" {
			return
		}
		done, err := r.nativeSCNProgress(ctx, t, &state)
		if err != nil {
			state.Error = RedactPublicText(err.Error(), taskSecrets(r.store, t.ID)...)
			_ = r.store.update(t.ID, func(t *Task) error {
				if t.SCNSync != nil && t.SCNSync.ID == state.ID {
					v := cloneSCNSync(state)
					t.SCNSync = &v
				}
				return nil
			})
			return
		}
		if done {
			state.Mode, state.Compatibility = "native", false
			state.PlannedMode = ""
			state.State = "completed"
			state.FinishedAt = now.Format(time.RFC3339)
			state.LastSuccessAt = state.FinishedAt
			state.Baseline = maps.Clone(state.Upper)
			state.Error = ""
		} else if t.State != "running" && t.State != "starting" && t.State != "interrupted" {
			state.State = "failed"
			state.FinishedAt = now.Format(time.RFC3339)
			state.Error = "增量进程停止；补差记录保留，恢复任务后由原引擎继续"
		}
		_ = r.store.update(t.ID, func(t *Task) error {
			if t.SCNSync != nil && t.SCNSync.ID == state.ID {
				v := cloneSCNSync(state)
				t.SCNSync = &v
			}
			return nil
		})
		return
	}
	if !cfg.Enabled {
		baselines := r.snapshotBaselines(t, nil, false)
		needed := false
		for _, b := range baselines {
			if !b.Complete {
				needed = true
			}
		}
		if needed {
			if points, err := r.intelligentPoints(ctx, t); err == nil {
				r.snapshotBaselines(t, points, true)
			}
		}
		return
	}
	if !cfg.Enabled || t.State != "running" && t.State != "completed" && !scnResultPolling(t) {
		return
	}
	next, _ := time.Parse(time.RFC3339, state.NextCheckAt)
	if now.Before(next) {
		return
	}
	state.NextCheckAt = now.Add(time.Minute).Format(time.RFC3339)
	points, err := r.intelligentPoints(ctx, t)
	if err == nil {
		err = intelligentBaseline(t, points)
	}
	due := false
	if err == nil {
		due = observeSCNSync(t, points, &state, now)
		r.snapshotBaselines(t, points, true)
	} else {
		state.Observed = ""
		state.UnchangedSince = ""
	}
	_ = r.store.update(t.ID, func(t *Task) error {
		if t.SCNSync == nil || t.SCNSync.ID == state.ID {
			v := cloneSCNSync(state)
			t.SCNSync = &v
		}
		return nil
	})
	if due {
		if err := r.triggerSCNSync(ctx, t.ID, "scheduled"); err != nil {
			clean := RedactPublicText(err.Error(), taskSecrets(r.store, t.ID)...)
			_ = r.store.update(t.ID, func(t *Task) error {
				if t.SCNSync != nil && t.SCNSync.ID == state.ID {
					v := cloneSCNSync(*t.SCNSync)
					v.State = "failed"
					v.Error = clean
					v.FinishedAt = now.Format(time.RFC3339)
					t.SCNSync = &v
				}
				return nil
			})
		}
	}
}

func observeSCNSync(t Task, points []Checkpoint, state *SCNSyncState, now time.Time) bool {
	cfg := intelligentConfig(t)
	finished, _ := time.Parse(time.RFC3339, state.FinishedAt)
	if !finished.IsZero() && now.Sub(finished) < time.Duration(cfg.CooldownMinutes)*time.Minute {
		return false
	}
	if taskSnapshotOnly(t) || scnResultPolling(t) {
		last, _ := time.Parse(time.RFC3339, state.LastSuccessAt)
		if last.IsZero() {
			for _, point := range points {
				completed, err := time.Parse(time.RFC3339, point.UpdatedAt)
				if err == nil && completed.After(last) {
					last = completed
				}
			}
		}
		if last.IsZero() {
			last, _ = time.Parse(time.RFC3339, state.UnchangedSince)
			if last.IsZero() {
				state.UnchangedSince = now.Format(time.RFC3339)
				return false
			}
		}
		return !last.IsZero() && now.Sub(last) >= time.Duration(cfg.IntervalMinutes)*time.Minute
	}
	var frontier []string
	stale := false
	for _, p := range points {
		frontier = append(frontier, fmt.Sprintf("%s:%s:%s:%d:%d", p.Kind, p.ApplierName, p.PositionFile, p.PositionOffset, p.CommitSeq))
		sourceTime, known := parseSourceCommitTime(p.SourceCommitTime, sourceCommitTimeZone(t.Engine))
		if !known {
			sourceTime, err := time.Parse(time.RFC3339, p.UpdatedAt)
			if err == nil && now.Sub(sourceTime) >= time.Duration(cfg.LagThresholdMinutes)*time.Minute {
				stale = true
			}
		}
		if known && now.Sub(sourceTime) >= time.Duration(cfg.LagThresholdMinutes)*time.Minute {
			stale = true
		}
	}
	signature := strings.Join(frontier, "|")
	if signature != state.Observed || !stale {
		state.Observed = signature
		state.UnchangedSince = now.Format(time.RFC3339)
		return false
	}
	since, err := time.Parse(time.RFC3339, state.UnchangedSince)
	return err == nil && now.Sub(since) >= time.Duration(cfg.LagThresholdMinutes)*time.Minute
}
