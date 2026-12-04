// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Keep this versioned wire schema in step with externalsource.RuntimePolicy.
type DebugPolicy struct {
	Enabled     bool `json:"enabled"`
	SQL         bool `json:"sql"`
	BindValues  bool `json:"bind_values"`
	QueryTiming bool `json:"query_timing"`
	LogMiner    bool `json:"logminer"`
	Checkpoint  bool `json:"checkpoint"`
	SelfHeal    bool `json:"self_heal"`
}

type RuntimePolicy struct {
	Debug                        DebugPolicy `json:"debug,omitzero"`
	SnapshotSpeed                string      `json:"snapshot_speed"`
	SelfHealMode                 string      `json:"self_heal_mode"`
	SelfHealIntervalMS           int64       `json:"self_heal_interval_ms"`
	LogMinerDuty                 float64     `json:"logminer_duty"`
	LogMinerMaxDelayMS           int64       `json:"logminer_max_delay_ms"`
	ViewRefreshDuty              float64     `json:"view_refresh_duty"`
	ViewRefreshMaxDelayMS        int64       `json:"view_refresh_max_delay_ms"`
	ViewCatchUpLagMS             int64       `json:"view_catchup_lag_ms"`
	ViewCatchUpRefreshMS         int64       `json:"view_catchup_refresh_ms"`
	ViewCatchUpCooldownMS        int64       `json:"view_catchup_cooldown_ms"`
	ViewCatchUpStandbyLagMS      int64       `json:"view_catchup_standby_lag_ms"`
	ViewCatchUpStandbyCooldownMS int64       `json:"view_catchup_standby_cooldown_ms"`
	ViewClockRefreshMS           int64       `json:"view_clock_refresh_ms"`
	ViewVerifyEveryMS            int64       `json:"view_verify_every_ms"`
	ViewRefreshBudgetMS          int64       `json:"view_refresh_budget_ms"`
	ViewCatchUpBudgetMS          int64       `json:"view_catchup_budget_ms"`
	LogMinerLagMS                int64       `json:"logminer_lag_ms"`
}

type RuntimePolicyFile struct {
	Version  int           `json:"version"`
	Revision uint64        `json:"revision"`
	Policy   RuntimePolicy `json:"policy"`
}

type ViewClockStatus struct {
	View                string `json:"view"`
	State               string `json:"state"`
	ObservedAt          string `json:"observed_at"`
	PolicyRevision      uint64 `json:"policy_revision"`
	IntervalMS          int64  `json:"interval_ms"`
	FullFloorMS         int64  `json:"full_floor_ms"`
	EffectiveIntervalMS int64  `json:"effective_interval_ms"`
	EligibleAt          string `json:"eligible_at,omitempty"`
	LastAttemptAt       string `json:"last_attempt_at,omitempty"`
	LastReadAt          string `json:"last_read_at,omitempty"`
	LastAppliedAt       string `json:"last_applied_at,omitempty"`
	ReadSCN             string `json:"read_scn,omitempty"`
}

type RuntimePolicyAck struct {
	ViewClocks        []ViewClockStatus `json:"view_clocks,omitempty"`
	RowQuarantine     bool              `json:"row_quarantine"`
	DebugSupported    bool              `json:"debug_supported"`
	PID               int               `json:"pid"`
	RequestedRevision uint64            `json:"requested_revision"`
	AppliedRevision   uint64            `json:"applied_revision"`
	AppliedAt         string            `json:"applied_at,omitempty"`
	Error             string            `json:"error,omitempty"`
}

type RuntimePolicyReport struct {
	DebugSupported     bool   `json:"debug_supported"`
	SCNRepairReason    string `json:"scn_repair_reason,omitempty"`
	SCNRepairSupported bool   `json:"scn_repair_supported"`
	LogMinerSupported  bool   `json:"logminer_supported"`

	Ready     bool                        `json:"ready"`
	Applied   bool                        `json:"applied"`
	Reason    string                      `json:"reason,omitempty"`
	Desired   RuntimePolicyFile           `json:"desired"`
	Processes map[string]RuntimePolicyAck `json:"processes"`
}

func runtimePolicyFor(t Task) RuntimePolicyFile {
	t = consistentSnapshotConfig(t)
	if t.RuntimePolicy != nil {
		return *t.RuntimePolicy
	}
	v := RuntimePolicyFile{Version: 1, Revision: 1, Policy: RuntimePolicy{ViewCatchUpLagMS: 30 * 60000, ViewCatchUpRefreshMS: 5 * 60000, ViewCatchUpCooldownMS: 60 * 60000, ViewVerifyEveryMS: 10 * 60000}}
	p := &v.Policy
	p.SnapshotSpeed = t.SnapshotSpeed
	if p.SnapshotSpeed == "" {
		p.SnapshotSpeed = "medium"
	}
	p.SelfHealMode = t.SelfHealMode
	if p.SelfHealMode == "" {
		p.SelfHealMode = "legacy"
	}
	p.SelfHealIntervalMS = int64(t.SelfHealIntervalMin) * 60000
	p.LogMinerDuty = .1
	if t.LogMinerDuty != nil {
		p.LogMinerDuty = *t.LogMinerDuty
	}
	p.LogMinerMaxDelayMS = 5000
	if t.LogMinerMaxDelaySec != nil {
		p.LogMinerMaxDelayMS = int64(*t.LogMinerMaxDelaySec * 1000)
	}
	p.LogMinerLagMS = 5000
	if t.LogMinerLagSec != nil {
		p.LogMinerLagMS = int64(*t.LogMinerLagSec * 1000)
	}
	// Engine policy files also carry pacing defaults used by its shared runtime.
	p.ViewRefreshDuty = .1
	p.ViewRefreshMaxDelayMS = 30000
	p.ViewClockRefreshMS = 60 * 60000
	p.ViewCatchUpStandbyLagMS = 10 * 60000
	p.ViewCatchUpStandbyCooldownMS = 15 * 60000
	p.ViewRefreshBudgetMS = 15 * 60000
	return v
}

// Stopped-task editors also update the saved live policy. Preserve thresholds
// which have no older Task field, and never mutate a shared policy pointer.
func refreshStoredRuntimePolicy(t *Task, previous Task) {
	if t.RuntimePolicy == nil {
		return
	}
	next := *t.RuntimePolicy
	previous.RuntimePolicy = nil
	copy := *t
	copy.RuntimePolicy = nil
	before, after := runtimePolicyFor(previous).Policy, runtimePolicyFor(copy).Policy
	// Legacy editors round milliseconds to seconds/minutes. Update only
	// fields the edit actually changed, preserving precise stored durations.
	if before.SnapshotSpeed != after.SnapshotSpeed {
		next.Policy.SnapshotSpeed = after.SnapshotSpeed
	}
	if before.SelfHealMode != after.SelfHealMode {
		next.Policy.SelfHealMode = after.SelfHealMode
	}
	if before.SelfHealIntervalMS != after.SelfHealIntervalMS {
		next.Policy.SelfHealIntervalMS = after.SelfHealIntervalMS
	}
	if before.LogMinerDuty != after.LogMinerDuty {
		next.Policy.LogMinerDuty = after.LogMinerDuty
	}
	if before.LogMinerMaxDelayMS != after.LogMinerMaxDelayMS {
		next.Policy.LogMinerMaxDelayMS = after.LogMinerMaxDelayMS
	}
	if before.LogMinerLagMS != after.LogMinerLagMS {
		next.Policy.LogMinerLagMS = after.LogMinerLagMS
	}
	next.Revision++
	t.RuntimePolicy = &next
}

func runtimeLogMinerSupported(t Task) bool {
	return t.Engine == "oracle" && !taskSnapshotOnly(t) && (!taskWatermark(t) || watermarkHandoff(t)) && (t.SharedCapture == nil || t.SharedCapture.Mode != sharedModeShared)
}

func runtimeSCNRepairUnsupported(t Task) string {
	if !runtimeLogMinerSupported(t) || t.OracleFlashback == "off" || t.ObjectFailurePolicy == "isolate" || t.Datafile != nil {
		return "SCN 自愈要求独立 Oracle 日志或融合任务、快照读取，且不使用对象隔离或数据文件模式"
	}
	if t.ExactNumbers != nil && !*t.ExactNumbers {
		return "SCN 自愈需要开启数值精度保留"
	}
	for _, object := range t.Objects {
		for _, key := range object.Key {
			if strings.EqualFold(strings.TrimSpace(key), "_cdc_row_key") && len(object.Key) != 1 {
				return object.Source + " 的内容行标识必须单独作为同步键"
			}
		}
		if object.ExchangeType != nil {
			return object.Source + " 配置了 exchange_type，暂不支持 SCN 指纹自愈"
		}
		if len(object.IgnoreTargetColumns) != 0 && !(len(object.Key) == 1 && strings.EqualFold(strings.TrimSpace(object.Key[0]), "_cdc_row_key")) {
			return object.Source + " 配置了忽略目标列，暂不支持 SCN 指纹自愈"
		}
	}
	return ""
}

func runtimeSCNRepairSupported(t Task) bool { return runtimeSCNRepairUnsupported(t) == "" }

func validateRuntimePolicy(t Task, p RuntimePolicy) error {
	if err := validateSnapshotSpeed(p.SnapshotSpeed); err != nil {
		return err
	}
	if p.SelfHealMode != "off" && p.SelfHealMode != "auto" && p.SelfHealMode != "legacy" {
		return errors.New("自愈模式无效")
	}
	if consistentSnapshotOnly(t) && (p.SelfHealMode != "off" || p.SelfHealIntervalMS != 0) {
		return errors.New("一致性 SCN 全量必须关闭自愈及周期修复")
	}
	if p.SelfHealMode == "legacy" && t.SelfHealMode != "legacy" && t.SelfHealMode != "" {
		return errors.New("切换为旧版恢复策略需停止任务")
	}
	if p.SelfHealMode == "auto" {
		if reason := runtimeSCNRepairUnsupported(t); reason != "" {
			return errors.New(reason)
		}
	}
	if p.SelfHealMode == "legacy" && p.SelfHealIntervalMS > 0 && t.SchemaRecovery != "follow" {
		return errors.New("旧版周期自愈需要开启结构恢复")
	}
	for _, x := range []float64{p.LogMinerDuty, p.ViewRefreshDuty} {
		if math.IsNaN(x) || math.IsInf(x, 0) || x <= 0 || x > 1 {
			return errors.New("负载比例必须大于 0 且不超过 1")
		}
	}
	for _, x := range []int64{p.SelfHealIntervalMS, p.LogMinerMaxDelayMS, p.ViewRefreshMaxDelayMS, p.ViewCatchUpLagMS, p.ViewCatchUpRefreshMS, p.ViewCatchUpCooldownMS, p.ViewCatchUpStandbyLagMS, p.ViewCatchUpStandbyCooldownMS, p.ViewClockRefreshMS, p.ViewVerifyEveryMS, p.ViewRefreshBudgetMS, p.ViewCatchUpBudgetMS, p.LogMinerLagMS} {
		if x < 0 || x > 7*24*60*60000 {
			return errors.New("策略时间必须在 0 到 7 天内")
		}
	}
	if p.ViewRefreshMaxDelayMS == 0 {
		return errors.New("视图最长等待必须大于 0")
	}
	return nil
}

func writeRuntimePolicy(path string, v RuntimePolicyFile) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".runtime-policy-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(raw); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func checkEmptyRowQuarantine(dir string) error {
	pending := errors.New("任务存在待处理或无法确认完整性的行错误隔离数据，请先处理隔离数据后再启用自动修复")
	return filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if path == dir && os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return pending
		}
		name := entry.Name()
		if name == "rows.jsonl" || strings.HasPrefix(name, "rows-") && strings.HasSuffix(name, ".jsonl") {
			if info.Size() == 0 {
				return nil
			}
			return pending
		}
		if name != "summary.json" {
			return pending
		}
		data, err := readSmallFile(path, 64<<10)
		if err != nil {
			return err
		}
		var summary struct {
			Version    int               `json:"journal_version"`
			Segment    uint64            `json:"segment"`
			Count      *uint64           `json:"count"`
			Offset     int64             `json:"offset"`
			TailSHA256 string            `json:"tail_sha256"`
			Sources    map[string]uint64 `json:"sources"`
		}
		if json.Unmarshal(data, &summary) != nil || summary.Count == nil || *summary.Count != 0 || summary.Offset != 0 {
			return pending
		}
		if summary.Version != 0 && (summary.Version != 1 || summary.Segment != 1 || summary.Sources == nil || summary.TailSHA256 != fmt.Sprintf("%x", sha256.Sum256(nil))) {
			return pending
		}
		for _, count := range summary.Sources {
			if count != 0 {
				return pending
			}
		}
		return nil
	})
}

func (r *runner) attachRuntimePolicy(t Task, kind string, cmd *exec.Cmd) error {
	if t.oracleDictionaryGeneration == oracleDictionaryManaged {
		return nil
	}
	if nativeTiDBTask(t) || t.ObjectFailurePolicy == "isolate" || t.Datafile != nil {
		return nil
	}
	engine, command := t.Engine, "sync"
	if ordinarySnapshot(t) {
		engine, command = snapshotDriver(t.Engine), "snapshot"
	} else if !consistentSnapshotOnly(t) && (taskWatermark(t) || taskSnapshotOnly(t)) {
		engine = "watermark"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if sourceCommandHelp(ctx, r.cdc, engine, command, "runtime-policy-file", "runtime-policy-status-file") != nil {
		if t.RuntimePolicy != nil {
			return errors.New("任务已保存实时策略，当前引擎不支持加载；请恢复支持热更新的引擎后启动")
		}
		return nil
	}
	// Only an explicit auto task can opt out of quarantine. Attaching live
	// scheduling must preserve the row-error policy of off/legacy tasks.
	if runtimePolicyFor(t).Policy.SelfHealMode == "auto" {
		// The normal auto command already omits --row-error-dir. Its saved
		// quarantine still needs checking when a stopped task switches mode.
		if err := checkEmptyRowQuarantine(r.store.path(t.ID, "row-errors")); err != nil {
			return err
		}
	}
	for i := 1; i+1 < len(cmd.Args); i++ {
		if cmd.Args[i] == "--row-error-dir" {
			if runtimePolicyFor(t).Policy.SelfHealMode != "auto" {
				break
			}
			if err := checkEmptyRowQuarantine(cmd.Args[i+1]); err != nil {
				return err
			}
			cmd.Args = append(cmd.Args[:i], cmd.Args[i+2:]...)
			break
		}
	}
	v := runtimePolicyFor(t)
	if v.Policy.Debug != (DebugPolicy{}) && sourceCommandHelp(ctx, r.cdc, engine, command, "task debug categories") != nil {
		return errors.New("当前引擎不支持已保存的分类调试策略，请升级引擎后启动")
	}
	if err := validateRuntimePolicy(t, v.Policy); err != nil {
		return err
	}
	if err := r.store.update(t.ID, func(current *Task) error { current.RuntimePolicy = &v; return nil }); err != nil {
		return err
	}
	if err := writeRuntimePolicy(r.store.path(t.ID, "runtime-policy.json"), v); err != nil {
		return err
	}
	// Discard only the previous process's receipt before launching this kind;
	// even OS PID reuse must not acknowledge a process that has not loaded yet.
	if err := os.Remove(r.store.path(t.ID, kind+"-runtime-policy.json")); err != nil && !os.IsNotExist(err) {
		return err
	}
	cmd.Args = append(cmd.Args, "--runtime-policy-file", r.store.path(t.ID, "runtime-policy.json"), "--runtime-policy-status-file", r.store.path(t.ID, kind+"-runtime-policy.json"))
	return nil
}

func (r *runner) runtimePolicyReport(t Task) RuntimePolicyReport {
	report := RuntimePolicyReport{DebugSupported: len(t.PIDs) > 0, SCNRepairSupported: runtimeSCNRepairSupported(t), LogMinerSupported: runtimeLogMinerSupported(t), Desired: runtimePolicyFor(t), Processes: map[string]RuntimePolicyAck{}, Ready: len(t.PIDs) > 0, Applied: len(t.PIDs) > 0}
	report.SCNRepairReason = runtimeSCNRepairUnsupported(t)
	for kind, pid := range t.PIDs {
		raw, err := os.ReadFile(r.store.path(t.ID, kind+"-runtime-policy.json"))
		var ack RuntimePolicyAck
		if err != nil || json.Unmarshal(raw, &ack) != nil || ack.PID != pid || ack.AppliedRevision == 0 {
			report.Ready = false
			report.DebugSupported = false
			report.Applied = false
			continue
		}
		report.Processes[kind] = ack
		if !ack.DebugSupported {
			report.DebugSupported = false
		}
		if ack.AppliedRevision != report.Desired.Revision || ack.Error != "" {
			report.Applied = false
		}
	}
	if !report.Ready {
		report.Reason = "当前进程未接入热更新通道；需使用支持该功能的引擎启动一次"
	}
	return report
}

func (c *Controller) RuntimePolicy(id string) (RuntimePolicyReport, error) {
	t, ok := c.store.get(id)
	if !ok {
		return RuntimePolicyReport{}, os.ErrNotExist
	}
	return c.runner.runtimePolicyReport(t), nil
}

func (c *Controller) UpdateRuntimePolicy(id string, v RuntimePolicyFile) (RuntimePolicyReport, error) {
	return c.runner.updateRuntimePolicy(id, v)
}

func (r *runner) updateRuntimePolicy(id string, v RuntimePolicyFile) (RuntimePolicyReport, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.store.get(id)
	if !ok {
		return RuntimePolicyReport{}, os.ErrNotExist
	}
	if t.oracleDictionaryGeneration == oracleDictionaryManaged {
		return RuntimePolicyReport{}, errors.New("持久 Oracle 字典任务使用启动时配置，请先停止任务再修改采集设置")
	}
	if t.State != "running" || r.stopping[id] || r.pausing[id] || r.preflight[id] || r.resyncing[id] {
		return RuntimePolicyReport{}, errors.New("实时策略仅用于正在运行的任务；停任务时请使用普通配置")
	}
	report := r.runtimePolicyReport(t)
	if !report.Ready {
		return report, errors.New(report.Reason)
	}
	if v.Version != 1 || v.Revision != report.Desired.Revision {
		return report, errors.New("策略已被其他页面修改，请刷新后重试")
	}
	old, next := report.Desired.Policy, v.Policy
	if next.Debug != old.Debug && !report.DebugSupported {
		return report, errors.New("当前进程不支持分类调试，请升级引擎并启动一次")
	}
	if next.Debug != old.Debug && t.Engine != "oracle" && (next.Debug.SQL || next.Debug.BindValues || next.Debug.QueryTiming || next.Debug.LogMiner || next.Debug.SelfHeal) {
		return report, errors.New("当前引擎仅支持检查点调试")
	}
	if next.Debug.LogMiner && !old.Debug.LogMiner && !report.LogMinerSupported {
		return report, errors.New("当前任务不使用独立 LogMiner，不能开启采集窗口调试")
	}
	if next.Debug.SelfHeal && !old.Debug.SelfHeal && !report.SCNRepairSupported {
		return report, errors.New("当前任务不支持 SCN 自愈调试")
	}

	if !report.LogMinerSupported && (old.LogMinerDuty != next.LogMinerDuty || old.LogMinerMaxDelayMS != next.LogMinerMaxDelayMS || old.LogMinerLagMS != next.LogMinerLagMS) {
		return report, errors.New("当前任务不使用独立 LogMiner，请在所属采集器调整日志策略")
	}
	if err := validateRuntimePolicy(t, v.Policy); err != nil {
		return report, err
	}
	if next.SelfHealMode == "auto" && old.SelfHealMode != "auto" {
		for _, ack := range report.Processes {
			if ack.RowQuarantine {
				return report, errors.New("当前进程启用了异常行隔离，请停止任务后选择自动修复；实时调度不会移除隔离策略")
			}
		}
		// Metadata I/O must not block lifecycle operations for other tasks.
		r.mu.Unlock()
		err := r.preflightRuntimeRepair(t)
		r.mu.Lock()
		if err != nil {
			return report, err
		}
		current, exists := r.store.get(id)
		if !exists || current.State != "running" || r.stopping[id] || r.pausing[id] || r.preflight[id] || r.resyncing[id] ||
			!maps.Equal(current.PIDs, t.PIDs) || runtimePolicyFor(current) != report.Desired {
			return report, errors.New("准入检查期间任务或策略已变化，请刷新后重试")
		}
		t = current
	}
	if v.Policy == report.Desired.Policy {
		return report, writeRuntimePolicy(r.store.path(id, "runtime-policy.json"), report.Desired)
	}
	v.Revision++
	if err := r.store.update(id, func(current *Task) error {
		p := v.Policy
		current.RuntimePolicy = &v
		current.SnapshotSpeed, current.SelfHealMode = p.SnapshotSpeed, p.SelfHealMode
		current.SelfHealIntervalMin = int(p.SelfHealIntervalMS / 60000)
		duty, delay, lag := p.LogMinerDuty, float64(p.LogMinerMaxDelayMS)/1000, float64(p.LogMinerLagMS)/1000
		current.LogMinerDuty, current.LogMinerMaxDelaySec, current.LogMinerLagSec = &duty, &delay, &lag
		return nil
	}); err != nil {
		return report, err
	}
	if err := writeRuntimePolicy(r.store.path(id, "runtime-policy.json"), v); err != nil {
		return report, fmt.Errorf("策略已保存，但未下发到引擎: %w", err)
	}
	t, _ = r.store.get(id)
	return r.runtimePolicyReport(t), nil
}

// Validate every process before persisting a mode transition. This invokes
// the executor's read-only admission, never the live worker or its journal.
func (r *runner) preflightRuntimeRepair(t Task) error {
	probe := t
	probe.SelfHealMode = "auto"
	for _, kind := range kinds(t) {
		engine, command := t.Engine, "sync"
		if taskWatermark(t) {
			engine = "watermark"
		}
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		if err := sourceCommandHelp(ctx, r.cdc, engine, command, "self-heal-preflight"); err != nil {
			cancel()
			return errors.New("当前引擎缺少自动修复只读准入检查，请升级引擎后重试")
		}
		cmd, err := r.command(probe, kind, "sync")
		if err != nil {
			cancel()
			return err
		}
		var args []string
		// Fusion View commands normally keep quarantine until configureFusion;
		// a probe starts no pipeline and checks the intended auto write policy.
		// Send probe diagnostics to stdout, never the live worker's log file.
		for i := 1; i < len(cmd.Args); i++ {
			if (cmd.Args[i] == "--row-error-dir" || cmd.Args[i] == "--log-file") && i+1 < len(cmd.Args) {
				i++
				continue
			}
			args = append(args, cmd.Args[i])
		}
		args = append(args, "--self-heal-preflight")
		run := exec.CommandContext(ctx, cmd.Path, args...)
		run.Env, run.Dir = cmd.Env, cmd.Dir
		output, err := run.CombinedOutput()
		cancel()
		if err != nil {
			detail := strings.TrimSpace(string(output))
			if detail == "" {
				detail = err.Error()
			}
			return fmt.Errorf("自动修复准入检查未通过（%s）: %s", kind, RedactPublicText(detail, taskSecrets(r.store, t.ID)...))
		}
	}
	return nil
}
