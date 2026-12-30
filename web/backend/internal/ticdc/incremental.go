// Copyright 2026 TenSafe, Inc.
package ticdc

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
)

// IncrementalStart is immutable once admitted. Native positions are decimal or
// database-specific text even on the wire (a TiDB TSO exceeds JS safe integers).
type IncrementalStart struct {
	Mode              string `json:"mode"`
	Time              string `json:"time,omitempty"`
	Zone              string `json:"zone,omitempty"`
	Position          string `json:"position,omitempty"`
	Slot              string `json:"slot,omitempty"`
	BaselineConfirmed bool   `json:"baseline_confirmed"`
	Resolved          string `json:"resolved,omitempty"`
	Identity          string `json:"identity,omitempty"`
	ResolvedAt        string `json:"resolved_at,omitempty"`
	Proof             string `json:"proof,omitempty"`
	GCSafePoint       string `json:"gc_safe_point,omitempty"` // Preview only. Never used as a restart position.
}

func validateIncremental(t Task) error {
	i := t.Incremental
	if i == nil {
		if t.ReverseOf != "" {
			return errors.New("反向同步必须使用仅增量模式")
		}
		return nil
	}
	if !i.BaselineConfirmed {
		return errors.New("请先核实目标表与增量起点的一致基线")
	}
	if targetTableMode(t) != TargetTableModeExisting || t.TargetTableDDL != "" || taskSnapshotOnly(t) || t.CaptureMode != "" && t.CaptureMode != CaptureModeLog || t.SnapshotConsistent || t.SchemaRecovery == "follow" || t.ObjectFailurePolicy == "isolate" || t.PGOrderedCommit || t.SelfHealMode == "auto" || t.MSSQLAddedColumns == "follow" || t.MySQLFailoverServerUUIDs != "" || t.IntelligentSync != nil || t.BaselineSourceTaskID != "" || t.ResyncPending {
		return errors.New("仅增量必须使用已有表和日志 CDC，禁止重新全量、自动重建、隔离和快照专用选项")
	}
	if t.ReverseOf != "" && (t.Engine != "tidb" || targetEngine(t) == "tidb" || i.Mode == "time" || t.ReverseOf == t.ID || !ValidTaskID(t.ReverseOf)) {
		return errors.New("关联反向任务须使用 TiDB 停写窗口内获取的原生 TSO")
	}
	if _, err := incrementalTime(*i); err != nil {
		return err
	}
	if t.Engine == "tidb" {
		if taskTimeZone(t) != "UTC" {
			return errors.New("TiDB 仅增量同步要求 UTC 原生服务")
		}
		if i.Mode == "position" {
			_, err := parseTSO(i.Position)
			return err
		}
		return nil
	}
	return validateExternalStart(t)
}

func parseTSO(value string) (uint64, error) {
	ts, err := strconv.ParseUint(value, 10, 64)
	if err != nil || ts <= 1 {
		return 0, errors.New("TSO 必须是有效的十进制整数")
	}
	return ts, nil
}

func incrementalTime(i IncrementalStart) (time.Time, error) {
	switch i.Mode {
	case "current", "position":
		if i.Time != "" || (i.Mode == "current") != (i.Position == "") {
			return time.Time{}, errors.New("请仅填写所选方式对应的增量起点")
		}
		return time.Time{}, nil
	case "time":
		if i.Position != "" {
			return time.Time{}, errors.New("指定时间与指定位点不能同时使用")
		}
	default:
		return time.Time{}, errors.New("请选择当前位点、指定时间或原生位点")
	}
	zone := i.Zone
	if zone == "" {
		zone = "Asia/Shanghai"
	}
	loc, err := time.LoadLocation(zone)
	if err != nil || zone == "Local" {
		return time.Time{}, errors.New("请选择有效的 IANA 时区")
	}
	layout := "2006-01-02 15:04:05"
	if len(i.Time) > len(layout) {
		layout += ".000"
	}
	at, err := time.ParseInLocation(layout, i.Time, loc)
	if err != nil || at.Format(layout) != i.Time || at.UnixMilli() <= 0 {
		return time.Time{}, errors.New("起点时间格式应为 yyyy-MM-dd HH:mm:ss 或 yyyy-MM-dd HH:mm:ss.SSS")
	}
	// Reject ambiguous civil times at a daylight-saving transition.
	for _, d := range []time.Duration{-24 * time.Hour, 24 * time.Hour} {
		_, a := at.Zone()
		_, b := at.Add(d).Zone()
		if a != b && at.Add(time.Duration(a-b)*time.Second).Format(layout) == i.Time {
			return time.Time{}, errors.New("所选时间在时区切换时重复，请使用 UTC 或原生位点")
		}
	}
	return at, nil
}

// Only a preview issued by this Web process may pin a user-supplied resolved
// value. Never replace a preview with a newer "current" position at submit.
var previewKey = func() []byte { b := make([]byte, 32); rand.Read(b); return b }()

func previewProof(t Task) string {
	i := *t.Incremental
	i.BaselineConfirmed = false
	i.Proof = ""
	src := t.Source
	src.Password = ""
	return signStartPreview([]any{t.Engine, src, t.Objects, t.ReverseOf, t.ReverseGeneration, i})
}

func signStartPreview(fields []any) string {
	b, _ := json.Marshal(fields)
	h := hmac.New(sha256.New, previewKey)
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}

func (c *Controller) ResolveIncremental(ctx context.Context, t Task) (IncrementalStart, error) {
	if t.Incremental == nil {
		return IncrementalStart{}, errors.New("请填写增量起点")
	}
	t.ReverseGeneration = ""
	if t.ReverseOf != "" {
		peer, workers, ok := c.store.groupSnapshot(t.ReverseOf)
		if len(workers) != 0 {
			return IncrementalStart{}, errors.New("正向任务仍有未完成交接的新增表，请先完成交接并重新核对反向映射")
		}
		if !ok || peer.LastStartedAt == "" || (peer.State != "paused" && peer.State != "stopped" && peer.State != "completed") || peer.StopResult != nil && peer.StopResult.CheckpointStatus != "confirmed" {
			return IncrementalStart{}, errors.New("请先停稳正向任务并确认断点")
		}
		t.ReverseGeneration = reverseGeneration(peer)
	}
	if t.SourceDataSourceID != "" {
		source, err := c.ResolveDataSourceEndpoint(t.SourceDataSourceID, t.Engine, t.Source, t.SourceOverrideFields)
		if err != nil {
			return IncrementalStart{}, err
		}
		t.Source = source
	}
	if err := validateEndpoint(t.Source, t.Engine, true); err != nil {
		return IncrementalStart{}, err
	}
	if err := validateEngine(t.Engine); err != nil {
		return IncrementalStart{}, err
	}
	if t.Engine == "tidb" {
		if err := validateTiDBSourceTask(t); err != nil {
			return IncrementalStart{}, err
		}
	}
	i := *t.Incremental
	i.Resolved, i.Identity, i.ResolvedAt, i.Proof, i.GCSafePoint = "", "", "", "", ""
	t.Incremental = &i
	if err := c.runner.resolvePoint(ctx, t, t.Source); err != nil {
		return IncrementalStart{}, redactDBError(err, t.Source.Password)
	}
	i.ResolvedAt = time.Now().UTC().Format(time.RFC3339Nano)
	i.Proof = previewProof(t)
	return i, nil
}

func (c *Controller) prepareIncremental(ctx context.Context, t *Task) error {
	i := *t.Incremental
	t.Incremental = &i
	if t.ReverseOf != "" {
		peer, ok := c.store.get(t.ReverseOf)
		if !ok {
			return errors.New("未找到原正向任务")
		}
		t.ReverseGeneration = reverseGeneration(peer)
	}
	if i.Resolved != "" || i.Identity != "" || i.Proof != "" || i.ResolvedAt != "" {
		if !hmac.Equal([]byte(i.Proof), []byte(previewProof(*t))) {
			return errors.New("起点预览已变更，请重新解析")
		}
	}
	if err := validateTask(t); err != nil {
		return err
	}
	if standaloneIncremental(*t) {
		report, err := resolveTaskTargetNames(ctx, *t, t.Target.Password)
		if err != nil {
			return fmt.Errorf("%s 目标表识别失败: %w", engineLabel(targetEngine(*t)), err)
		}
		if err := report.applyAtCreation(t); err != nil {
			return err
		}
	}
	if t.ReverseOf != "" {
		peer, ok := c.store.get(t.ReverseOf)
		if !ok {
			return errors.New("未找到原正向任务")
		}
		if err := validateReverse(*t, peer); err != nil {
			return err
		}
		c.runner.mu.Lock()
		err := c.runner.requireDirectionAvailable(*t)
		c.runner.mu.Unlock()
		if err != nil {
			return err
		}
	}
	if err := c.runner.resolvePoint(ctx, *t, t.Source); err != nil {
		return redactDBError(err, t.Source.Password)
	}
	if i.ResolvedAt == "" {
		i.ResolvedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	i.Proof, i.GCSafePoint = "", ""
	return nil
}

func (r *runner) resolvePoint(ctx context.Context, t Task, source Endpoint) error {
	i := t.Incremental
	if i.Zone == "" && i.Mode == "time" {
		i.Zone = "Asia/Shanghai"
	}
	at, err := incrementalTime(*i)
	if err != nil {
		return err
	}
	var point, identity string
	if t.Engine == "tidb" {
		point, identity, err = resolveTiDBStart(ctx, t, source, at)
	} else {
		if err = validateExternalStart(t); err != nil {
			return err
		}
		point, identity, err = resolveExternalStart(ctx, t, source, at, r.cdc)
	}
	if err != nil {
		return err
	}
	if point == "" || identity == "" || i.Identity != "" && i.Identity != identity || i.Resolved != "" && i.Resolved != point {
		return errors.New("无法核实增量起点或源库身份已变化，请重新核对基线")
	}
	i.Resolved, i.Identity = point, identity
	return nil
}

func resolveTiDBStart(ctx context.Context, t Task, source Endpoint, at time.Time) (string, string, error) {
	binding, err := inspectNativeBinding(ctx, t, source)
	if err != nil {
		return "", "", err
	}
	db, err := openNativeTaskDB(ctx, source, taskTimeZone(t), 10*time.Second)
	if err != nil {
		return "", "", err
	}
	defer db.Close()
	now, err := nativeBootstrapStartTS(ctx, db)
	if err != nil {
		return "", "", err
	}
	candidate := now
	i := t.Incremental
	switch {
	case i.Resolved != "":
		candidate, err = parseTSO(i.Resolved)
	case i.Mode == "position":
		candidate, err = parseTSO(i.Position)
	case i.Mode == "time":
		if at.UnixMilli() > int64(now>>18) {
			return "", "", errors.New("指定时间晚于源库当前时间")
		}
		candidate = uint64(at.UnixMilli()) << 18
	}
	if err != nil {
		return "", "", err
	}
	if candidate > now {
		return "", "", errors.New("指定 TSO 晚于当前源库位点")
	}
	i.GCSafePoint, err = verifyTiDBRetention(ctx, binding.EffectivePD[0], candidate)
	if err != nil {
		return "", "", err
	}
	return strconv.FormatUint(candidate, 10), fmt.Sprintf("tidb:%d", binding.Info.SourceClusterID), nil
}

func checkTiDBRetention(ctx context.Context, pd string, candidate uint64) error {
	_, err := verifyTiDBRetention(ctx, pd, candidate)
	return err
}

// Preview, create, edit and first admission always read PD independently.
// Return the exact decimal string so the browser never rounds a TSO.
func verifyTiDBRetention(ctx context.Context, pd string, candidate uint64) (string, error) {
	var gc struct {
		SafePoint *uint64 `json:"gc_safe_point"`
	}
	if err := newNativeHTTP(pd).request(ctx, "GET", "/pd/api/v1/gc/safepoint", nil, &gc); err != nil || gc.SafePoint == nil {
		return "", errors.New("无法核实源 PD 的 GC 安全点，请检查 PD 地址和连接后重试")
	}
	if candidate <= *gc.SafePoint {
		return "", fmt.Errorf("起始 TSO %d 已超出日志保留范围，必须大于 GC 安全点 %d。请停写并重新核对两端数据，再修改增量起点。", candidate, *gc.SafePoint)
	}
	return strconv.FormatUint(*gc.SafePoint, 10), nil
}

func (r *runner) checkIncrementalStart(ctx context.Context, t Task) error {
	if err := validateIncremental(t); err != nil {
		return err
	}
	if t.Incremental == nil {
		return nil
	}
	i := *t.Incremental
	t.Incremental = &i
	if strings.TrimSpace(i.Resolved) == "" || i.Identity == "" {
		return errors.New("缺少已确认的增量起点")
	}
	// Once acknowledged, only the durable checkpoint or the original native
	// feed can resume. The initial log range may have legitimately expired.
	if nativeTiDBTask(t) {
		s, err := readNativeState(r.store.path(t.ID, "tidb-native.json"))
		if err == nil {
			if !nativeBootstrapStateMatches(r.store.path(t.ID, ""), s, t) {
				return errors.New("增量任务身份或起点已变化")
			}
			return nil
		}
		if !os.IsNotExist(err) {
			return err
		}
	} else {
		pw, err := os.ReadFile(r.store.path(t.ID, "target.pwd"))
		if err != nil {
			return err
		}
		has, err := r.hasTargetBaseline(ctx, t, string(pw))
		if err != nil && !missingStateTable(err) {
			return err
		}
		if has {
			if t.LastStartedAt == "" {
				return errors.New("目标已有同名检查点，无法以新起点启动，请更换任务 ID")
			}
			return nil
		}
	}
	if t.LastStartedAt != "" {
		return errors.New("已启动的仅增量任务缺失原生状态或持久化断点，需重新核实基线，禁止从最初位点重放")
	}
	pw, err := os.ReadFile(r.store.path(t.ID, "source.pwd"))
	if err != nil {
		return err
	}
	source := t.Source
	source.Password = string(pw)
	return r.resolvePoint(ctx, t, source)
}
