// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
)

// Recovery publishes frozen baseline content under a new task identity. Runtime
// buffers, capture resources, logs and configuration are not inherited.
type BaselineCandidate struct {
	TaskID        string          `json:"task_id"`
	TaskName      string          `json:"task_name"`
	State         string          `json:"state"`
	Mode          string          `json:"mode"`
	TargetObjects []string        `json:"target_objects"`
	CanResume     bool            `json:"can_resume"`
	CanReset      bool            `json:"can_reset"`
	Reason        string          `json:"reason"`
	Points        []BaselinePoint `json:"points"`
	Fingerprint   string          `json:"fingerprint,omitempty"`
}

type BaselinePoint struct {
	Kind     string `json:"kind"`
	Position string `json:"position"`
}

type BaselineCreateRequest struct {
	OriginTaskID string `json:"origin_task_id"`
	Action       string `json:"action"`
	Task         Task   `json:"task"`
	Fingerprint  string `json:"fingerprint"`
}

type baselineEvidence struct {
	Points          []BaselinePoint
	Digest          string
	Certificates    map[string]baselineCertificate
	CheckpointNames []string
}

var errSCNResultBaselineImport = errors.New("此任务已使用 SCN 结果补差，旧采集检查点不能用于新任务接续；请继续原任务的智能同步，或选择重新全量")
var errBaselineTarget = errors.New("仅 TiDB 目标支持导入任务基线；请使用原任务或选择其他目标表")

func (s *store) checkSCNBaselineImport(task Task) error {
	// A pending result journal also owns the target. Check the engine document
	// even when Web metadata was lost; never clone the obsolete CDC checkpoint.
	s.restoreSCNEngineBaseline(&task)
	if scnResultPolling(task) {
		return errSCNResultBaselineImport
	}
	return nil
}

func baselineMode(t Task) string {
	if taskSnapshotOnly(t) {
		return CaptureModeSnapshot
	}
	if watermarkHandoff(t) {
		return "hybrid"
	}
	if taskWatermark(t) {
		return CaptureModeWatermark
	}
	return CaptureModeLog
}

// Ignore display/performance settings, but compare every routing/row identity
// input exactly. Conservative mismatches are safer than guessing equivalence.
func baselineMapping(t Task) string {
	objects := append([]Object(nil), t.Objects...)
	sort.Slice(objects, func(i, j int) bool { return objects[i].Source < objects[j].Source })
	source := t.Source
	source.Password = ""
	source.Address = targetEndpointKey(source)
	var from, to string
	if t.Watermark != nil {
		from, to = t.Watermark.SnapshotFrom, t.Watermark.SnapshotTo
	}
	data, _ := json.Marshal(struct {
		Engine, From, To, Isolation, Flashback, TimeZone string
		Source                                           Endpoint
		Objects                                          []Object
		Links                                            any // Reserved field in the persisted fingerprint.
		ExactNumbers                                     *bool
	}{t.Engine, from, to, t.ObjectFailurePolicy, t.OracleFlashback, t.TiDBTimeZone, source, objects, nil, t.ExactNumbers})
	return string(data)
}

func overlappingTargets(a, b Task) bool {
	if !sameTargetEndpoint(a, b) {
		return false
	}
	for _, x := range a.Objects {
		for _, y := range b.Objects {
			if strings.EqualFold(x.TargetSchema, y.TargetSchema) && strings.EqualFold(x.TargetTable, y.TargetTable) {
				return true
			}
		}
	}
	return false
}

func (c *Controller) resolveBaselineTask(t Task) (Task, error) {
	c.dataSourceRefMu.Lock()
	defer c.dataSourceRefMu.Unlock()
	var err error
	if t.SourceDataSourceID != "" {
		t.Source, err = c.resolveDataSourceEndpoint(t.SourceDataSourceID, t.Engine, t.Source, t.SourceOverrideFields)
		if err != nil {
			return Task{}, err
		}
	}
	if t.TargetDataSourceID != "" {
		t.Target, err = c.resolveDataSourceEndpoint(t.TargetDataSourceID, targetEngine(t), t.Target, t.TargetOverrideFields)
		if err != nil {
			return Task{}, err
		}
	}
	t.SourceOverrideFields, t.TargetOverrideFields = nil, nil
	if err := validateTask(&t); err != nil {
		return Task{}, err
	}
	return t, nil
}

// BaselineCandidates is read-only. An overlapping but incompatible task is
// returned with a reason so the creation wizard cannot silently bypass it.
func (c *Controller) BaselineCandidates(ctx context.Context, input Task) ([]BaselineCandidate, error) {
	proposed, err := c.resolveBaselineTask(input)
	if err != nil {
		return nil, err
	}
	out := []BaselineCandidate{}
	for _, task := range c.store.list() {
		if !overlappingTargets(proposed, task) {
			continue
		}
		if task.parentID != "" {
			out = append(out, BaselineCandidate{TaskID: task.parentID, TaskName: task.Name, State: task.State, TargetObjects: resyncTargetObjects(task), Reason: "目标表属于动态加表，请在原任务中管理"})
			continue
		}
		candidate := BaselineCandidate{TaskID: task.ID, TaskName: task.Name, State: task.State, Mode: baselineMode(task), TargetObjects: resyncTargetObjects(task), Points: []BaselinePoint{}}
		if targetEngine(proposed) != "tidb" {
			candidate.Reason = errBaselineTarget.Error()
		} else if !baselineCompatible(proposed, task) {
			candidate.Reason = "源连接、同步模式、对象映射或恢复策略不一致；请调整配置或进入原任务处理"
		} else if _, err := c.runner.resyncCandidate(task.ID); err != nil {
			candidate.Reason = err.Error()
		} else {
			candidate.CanReset = true
			if task.ResyncPending {
				candidate.Reason = "上次重新全量尚未完成，只能重新开始"
			} else if task.BaselinePending {
				candidate.Reason = "基线导入尚未完成，请重试原导入操作或重新开始"
			} else {
				evidence, err := c.inspectBaseline(ctx, task)
				if err == nil {
					err = baselineTransition(proposed, task, evidence)
				}
				if err != nil {
					candidate.Reason = c.redactTaskSecrets(task.ID, err.Error())
				} else {
					candidate.Points, candidate.CanResume = evidence.Points, true
					candidate.Fingerprint = baselineFingerprint(task, evidence)
					candidate.Reason = "目标表与原任务配置对应且存在恢复点；新任务独立恢复，启动时由引擎复核恢复状态和源端历史"
				}
			}
		}
		out = append(out, candidate)
	}
	return out, nil
}

func baselineFingerprint(task Task, evidence baselineEvidence) string {
	data, _ := json.Marshal(struct {
		Task     Task
		Evidence baselineEvidence
	}{task, evidence})
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (c *Controller) inspectBaseline(ctx context.Context, task Task) (baselineEvidence, error) {
	if err := c.store.checkSCNBaselineImport(task); err != nil {
		return baselineEvidence{}, err
	}
	if c.baselineProbe != nil {
		return c.baselineProbe(ctx, task)
	}
	password, err := os.ReadFile(c.store.path(task.ID, "target.pwd"))
	if err != nil {
		return baselineEvidence{}, err
	}
	target := task.Target
	target.Password = string(password)
	db, err := openDB(ctx, "tidb", target)
	if err != nil {
		return baselineEvidence{}, fmt.Errorf("检查目标基线失败: %w", err)
	}
	defer db.Close()
	if err := refuseManagedOracleBaseline(ctx, db, task); err != nil {
		return baselineEvidence{}, err
	}
	certificates, err := c.readBaselineCertificates(ctx, db, task)
	if err != nil {
		return baselineEvidence{}, err
	}
	if len(certificates) > 0 {
		evidence := baselineEvidence{Certificates: certificates}
		for _, kind := range kinds(task) {
			certificate := certificates[kind]
			evidence.Points = append(evidence.Points, BaselinePoint{Kind: kind, Position: "快照 SCN=" + certificate.SnapshotSCN + "；日志回放起点=" + strconv.FormatUint(certificate.Checkpoint.Position.Offset, 10)})
		}
		raw, _ := json.Marshal(certificates)
		sum := sha256.Sum256(raw)
		evidence.Digest = hex.EncodeToString(sum[:])
		return evidence, nil
	}
	return readBaselineEvidence(ctx, db, task)
}

func readBaselineEvidence(ctx context.Context, db *sql.DB, task Task) (baselineEvidence, error) {
	if scnResultPolling(task) {
		return baselineEvidence{}, errSCNResultBaselineImport
	}
	var evidence baselineEvidence
	hash := sha256.New()
	add := func(values ...string) { data, _ := json.Marshal(values); hash.Write(data) }
	for _, object := range task.Objects {
		var tableID, created string
		if err := db.QueryRowContext(ctx, "SELECT TIDB_TABLE_ID, COALESCE(CREATE_TIME, '') FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", object.TargetSchema, object.TargetTable).Scan(&tableID, &created); err != nil {
			return evidence, fmt.Errorf("目标表 %s.%s 不存在或无法检查: %w", object.TargetSchema, object.TargetTable, err)
		}
		var one int
		query := "SELECT 1 FROM `" + object.TargetSchema + "`.`" + object.TargetTable + "` LIMIT 1"
		if err := db.QueryRowContext(ctx, query).Scan(&one); err != nil {
			if err == sql.ErrNoRows {
				return evidence, fmt.Errorf("目标表 %s.%s 为空，不能确认原数据仍在，请选择重新开始", object.TargetSchema, object.TargetTable)
			}
			return evidence, err
		}
		add(object.TargetSchema, object.TargetTable, tableID, created)
	}
	for _, kind := range kinds(task) {
		name := task.ID + "_" + kind
		prefix := name + "."
		rows, err := db.QueryContext(ctx, `SELECT applier_name, position_file, position_offset, commit_seq, source_commit_id, source_commit_time FROM tidb_cdc.external_source_checkpoint WHERE (applier_name=? OR SUBSTR(applier_name,1,?)=?) AND source_id=? ORDER BY applier_name`, name, len(prefix), prefix, task.Engine+":"+task.ID+":"+kind)
		if err != nil {
			return evidence, fmt.Errorf("无法读取任务恢复点，请先检查原任务: %w", err)
		}
		before := len(evidence.Points)
		for rows.Next() {
			var applier, file, offset, seq, commitID, commitTime string
			if err := rows.Scan(&applier, &file, &offset, &seq, &commitID, &commitTime); err != nil {
				rows.Close()
				return evidence, err
			}
			if strings.Contains(file, "pending") {
				rows.Close()
				return evidence, fmt.Errorf("原任务尚有待完成的恢复事务，请先在原任务完成恢复后再导入基线")
			}
			evidence.CheckpointNames = append(evidence.CheckpointNames, applier)
			add(applier, file, offset, seq, commitID, commitTime)
			// Dot-suffixed policy markers are not source positions. Isolation
			// coordinators use their base/per-object checkpoint names instead.
			if applier == name || strings.HasPrefix(applier, name+".oi.") && !strings.Contains(strings.TrimPrefix(applier, name+".oi."), ".") {
				evidence.Points = append(evidence.Points, BaselinePoint{Kind: kind, Position: file + ":" + offset})
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return evidence, err
		}
		if len(evidence.Points) == before {
			return evidence, fmt.Errorf("%s 没有可恢复的位置；仅有目标数据不能推断 SCN", kind)
		}
		// Bind all snapshot, clock and handoff metadata to the review. Keep
		// large progress payloads out of responses; only stream them into hash.
		for _, spec := range []struct{ table, key, value string }{{"external_source_snapshot_progress", "record_id", "progress"}, {"external_source_watermarks", "source_table", "watermark"}, {"external_source_incarnation", "source_id", "incarnation"}} {
			query := "SELECT applier_name, " + spec.key + ", " + spec.value + " FROM tidb_cdc." + spec.table + " WHERE applier_name=? OR SUBSTR(applier_name,1,?)=? ORDER BY applier_name, " + spec.key
			rows, err := db.QueryContext(ctx, query, name, len(prefix), prefix)
			if err != nil {
				if missingStateTable(err) {
					add(spec.table, "absent")
					continue
				}
				return evidence, err
			}
			count := 0
			for rows.Next() {
				var applier, key string
				var value sql.NullString
				if err := rows.Scan(&applier, &key, &value); err != nil {
					rows.Close()
					return evidence, err
				}
				if spec.table == "external_source_watermarks" {
					if err := validateBaselineWatermark(key, value.String); err != nil {
						rows.Close()
						return evidence, err
					}
				}
				add(spec.table, applier, key, value.String)
				count++
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return evidence, err
			}
			add(spec.table, strconv.Itoa(count))
		}
	}
	evidence.Digest = hex.EncodeToString(hash.Sum(nil))
	return evidence, nil
}

// Recovery markers are protocols, not ordinary table watermarks. Check them
// both when advertising a baseline and when copying its current SQL state.
func validateBaselineWatermark(key, value string) error {
	switch key {
	case "__oracle_fingerprint_heal_v1__":
		var state struct{ Phase string }
		if err := json.Unmarshal([]byte(value), &state); err != nil {
			return fmt.Errorf("无法读取原任务的指纹自愈状态: %w", err)
		}
		if state.Phase == "pending" {
			return fmt.Errorf("原任务的指纹自愈尚未完成，请先在原任务完成恢复；当前不支持跨任务迁移指纹自愈基线")
		}
		// Even a completed repair owns a live log journal in the donor's
		// private directory. Until that protocol can be migrated independently,
		// neither copying its path nor dropping the marker is safe.
		return fmt.Errorf("指纹自愈基线依赖原任务的私有恢复日志，暂不支持跨任务接续；请在原任务继续或选择重新开始")
	case "#handoff":
		var state struct {
			ViewRepair bool `json:"view_repair"`
		}
		if err := json.Unmarshal([]byte(value), &state); err != nil {
			return err
		}
		if state.ViewRepair {
			return fmt.Errorf("原任务的视图交接修复尚未完成，请先恢复原任务")
		}
	}
	return nil
}
