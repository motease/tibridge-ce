// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// UsedSCN is unknown for old tasks without execution evidence. A LogMiner
// checkpoint is not, by itself, proof of a fixed-SCN initial read.
type SnapshotBaseline struct {
	Scope       string `json:"scope,omitempty"`
	Version     int    `json:"version"`
	Applier     string `json:"applier"`
	SourceID    string `json:"source_id"`
	Complete    bool   `json:"complete"`
	Method      string `json:"method"`
	UsedSCN     *bool  `json:"used_scn"`
	SnapshotSCN string `json:"snapshot_scn,omitempty"`
	StartedAt   string `json:"started_at,omitempty"`
	CompletedAt string `json:"completed_at,omitempty"`
	Evidence    string `json:"evidence,omitempty"`
}

func (r *runner) snapshotBaselines(t Task, points []Checkpoint, persist bool) map[string]SnapshotBaseline {
	r.mu.Lock()
	defer r.mu.Unlock()
	if current, ok := r.store.get(t.ID); ok && (current.ResyncPending || current.BaselinePending || current.LastStartedAt != t.LastStartedAt) {
		persist = false
		points = nil
	}
	result := map[string]SnapshotBaseline{}
	for _, kind := range kinds(t) {
		path := r.store.path(t.ID, kind+"-snapshot-baseline.json")
		baseline := SnapshotBaseline{Scope: scnTaskScope(t), Version: 1, Applier: t.ID + "_" + kind, SourceID: t.Engine + ":" + t.ID + ":" + kind, Method: "unknown", Evidence: "历史任务未记录全量读取方式，不能从增量检查点反推"}
		if data, err := os.ReadFile(path); err == nil {
			var saved SnapshotBaseline
			if json.Unmarshal(data, &saved) == nil && saved.Scope == baseline.Scope && saved.Version == 1 && saved.Applier == baseline.Applier && saved.SourceID == baseline.SourceID {
				baseline = saved
				if saved.Complete {
					result[kind] = saved
					continue
				}
			}
		}
		if data, err := os.ReadFile(r.store.path(t.ID, "baseline-"+kind+".json")); err == nil {
			var certificate struct {
				Complete    bool   `json:"complete"`
				Consistent  bool   `json:"consistent"`
				SnapshotSCN string `json:"snapshot_scn"`
			}
			if json.Unmarshal(data, &certificate) == nil && certificate.Complete && certificate.Consistent && certificate.SnapshotSCN != "" {
				yes := true
				baseline.UsedSCN = &yes
				baseline.Complete = true
				baseline.Method = "oracle-flashback-scn"
				baseline.SnapshotSCN = certificate.SnapshotSCN
				baseline.Evidence = "已完成的一致性全量证书"
			}
		}
		for _, p := range points {
			if p.Kind != kind {
				continue
			}
			if strings.HasPrefix(p.PositionFile, "snapshot:") {
				fixed := !strings.Contains(p.PositionFile, "/current")
				baseline.UsedSCN = &fixed
				baseline.Method = "oracle-current-read"
				if fixed {
					baseline.Method = "oracle-flashback-scn"
					baseline.SnapshotSCN = strconv.FormatUint(p.PositionOffset, 10)
				}
				baseline.StartedAt = t.LastStartedAt
				baseline.Evidence = "全量执行期间采样的持久检查点"
			}
			if p.CommitSeq > 0 && (p.PositionFile == "scn" || p.PositionFile == "wm") && (!taskSnapshotOnly(t) || t.State != "running") {
				baseline.Complete = true
				baseline.CompletedAt = p.UpdatedAt
			}
		}
		if baseline.UsedSCN == nil {
			log, _ := tail(r.store.path(t.ID, kind+".log"), 8<<20)
			log = latestTiCDCRun(log)
			// Short full copies can finish between scheduler samples. The engine
			// logs the actual chosen read mode, independently of requested flags.
			reads := regexp.MustCompile(`oracle logminer snapshot starts reading an object[^\n]*\[scn=([0-9]+)\][^\n]*\[currentRead=(true|false)\]`).FindAllStringSubmatch(log, -1)
			if len(reads) > 0 {
				fixed := true
				scn := reads[0][1]
				for _, m := range reads {
					if m[2] != "false" || m[1] != scn {
						fixed = false
					}
				}
				baseline.UsedSCN = &fixed
				baseline.StartedAt = t.LastStartedAt
				baseline.Method = "oracle-current-read"
				baseline.Evidence = "引擎全量读取日志记录的实际方式"
				if fixed {
					baseline.Method = "oracle-flashback-scn"
					baseline.SnapshotSCN = scn
				}
			}
			for _, p := range points {
				if p.Kind == kind && p.PositionFile == "wm" && p.CommitSeq > 0 && strings.Contains(log, "watermark applier started") && strings.Contains(log, "watermark snapshot only capture completed") {
					no := false
					baseline.UsedSCN = &no
					baseline.Complete = true
					baseline.Method = "watermark-current-read"
					baseline.StartedAt = t.LastStartedAt
					baseline.CompletedAt = p.UpdatedAt
					baseline.Evidence = "全量运行日志及持久 wm 完成检查点；批次序号不是 SCN"
				}
			}
		}
		result[kind] = baseline
		if persist && (baseline.UsedSCN != nil || baseline.Complete) {
			if data, err := json.Marshal(baseline); err == nil {
				_ = writeSCNMetadata(path, data)
			}
		}
	}
	return result
}

func writeSCNMetadata(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".scn-baseline-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), path)
}
