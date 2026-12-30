// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const objectIsolationCapability = "oracle-object-isolation-v1"

type ObjectRuntime struct {
	Resnapshot   bool     `json:"resnapshot,omitempty"`
	JoinID       string   `json:"join_id,omitempty"`
	Source       string   `json:"source"`
	Kind         string   `json:"kind"`
	Target       string   `json:"target"`
	Key          []string `json:"key,omitempty"`
	State        string   `json:"state"`
	Stage        string   `json:"stage,omitempty"`
	Code         string   `json:"code,omitempty"`
	Reason       string   `json:"reason,omitempty"`
	Cohort       string   `json:"cohort,omitempty"`
	WorkerPID    int      `json:"worker_pid,omitempty"`
	RetryPending bool     `json:"retry_pending,omitempty"`
}

type ObjectRuntimeReport struct {
	Enabled      bool            `json:"enabled"`
	Partial      bool            `json:"partial"`
	Failed       int             `json:"failed"`
	Initializing int             `json:"initializing"`
	Running      int             `json:"running"`
	Objects      []ObjectRuntime `json:"objects"`
	Error        string          `json:"error,omitempty"`
	UpdatedAt    string          `json:"updated_at,omitempty"`
}

type objectStateDocument struct {
	Version    int             `json:"version"`
	Capability string          `json:"capability"`
	Identity   string          `json:"identity"`
	JoinCohort string          `json:"join_cohort"`
	Objects    []ObjectRuntime `json:"objects"`
	RetryIDs   []string        `json:"retry_ids"`
	UpdatedAt  string          `json:"updated_at"`
}

type ObjectRetryRequest struct {
	Source string `json:"source"`
}

type objectRetryRecord struct {
	ID     string `json:"id"`
	Source string `json:"source"`
}

func readObjectJSON(path string, v any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, (8<<20)+1))
	if err != nil {
		return err
	}
	if len(data) > 8<<20 {
		return errors.New("对象状态文件过大")
	}
	return json.Unmarshal(data, v)
}

func readObjectState(s *store, t Task, kind string) (objectStateDocument, error) {
	var doc objectStateDocument
	if err := readObjectJSON(s.path(t.ID, kind+"-objects.json"), &doc); err != nil {
		return doc, err
	}
	if doc.Version != 1 || doc.Capability != objectIsolationCapability || doc.Identity == "" {
		return doc, errors.New("对象状态协议不匹配，请检查引擎版本")
	}
	expected := map[string]Object{}
	for _, obj := range t.Objects {
		if obj.Kind == kind {
			expected[obj.Source] = obj
		}
	}
	// The receipt, coordinator ledger and expanded parent mapping can be
	// published in either order. Only show configured objects, and never
	// infer a new table's health or PID from another member of its cohort.
	if kind == "table" {
		merged := make(map[string]string, len(t.merged))
		for _, m := range t.merged {
			merged[m.Source] = m.ID
		}
		visible := doc.Objects[:0]
		seen := map[string]bool{}
		for _, entry := range doc.Objects {
			if seen[entry.Source] {
				return doc, errors.New("对象状态包含重复对象")
			}
			seen[entry.Source] = true
			if entry.JoinID != "" {
				if !joinWorkerName.MatchString(entry.JoinID) {
					return doc, errors.New("无效的表交接记录")
				}
				if _, ok := expected[entry.Source]; !ok {
					var receipt struct {
						Rule   Object
						Engine string
						End    uint64
					}
					if err := readObjectJSON(filepath.Join(s.joinRoot(t.ID), entry.JoinID, "joined"), &receipt); err != nil || receipt.Engine != t.Engine || receipt.End == 0 || receipt.Rule.Source != entry.Source {
						return doc, errors.New("对象状态与表交接记录不一致")
					}
					continue
				}
				if merged[entry.Source] != entry.JoinID {
					return doc, errors.New("对象状态与任务映射不一致")
				}
				entry.JoinID = ""
			}
			visible = append(visible, entry)
		}
		doc.Objects = visible
		for _, m := range t.merged {
			if !seen[m.Source] {
				doc.Objects = append(doc.Objects, ObjectRuntime{Source: m.Source, State: "initializing", Stage: "stream"})
			}
		}
	}
	if len(expected) != len(doc.Objects) {
		return doc, errors.New("对象状态与任务映射不一致")
	}
	secrets := taskSecrets(s, t.ID)
	for i := range doc.Objects {
		obj := &doc.Objects[i]
		configured, ok := expected[obj.Source]
		if !ok {
			return doc, errors.New("对象状态包含不属于本任务的对象")
		}
		delete(expected, obj.Source)
		switch obj.State {
		case "failed", "initializing", "running", "paused":
		default:
			return doc, errors.New("未知的对象状态")
		}
		if obj.Cohort != "" && obj.Cohort != "base" {
			if len(obj.Cohort) != 24 {
				return doc, errors.New("未知的采集组")
			}
			if _, err := hex.DecodeString(obj.Cohort); err != nil {
				return doc, errors.New("未知的采集组")
			}
		}
		obj.Kind = kind
		obj.Target = configured.TargetSchema + "." + configured.TargetTable
		obj.Key = configured.Key
		obj.Reason = RedactPublicText(obj.Reason, secrets...)
		obj.Code = RedactPublicText(obj.Code, secrets...)
	}
	return doc, nil
}

func objectRuntimeReport(s *store, t Task) ObjectRuntimeReport {
	out := ObjectRuntimeReport{Enabled: t.ObjectFailurePolicy == "isolate", Objects: []ObjectRuntime{}}
	if !out.Enabled {
		return out
	}
	for _, kind := range kinds(t) {
		doc, err := readObjectState(s, t, kind)
		if err != nil {
			if !os.IsNotExist(err) {
				out.Error = "对象状态不可用，请查看日志或检查映射"
			}
			for _, obj := range t.Objects {
				if obj.Kind == kind {
					out.Objects = append(out.Objects, ObjectRuntime{Source: obj.Source, Kind: kind, Target: obj.TargetSchema + "." + obj.TargetTable, Key: obj.Key, State: "unknown"})
				}
			}
			continue
		}
		if doc.UpdatedAt > out.UpdatedAt {
			out.UpdatedAt = doc.UpdatedAt
		}
		reportedAt, reportTimeErr := time.Parse(time.RFC3339Nano, doc.UpdatedAt)
		startedAt, startTimeErr := time.Parse(time.RFC3339Nano, t.LastStartedAt)
		awaitingNewProcess := reportTimeErr == nil && startTimeErr == nil && reportedAt.Before(startedAt)
		var requests []objectRetryRecord
		_ = readObjectJSON(s.path(t.ID, kind+"-object-retries.json"), &requests)
		acked := map[string]bool{}
		for _, id := range doc.RetryIDs {
			acked[id] = true
		}
		for _, obj := range doc.Objects {
			for _, request := range requests {
				if !acked[request.ID] && request.Source == obj.Source {
					obj.RetryPending = true
				}
			}
			// A saved running state is not evidence of a live worker after a
			// platform stop/crash. Preserve failed objects for diagnosis.
			if obj.State != "failed" && t.State != "running" && t.State != "starting" {
				obj.State = t.State
			} else if obj.State != "failed" && awaitingNewProcess {
				// A previous process's paused/running report cannot describe a
				// newly started coordinator before it publishes fresh state.
				obj.State, obj.Stage, obj.WorkerPID = "unknown", "", 0
			}
			if obj.State == "failed" {
				out.Failed++
			}
			if obj.State == "initializing" {
				out.Initializing++
			}
			if obj.State == "running" {
				out.Running++
			}
			out.Objects = append(out.Objects, obj)
		}
	}
	out.Partial = out.Failed > 0
	return out
}

func (c *Controller) objectAffected(t Task) bool {
	if t.ObjectFailurePolicy != "isolate" || t.State != "running" && t.State != "starting" {
		return false
	}
	report := objectRuntimeReport(c.store, t)
	return report.Partial || report.Error != ""
}

func (c *Controller) RetryObject(id string, request ObjectRetryRequest) error {
	r := c.runner
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.store.get(id)
	if !ok {
		return os.ErrNotExist
	}
	if t.ObjectFailurePolicy != "isolate" {
		return errors.New("当前任务未启用对象隔离；已有检查点的任务请克隆为新任务")
	}
	if t.State != "running" || r.comparing[id] || r.resyncing[id] || r.stopping[id] || r.pausing[id] {
		return errors.New("请在任务运行且未校验时重试失败对象")
	}
	for _, configured := range t.Objects {
		if configured.Source != request.Source {
			continue
		}
		cmd := r.processes[id][configured.Kind]
		if cmd == nil || cmd.Process == nil || !processAlive(cmd.Process.Pid) {
			return errors.New("对象协调进程未运行，请先恢复任务")
		}
		doc, err := readObjectState(r.store, t, configured.Kind)
		if err != nil {
			return errors.New("无法核实对象状态，拒绝重试")
		}
		for _, obj := range doc.Objects {
			if obj.Source != request.Source {
				continue
			}
			if obj.State != "failed" {
				return errors.New("只能重试已失败的对象")
			}
			path := r.store.path(id, configured.Kind+"-object-retries.json")
			var requests []objectRetryRecord
			if err = readObjectJSON(path, &requests); err != nil && !os.IsNotExist(err) {
				return errors.New("对象重试记录不可读")
			}
			acked := map[string]bool{}
			for _, ack := range doc.RetryIDs {
				acked[ack] = true
			}
			for _, old := range requests {
				if old.Source == obj.Source && !acked[old.ID] {
					return nil
				}
			}
			var pending []objectRetryRecord
			for _, old := range requests {
				if !acked[old.ID] {
					pending = append(pending, old)
				}
			}
			var token [16]byte
			if _, err = rand.Read(token[:]); err != nil {
				return err
			}
			pending = append(pending, objectRetryRecord{ID: hex.EncodeToString(token[:]), Source: obj.Source})
			data, _ := json.Marshal(pending)
			f, err := os.CreateTemp(r.store.path(id, ""), ".object-retry-*")
			if err != nil {
				return err
			}
			defer os.Remove(f.Name())
			err = f.Chmod(0600)
			if err == nil {
				_, err = f.Write(data)
			}
			if err == nil {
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
	}
	return fmt.Errorf("对象 %s 不属于本任务", RedactPublicText(strings.TrimSpace(request.Source), taskSecrets(r.store, id)...))
}
