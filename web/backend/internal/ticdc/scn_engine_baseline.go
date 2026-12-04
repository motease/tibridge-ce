// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"strconv"
	"strings"
	"time"
)

// This is an engine-owned recovery document, not a fabricated initial-copy
// checkpoint. Web only restores scheduling/display state from its receipt.
type scnEngineBaseline struct {
	Version     int    `json:"version"`
	ID          string `json:"id"`
	Applier     string `json:"applier"`
	SourceID    string `json:"source_id"`
	Mapping     string `json:"mapping"`
	TaskScope   string `json:"task_scope"`
	Phase       string `json:"phase"`
	SCN         string `json:"scn"`
	Lower       string `json:"lower"`
	CompletedAt string `json:"completed_at"`
}

// A child can outlive Web. Keep its writer fence until it exits, then read the
// engine's durable result again rather than relying on Web's startup snapshot.
func (r *runner) reconcileSCNResultWorker(task Task) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.store.get(task.ID)
	if !ok || t.SCNSync == nil {
		return false
	}
	state := t.SCNSync
	active := state.State == "running" || state.State == "requested"
	workerPID := false
	for kind := range t.PIDs {
		workerPID = workerPID || strings.HasPrefix(kind, "scn-")
	}
	queued := state.State == "requested" && state.PlannedMode != "" && !scnResultPolling(t)
	if !(queued || active && scnRunMode(*state) == "result" || scnResultPolling(t) && workerPID) {
		return false
	}
	if r.preflight[t.ID] {
		return true
	}
	if queued {
		proof := t
		r.store.restoreSCNEngineBaseline(&proof)
		if !scnResultPolling(proof) {
			// A lost queue entry has no writer intent. Ordinary CDC may still
			// be alive (especially behind hot Web); leave its PIDs untouched.
			processes, err := r.findTaskProcesses(t)
			if err != nil {
				return true
			}
			for _, p := range processes {
				if strings.HasPrefix(p.kind, "scn-") && processAlive(p.pid) {
					return true
				}
			}
			for kind, pid := range t.PIDs {
				if strings.HasPrefix(kind, "scn-") && processAlive(pid) {
					return true
				}
			}
			_ = r.store.update(t.ID, func(current *Task) error {
				if current.SCNSync != nil && current.SCNSync.ID == state.ID {
					v := cloneSCNSync(*current.SCNSync)
					v.State, v.PlannedMode = "waiting", ""
					current.SCNSync = &v
				}
				return nil
			})
			return true
		}
	}
	if len(r.processes[t.ID]) > 0 || r.requireNoResidualProcesses(t) != nil {
		return true
	}
	_ = r.store.update(t.ID, func(current *Task) error {
		if current.SCNSync == nil || current.SCNSync.ID != state.ID {
			return nil
		}
		r.store.restoreSCNEngineBaseline(current)
		v := cloneSCNSync(*current.SCNSync)
		if v.State != "completed" {
			v.State, v.FinishedAt = "failed", time.Now().UTC().Format(time.RFC3339)
			if v.Error == "" {
				v.Error = "补差进程中断；下次补差将重新核对目标结果，成功基线保留"
			}
		}
		v.PlannedMode = ""
		current.SCNSync = &v
		current.PID, current.PIDs = 0, nil
		if scnResultPolling(*current) {
			current.AutoResume = false
			if current.State == "running" || current.State == "starting" || current.State == "interrupted" {
				if taskSnapshotOnly(*current) {
					current.State = "completed"
				} else {
					current.State = "stopped"
				}
			}
		}
		return nil
	})
	return true
}

func scnEngineTaskScope(t Task) string {
	raw, _ := json.Marshal([]any{scnTaskScope(t), t.Watermark, taskTimeZone(t)})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s *store) restoreSCNEngineBaseline(t *Task) {
	if t.Engine != "oracle" {
		return
	}
	state := SCNSyncState{}
	if t.SCNSync != nil {
		state = cloneSCNSync(*t.SCNSync)
	}
	if state.Baseline == nil {
		state.Baseline = map[string]string{}
	}
	if state.Lower == nil {
		state.Lower = map[string]string{}
	}
	if state.Upper == nil {
		state.Upper = map[string]string{}
	}
	found, complete := false, true
	id, finished := "", ""
	var restoreErr error
	for _, kind := range kinds(*t) {
		raw, err := os.ReadFile(s.path(t.ID, "source-state/scn-results/"+t.ID+"_"+kind+".json"))
		if os.IsNotExist(err) {
			complete = false
			continue
		}
		found = true
		var b scnEngineBaseline
		if err == nil {
			err = json.Unmarshal(raw, &b)
		}
		if err == nil {
			mapping, readErr := os.ReadFile(s.path(t.ID, kind+"s.json"))
			sum := sha256.Sum256(mapping)
			if readErr != nil || b.Version != 1 || b.ID == "" || b.Applier != t.ID+"_"+kind || b.SourceID != "oracle:"+t.ID+":"+kind || b.TaskScope != scnEngineTaskScope(*t) || b.Mapping != hex.EncodeToString(sum[:]) || b.Phase != "pending" && b.Phase != "completed" {
				err = fmt.Errorf("%s 引擎 SCN 基线与当前任务不匹配", kind)
			}
		}
		if err == nil && (b.SCN != "" || b.Phase == "completed") {
			scn, parseErr := strconv.ParseUint(b.SCN, 10, 64)
			_, timeErr := time.Parse(time.RFC3339Nano, b.CompletedAt)
			if parseErr != nil || scn == 0 || timeErr != nil {
				err = fmt.Errorf("%s 引擎 SCN 成功基线无效", kind)
			}
		}
		if err != nil {
			restoreErr = err
			complete = false
			continue
		}
		if b.SCN != "" {
			state.Baseline[kind], state.Upper[kind] = b.SCN, b.SCN
			state.Lower[kind] = b.Lower
		}
		if b.Phase != "completed" || id != "" && id != b.ID {
			complete = false
		}
		id = b.ID
		if b.CompletedAt > finished {
			finished = b.CompletedAt
		}
	}
	if !found {
		return
	}
	state.Mode, state.Compatibility = "result", !taskSnapshotOnly(*t)
	// A newer queued/partial round must not be reported as complete merely
	// because its predecessor published a baseline.
	if complete && (state.ID == "" || state.ID == id || state.State != "running" && state.State != "requested" && state.State != "failed") {
		state.ID, state.State, state.LastSuccessAt, state.FinishedAt, state.Error = id, "completed", finished, finished, ""
		state.Upper = maps.Clone(state.Baseline)
	}
	if restoreErr != nil {
		state.State, state.Error = "failed", restoreErr.Error()
	}
	t.SCNSync, t.AutoResume = &state, false
	if t.State == "interrupted" {
		if taskSnapshotOnly(*t) {
			t.State = "completed"
		} else {
			t.State = "stopped"
		}
	}
}
