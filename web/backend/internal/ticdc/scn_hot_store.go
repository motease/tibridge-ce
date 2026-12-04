// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
)

// The hot Web owns only this overlay. task.json and CDC lifecycle remain owned
// by the original management process throughout a UI/control-plane upgrade.
type scnHotTask struct {
	Scope       string                 `json:"scope"`
	Config      *IntelligentSyncConfig `json:"config,omitempty"`
	Status      *SCNSyncState          `json:"status,omitempty"`
	WorkerPIDs  map[string]int         `json:"worker_pids,omitempty"`
	WorkerState string                 `json:"worker_state,omitempty"`
}

func scnTaskScope(t Task) string {
	reset := ""
	if t.ResyncProgress != nil {
		reset = t.ResyncProgress.StartedAt
	}
	raw, _ := json.Marshal([]any{t.ID, t.Source, t.Target, t.Objects, t.CaptureMode, reset})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s *store) loadHotTaskLocked(id string) {
	if !ValidTaskID(id) {
		return
	}
	raw, err := os.ReadFile(s.path(id, "task.json"))
	if err != nil {
		return
	}
	var t Task
	if decodeStoredTask(raw, &t) != nil || t.ID != id {
		return
	}
	var overlay scnHotTask
	if raw, err = os.ReadFile(s.path(id, "scn-hot.json")); err == nil && json.Unmarshal(raw, &overlay) == nil && overlay.Scope == scnTaskScope(t) {
		t.IntelligentSync, t.SCNSync = overlay.Config, overlay.Status
		if len(overlay.WorkerPIDs) > 0 {
			t.PIDs = overlay.WorkerPIDs
			t.PID = 0
			for _, pid := range t.PIDs {
				t.PID = pid
			}
			if overlay.WorkerState != "" {
				t.State = overlay.WorkerState
			}
		}
	}
	s.restoreSCNEngineBaseline(&t)
	s.tasks[id] = &t
}

func (s *store) saveHotTaskLocked(t *Task) error {
	overlay := scnHotTask{Scope: scnTaskScope(*t), Config: t.IntelligentSync, Status: t.SCNSync, WorkerPIDs: map[string]int{}}
	for kind, pid := range t.PIDs {
		if strings.HasPrefix(kind, "scn-") {
			overlay.WorkerPIDs[kind] = pid
			overlay.WorkerState = t.State
		}
	}
	raw, err := json.Marshal(overlay)
	if err != nil {
		return err
	}
	return writeSCNMetadata(s.path(t.ID, "scn-hot.json"), raw)
}

func (s *store) listHotTasksLocked() {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			s.loadHotTaskLocked(e.Name())
		}
	}
	for id := range s.tasks {
		if _, err := os.Stat(filepath.Join(s.dir, id, "task.json")); os.IsNotExist(err) {
			delete(s.tasks, id)
		}
	}
}
