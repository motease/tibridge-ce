// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
)

// A result baseline owns subsequent writes. Replaying the original checkpoint
// after a result repair could overwrite newer rows, so it stays paused.
func scnResultPolling(t Task) bool { return t.SCNSync != nil && t.SCNSync.Mode == "result" }
func scnRunMode(state SCNSyncState) string {
	if state.PlannedMode != "" {
		return state.PlannedMode
	}
	return state.Mode
}
func scnScheduleOwned(t Task) bool {
	return taskSnapshotOnly(t) && t.State == "completed" || scnResultPolling(t) && (t.State == "paused" || t.State == "stopped" || t.State == "completed")
}
func scnExecutionMode(t Task) string {
	if taskSnapshotOnly(t) || scnResultPolling(t) || t.State != "running" || runtimeSCNRepairUnsupported(t) != "" || t.Watermark != nil && (t.Watermark.SnapshotFrom != "" || t.Watermark.SnapshotTo != "") {
		return "result"
	}
	return "native"
}

func (r *runner) validateSCNCompletionEvidence(t Task, points []Checkpoint) ([]Checkpoint, error) {
	if t.ObjectFailurePolicy == "isolate" {
		for _, kind := range kinds(t) {
			doc, err := readObjectState(r.store, t, kind)
			if err != nil {
				return nil, fmt.Errorf("%s 全量完成证明不可读取: %w", kind, err)
			}
			for _, obj := range doc.Objects {
				if obj.Cohort == "" || obj.Stage != "stream" {
					return nil, fmt.Errorf("%s 首次全量尚未完成", obj.Source)
				}
				found := false
				for _, p := range points {
					if p.Kind == kind && p.ApplierName == t.ID+"_"+kind+".oi."+obj.Cohort && p.CommitSeq > 0 && (p.PositionFile == "scn" || p.PositionFile == "wm") {
						found = true
					}
				}
				if !found {
					return nil, fmt.Errorf("%s 缺少已完成全量的子进程检查点", obj.Source)
				}
			}
		}
	}
	return points, nil
}

// The parent already checked durable completion and holds the task reservation.
// Bind that proof to this operation and exact mapping before launching the same
// engine command; isolated/linked tasks have no conventional task-wide owner.
func (r *runner) writeSCNCompletionProof(t Task, state SCNSyncState, kind string) error {
	raw, err := os.ReadFile(r.store.path(t.ID, kind+"s.json"))
	if err != nil {
		return err
	}
	sum := sha256.Sum256(raw)
	proof := struct {
		ID, Applier, SourceID, Mapping string
		Complete                       bool
	}{state.ID, t.ID + "_" + kind, "oracle:" + t.ID + ":" + kind, hex.EncodeToString(sum[:]), true}
	raw, err = json.Marshal(proof)
	if err != nil {
		return err
	}
	if filters := scnRangeFilters(t, kind); len(filters) > 0 {
		data, err := json.Marshal(filters)
		if err != nil {
			return err
		}
		if err := writeSCNMetadata(r.store.path(t.ID, "scn-"+kind+"-"+state.ID+"-filters.json"), data); err != nil {
			return err
		}
	}
	return writeSCNMetadata(r.store.path(t.ID, "scn-"+kind+"-"+state.ID+"-proof.json"), raw)
}

func scnRangeFilters(t Task, kind string) map[string][]CompareFilter {
	filters := map[string][]CompareFilter{}
	if t.Watermark == nil || kind != "table" {
		return filters
	}
	for _, object := range t.Objects {
		if object.Kind != "table" {
			continue
		}
		if t.Watermark.SnapshotFrom != "" {
			filters[object.Source] = append(filters[object.Source], CompareFilter{Column: object.Watermark, Op: "ge", Values: []string{t.Watermark.SnapshotFrom}})
		}
		if taskSnapshotOnly(t) && t.Watermark.SnapshotTo != "" {
			filters[object.Source] = append(filters[object.Source], CompareFilter{Column: object.Watermark, Op: "le", Values: []string{t.Watermark.SnapshotTo}})
		}
	}
	return filters
}
