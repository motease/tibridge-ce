// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

const workerLaunchMarker = `["task worker launch"]`
const structureFailureTitle = "结构同步失败（"
const engineStructureFailure = "[initial_structure_failed] "

type structureFailure struct {
	Object string `json:"object"`
	Reason string `json:"reason"`
}

func structureFailureSummary(failures []structureFailure) string {
	var report strings.Builder
	fmt.Fprintf(&report, "%s%d 项）", structureFailureTitle, len(failures))
	for _, item := range failures {
		fmt.Fprintf(&report, "\n%s：%s", item.Object, item.Reason)
	}
	return report.String()
}

// Decode only the terminal report. SQL identifiers and reasons may contain
// brackets, quotes or newlines, and may be escaped again in a log field.
func engineStructureSummary(reason string) string {
	_, data, ok := strings.Cut(reason, engineStructureFailure)
	if !ok {
		return ""
	}
	var failures []structureFailure
	if err := json.NewDecoder(strings.NewReader(data)).Decode(&failures); err != nil || len(failures) == 0 {
		return ""
	}
	return structureFailureSummary(failures)
}

// Only deterministic failures observed in the capture are held for correction.
// Oracle disconnects/timeouts, TiDB write conflicts and ordinary schema-recovery
// errors retain their existing retry policy.
func needsTaskCorrection(reason string) bool {
	s := strings.ToLower(reason)
	if strings.Contains(s, structureFailureTitle) || strings.Contains(s, "[manual_recovery_required]") ||
		strings.Contains(s, "[cdc:errexternalsourceprecisionloss]") || strings.Contains(s, "目标缺少映射列") ||
		strings.Contains(s, "sql server target collation does not support supplementary characters") ||
		strings.Contains(s, "[cdc:errsqltargetinvalidconfig]") && strings.Contains(s, "sql server rejected target dml") {
		return true
	}
	// Older collectors cannot emit the typed recovery marker yet.
	if strings.Contains(s, "target is empty but row identities remain") ||
		strings.Contains(s, "replacing the target would discard stable row identities") ||
		strings.Contains(s, "row identity schema changed") || strings.Contains(s, "unsupported row identity version") ||
		strings.Contains(s, "has a zero snapshot or restart scn") {
		return true
	}
	if strings.Contains(s, "view task memory threshold reached") {
		return true
	}
	for _, deterministic := range []string{
		"--mysql-consistent-snapshot requires mysql full row metadata",
		"requires --view-whole-refresh=true for result reconciliation",
		"snapshot clock proof is missing or changed",
		"snapshot slices have no stable clock proof",
		"clock-dependent sliced snapshots require persisted object progress",
		"fixed scn fusion cannot snapshot a view with clock dependent results",
	} {
		if strings.Contains(s, deterministic) {
			return true
		}
	}
	if strings.Contains(s, "scn view clock ") && !strings.Contains(s, "definition changed while expanding its clock") {
		return true
	}
	if strings.Contains(s, "errexternalsourceconvertvalue") {
		return strings.Contains(s, "data too long") || strings.Contains(s, "not numeric text") ||
			strings.Contains(s, "has more digits than")
	}
	return strings.Contains(s, "errexternalsourceschemadrift") &&
		strings.Contains(s, "source columns ") && strings.Contains(s, "do not exist in the target table")
}

// Process.Wait returns only an exit status. Read the final error of the latest
// run, never an older failure followed by a new process or a different error.
func taskCorrectionFromLog(output string) string {
	lines := strings.Split(latestTiCDCRun(output), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if strings.Contains(line, "applier exited with error") || strings.Contains(line, "同步组件 exited with error") || strings.Contains(line, "TiDB 原生同步失败") {
			reason := ""
			if match := pipelineErrorField.FindStringSubmatch(line); len(match) == 2 {
				reason = match[1]
				if value, err := strconv.Unquote(reason); err == nil {
					reason = value
				}
			}
			if summary := engineStructureSummary(reason); summary != "" {
				return summary
			}
			if needsTaskCorrection(reason) {
				return reason
			}
			return ""
		}
		if summary := engineStructureSummary(line); summary != "" {
			return summary
		}
		if strings.HasPrefix(line, "[CDC:") || strings.HasPrefix(line, "[增量捕获:") || strings.HasPrefix(line, "[manual_recovery_required]") || strings.HasPrefix(line, "the initial snapshot is incomplete") {
			if needsTaskCorrection(line) {
				return line
			}
			return ""
		}
	}
	return ""
}
