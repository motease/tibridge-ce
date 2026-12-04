// Copyright 2026 TenSafe, Inc.

package ticdc

import "strings"

// DatafileSnapshot is the datafile full load of a task.
type DatafileSnapshot struct {
	Dir string `json:"dir"`
	// CompletedAt is set once the table applier has left the datafile
	// snapshot: later starts take --snapshot auto and no longer read Dir, so
	// the copies can be removed.
	CompletedAt string `json:"completed_at,omitempty"`
	// ViewDir is the view export the Views of a log task load from; empty
	// reads them with queries. ViewCompletedAt is CompletedAt of the View
	// applier.
	ViewDir         string `json:"view_dir,omitempty"`
	ViewCompletedAt string `json:"view_completed_at,omitempty"`
	// Uncommitted is how an offline load takes the rows a transaction held
	// during the copy: "" (fail) or "committed".
	Uncommitted string `json:"uncommitted,omitempty"`
	// LOBMaxMB bounds a CLOB, NCLOB or BLOB value of an offline load and its
	// comparisons (--lob-max-bytes); 0 is the default of TiCDC, 4 MiB.
	LOBMaxMB int `json:"lob_max_mb,omitempty"`
}

// datafileSnapshotOnly reports an offline load: a full-only task (capture
// mode snapshot) whose tables are loaded from the export directory by
// "cdc source oracle datafile-load", without the source database.
func datafileSnapshotOnly(t Task) bool {
	return t.Engine == "oracle" && t.Datafile != nil && t.CaptureMode == CaptureModeSnapshot
}

// datafileOfflineCompare reports an offline load without a source: its
// comparisons read the export directory instead (datafileCompareCommand).
func datafileOfflineCompare(t Task) bool {
	return datafileSnapshotOnly(t) && !datafileLoadHasSource(t)
}

// datafileLoadHasSource reports an offline load given a source connection,
// which only its comparisons (sync-cmp) use.
func datafileLoadHasSource(t Task) bool {
	return strings.TrimSpace(t.Source.Address) != ""
}

// datafileLoadFailure is the reason the last offline load failed, from its log.
func datafileLoadFailure(log string) string {
	const marker = `["oracle datafile load failed"]`
	i := strings.LastIndex(log, marker)
	if i < 0 {
		return ""
	}
	line := log[i:]
	if j := strings.IndexByte(line, '\n'); j >= 0 {
		line = line[:j]
	}
	// [error="..."]: a quoted string, which may hold ] and escaped quotes
	if k := strings.Index(line, `[error="`); k >= 0 {
		var b strings.Builder
		for i := k + len(`[error="`); i < len(line); i++ {
			switch c := line[i]; {
			case c == '\\' && i+1 < len(line):
				i++
				b.WriteByte(line[i])
			case c == '"':
				return b.String()
			default:
				b.WriteByte(c)
			}
		}
	}
	return line
}
