// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

type SyncProgress struct {
	Scope            string `json:"scope,omitempty"`
	View             string `json:"view,omitempty"`
	InflightTxns     *int64 `json:"inflight_txns,omitempty"`
	IncrementalReady bool   `json:"incremental_ready,omitempty"`
	CaptureStopped   bool   `json:"capture_stopped,omitempty"`
	CaptureStartedAt string `json:"capture_started_at,omitempty"`
	SnapshotComplete bool   `json:"snapshot_complete,omitempty"`
	// DatafileBlocksRead and DatafileBlocks count the blocks of the datafile
	// copies an Oracle full load parses (--snapshot datafile).
	DatafileBlocksRead       int64    `json:"datafile_blocks_read,omitempty"`
	DatafileBlocks           int64    `json:"datafile_blocks,omitempty"`
	WindowRowsPerSecond      *float64 `json:"window_rows_per_second,omitempty"`
	WrittenSnapshotRows      *int64   `json:"written_snapshot_rows,omitempty"`
	WrittenChangeRows        *int64   `json:"written_change_rows,omitempty"`
	TotalSnapshotRowsWritten *int64   `json:"total_snapshot_rows_written,omitempty"`
	TotalChangeRowsWritten   *int64   `json:"total_change_rows_written,omitempty"`
	RecordedAt               string   `json:"recorded_at,omitempty"`
	Phase                    string   `json:"phase"`
	Table                    string   `json:"table,omitempty"`
	RowsRead                 int64    `json:"rows_read,omitempty"`
	TotalRows                int64    `json:"total_rows,omitempty"`
	Percent                  float64  `json:"percent,omitempty"`
	RowsPerSecond            float64  `json:"rows_per_second,omitempty"`
	TableRowsRead            int64    `json:"table_rows_read,omitempty"`
	TableRows                int64    `json:"table_rows,omitempty"`
	EstimatedRows            int64    `json:"estimated_rows,omitempty"`
	TableEstimatedRows       int64    `json:"table_estimated_rows,omitempty"`
	PercentEstimated         bool     `json:"percent_estimated,omitempty"`
	// PercentUnknown marks a snapshot whose rows are not known ahead, as a
	// copy that counts none: its progress is its objects, not a percent.
	PercentUnknown         bool    `json:"percent_unknown,omitempty"`
	WrittenRows            int64   `json:"written_rows,omitempty"`
	WrittenRowsPerSecond   float64 `json:"written_rows_per_second,omitempty"`
	WindowSeconds          float64 `json:"window_seconds,omitempty"`
	CheckpointPosition     string  `json:"checkpoint_position,omitempty"`
	BaseChanges            int64   `json:"base_changes,omitempty"`
	CandidateInputs        int64   `json:"candidate_inputs,omitempty"`
	Candidates             int64   `json:"candidates,omitempty"`
	ViewKeys               int64   `json:"view_keys,omitempty"`
	Upserts                int64   `json:"upserts,omitempty"`
	Deletes                int64   `json:"deletes,omitempty"`
	AffectedRows           int64   `json:"affected_rows,omitempty"`
	ProbeDropped           int64   `json:"probe_dropped,omitempty"`
	HeldViews              int64   `json:"held_views,omitempty"`
	LocalKeys              int64   `json:"local_keys,omitempty"`
	VerifiedKeys           int64   `json:"verified_keys,omitempty"`
	VerifyMismatches       int64   `json:"verify_mismatches,omitempty"`
	WholeStateReads        int64   `json:"whole_state_reads,omitempty"`
	FullViewReads          int64   `json:"full_view_reads,omitempty"`
	PartitionReads         int64   `json:"partition_reads,omitempty"`
	ViewReadRows           int64   `json:"view_read_rows,omitempty"`
	GlobalViewReads        int64   `json:"global_view_reads,omitempty"`
	PartitionLimitReads    int64   `json:"partition_limit_reads,omitempty"`
	PartitionBaselineReads int64   `json:"partition_baseline_reads,omitempty"`
	LaterSCNReads          int64   `json:"later_scn_reads,omitempty"`
	ResolveSeconds         float64 `json:"resolve_seconds,omitempty"`
	ReadSeconds            float64 `json:"read_seconds,omitempty"`
	SourceSeconds          float64 `json:"source_seconds,omitempty"`
	// Parallel snapshot object counts ("oracle logminer snapshot progress"
	// objects*, "watermark snapshot progress" tables*).
	ObjectsDone           int64   `json:"objects_done,omitempty"`
	Objects               int64   `json:"objects,omitempty"`
	ObjectsPlanned        int64   `json:"objects_planned,omitempty"`
	ObjectsReading        int64   `json:"objects_reading,omitempty"`
	SlowestObject         string  `json:"slowest_object,omitempty"`
	SlowestElapsedSeconds float64 `json:"slowest_elapsed_seconds,omitempty"`

	// ViewSCN is the commit SCN a View's target is refreshed to, with the
	// source commit time of that SCN (source wall clock, no zone), and
	// HeldTxns the transactions waiting for its next refresh. Older engines
	// do not report them.
	ViewSCN        string `json:"view_scn,omitempty"`
	ViewCommitTime string `json:"view_commit_time,omitempty"`
	HeldTxns       *int64 `json:"held_txns,omitempty"`

	// TargetLookups counts the candidates the target of a View answered,
	// TargetState* the rows a refresh read from the target and how long.
	TargetLookups      int64   `json:"target_lookups,omitempty"`
	TargetStateReads   int64   `json:"target_state_reads,omitempty"`
	TargetStateRows    int64   `json:"target_state_rows,omitempty"`
	TargetStateSeconds float64 `json:"target_state_seconds,omitempty"`
}

var ticdcLogField = regexp.MustCompile(`\[([A-Za-z][A-Za-z0-9]*)=([^\]]*)\]`)

func parseSyncProgress(line string) (SyncProgress, bool) {
	line, _ = unwrapObjectWorkerLog(line)
	var result SyncProgress
	if stamp := statisticsLogTimestamp.FindStringSubmatch(line); len(stamp) == 2 {
		if at, err := time.Parse("2006/01/02 15:04:05.000 -07:00", stamp[1]); err == nil {
			result.RecordedAt = at.UTC().Format(time.RFC3339Nano)
		}
	}
	switch {
	case strings.Contains(line, `["oracle fusion starts fixed SCN capture without watermark polling"]`) && strings.Contains(line, "[snapshot=true]"):
		result.Phase = "snapshot_preparing"
		return result, true
	case strings.Contains(line, `["oracle fusion snapshot is durable and buffered log replay begins"]`):
		result.Phase = "incremental"
		result.SnapshotComplete = true
		return result, true
	case strings.Contains(line, "tidb native checkpoint"):
		result.Phase = "incremental"
	case strings.Contains(line, "snapshot progress"), strings.Contains(line, "datafile load progress"):
		result.Phase = "snapshot"
	case strings.Contains(line, "external source applier progress"):
		result.Phase = "incremental"
	case strings.Contains(line, "view applier refreshed views"):
		result.Phase = "view_refresh"
	default:
		return result, false
	}
	fields := map[string]string{}
	for _, match := range ticdcLogField.FindAllStringSubmatch(line, -1) {
		fields[match[1]] = strings.Trim(match[2], "\"")
	}
	// Sink checkpoints can precede snapshot tail writes; only explicit counters
	// describe their phase. Legacy logs remain usable as unclassified writes.
	if result.Phase == "incremental" && !strings.Contains(line, "tidb native checkpoint") {
		result.Phase = "writing"
	}
	pointerInteger := func(name string) *int64 {
		value, err := strconv.ParseInt(fields[name], 10, 64)
		if err != nil || value < 0 {
			return nil
		}
		return &value
	}
	result.WrittenSnapshotRows = pointerInteger("writtenSnapshotRows")
	result.WrittenChangeRows = pointerInteger("writtenChangeRows")
	result.TotalSnapshotRowsWritten = pointerInteger("totalSnapshotRowsWritten")
	result.TotalChangeRowsWritten = pointerInteger("totalChangeRowsWritten")
	result.InflightTxns = pointerInteger("inflightTxns")
	if value, err := strconv.ParseFloat(fields["windowRowsPerSecond"], 64); err == nil && value >= 0 {
		result.WindowRowsPerSecond = &value
	}
	integer := func(name string) int64 {
		value, _ := strconv.ParseInt(fields[name], 10, 64)
		return value
	}
	decimal := func(name string) float64 {
		value, _ := strconv.ParseFloat(fields[name], 64)
		return value
	}
	result.Table = fields["table"]
	result.Scope = fields["scope"]
	result.View = fields["view"]
	result.RowsRead = integer("rowsRead")
	result.TotalRows = integer("totalRows")
	result.TableRowsRead = integer("tableRowsRead")
	result.TableRows = integer("tableRows")
	result.EstimatedRows = integer("estimatedRows")
	if result.EstimatedRows == 0 {
		result.EstimatedRows = integer("rowsEstimated")
	}
	result.TableEstimatedRows = integer("tableEstimatedRows")
	if result.TableEstimatedRows == 0 {
		result.TableEstimatedRows = integer("tableRowsEstimated")
	}
	result.RowsPerSecond = decimal("rowsPerSecond")
	result.WrittenRows = integer("writtenRows")
	result.WrittenRowsPerSecond = decimal("writtenRowsPerSecond")
	result.CheckpointPosition = fields["checkpointPosition"]
	result.BaseChanges = integer("baseChanges")
	result.CandidateInputs = integer("candidateInputs")
	result.Candidates = integer("candidates")
	result.ViewKeys = integer("viewKeys")
	result.Upserts = integer("upserts")
	result.Deletes = integer("deletes")
	result.AffectedRows = integer("affectedRows")
	if result.AffectedRows == 0 {
		result.AffectedRows = result.Upserts + result.Deletes
	}
	result.ProbeDropped = integer("probeDropped")
	result.HeldViews = integer("heldViews")
	result.LocalKeys = integer("localKeys")
	result.VerifiedKeys = integer("verifiedKeys")
	result.VerifyMismatches = integer("verifyMismatches")
	result.WholeStateReads = integer("wholeStateReads")
	result.FullViewReads = integer("fullViewReads")
	result.PartitionReads = integer("partitionReads")
	result.ViewReadRows = integer("viewReadRows")
	result.GlobalViewReads = integer("globalViewReads")
	result.PartitionLimitReads = integer("partitionLimitReads")
	result.PartitionBaselineReads = integer("partitionBaselineReads")
	result.LaterSCNReads = integer("laterSCNReads")
	if scn := fields["viewSCN"]; scn != "" && strings.Trim(scn, "0123456789") == "" {
		result.ViewSCN = scn
	}
	result.ViewCommitTime = strings.TrimSpace(fields["viewCommitTime"])
	result.HeldTxns = pointerInteger("heldTxns")
	if result.Phase == "snapshot" {
		result.ObjectsDone, result.Objects = integer("objectsDone"), integer("objects")
		result.ObjectsPlanned, result.ObjectsReading = integer("objectsPlanned"), integer("objectsReading")
		if result.Objects == 0 {
			result.ObjectsDone, result.Objects, result.ObjectsReading = integer("tablesDone"), integer("tables"), integer("tablesReading")
		}
		// The watermark snapshot counts the rows it wrote, not read.
		if result.RowsRead == 0 && strings.Contains(line, "watermark snapshot progress") {
			result.RowsRead = integer("rowsWritten")
		}
		result.SlowestObject = fields["slowestObject"]
		result.SlowestElapsedSeconds = decimal("slowestElapsedSeconds")
	}
	durationSeconds := func(name string) float64 {
		value, err := time.ParseDuration(fields[name])
		if err != nil || value < 0 {
			return 0
		}
		return value.Seconds()
	}
	result.ResolveSeconds = durationSeconds("resolveTime")
	result.ReadSeconds = durationSeconds("readTime")
	result.SourceSeconds = durationSeconds("sourceTime")
	result.TargetLookups = integer("targetLookups")
	result.TargetStateReads = integer("targetStateReads")
	result.TargetStateRows = integer("targetStateRows")
	result.TargetStateSeconds = durationSeconds("targetStateTime")
	if window, err := time.ParseDuration(fields["window"]); err == nil {
		result.WindowSeconds = window.Seconds()
	}
	if result.Phase == "view_refresh" && result.WindowSeconds > 0 {
		result.WrittenRows = result.Upserts + result.Deletes
		result.WrittenRowsPerSecond = float64(result.WrittenRows) / result.WindowSeconds
	}
	if result.TotalRows > 0 {
		result.Percent = 100 * float64(result.RowsRead) / float64(result.TotalRows)
		if result.Percent > 100 {
			result.Percent = 100
		}
	} else if result.EstimatedRows > 0 {
		// A copy that counts no rows logs the statistics of its tables:
		// they may be stale, so an estimate shows progress, not the end.
		result.Percent = min(99, 100*float64(result.RowsRead)/float64(result.EstimatedRows))
		result.PercentEstimated = true
	}
	// A datafile full load counts blocks, not rows, ahead of time.
	if result.Phase == "snapshot" && (strings.Contains(line, "datafile snapshot progress") || strings.Contains(line, "datafile load progress")) {
		result.DatafileBlocksRead, result.DatafileBlocks = integer("blocksRead"), integer("blocks")
		if result.TotalRows == 0 && result.DatafileBlocks > 0 {
			result.Percent = 100 * float64(result.DatafileBlocksRead) / float64(result.DatafileBlocks)
			if result.Percent > 100 {
				result.Percent = 100
			}
		}
	}
	result.PercentUnknown = result.Phase == "snapshot" && result.TotalRows == 0 && result.EstimatedRows == 0 &&
		result.DatafileBlocks == 0
	return result, true
}

// Preserve source snapshot totals while showing the sink's explicit counters.
func latestSyncProgress(lines []string) (SyncProgress, bool) {
	// A write report describes a completed window, not the current activity.
	// Retain the current run's explicit source streaming signal separately.
	ready, stopped, captureAt := false, false, ""
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.Contains(lines[i], "applier started") || strings.Contains(lines[i], "Welcome to") || strings.Contains(lines[i], workerLaunchMarker) {
			break
		}
		if strings.Contains(lines[i], "logminer capture stopped") || strings.Contains(lines[i], "binlog streaming stopped") || strings.Contains(lines[i], "cdc streaming stopped") || strings.Contains(lines[i], "logical replication stopped") {
			stopped = true
			break
		}
		if strings.Contains(lines[i], "logminer capture started") || strings.Contains(lines[i], "binlog streaming started") || strings.Contains(lines[i], "cdc streaming started") || strings.Contains(lines[i], "logical replication started") || strings.Contains(lines[i], "watermark polling started") {
			ready = true
			p, _ := parseSyncProgress(lines[i])
			captureAt = p.RecordedAt
			break
		}
	}
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.Contains(lines[i], "applier started") || strings.Contains(lines[i], "Welcome to") || strings.Contains(lines[i], workerLaunchMarker) {
			break
		}
		if p, ok := parseSyncProgress(lines[i]); ok && p.Scope != "view" {
			p.IncrementalReady = !stopped && (ready || p.WrittenChangeRows != nil && *p.WrittenChangeRows > 0 || p.TotalChangeRowsWritten != nil && *p.TotalChangeRowsWritten > 0)
			p.CaptureStopped = stopped
			p.CaptureStartedAt = captureAt
			snapshotWrites := p.WrittenSnapshotRows != nil && *p.WrittenSnapshotRows > 0
			snapshotCheckpoint := strings.HasPrefix(p.CheckpointPosition, "snapshot:")
			if p.Phase == "writing" && (snapshotWrites || snapshotCheckpoint) && p.WrittenChangeRows != nil && *p.WrittenChangeRows == 0 {
				completed := map[string]int64{}
				for j := i - 1; j >= 0; j-- {
					if strings.Contains(lines[j], "applier started") || strings.Contains(lines[j], "Welcome to") || strings.Contains(lines[j], workerLaunchMarker) {
						break
					}
					if strings.Contains(lines[j], "snapshot copied a table") || strings.Contains(lines[j], "datafile load copied a table") {
						fields := logFields(lines[j])
						if rows, err := strconv.ParseInt(fields["rows"], 10, 64); err == nil && rows >= 0 {
							completed[fields["table"]] = rows
						}
					}
					source, ok := parseSyncProgress(lines[j])
					if ok && source.SnapshotComplete {
						break
					}
					if ok && source.Phase == "snapshot_preparing" {
						p.Phase = source.Phase
						break
					}
					if ok && source.Phase == "snapshot" {
						p.Phase = "snapshot"
						p.Table = source.Table
						p.RowsRead = source.RowsRead
						p.TotalRows = source.TotalRows
						p.EstimatedRows, p.TableEstimatedRows = source.EstimatedRows, source.TableEstimatedRows
						p.Percent, p.PercentEstimated, p.PercentUnknown = source.Percent, source.PercentEstimated, source.PercentUnknown
						p.RowsPerSecond = source.RowsPerSecond
						p.ObjectsDone, p.Objects, p.ObjectsPlanned, p.ObjectsReading = source.ObjectsDone, source.Objects, source.ObjectsPlanned, source.ObjectsReading
						p.SlowestObject, p.SlowestElapsedSeconds = source.SlowestObject, source.SlowestElapsedSeconds
						p.WindowRowsPerSecond = source.WindowRowsPerSecond
						// A final durable tail may follow the source completion record,
						// with no last 100% progress frame. Never infer from its SCN.
						if source.TotalRows > 0 && p.TotalSnapshotRowsWritten != nil && *p.TotalSnapshotRowsWritten >= source.TotalRows && completed[source.Table] >= source.TableRows && source.TableRows > 0 {
							p.RowsRead, p.TableRowsRead, p.TableRows = source.TotalRows, source.TableRows, source.TableRows
							p.Percent, p.SnapshotComplete, p.PercentUnknown = 100, true, false
						}
						break
					}
				}
			}
			return p, true
		}
	}
	if ready {
		return SyncProgress{Phase: "incremental", IncrementalReady: true, CaptureStartedAt: captureAt, RecordedAt: captureAt}, true
	}
	return SyncProgress{}, false
}

// StageProgress counts configured objects once, including empty tables. The
// write ledger accumulates reported sink deltas across worker restarts.
type StructureRun struct {
	RecordedAt time.Time `json:"recorded_at"`
	Operation  string    `json:"operation"`
	Current    string    `json:"current,omitempty"`
	Checked    int       `json:"checked"`
	Failed     int       `json:"failed"`
	Total      int       `json:"total"`
}

func parseStructureRun(line string) *StructureRun {
	if !strings.Contains(line, `["initial structure progress"]`) {
		return nil
	}
	fields := logFields(line)
	n, nErr := strconv.Atoi(fields["total"])
	done, dErr := strconv.Atoi(fields["checked"])
	failed, fErr := strconv.Atoi(fields["failed"])
	op := fields["operation"]
	if nErr != nil || dErr != nil || fErr != nil || n <= 0 || done < failed || failed < 0 || done > n {
		return nil
	}
	switch op {
	case "inspect", "source_keys", "target_keys", "indexes", "plan", "prepare":
	default:
		return nil
	}
	return &StructureRun{Operation: op, Current: fields["source"], Checked: done, Failed: failed, Total: n, RecordedAt: logRecordedTime(line)}
}

type ObjectSyncResult struct {
	State    string   `json:"state"`
	Reason   string   `json:"reason,omitempty"`
	Warnings []string `json:"warnings,omitempty"`
}

type StageProgress struct {
	NativeWrites           *NativeWrites               `json:"native_writes,omitempty"`
	Results                map[string]ObjectSyncResult `json:"results,omitempty"`
	Structure              []StructureRun              `json:"structure,omitempty"`
	Objects                int                         `json:"objects"`
	Prepared               int                         `json:"prepared"`
	Copied                 int                         `json:"copied"`
	SnapshotWritten        *int64                      `json:"snapshot_written"`
	SnapshotHistoryMissing bool                        `json:"snapshot_history_missing,omitempty"`
	ChangeWritten          *int64                      `json:"change_written"`
	WriteCountersPartial   bool                        `json:"write_counters_partial,omitempty"`
	WriteCountSince        string                      `json:"write_count_since,omitempty"`
}

// A folded identifier is useful for older worker logs only if it denotes a single mapping.
type progressObjectNames struct {
	exact  map[string]bool
	folded map[string]string
}

func newProgressObjectNames(t Task) *progressObjectNames {
	n := &progressObjectNames{exact: map[string]bool{}, folded: map[string]string{}}
	for _, obj := range t.Objects {
		n.exact[obj.Source] = true
		key := canonicalObjectName(t, obj.Source)
		if _, exists := n.folded[key]; exists {
			n.folded[key] = ""
		} else {
			n.folded[key] = obj.Source
		}
	}
	return n
}

func (n *progressObjectNames) resolve(t Task, source string) string {
	if n.exact[source] {
		return source
	}
	return n.folded[canonicalObjectName(t, source)]
}

// A standalone MySQL log task publishes a streaming checkpoint only after
// its initial baseline is durable. Imported baselines have a separate owner.
func mysqlCheckpointShowsBaseline(t Task, checkpoints []Checkpoint) bool {
	if t.Engine != "mysql" || taskSnapshotOnly(t) || taskWatermark(t) || t.ObjectFailurePolicy == "isolate" ||
		t.BaselinePending || t.BaselineSourceTaskID != "" || t.ResyncPending || t.State == "resetting" || t.State == "starting" {
		return false
	}
	for _, point := range checkpoints {
		if point.Kind == "table" && point.CommitSeq != 0 && !strings.HasPrefix(point.PositionFile, "snapshot") && validStoppedPosition(t, point) {
			return true
		}
	}
	return false
}

func taskStageProgress(t Task, stats taskLogStats, phases map[string]SyncProgress, native nativeState, checkpoints ...Checkpoint) StageProgress {
	p := StageProgress{Objects: len(t.Objects), Results: make(map[string]ObjectSyncResult, len(t.Objects))}
	runtime := make(map[string]ObjectRuntime, len(stats.runtime.Objects))
	for _, obj := range stats.runtime.Objects {
		runtime[obj.Source] = obj
	}
	checkpointBaseline := mysqlCheckpointShowsBaseline(t, checkpoints)
	confirmedBaseline, knownEmpty := false, 0
	// Older workers report individual failures only in the terminal summary.
	failures := map[string]string{}
	if t.State == "failed" && strings.HasPrefix(t.Error, structureFailureTitle) {
		for _, line := range strings.Split(t.Error, "\n")[1:] {
			if name, reason, ok := strings.Cut(line, "："); ok {
				failures[name] = reason
			}
		}
	}
	names := newProgressObjectNames(t)
	start, _ := time.Parse(time.RFC3339Nano, t.LastStartedAt)
	// Engine versions can report a normalized or PDB-qualified identifier.
	// Prefer exact names and use a folded alias only for an unambiguous mapping.
	details := make(map[string]objectDDLEvidence, len(stats.objectDDL))
	for source, record := range stats.objectDDL {
		source = names.resolve(t, source)
		if source == "" {
			continue
		}
		item := details[source]
		item.Ready = item.Ready || record.Ready
		if record.Failure != "" {
			item.Failure = record.Failure
		}
		for _, warning := range record.Warnings {
			if !slices.Contains(item.Warnings, warning) {
				item.Warnings = append(item.Warnings, warning)
			}
		}
		details[source] = item
	}
	for _, kind := range kinds(t) {
		total, prepared, copied := 0, 0, 0
		phase := phases[kind]
		phaseSource := phase.Table
		if phaseSource == "" {
			phaseSource = phase.View
		}
		at, _ := time.Parse(time.RFC3339Nano, phase.RecordedAt)
		activeSnapshot := t.State == "running" && phase.Phase == "snapshot" && !at.IsZero() && !at.Before(start.Truncate(time.Second))
		run := stats.structure[kind]
		activePreparation := run != nil && t.State == "running" && !run.RecordedAt.Before(start.Truncate(time.Second)) && (run.Checked < run.Total || run.Failed > 0)
		baseline := kind == "table" && checkpointBaseline && !activeSnapshot && !activePreparation
		confirmedBaseline = confirmedBaseline || baseline
		for _, obj := range t.Objects {
			if obj.Kind != kind && !datafileSnapshotOnly(t) {
				continue
			}
			total++
			source := canonicalObjectName(t, obj.Source)
			fullRows, finished := stats.fullRows[source]
			finished = finished && names.folded[source] != ""
			if finished && fullRows == 0 {
				knownEmpty++
			}
			created := stats.targetCreatedAt[strings.ToLower(obj.TargetSchema+"."+obj.TargetTable)]
			item := details[obj.Source]
			slices.Sort(item.Warnings)
			if failure := failures[obj.Source]; item.Failure == "" {
				item.Failure = failure
			}
			result := ObjectSyncResult{State: "pending", Warnings: item.Warnings}
			completed := finished || native.Complete || (baseline && item.Failure == "")
			status := runtime[obj.Source]
			switch {
			case status.State == "failed":
				completed = false
				result.State, result.Reason = "failed", status.Reason
			case status.State == "initializing" && status.Resnapshot:
				completed = false
				result.State = "preparing"
				if status.Stage == "snapshot" {
					result.State = "copying"
				}
			case status.State == "running" && status.Stage == "stream":
				completed = true
				result.State = "copied"
			case item.Failure != "":
				result.State, result.Reason = "failed", item.Failure
			case run != nil && !baseline && (t.State == "running" || t.State == "starting") && run.Current == obj.Source && !run.RecordedAt.Before(start.Truncate(time.Second)):
				result.State = "preparing"
			case completed:
				result.State = "copied"
			case activeSnapshot && (phaseSource == obj.Source || (names.folded[source] != "" && canonicalObjectName(t, phaseSource) == source)):
				result.State = "copying"
			case item.Ready || native.Prepared[obj.Source] || (names.folded[source] != "" && stats.prepared[source]):
				result.State = "prepared"
			}
			p.Results[obj.Source] = result
			if completed {
				copied++
			}
			if completed || !created.IsZero() || stats.prepared[source] || native.Prepared[obj.Source] {
				prepared++
			}
		}
		// Only group-level object counts cover all the mappings of this kind.
		if t.ObjectFailurePolicy != "isolate" && phase.Objects == int64(total) {
			copied = max(copied, min(total, int(phase.ObjectsDone)))
		}
		if run := stats.structure[kind]; run != nil && t.State != "starting" && run.Total == total && !run.RecordedAt.Before(start.Truncate(time.Second)) {
			p.Structure = append(p.Structure, *run)
			if run.Operation == "prepare" {
				prepared = run.Checked - run.Failed
			}
		}
		p.Copied += copied
		p.Prepared += max(prepared, copied)
	}
	p.SnapshotWritten = sumKindCounter(t, stats.snapshotWritten)
	if confirmedBaseline && p.Objects > 0 && (p.SnapshotWritten == nil || (*p.SnapshotWritten == 0 && knownEmpty < p.Objects)) {
		p.SnapshotWritten = nil
		p.SnapshotHistoryMissing = true
	}
	p.ChangeWritten = sumKindCounter(t, stats.incrementalRows)
	p.WriteCountersPartial = len(stats.partialWrites) > 0
	p.WriteCountSince = stats.writeCountSince
	p.NativeWrites = stats.native.total
	if v := p.NativeWrites; v != nil {
		p.ChangeWritten = int64Pointer(v.Rows)
		if p.WriteCountSince == "" {
			p.WriteCountSince = stats.native.since
		}
		p.WriteCountersPartial = p.WriteCountersPartial || v.Partial
	}
	if native.Complete && targetEngine(t) == "tidb" {
		p.SnapshotWritten = int64Pointer(native.SnapshotRows)
	}
	return p
}

func sumKindCounter(t Task, counts map[string]int64) *int64 {
	var total int64
	for _, kind := range kinds(t) {
		n, reported := counts[kind]
		if !reported {
			return nil
		}
		total += n
	}
	return &total
}
