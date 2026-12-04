// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The offset and cumulative deltas survive Web restarts. Missing/legacy logs
// invalidate certainty; checkpoint positions never classify writes.
type writeCounterLedger struct {
	names           *progressObjectNames             // Per-read cache for resolving worker identifiers.
	ObjectDDL       map[string]objectDDLEvidence     `json:"object_ddl,omitempty"`
	Structure       *StructureRun                    `json:"structure,omitempty"`
	Workers         map[string]*objectWorkerCounters `json:"workers,omitempty"`
	Offset          int64                            `json:"offset"`
	Anchor          string                           `json:"anchor"`
	Reliable        bool                             `json:"reliable"`
	Reported        bool                             `json:"reported"`
	Started         bool                             `json:"started"`
	Closed          bool                             `json:"closed"`
	LastSnapshot    int64                            `json:"last_snapshot"`
	LastChange      int64                            `json:"last_change"`
	Snapshot        int64                            `json:"snapshot"`
	Change          int64                            `json:"change"`
	FullObjects     map[string]int64                 `json:"full_objects"`
	Created         map[string]time.Time             `json:"created"`
	Prepared        map[string]bool                  `json:"prepared_sources,omitempty"`
	EventVersion    int                              `json:"event_version"`
	CountChanged    map[string]time.Time             `json:"count_changed"`
	SnapshotPending map[string]bool                  `json:"snapshot_pending"`
	Health          PipelineHealth                   `json:"pipeline_health"`
}

const structurePreparationMarker = `["initial structure preparation start"]`

type objectDDLEvidence struct {
	Warnings []string `json:"warnings,omitempty"`
	Failure  string   `json:"failure,omitempty"`
	Ready    bool     `json:"ready,omitempty"`
}

// Quoted zap fields can contain closing brackets, quotes and escaped newlines.
var ddlField = regexp.MustCompile(`\[(source|reason)=("(?:\\.|[^"\\])*"|[^\]]*)\]`)

func (state *writeCounterLedger) observeDDL(task Task, line string) {
	begin := strings.Contains(line, `["initial structure inventory start"]`)
	warning := strings.Contains(line, `["initial structure warning"]`)
	failure := strings.Contains(line, `["initial structure object failed"]`)
	ready := strings.Contains(line, `["validated initial target structure"]`) || strings.Contains(line, `["created a target table"]`)
	if !begin && !warning && !failure && !ready {
		return
	}
	var source, reason string
	for _, part := range ddlField.FindAllStringSubmatch(line, -1) {
		v := part[2]
		if decoded, err := strconv.Unquote(v); err == nil {
			v = decoded
		}
		if part[1] == "source" {
			source = v
		} else {
			reason = v
		}
	}
	if state.names == nil {
		state.names = newProgressObjectNames(task)
	}
	source = state.names.resolve(task, source)
	if source == "" {
		return
	}
	if state.ObjectDDL == nil {
		state.ObjectDDL = make(map[string]objectDDLEvidence)
	}
	if begin {
		delete(state.ObjectDDL, source)
		return
	}
	item := state.ObjectDDL[source]
	if warning && reason != "" && !slices.Contains(item.Warnings, reason) {
		item.Warnings = append(item.Warnings, reason)
	}
	if failure {
		item.Failure = reason
		item.Ready = false
	}
	if ready {
		item.Ready = true
		item.Failure = ""
	}
	state.ObjectDDL[source] = item
}

func (state *writeCounterLedger) observeEvents(task Task, kind, line string) {
	state.Health.observe(line)
	if strings.Contains(line, workerLaunchMarker) || strings.Contains(line, structurePreparationMarker) {
		state.Structure = nil
		// Incremental-only resumes do not inspect the source DDL again.
		for source, item := range state.ObjectDDL {
			item.Failure = ""
			state.ObjectDDL[source] = item
		}
	}
	state.observeDDL(task, line)
	if task.ObjectFailurePolicy != "isolate" {
		if event := parseStructureRun(line); event != nil {
			state.Structure = event
		}
	}
	if strings.Contains(line, "validated initial target structure") {
		if source := logFields(line)["source"]; source != "" {
			state.Prepared[canonicalObjectName(task, source)] = true
		}
	}
	snapshot := strings.Contains(line, "snapshot progress") || strings.Contains(line, "snapshot copied a table") || strings.Contains(line, "snapshot copied a View") || strings.Contains(line, "datafile load copied a table")
	replaced := strings.Contains(line, "archived a target table") || strings.Contains(line, "removed a target table") || strings.Contains(line, "truncated a target table")
	writing := strings.Contains(line, "external source applier progress")
	handedOver := strings.Contains(line, "watermark applier handed the tables over to the log-based capture")
	if !snapshot && !replaced && !writing && !handedOver {
		return
	}
	fields := logFields(line)
	at := logRecordedTime(line)
	if at.IsZero() {
		return
	}
	// Ordinary CREATE IF NOT EXISTS on restart does not change row counts.
	// Snapshot activity/completion and actual target replacement do.
	if snapshot {
		object := fields["table"]
		if object == "" {
			object = fields["view"]
		}
		if name := canonicalObjectName(task, object); name != "" {
			state.CountChanged[name] = at
			state.SnapshotPending[name] = true
		}
	}
	// The hand-over can repair rows outside the applier's write counters.
	if handedOver {
		for _, object := range task.Objects {
			if object.Kind == kind {
				state.CountChanged[canonicalObjectName(task, object.Source)] = at
			}
		}
	}
	// Reading the final source batch precedes its durable target write. Cover
	// samples taken in that gap too, without expiring unrelated objects.
	if writing {
		written, _ := strconv.ParseInt(fields["writtenSnapshotRows"], 10, 64)
		if written > 0 {
			for name := range state.SnapshotPending {
				state.CountChanged[name] = at
			}
			if fields["inflightTxns"] == "0" {
				state.SnapshotPending = map[string]bool{}
			}
		}
	}
	if replaced {
		target := fields["target"]
		if target == "" {
			target = fields["table"]
		}
		if name := canonicalObjectName(task, target); name != "" {
			state.CountChanged[name] = at
		}
	}
}

func counterAnchor(file *os.File, offset int64) string {
	size := offset
	if size > 128 {
		size = 128
	}
	if size <= 0 {
		return ""
	}
	data := make([]byte, size)
	if _, err := file.ReadAt(data, offset-size); err != nil {
		return ""
	}
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

func (c *Controller) readWriteCounterLedger(task Task, kind string) writeCounterLedger {
	path := c.store.path(task.ID, kind+"-write-counters.json")
	state := writeCounterLedger{Reliable: true}
	data, readErr := os.ReadFile(path)
	if readErr == nil && json.Unmarshal(data, &state) != nil {
		state = writeCounterLedger{Reliable: false}
	}
	if state.FullObjects == nil {
		state.FullObjects = map[string]int64{}
	}
	if state.Prepared == nil {
		state.Prepared = map[string]bool{}
	}
	if state.Created == nil {
		state.Created = map[string]time.Time{}
	}
	if state.CountChanged == nil {
		state.CountChanged = map[string]time.Time{}
	}
	if state.SnapshotPending == nil {
		state.SnapshotPending = map[string]bool{}
	}
	file, err := os.Open(c.store.path(task.ID, kind+".log"))
	if err != nil {
		state.Reliable = false
		return state
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		state.Reliable = false
		return state
	}
	if info.Size() < state.Offset || (state.Offset > 0 && state.Anchor != counterAnchor(file, state.Offset)) {
		state.Offset, state.LastSnapshot, state.LastChange = 0, 0, 0
		state.Reliable, state.Started, state.Closed = false, false, false
	}
	// Upgrade existing ledgers without replaying cumulative write deltas. This
	// metadata-only pass also recovers incidents that predate the log tail used
	// by telemetry. Version 2 rebuilds health from the full consumed log so a
	// legacy incident based on a non-durable stop position can close. Version 3
	// also recovers View snapshot and hand-over events from consumed logs.
	upgraded := state.EventVersion < 4
	if upgraded && state.Offset > 0 {
		legacyVersion := state.EventVersion
		start := int64(0)
		if legacyVersion == 0 {
			start = state.Offset - 16<<20
			if start < 0 {
				start = 0
			}
		} else {
			state.Health = PipelineHealth{}
		}
		reader := bufio.NewReader(io.NewSectionReader(file, start, state.Offset-start))
		if start > 0 {
			_, _ = reader.ReadString('\n')
		}
		for {
			line, err := reader.ReadString('\n')
			if line != "" {
				line, _ = unwrapObjectWorkerLog(line)
				state.observeEvents(task, kind, line)
			}
			if err != nil {
				break
			}
		}
	}
	state.EventVersion = 4
	if state.Offset == 0 && info.Size() > 16<<20 {
		state.Offset = info.Size() - (16 << 20)
		state.Reliable = false
	}
	startOffset := state.Offset
	if _, err = file.Seek(state.Offset, io.SeekStart); err != nil {
		state.Reliable = false
		return state
	}
	reader := bufio.NewReader(file)
	for {
		line, readErr := reader.ReadString('\n')
		if readErr != nil && readErr != io.EOF {
			state.Reliable = false
			break
		}
		// Leave a partial record to the next poll. Fixture/finished logs without a
		// final newline are complete only when the task has no live writer.
		if readErr == io.EOF && (task.State == "running" || task.State == "starting" || task.State == "pausing" || len(task.PIDs) > 0) {
			break
		}
		if line == "" {
			break
		}
		state.Offset += int64(len(line))
		var cohort string
		line, cohort = unwrapObjectWorkerLog(line)
		started, closed, lastSnapshot, lastChange := &state.Started, &state.Closed, &state.LastSnapshot, &state.LastChange
		if cohort != "" {
			if state.Workers == nil {
				state.Workers = map[string]*objectWorkerCounters{}
			}
			worker := state.Workers[cohort]
			if worker == nil {
				worker = &objectWorkerCounters{}
				state.Workers[cohort] = worker
			}
			started, closed, lastSnapshot, lastChange = &worker.Started, &worker.Closed, &worker.LastSnapshot, &worker.LastChange
		}
		state.observeEvents(task, kind, line)
		fields := logFields(line)
		_, hasResume := fields["resumePosition"]
		if strings.Contains(line, "applier started") && hasResume {
			if *started && !*closed {
				state.Reliable = false
			}
			*lastSnapshot, *lastChange = 0, 0
			*started, *closed = true, false
		}
		if strings.Contains(line, "snapshot copied a table") || strings.Contains(line, "datafile load copied a table") || strings.Contains(line, "snapshot copied a View") {
			name := fields["table"]
			if name == "" {
				name = fields["view"]
			}
			if rows, err := strconv.ParseInt(fields["rows"], 10, 64); err == nil {
				state.FullObjects[canonicalObjectName(task, name)] = rows
			}
		}
		if strings.Contains(line, "created a target table") {
			stamp := statisticsLogTimestamp.FindStringSubmatch(line)
			if len(stamp) == 2 {
				if at, err := time.Parse("2006/01/02 15:04:05 -07:00", stamp[1]); err == nil {
					state.Created[strings.ToLower(strings.ReplaceAll(fields["table"], "`", ""))] = at
				}
			}
		}
		snapshotField, changeField := "", ""
		if strings.Contains(line, "external source applier progress") {
			snapshotField, changeField = "totalSnapshotRowsWritten", "totalChangeRowsWritten"
		}
		stopped := strings.Contains(line, "applier stopped")
		if stopped {
			snapshotField, changeField = "snapshotRowsWritten", "changeRowsWritten"
		}
		if snapshotField != "" {
			if !*started {
				state.Reliable = false
			}
			snapshot, err1 := strconv.ParseInt(fields[snapshotField], 10, 64)
			changes, err2 := strconv.ParseInt(fields[changeField], 10, 64)
			if err1 != nil || err2 != nil || snapshot < 0 || changes < 0 {
				state.Reliable = false
			} else {
				if snapshot < *lastSnapshot || changes < *lastChange {
					state.Reliable = false
					*lastSnapshot, *lastChange = 0, 0
				}
				state.Snapshot += snapshot - *lastSnapshot
				state.Change += changes - *lastChange
				*lastSnapshot, *lastChange, state.Reported = snapshot, changes, true
			}
			if stopped {
				*closed = true
			}
		}
		if readErr == io.EOF {
			break
		}
	}
	state.Health.LastError = c.redactTaskSecrets(task.ID, state.Health.LastError)
	if state.Offset != startOffset || readErr != nil || upgraded {
		state.Anchor = counterAnchor(file, state.Offset)
		if data, err := json.Marshal(state); err == nil {
			temp := path + ".tmp"
			if os.WriteFile(temp, data, 0600) == nil {
				if os.Rename(temp, path) != nil {
					state.Reliable = false
				}
			} else {
				state.Reliable = false
			}
		}
	}
	return state
}
