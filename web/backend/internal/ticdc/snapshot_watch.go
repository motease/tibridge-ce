// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"encoding/json"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// SnapshotObjectTiming is one object of a parallel snapshot with its rows and
// how long it took (or has taken so far).
type SnapshotObjectTiming struct {
	Name    string  `json:"name"`
	Rows    int64   `json:"rows"`
	Seconds float64 `json:"seconds"`
	// NoRowYet marks an object still planning, taking its watermark or
	// sorting before its first row ("name (no row yet, 1m)").
	NoRowYet bool `json:"no_row_yet,omitempty"`
}

// SnapshotPreparation is one "watermark applier prepared its objects" step.
type SnapshotPreparation struct {
	Step           string  `json:"step"`
	Objects        int64   `json:"objects"`
	Concurrency    int64   `json:"concurrency"`
	Seconds        float64 `json:"seconds"`
	SlowestObject  string  `json:"slowest_object,omitempty"`
	SlowestSeconds float64 `json:"slowest_seconds,omitempty"`
}

// SnapshotPrepareState is the step a snapshot prepares its objects in, before
// it copies any (ticdc snapshot status, phase "preparing").
type SnapshotPrepareState struct {
	Step           string  `json:"step"`
	Objects        int64   `json:"objects"`
	Done           int64   `json:"done"`
	Concurrency    int64   `json:"concurrency"`
	Slowest        string  `json:"slowest,omitempty"`
	SlowestSeconds float64 `json:"slowest_seconds,omitempty"`
}

// SnapshotStatus is the "external source snapshot status" record of ticdc:
// the state of a snapshot as fixed fields, read before the text of the other
// records when the engine logs it.
type SnapshotStatus struct {
	Version                int64                  `json:"version"`
	RunID                  string                 `json:"run_id"`
	Source                 string                 `json:"source"`
	Phase                  string                 `json:"phase"`
	Prepare                *SnapshotPrepareState  `json:"prepare,omitempty"`
	Workers                int64                  `json:"workers,omitempty"`
	Objects                int64                  `json:"objects"`
	ObjectsDone            int64                  `json:"objects_done"`
	ObjectsReading         int64                  `json:"objects_reading"`
	ObjectsWaiting         int64                  `json:"objects_waiting"`
	ObjectsResumed         int64                  `json:"objects_resumed"`
	ObjectsResumedReading  int64                  `json:"objects_resumed_reading,omitempty"`
	Hybrid                 bool                   `json:"hybrid,omitempty"`
	ObjectsStreaming       int64                  `json:"objects_streaming,omitempty"`
	Rows                   int64                  `json:"rows"`
	RowsPerSecond          float64                `json:"rows_per_second"`
	RowsTotal              int64                  `json:"rows_total"`
	FirstRowWaitSeconds    float64                `json:"first_row_wait_seconds,omitempty"`
	Slowest                *SnapshotObjectTiming  `json:"slowest,omitempty"`
	Copying                []SnapshotObjectTiming `json:"copying,omitempty"`
	ResumedFrom            string                 `json:"resumed_from,omitempty"`
	StartedAt              string                 `json:"started_at,omitempty"`
	LastProgressAt         string                 `json:"last_progress_at,omitempty"`
	LastProgressAgeSeconds float64                `json:"last_progress_age_seconds"`
	RecordedAt             string                 `json:"recorded_at,omitempty"`
}

// HybridSnapshot is a LogMiner hybrid snapshot: each object streams changes
// as soon as it is copied and caught up, before the others finish.
type HybridSnapshot struct {
	Objects          int64 `json:"objects"`
	ObjectsCopied    int64 `json:"objects_copied"`
	ObjectsStreaming int64 `json:"objects_streaming"`
	Resumed          bool  `json:"resumed,omitempty"`
	// CatchingUp were copied in this run and catch up on changes; Streaming
	// stream in real time. Objects done before a restart are only counted.
	CatchingUp     []string `json:"catching_up,omitempty"`
	Streaming      []string `json:"streaming,omitempty"`
	Finished       bool     `json:"finished,omitempty"`
	SpilledChanges int64    `json:"spilled_changes,omitempty"`
	Seconds        float64  `json:"seconds,omitempty"`
}

// SnapshotWatch is what a parallel snapshot reports about the objects that
// hold up its end (ticdc "<source> snapshot still copies objects" and
// related records). Engines without these records report nothing.
type SnapshotWatch struct {
	// Source is "oracle logminer" or "watermark".
	Source string `json:"source"`
	// State is "preparing" (describes, counts and checks the objects before
	// it copies any), "copying" (still copies), "blocking" (only the objects
	// being copied hold up the end) or "done".
	State      string                 `json:"state"`
	Copying    []SnapshotObjectTiming `json:"copying,omitempty"`
	Waiting    int64                  `json:"waiting"`
	Copied     int64                  `json:"copied"`
	Objects    int64                  `json:"objects"`
	RecordedAt string                 `json:"recorded_at,omitempty"`
	// UnchangedSeconds is how long the copying objects and their rows have
	// not moved across consecutive reports.
	UnchangedSeconds float64 `json:"unchanged_seconds,omitempty"`
	// Slowest is the object that held up the end of a finished snapshot.
	Slowest         *SnapshotObjectTiming `json:"slowest,omitempty"`
	SnapshotSeconds float64               `json:"snapshot_seconds,omitempty"`
	// SlowestCopied are the slowest objects copied so far in this run.
	SlowestCopied []SnapshotObjectTiming `json:"slowest_copied,omitempty"`
	// SlowPlans are the objects whose slice planning took longest.
	SlowPlans []SnapshotObjectTiming `json:"slow_plans,omitempty"`
	// WholeReads are objects read whole because slice planning ran out of time.
	WholeReads []string `json:"whole_reads,omitempty"`
	// SlowWatermarks are the tables whose watermark took longest to take.
	SlowWatermarks []SnapshotObjectTiming `json:"slow_watermarks,omitempty"`
	Preparations   []SnapshotPreparation  `json:"preparations,omitempty"`
	// SerialResume means the checkpoint resumes an old serial snapshot, so
	// --snapshot-concurrency only applies after a new full snapshot.
	SerialResume bool            `json:"serial_resume,omitempty"`
	Hybrid       *HybridSnapshot `json:"hybrid,omitempty"`
	// Workers are the sessions that copy at once; Resumed the objects a
	// restarted snapshot copied before, ResumedReading those it reads on, from
	// the checkpoint ResumedFrom.
	Workers        int64  `json:"workers,omitempty"`
	Resumed        int64  `json:"resumed,omitempty"`
	ResumedReading int64  `json:"resumed_reading,omitempty"`
	ResumedFrom    string `json:"resumed_from,omitempty"`
	// Prepare is the step the objects are prepared in, while State is
	// "preparing".
	Prepare *SnapshotPrepareState `json:"prepare,omitempty"`
	// FirstRowWaitSeconds is how long the object waiting longest for its
	// first row has; Rows are the rows written in this run, RowsTotal those of
	// the objects, 0 when unknown.
	FirstRowWaitSeconds float64 `json:"first_row_wait_seconds,omitempty"`
	Rows                int64   `json:"rows,omitempty"`
	RowsTotal           int64   `json:"rows_total,omitempty"`
	// Status is the last snapshot status record of the run, when the engine
	// logs them.
	Status *SnapshotStatus `json:"status,omitempty"`
}

// snapshotStatusMessage is the message of the snapshot status records.
const snapshotStatusMessage = `"external source snapshot status"`

// parseSnapshotStatus reads a snapshot status record.
func parseSnapshotStatus(line string) (SnapshotStatus, bool) {
	var st SnapshotStatus
	value := quotedLogFields(line)["status"]
	if value == "" || json.Unmarshal([]byte(value), &st) != nil || st.Phase == "" {
		return SnapshotStatus{}, false
	}
	return st, true
}

// applySnapshotStatus makes a watch of a status record, which tells every
// field itself.
func applySnapshotStatus(watch *SnapshotWatch, st SnapshotStatus) {
	status := st
	watch.Status = &status
	watch.Source, watch.Objects, watch.Copied, watch.Waiting = st.Source, st.Objects, st.ObjectsDone, st.ObjectsWaiting
	watch.Workers, watch.Resumed, watch.ResumedFrom = st.Workers, st.ObjectsResumed, st.ResumedFrom
	watch.ResumedReading = st.ObjectsResumedReading
	watch.FirstRowWaitSeconds, watch.Rows, watch.RowsTotal = st.FirstRowWaitSeconds, st.Rows, st.RowsTotal
	watch.Prepare, watch.Copying = nil, st.Copying
	watch.UnchangedSeconds, watch.Slowest = 0, nil
	if at, err := time.Parse(time.RFC3339Nano, st.RecordedAt); err == nil {
		watch.RecordedAt = at.UTC().Format(time.RFC3339Nano)
	}
	switch st.Phase {
	case "preparing":
		watch.State, watch.Prepare = "preparing", st.Prepare
	case "done":
		watch.State, watch.Copying, watch.Waiting = "done", nil, 0
		watch.Slowest = st.Slowest
		if started, err := time.Parse(time.RFC3339Nano, st.StartedAt); err == nil {
			if recorded, err := time.Parse(time.RFC3339Nano, st.RecordedAt); err == nil && recorded.After(started) {
				watch.SnapshotSeconds = recorded.Sub(started).Seconds()
			}
		}
	default:
		watch.State = "copying"
		if st.ObjectsWaiting == 0 && st.ObjectsDone > 0 && st.ObjectsReading > 0 {
			watch.State = "blocking"
		}
		// rows written anywhere move the snapshot on
		watch.UnchangedSeconds = st.LastProgressAgeSeconds
	}
	if st.Hybrid {
		if watch.Hybrid == nil {
			watch.Hybrid = &HybridSnapshot{}
		}
		watch.Hybrid.Objects, watch.Hybrid.ObjectsStreaming = st.Objects, st.ObjectsStreaming
		if st.ObjectsDone > watch.Hybrid.ObjectsCopied {
			watch.Hybrid.ObjectsCopied = st.ObjectsDone
		}
		if st.Phase == "done" && st.ObjectsStreaming >= st.Objects {
			watch.Hybrid.Finished = true
		}
	}
}

const snapshotWatchTop = 5

var snapshotCopyingItem = regexp.MustCompile(`^(.*) \((\d+ rows|no row yet), ([^)]*)\)$`)

// quotedLogFields reads pingcap/log fields, including quoted values that hold
// "]" (zap arrays), which ticdcLogField cannot.
func quotedLogFields(line string) map[string]string {
	fields := map[string]string{}
	for i := 0; i < len(line); i++ {
		if line[i] != '[' {
			continue
		}
		eq := i + 1
		for eq < len(line) && (line[eq] >= 'a' && line[eq] <= 'z' || line[eq] >= 'A' && line[eq] <= 'Z' || line[eq] >= '0' && line[eq] <= '9') {
			eq++
		}
		if eq == i+1 || eq >= len(line) || line[eq] != '=' {
			continue
		}
		key, start := line[i+1:eq], eq+1
		if start < len(line) && line[start] == '"' {
			end := start + 1
			for end < len(line) && line[end] != '"' {
				if line[end] == '\\' {
					end++
				}
				end++
			}
			if end+1 < len(line) && line[end+1] == ']' {
				if value, err := strconv.Unquote(line[start : end+1]); err == nil {
					fields[key] = value
				}
				i = end + 1
			}
			continue
		}
		if end := strings.IndexByte(line[start:], ']'); end >= 0 {
			fields[key] = line[start : start+end]
			i = start + end
		}
	}
	return fields
}

func logDurationSeconds(value string) float64 {
	d, err := time.ParseDuration(value)
	if err != nil || d < 0 {
		return 0
	}
	return d.Seconds()
}

func logRecordedAt(line string) (time.Time, bool) {
	stamp := statisticsLogTimestamp.FindStringSubmatch(line)
	if len(stamp) != 2 {
		return time.Time{}, false
	}
	at, err := time.Parse("2006/01/02 15:04:05.000 -07:00", stamp[1])
	return at, err == nil
}

func snapshotWatchSource(line, suffix string) (string, bool) {
	for _, source := range []string{"oracle logminer", "watermark"} {
		if strings.Contains(line, `"`+source+" snapshot "+suffix) {
			return source, true
		}
	}
	return "", false
}

func parseSnapshotCopying(value string) []SnapshotObjectTiming {
	var items []string
	if json.Unmarshal([]byte(value), &items) != nil {
		return nil
	}
	out := make([]SnapshotObjectTiming, 0, len(items))
	for _, item := range items {
		match := snapshotCopyingItem.FindStringSubmatch(item)
		if len(match) != 4 {
			out = append(out, SnapshotObjectTiming{Name: item})
			continue
		}
		item := SnapshotObjectTiming{Name: match[1], Seconds: logDurationSeconds(match[3]), NoRowYet: match[2] == "no row yet"}
		if !item.NoRowYet {
			item.Rows, _ = strconv.ParseInt(strings.TrimSuffix(match[2], " rows"), 10, 64)
		}
		out = append(out, item)
	}
	return out
}

// sameCopying compares the rows of the objects being copied. Durations grow
// and objects with no row yet come and go without moving any rows.
func sameCopying(a, b []SnapshotObjectTiming) bool {
	rows := func(items []SnapshotObjectTiming) map[string]int64 {
		out := map[string]int64{}
		for _, item := range items {
			if !item.NoRowYet {
				out[item.Name] = item.Rows
			}
		}
		return out
	}
	ra, rb := rows(a), rows(b)
	if len(ra) != len(rb) {
		return false
	}
	for name, n := range ra {
		if m, ok := rb[name]; !ok || m != n {
			return false
		}
	}
	return true
}

func topTimings(items []SnapshotObjectTiming) []SnapshotObjectTiming {
	sort.SliceStable(items, func(i, j int) bool { return items[i].Seconds > items[j].Seconds })
	if len(items) > snapshotWatchTop {
		items = items[:snapshotWatchTop]
	}
	return items
}

// latestSnapshotWatch reads the current run's parallel snapshot records.
func latestSnapshotWatch(lines []string) (SnapshotWatch, bool) {
	// A run starts with its "Welcome to" record: the objects are prepared
	// before its applier starts.
	start := -1
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.Contains(lines[i], "Welcome to") {
			start = i
			break
		}
	}
	if start < 0 {
		start = 0
		for i := len(lines) - 1; i >= 0; i-- {
			if strings.Contains(lines[i], "applier started") {
				start = i
				break
			}
		}
	}
	var watch SnapshotWatch
	found := false
	var copied, plans, watermarks []SnapshotObjectTiming
	var lastCopying []SnapshotObjectTiming
	var lastCopiedCount int64 = -1
	var streakStart time.Time
	var hybridCopied []string
	hybridStreaming := map[string]bool{}
	for _, line := range lines[start:] {
		switch {
		case strings.Contains(line, snapshotStatusMessage):
			if st, ok := parseSnapshotStatus(line); ok {
				applySnapshotStatus(&watch, st)
				lastCopying, lastCopiedCount, streakStart = nil, -1, time.Time{}
				found = true
			}
			continue
		case strings.Contains(line, "watermark parallel snapshot of tables starts"), strings.Contains(line, "oracle logminer parallel snapshot starts"):
			fields := quotedLogFields(line)
			objects, _ := strconv.ParseInt(fields["objects"], 10, 64)
			done, _ := strconv.ParseInt(fields["objectsDone"], 10, 64)
			resumed, _ := strconv.ParseInt(fields["objectsResumed"], 10, 64)
			if strings.Contains(line, "watermark") {
				objects, _ = strconv.ParseInt(fields["tables"], 10, 64)
				done, _ = strconv.ParseInt(fields["tablesCopied"], 10, 64)
				resumed, _ = strconv.ParseInt(fields["tablesResumed"], 10, 64)
				watch.Source = "watermark"
			} else {
				watch.Source = "oracle logminer"
			}
			watch.Workers, _ = strconv.ParseInt(fields["workers"], 10, 64)
			if objects > 0 {
				watch.Objects = objects
			}
			watch.Copied, watch.Resumed, watch.ResumedReading = done, done, resumed
			if watch.State == "" || watch.State == "preparing" || watch.State == "done" {
				watch.State, watch.Prepare = "copying", nil
			}
			found = true
		case strings.Contains(line, "oracle logminer hybrid snapshot starts"):
			fields := quotedLogFields(line)
			h := &HybridSnapshot{}
			h.Objects, _ = strconv.ParseInt(fields["objects"], 10, 64)
			h.ObjectsCopied, _ = strconv.ParseInt(fields["objectsCopied"], 10, 64)
			h.ObjectsStreaming, _ = strconv.ParseInt(fields["objectsStreaming"], 10, 64)
			resumed := fields["resumed"]
			h.Resumed = resumed != "" && resumed != "false" && resumed != "0"
			watch.Hybrid, hybridCopied, hybridStreaming = h, nil, map[string]bool{}
			found = true
		case strings.Contains(line, "oracle logminer hybrid snapshot streams an object"):
			if watch.Hybrid != nil {
				if name := quotedLogFields(line)["object"]; name != "" && !hybridStreaming[name] {
					hybridStreaming[name] = true
					watch.Hybrid.Streaming = append(watch.Hybrid.Streaming, name)
					watch.Hybrid.ObjectsStreaming++
				}
			}
		case strings.Contains(line, "oracle logminer hybrid snapshot finished"):
			if watch.Hybrid != nil {
				fields := quotedLogFields(line)
				watch.Hybrid.Finished = true
				watch.Hybrid.SpilledChanges, _ = strconv.ParseInt(fields["spilledChanges"], 10, 64)
				watch.Hybrid.Seconds = logDurationSeconds(fields["duration"])
			}
		case strings.Contains(line, " snapshot waits only for the objects it still copies"), strings.Contains(line, " snapshot still copies objects"):
			source, ok := snapshotWatchSource(line, "")
			if !ok {
				continue
			}
			fields := quotedLogFields(line)
			copying := parseSnapshotCopying(fields["copying"])
			state := "copying"
			if strings.Contains(line, "waits only for") {
				state = "blocking"
			}
			copiedCount, _ := strconv.ParseInt(fields["copied"], 10, 64)
			at, hasAt := logRecordedAt(line)
			if !found || watch.State == "done" || !sameCopying(copying, lastCopying) || copiedCount != lastCopiedCount || !hasAt || streakStart.IsZero() {
				streakStart = at
			}
			lastCopying, lastCopiedCount = copying, copiedCount
			watch.Source, watch.State, watch.Copying, watch.Copied = source, state, copying, copiedCount
			watch.Waiting, _ = strconv.ParseInt(fields["waiting"], 10, 64)
			watch.Objects, _ = strconv.ParseInt(fields["objects"], 10, 64)
			watch.Slowest, watch.SnapshotSeconds, watch.UnchangedSeconds = nil, 0, 0
			if hasAt {
				watch.RecordedAt = at.UTC().Format(time.RFC3339Nano)
				if !streakStart.IsZero() {
					watch.UnchangedSeconds = at.Sub(streakStart).Seconds()
				}
			}
			found = true
		case strings.Contains(line, " snapshot copied its objects; the slowest held up its end"):
			source, ok := snapshotWatchSource(line, "")
			if !ok {
				continue
			}
			fields := quotedLogFields(line)
			rows, _ := strconv.ParseInt(fields["rows"], 10, 64)
			watch.Source, watch.State, watch.Copying, watch.Waiting, watch.UnchangedSeconds = source, "done", nil, 0, 0
			watch.Slowest = &SnapshotObjectTiming{Name: fields["slowest"], Rows: rows, Seconds: logDurationSeconds(fields["duration"])}
			watch.SnapshotSeconds = logDurationSeconds(fields["snapshot"])
			if at, ok := logRecordedAt(line); ok {
				watch.RecordedAt = at.UTC().Format(time.RFC3339Nano)
			}
			lastCopying, lastCopiedCount, streakStart = nil, -1, time.Time{}
			found = true
		case strings.Contains(line, " snapshot copied a table"), strings.Contains(line, " snapshot copied a View"):
			fields := quotedLogFields(line)
			name := fields["table"]
			if name == "" {
				name = fields["view"]
			}
			if watch.Hybrid != nil && strings.Contains(line, "oracle logminer snapshot copied") {
				hybridCopied = append(hybridCopied, name)
				watch.Hybrid.ObjectsCopied++
			}
			if fields["duration"] == "" {
				continue
			}
			rows, _ := strconv.ParseInt(fields["rows"], 10, 64)
			copied = append(copied, SnapshotObjectTiming{Name: name, Rows: rows, Seconds: logDurationSeconds(fields["duration"])})
		case strings.Contains(line, "oracle logminer snapshot reads an object in slices"), strings.Contains(line, "oracle logminer snapshot reads an object whole"):
			fields := quotedLogFields(line)
			if seconds := logDurationSeconds(fields["planned"]); seconds >= 1 {
				plans = append(plans, SnapshotObjectTiming{Name: fields["object"], Seconds: seconds})
			}
			if strings.Contains(line, "could not plan in slices in time") || strings.Contains(line, "planning its slices took too long") {
				watch.WholeReads = append(watch.WholeReads, fields["object"])
				found = true
			}
		case strings.Contains(line, "watermark snapshot reads a View whole") && (strings.Contains(line, "could not plan in slices in time") || strings.Contains(line, "planning its slices took too long")):
			watch.WholeReads = append(watch.WholeReads, quotedLogFields(line)["view"])
			found = true
		case strings.Contains(line, "watermark snapshot took the watermark of a table"):
			fields := quotedLogFields(line)
			watermarks = append(watermarks, SnapshotObjectTiming{Name: fields["table"], Seconds: logDurationSeconds(fields["duration"])})
		case strings.Contains(line, "watermark applier prepared its objects"):
			fields := quotedLogFields(line)
			objects, _ := strconv.ParseInt(fields["objects"], 10, 64)
			concurrency, _ := strconv.ParseInt(fields["concurrency"], 10, 64)
			watch.Preparations = append(watch.Preparations, SnapshotPreparation{Step: fields["step"], Objects: objects, Concurrency: concurrency,
				Seconds: logDurationSeconds(fields["elapsed"]), SlowestObject: fields["slowestObject"], SlowestSeconds: logDurationSeconds(fields["slowestElapsed"])})
			found = true
		case strings.Contains(line, "oracle logminer snapshot resumes the serial snapshot its checkpoint started"):
			watch.SerialResume = true
			found = true
		}
	}
	if watch.Hybrid != nil {
		for _, name := range hybridCopied {
			if !hybridStreaming[name] {
				watch.Hybrid.CatchingUp = append(watch.Hybrid.CatchingUp, name)
			}
		}
		if watch.Hybrid.Finished {
			watch.Hybrid.CatchingUp = nil
		}
	}
	watch.SlowestCopied, watch.SlowPlans, watch.SlowWatermarks = topTimings(copied), topTimings(plans), topTimings(watermarks)
	if len(watch.SlowestCopied) > 0 || len(watch.SlowPlans) > 0 || len(watch.SlowWatermarks) > 0 {
		found = true
	}
	if found && watch.Source == "" && len(watch.SlowWatermarks)+len(watch.Preparations) > 0 {
		watch.Source = "watermark"
	}
	return watch, found
}
