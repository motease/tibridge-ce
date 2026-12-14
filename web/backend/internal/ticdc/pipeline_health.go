// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Health is independent of PID liveness and of checkpoint age. An idle stream
// is healthy; only explicit failure/recovery events open an incident.
type PipelineHealth struct {
	SourceCDC       bool    `json:"source_cdc,omitempty"`
	CaptureInstance string  `json:"capture_instance,omitempty"`
	Status          string  `json:"status"`
	Since           string  `json:"since,omitempty"`
	LastFailureAt   string  `json:"last_failure_at,omitempty"`
	LastError       string  `json:"last_error,omitempty"`
	RetryCount      int     `json:"retry_count"`
	DurationSeconds float64 `json:"duration_seconds"`
	Checkpoint      string  `json:"checkpoint,omitempty"`
}

var pipelineErrorField = regexp.MustCompile(`\[error=("(?:\\.|[^"\\])*"|[^\]]*)\]`)

func logRecordedTime(line string) time.Time {
	stamp := statisticsLogTimestamp.FindStringSubmatch(line)
	if len(stamp) != 2 {
		return time.Time{}
	}
	at, _ := time.Parse("2006/01/02 15:04:05 -07:00", stamp[1])
	return at
}

func (h PipelineHealth) affected() bool {
	return h.Status == "recovering" || h.Status == "blocked"
}

// quietRecovery is how long a pipeline that failed must run without failing
// again, its target acknowledging past the failed checkpoint, to count as
// recovered while no change gives the applier a checkpoint to report.
const quietRecovery = 5 * time.Minute

func (h *PipelineHealth) observe(line string) {
	if h.observeMSSQLCDC(line) {
		return
	}
	if strings.Contains(line, "oracle logminer watermarks") {
		h.observeWatermarks(line)
		return
	}
	if !strings.Contains(line, "external source") && !strings.Contains(line, "applier started") && !strings.Contains(line, "applier stopped") {
		return
	}
	fields := logFields(line)
	at := logRecordedTime(line)
	failure := strings.Contains(line, "external source pipeline failed")
	recovery := strings.Contains(line, "external source schema changed, the targets it affects will be copied again") ||
		strings.Contains(line, "external source schema recovery copies the affected targets again") ||
		strings.Contains(line, "external source schema recovery prepared a new snapshot")
	if failure || recovery {
		if !h.affected() || h.SourceCDC {
			*h = PipelineHealth{Status: "recovering", Checkpoint: h.Checkpoint}
			if !at.IsZero() {
				h.Since = at.UTC().Format(time.RFC3339Nano)
			}
		}
		if failure {
			h.RetryCount++
			if !at.IsZero() {
				h.LastFailureAt = at.UTC().Format(time.RFC3339Nano)
			}
			if detail := pipelineLogError(line); detail != "" {
				h.LastError = detail
			}
			if h.RetryCount >= 2 {
				h.Status = "blocked"
			}
		}
	}
	// Pipeline/capture "started" is not evidence of recovery. A durable
	// progress report, or a checkpoint loaded by a later process generation,
	// must move beyond the position retained at the failure.
	position := fields["checkpointPosition"]
	progress := strings.Contains(line, "external source applier progress")
	loaded := strings.Contains(line, "applier loaded checkpoint")
	loadedPosition := fields["position"]
	completed := strings.Contains(line, "external source schema recovery copied the affected targets again")
	if !h.SourceCDC && (completed || progress && durablePositionAdvanced(h.Checkpoint, position) || loaded && durablePositionAdvanced(h.Checkpoint, loadedPosition)) {
		if loaded {
			position = loadedPosition
		}
		*h = PipelineHealth{Status: "healthy", Checkpoint: position}
	}
	if h.affected() && h.Checkpoint == "" {
		h.Checkpoint = position
		if h.Checkpoint == "" && strings.Contains(line, "applier loaded checkpoint") {
			h.Checkpoint = fields["position"]
		}
	}
	if !h.affected() {
		if progress && position != "" {
			h.Checkpoint = position
		} else if loaded {
			h.Checkpoint = loadedPosition
		} else if strings.Contains(line, "applier started") && fields["resumePosition"] != "" {
			h.Checkpoint = fields["resumePosition"]
		}
	}
	if h.Status == "" {
		h.Status = "healthy"
	}
}

func pipelineLogError(line string) string {
	if match := pipelineErrorField.FindStringSubmatch(line); len(match) == 2 {
		if value, err := strconv.Unquote(match[1]); err == nil {
			return value
		}
		return match[1]
	}
	return ""
}

func (h *PipelineHealth) observeMSSQLCDC(line string) bool {
	message := strings.Contains(line, "mssql cdc")
	if !message && !(h.SourceCDC && (strings.Contains(line, workerLaunchMarker) || strings.Contains(line, "mssql applier stopped"))) {
		return false
	}
	switch logMessageName(line) {
	case "mssql cdc waiting for LSN":
		if !h.SourceCDC {
			*h = PipelineHealth{SourceCDC: true, Status: "waiting", Checkpoint: h.Checkpoint}
			h.Since = utcLogTime(line)
		}
		h.CaptureInstance = logFields(line)["captureInstance"]
	case "mssql cdc capture job error":
		if !h.SourceCDC {
			*h = PipelineHealth{SourceCDC: true, Checkpoint: h.Checkpoint}
		}
		h.Status, h.LastError = "blocked", pipelineLogError(line)
		h.LastFailureAt = utcLogTime(line)
		if h.Since == "" {
			h.Since = h.LastFailureAt
		}
	case "mssql cdc capture job recovered":
		if h.SourceCDC && h.Status == "blocked" {
			*h = PipelineHealth{Status: "healthy", Checkpoint: h.Checkpoint}
		}
	case "mssql cdc LSN ready", "task worker launch", "mssql applier stopped":
		if h.SourceCDC {
			*h = PipelineHealth{Status: "healthy", Checkpoint: h.Checkpoint}
		}
	default:
		return false
	}
	return true
}

func logMessageName(line string) string {
	if match := ticdcLogMessage.FindStringSubmatch(line); len(match) == 2 {
		return match[1]
	}
	return ""
}

func utcLogTime(line string) string {
	if at := logRecordedTime(line); !at.IsZero() {
		return at.UTC().Format(time.RFC3339Nano)
	}
	return ""
}

// observeWatermarks clears a failure incident of an idle source: the applier
// reports no checkpoint without changes to write, but a LogMiner capture
// whose target acknowledged past the failed checkpoint (ackSCN) and that ran
// quietRecovery without failing again has recovered.
func (h *PipelineHealth) observeWatermarks(line string) {
	if !h.affected() || h.LastFailureAt == "" || !strings.HasPrefix(h.Checkpoint, "scn:") {
		return
	}
	failed, err := time.Parse(time.RFC3339Nano, h.LastFailureAt)
	at := logRecordedTime(line)
	if err != nil || at.IsZero() || at.Sub(failed) < quietRecovery {
		return
	}
	if ack := logFields(line)["ackSCN"]; ack != "0" && durablePositionAdvanced(h.Checkpoint, "scn:"+ack) {
		*h = PipelineHealth{Status: "healthy", Checkpoint: h.Checkpoint}
	}
}

func durablePositionAdvanced(before, after string) bool {
	if before == "" || after == "" || before == after || strings.HasPrefix(after, "snapshot:") {
		return false
	}
	// Never treat a replay of an earlier Oracle SCN as successful catch-up.
	if strings.HasPrefix(before, "scn:") && strings.HasPrefix(after, "scn:") {
		old, err1 := strconv.ParseUint(strings.TrimPrefix(before, "scn:"), 10, 64)
		next, err2 := strconv.ParseUint(strings.TrimPrefix(after, "scn:"), 10, 64)
		return err1 == nil && err2 == nil && next > old
	}
	return true
}

func (c *Controller) pipelineAffected(task Task) bool {
	if task.State != "running" && task.State != "starting" {
		return false
	}
	c.store.writeCountersMu.Lock()
	defer c.store.writeCountersMu.Unlock()
	for _, kind := range kinds(task) {
		if c.readWriteCounterLedger(task, kind).Health.affected() {
			return true
		}
	}
	return false
}

func (h PipelineHealth) at(now time.Time) PipelineHealth {
	if since, err := time.Parse(time.RFC3339Nano, h.Since); err == nil && (h.affected() || h.Status == "waiting") {
		h.DurationSeconds = nonNegative(now.Sub(since).Seconds())
	}
	return h
}
