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
		if !h.affected() {
			h.Status = "recovering"
			if !at.IsZero() {
				h.Since = at.UTC().Format(time.RFC3339Nano)
			}
		}
		if failure {
			h.RetryCount++
			if !at.IsZero() {
				h.LastFailureAt = at.UTC().Format(time.RFC3339Nano)
			}
			if match := pipelineErrorField.FindStringSubmatch(line); len(match) == 2 {
				h.LastError = match[1]
				if value, err := strconv.Unquote(match[1]); err == nil {
					h.LastError = value
				}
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
	if completed || progress && durablePositionAdvanced(h.Checkpoint, position) || loaded && durablePositionAdvanced(h.Checkpoint, loadedPosition) {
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
	c.writeCountersMu.Lock()
	defer c.writeCountersMu.Unlock()
	for _, kind := range kinds(task) {
		if c.readWriteCounterLedger(task, kind).Health.affected() {
			return true
		}
	}
	return false
}

func (h PipelineHealth) at(now time.Time) PipelineHealth {
	if since, err := time.Parse(time.RFC3339Nano, h.Since); err == nil && h.affected() {
		h.DurationSeconds = nonNegative(now.Sub(since).Seconds())
	}
	return h
}
