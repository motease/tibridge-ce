// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"strconv"
	"strings"
	"time"
)

// LogMinerProgress combines the last successful window, the latest source
// watermark sample, and a separately read target checkpoint. SCNs are
// decimal strings. Missing measurements (including old logs) remain unknown.
type LogMinerProgress struct {
	Activity       string   `json:"activity"`
	RecordedAt     string   `json:"recorded_at,omitempty"`
	WindowAt       string   `json:"window_at,omitempty"`
	WriterAt       string   `json:"writer_at,omitempty"`
	WaitKind       string   `json:"wait_kind,omitempty"`
	WaitSeconds    *float64 `json:"wait_seconds,omitempty"`
	ReadSeconds    *float64 `json:"read_seconds,omitempty"`
	ConsumeSeconds *float64 `json:"consume_seconds,omitempty"`
	SinkSeconds    *float64 `json:"sink_seconds,omitempty"`
	Rows           *uint64  `json:"rows,omitempty"`
	OpenTxns       *uint64  `json:"open_txns,omitempty"`
	InflightTxns   *uint64  `json:"inflight_txns,omitempty"`
	BacklogRows    *uint64  `json:"backlog_rows,omitempty"`
	LowSCN         string   `json:"low_scn,omitempty"`
	ReadableSCN    string   `json:"readable_scn,omitempty"`
	WindowStartSCN string   `json:"window_start_scn,omitempty"`
	WindowEndSCN   string   `json:"window_end_scn,omitempty"`
	CollectedSCN   string   `json:"collected_scn,omitempty"`
	DurableSCN     string   `json:"durable_scn,omitempty"`
	RestartSCN     string   `json:"restart_scn,omitempty"`
	DurableAt      string   `json:"durable_at,omitempty"`
	RemainingSCNs  *uint64  `json:"remaining_scns,omitempty"`
}

func logMinerCount(value string) *uint64 {
	n, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return nil
	}
	return &n
}

func logMinerDuration(value string) *float64 {
	d, err := time.ParseDuration(value)
	if err != nil || d < 0 {
		return nil
	}
	seconds := d.Seconds()
	return &seconds
}

func logMinerSCN(value string) string {
	if v := logMinerCount(value); v != nil && *v > 0 {
		return value
	}
	return ""
}

func latestLogMinerProgress(lines []string, checkpoints []Checkpoint, running bool, now time.Time) *LogMinerProgress {
	var p LogMinerProgress
	var waitSince time.Time
	endWait := func(at time.Time) {
		if !waitSince.IsZero() && !at.Before(waitSince) {
			seconds := at.Sub(waitSince).Seconds()
			p.WaitSeconds = &seconds
		}
		waitSince = time.Time{}
	}
	for _, line := range lines {
		if strings.Contains(line, workerLaunchMarker) || strings.Contains(line, "Welcome to") || strings.Contains(line, "applier started") {
			p, waitSince = LogMinerProgress{}, time.Time{}
			continue
		}
		if !strings.Contains(line, "oracle logminer ") && !strings.Contains(line, "oracle capture window ") && !strings.Contains(line, "external source applier progress") {
			continue
		}
		at := logRecordedTime(line)
		stamp := ""
		if !at.IsZero() {
			stamp = at.UTC().Format(time.RFC3339Nano)
		}
		f := logFields(line)
		switch {
		case strings.Contains(line, "external source applier progress"):
			p.InflightTxns, p.BacklogRows = logMinerCount(f["inflightTxns"]), logMinerCount(f["backlogRows"])
			p.SinkSeconds = logMinerDuration(f["lastSinkLatency"])
			if p.SinkSeconds != nil && *p.SinkSeconds == 0 {
				p.SinkSeconds = nil
			}
			p.WriterAt = stamp
			continue
		case strings.Contains(line, "oracle logminer watermarks"):
			p.LowSCN, p.ReadableSCN = logMinerSCN(f["logLowSCN"]), logMinerSCN(f["readSCN"])
			if mined := logMinerSCN(f["minedSCN"]); mined != "" {
				p.CollectedSCN = mined
			}
			if p.Activity == "" {
				p.Activity = "monitoring"
			}
		case strings.Contains(line, "oracle logminer waiting for every enabled redo thread"),
			strings.Contains(line, "oracle logminer paused because an enabled redo thread"),
			strings.Contains(line, "oracle logminer waits for standby archives"),
			strings.Contains(line, "oracle logminer waiting for first safe SCN"):
			p.WaitKind = "thread"
			if strings.Contains(line, "standby archives") {
				p.WaitKind = "standby"
			}
			if strings.Contains(line, "safe SCN") {
				p.WaitKind = "safe"
			}
			p.Activity, waitSince, p.WaitSeconds = "waiting", at, nil
		case strings.Contains(line, "oracle logminer resumed after all enabled redo threads"),
			strings.Contains(line, "oracle logminer standby reached the capture start SCN"),
			strings.Contains(line, "oracle logminer first safe SCN available"),
			strings.Contains(line, "oracle logminer capture started"):
			endWait(at)
			p.Activity = "monitoring"
			if d := logMinerDuration(f["waitForSafeSCN"]); d != nil {
				p.WaitKind, p.WaitSeconds = "safe", d
			}
		case strings.Contains(line, "oracle logminer executes contents query"):
			endWait(at)
			p.Activity = "reading"
		case strings.Contains(line, "oracle capture window completed"):
			endWait(at)
			p.Activity, p.WindowAt = "completed", stamp
			p.WindowStartSCN, p.WindowEndSCN = logMinerSCN(f["startSCN"]), logMinerSCN(f["endSCN"])
			p.CollectedSCN = p.WindowEndSCN
			p.Rows, p.OpenTxns = logMinerCount(f["rows"]), logMinerCount(f["openTransactions"])
			p.ReadSeconds, p.ConsumeSeconds = logMinerDuration(f["readTime"]), logMinerDuration(f["consumeTime"])
			if safe := logMinerSCN(f["safeSCN"]); safe != "" {
				p.ReadableSCN = safe
			}
		case strings.Contains(line, "oracle capture window failed"):
			endWait(at)
			p.Activity = "failed"
		case strings.Contains(line, "oracle logminer capture stopped"):
			endWait(at)
			p.Activity = "stopped"
		default:
			continue
		}
		p.RecordedAt = stamp
	}
	if p.Activity == "" {
		return nil
	}
	if running {
		endWait(now)
	}
	if len(checkpoints) == 1 && checkpoints[0].PositionFile == "scn" {
		ck := checkpoints[0]
		p.DurableAt = ck.UpdatedAt
		if ck.PositionOffset > 0 {
			p.RestartSCN = strconv.FormatUint(ck.PositionOffset, 10)
		}
		// The low 16 bits order transactions within the SCN. Only a heartbeat
		// (0xffff) covers that entire SCN. The restart SCN can be much older.
		covered := ck.CommitSeq >> 16
		if covered > 0 && ck.CommitSeq&0xffff != 0xffff {
			covered--
		}
		if covered > 0 {
			p.DurableSCN = strconv.FormatUint(covered, 10)
			if readable := logMinerCount(p.ReadableSCN); readable != nil {
				gap := *readable - min(*readable, covered)
				p.RemainingSCNs = &gap
			}
		}
	}
	return &p
}
