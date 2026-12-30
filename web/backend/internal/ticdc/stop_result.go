// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// StopResult is an observation after process exit, never an assertion that
// every event up to the request or a business freeze has been committed.
type StopResult struct {
	Operation        string      `json:"operation"`
	Method           string      `json:"method"`
	CheckpointStatus string      `json:"checkpoint_status"`
	CheckedAt        string      `json:"checked_at"`
	Reason           string      `json:"reason,omitempty"`
	Points           []StopPoint `json:"points,omitempty"`
	// Retain the last verified boundary across failed resume attempts. It
	// must not be displayed as a successful read of the damaged record.
	ExpectedPoints      []StopPoint `json:"expected_points,omitempty"`
	RequireVerification bool        `json:"require_verification,omitempty"`
}

type StopPoint struct {
	ApplierName string `json:"applier_name,omitempty"`
	Position    string `json:"position"`             // preserve full uint64 through JSON
	CommitSeq   string `json:"commit_seq,omitempty"` // absent in older observations
	UpdatedAt   string `json:"updated_at"`
}

// A manual stop interrupted by a Web restart is not consent to restart
// replication. Older builds also recorded success before reading a checkpoint.
func restoreManualStop(t *Task) {
	switch t.State {
	case "failed":
		// Before exit verification was persisted, a failed final inventory
		// could lose even the fact that a kill had occurred. Do not invent
		// the exit method or allow these tasks to bypass verification.
		if t.StopRequestedAt != "" && t.StopResult == nil &&
			(strings.HasPrefix(t.Error, "暂停未完成：") || strings.HasPrefix(t.Error, "停止未完成：")) {
			t.StopResult = unverifiedExit(nil, "abnormal", strings.HasPrefix(t.Error, "暂停"))
			t.AutoResume, t.NextRestartAt, t.LastExitReason = false, "", t.Error
		}
	case "pausing", "stopping":
		op := "stop"
		if t.State == "pausing" {
			op = "pause"
		}
		t.State, t.AutoResume, t.NextRestartAt = "failed", false, ""
		if t.StopResult != nil && t.StopResult.Method == "forced" {
			t.StopResult = unverifiedExit(t.StopResult, "forced", op == "pause")
		} else {
			t.StopResult = &StopResult{Operation: op, Method: "abnormal", CheckpointStatus: "pending", Reason: "interrupted"}
		}
		t.Error = "管理服务重启中断了启停确认，请检查工作进程并重新执行停止"
		t.LastExitReason = t.Error
	case "paused", "stopped":
		if t.StopResult != nil || !strings.Contains(t.LastExitReason, "断点已保存，恢复后从断点续传") {
			return
		}
		op, method := "stop", "forced"
		if t.State == "paused" {
			op = "pause"
		}
		if strings.Contains(t.LastExitReason, "自行退出") {
			method = "timeout"
		}
		t.StopResult = &StopResult{Operation: op, Method: method, CheckpointStatus: "pending", Reason: "legacy"}
		t.LastExitReason = t.StopResult.summary()
	}
}

// VerifyStop refreshes a pending observation without changing worker or
// remote feed state. The reservation protects against a concurrent resume.
func (c *Controller) VerifyStop(id string) (*StopResult, error) {
	r := c.runner
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.store.get(id)
	if !ok {
		return nil, os.ErrNotExist
	}
	if r.store.hot || r.closing || r.preflight[id] || r.restarting[id] || r.resyncing[id] || r.comparing[id] || len(r.processes[id]) > 0 ||
		t.AutoResume || t.ResyncPending || t.State != "paused" && t.State != "stopped" || t.StopResult == nil || t.StopResult.CheckpointStatus != "pending" {
		return nil, errors.New("仅已暂停或已停止且断点待确认的任务可重新核实")
	}
	if err := r.requireNoResidualProcesses(t); err != nil {
		return nil, err
	}
	r.preflight[id] = true
	r.mu.Unlock()
	result := r.confirmStop(t, t.StopResult.Method, t.State == "paused")
	r.mu.Lock()
	delete(r.preflight, id)
	if err := r.requireNoResidualProcesses(t); err != nil {
		return nil, err
	}
	err := r.store.update(id, func(current *Task) error {
		if current.State != t.State || current.StopRequestedAt != t.StopRequestedAt || current.LastStartedAt != t.LastStartedAt || current.StopResult != t.StopResult {
			return errors.New("任务已经变化，请刷新后重试")
		}
		current.StopResult, current.LastExitReason = result, result.summary()
		return nil
	})
	return result, err
}

func (s *StopResult) summary() string {
	if s == nil {
		return "进程已退出，断点待确认"
	}
	verb := "停止"
	if s.Operation == "pause" {
		verb = "暂停"
	}
	result := "已正常" + verb
	switch s.Method {
	case "forced":
		result = verb + "时已强制结束进程"
	case "timeout":
		result = verb + "超时，进程已自行退出"
	case "abnormal":
		result = verb + "时进程非正常退出"
	}
	if s.CheckpointStatus == "confirmed" {
		return result + "，已回读最后持久化断点"
	}
	return result + "，断点待确认，请在恢复前核实持久化位点"
}

func (r *runner) readStoppedCheckpoints(ctx context.Context, t Task) ([]Checkpoint, error) {
	if !nativeTiDBTask(t) {
		pw, err := os.ReadFile(r.store.path(t.ID, "target.pwd"))
		if err != nil {
			return nil, err
		}
		return externalCheckpoints(ctx, t, string(pw), true)
	}
	s, err := readNativeState(r.store.path(t.ID, "tidb-native.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	f, err := newNativeHTTP(t.TiDBCDCAddress).feed(ctx, t.TiDBChangefeedID)
	if err != nil {
		return nil, err
	}
	matched := nativeFeedMatches(f, s, t)
	// A pause may pin the feed generation while the engine is still
	// transferring the history lease. Verify both the creation intent and
	// the stopped feed, without marking that handoff complete.
	if !matched && t.Incremental != nil && !nativeBound(s) && s.Generation != nil && s.SinkIdentity != "" {
		attempted, err := bootstrapCreateAttempted(r.store.path(t.ID, ""), &s, t)
		matched = err == nil && attempted && nativeBootstrapFeedMatches(f, s, t)
	}
	if f.State != "stopped" || s.Generation == nil || s.Fingerprint != nativeFingerprint(t) || !matched ||
		!nativeFeedTimeZoneMatches(f, t) ||
		f.CheckpointTS == 0 || f.CheckpointTS < f.StartTS {
		return nil, errors.New("原生 changefeed 的身份、暂停状态或检查点未确认")
	}
	return []Checkpoint{{Kind: "table", PositionFile: "tso", PositionOffset: f.CheckpointTS,
		UpdatedAt: time.UnixMilli(int64(f.CheckpointTS >> 18)).UTC().Format(time.RFC3339Nano)}}, nil
}

var errForcedCheckpoint = errors.New("强制结束后持久化断点未通过校验，请在同步进度页重新核实断点后再恢复")
var errUnverifiedExit = errors.New("上次暂停或停止尚未核实，请先完成停止并重新核实断点后再恢复")

func unverifiedExit(observed *StopResult, method string, pause bool) *StopResult {
	if method == "" {
		method = "abnormal"
	}
	s := &StopResult{Operation: "stop", Method: method, CheckpointStatus: "pending", Reason: "exit_unverified", RequireVerification: true}
	if pause {
		s.Operation = "pause"
	}
	if observed != nil {
		s.CheckedAt, s.ExpectedPoints = observed.CheckedAt, observed.ExpectedPoints
		if observed.CheckpointStatus == "confirmed" {
			s.ExpectedPoints = observed.Points
		}
	}
	return s
}

func (s *StopResult) requiresCheck() bool {
	return s != nil && (s.Method == "forced" || s.RequireVerification || s.Reason == "exit_unverified")
}

func (s *StopResult) blockedError() error {
	if s.RequireVerification || s.Reason == "exit_unverified" {
		return errUnverifiedExit
	}
	return errForcedCheckpoint
}

// Called with a start reservation but without r.mu. A previously confirmed
// boundary must still exist and match when an operator resumes the worker.
func (r *runner) recheckForcedStop(t Task) error {
	previous := t.StopResult
	if !previous.requiresCheck() {
		return nil
	}
	if previous.CheckpointStatus != "confirmed" {
		return previous.blockedError()
	}
	result := r.confirmStop(t, previous.Method, previous.Operation == "pause")
	if result.CheckpointStatus == "confirmed" {
		return nil
	}
	if err := r.store.update(t.ID, func(current *Task) error {
		if current.StopResult != previous || current.LastStartedAt != t.LastStartedAt || current.StopRequestedAt != t.StopRequestedAt {
			return errors.New("任务已经变化，请刷新后重试")
		}
		current.State = "stopped"
		if previous.Operation == "pause" {
			current.State = "paused"
		}
		current.AutoResume, current.NextRestartAt, current.Error = false, "", ""
		current.StopResult, current.LastExitReason = result, result.summary()
		return nil
	}); err != nil {
		return err
	}
	return result.blockedError()
}

func (r *runner) confirmStop(t Task, method string, pause bool) *StopResult {
	if method == "" {
		method = "graceful"
	}
	s := &StopResult{Operation: "stop", Method: method, CheckpointStatus: "pending"}
	if previous := t.StopResult; previous.requiresCheck() {
		s.RequireVerification = previous.RequireVerification || previous.Reason == "exit_unverified"
		s.ExpectedPoints = previous.ExpectedPoints
		if previous.CheckpointStatus == "confirmed" {
			s.ExpectedPoints = previous.Points
		}
	}
	if pause {
		s.Operation = "pause"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	points, err := r.stopCheckpoints(ctx, t)
	s.CheckedAt = time.Now().UTC().Format(time.RFC3339Nano)
	if err != nil || ctx.Err() != nil {
		s.Reason = "read_failed"
		return s
	}
	if len(points) == 0 {
		s.Reason = "missing"
		return s
	}
	observed := make([]StopPoint, 0, len(points))
	for _, c := range points {
		updated, parseErr := time.Parse(time.RFC3339Nano, c.UpdatedAt)
		if c.Kind != "table" || parseErr != nil || updated.IsZero() {
			s.Reason = "incomplete"
			return s
		}
		if !validStoppedPosition(t, c) {
			s.Reason = "invalid"
			return s
		}
		position := c.PositionFile
		if c.PositionOffset != 0 {
			position += ":" + strconv.FormatUint(c.PositionOffset, 10)
		}
		point := StopPoint{ApplierName: c.ApplierName, Position: position, UpdatedAt: c.UpdatedAt}
		if !nativeTiDBTask(t) {
			point.CommitSeq = strconv.FormatUint(c.CommitSeq, 10)
		}
		observed = append(observed, point)
	}
	if !r.stopPointsComplete(t, points) {
		s.Reason = "incomplete"
		return s
	}
	if len(s.ExpectedPoints) > 0 && !sameStopBoundary(s.ExpectedPoints, observed) {
		s.Reason = "invalid"
		return s
	}
	s.CheckpointStatus, s.Points, s.ExpectedPoints = "confirmed", observed, nil
	return s
}

func sameStopBoundary(expected, actual []StopPoint) bool {
	if len(expected) != len(actual) {
		return false
	}
	// Isolated checkpoint reads are ordered by applier name. A repair may
	// update the observation timestamp without moving the durable boundary.
	for i, p := range expected {
		if p.ApplierName != actual[i].ApplierName || p.Position != actual[i].Position ||
			p.CommitSeq != "" && p.CommitSeq != actual[i].CommitSeq {
			return false
		}
	}
	return true
}

// Validate the persisted engine format, not just the UI format. The engine
// remains responsible for checking that the source still retains this range.
func validStoppedPosition(t Task, c Checkpoint) bool {
	file, offset := c.PositionFile, c.PositionOffset
	if file == "" || strings.TrimSpace(file) != file {
		return false
	}
	if nativeTiDBTask(t) {
		return file == "tso" && offset > 1
	}
	i := t.Incremental
	if i == nil {
		// Full loads can be stopped inside a snapshot. Those progress
		// markers are not valid positions on an incremental-only task.
		if taskWatermark(t) || taskSnapshotOnly(t) {
			if file == "wm" || file == "wm-snapshot" || strings.HasPrefix(file, "wm-snapshot/v1/") {
				return true
			}
		}
		switch t.Engine {
		case "oracle":
			if rest, ok := strings.CutPrefix(file, "snapshot:"); ok {
				restart, _, _ := strings.Cut(rest, "/")
				v, err := strconv.ParseUint(restart, 10, 64)
				return err == nil && v > 0 && offset != 0
			}
			if file == "datafile-load" || strings.HasPrefix(file, "datafile-load:") {
				return offset != 0
			}
		case "postgres":
			if file == "snapshot" || file == "snapshot-consistent" {
				return offset != 0
			}
		case "mysql", "mssql":
			if strings.HasPrefix(file, "snapshot/") || t.Engine == "mysql" && strings.HasPrefix(file, "snapshot-consistent/") {
				parts := strings.SplitN(file, "/", 6)
				return len(parts) == 6 && parts[1] != "" && parts[2] != "" && parts[3] != "" && parts[4] != ""
			}
		}
	}
	switch t.Engine {
	case "oracle":
		// Offset is the redo restart SCN and can precede the initial
		// boundary. CommitSeq, not Offset, encodes the covered SCN.
		if file != "scn" || offset == 0 || offset > 1<<48-1 {
			return false
		}
		if i == nil {
			return true
		}
		start, err := strconv.ParseUint(i.Resolved, 10, 48)
		return err == nil && start > 0 && c.CommitSeq >= start<<16|65535 && offset <= (c.CommitSeq>>16)+1
	case "postgres":
		if file != "lsn" || offset == 0 || c.CommitSeq != offset {
			return false
		}
		if i == nil {
			return true
		}
		start, err := parseIncrementalLSN(i.Resolved)
		return err == nil && offset >= start
	case "mssql":
		fork, lsn, ok := strings.Cut(strings.TrimSuffix(file, "/switch"), "/")
		id, err := uuid.Parse(fork)
		if !ok || err != nil || id == uuid.Nil || offset != 0 || !incrementalMSSQL.MatchString(strings.ToLower(lsn)) {
			return false
		}
		if i == nil {
			return true
		}
		_, expected, _ := strings.Cut(strings.TrimPrefix(i.Identity, "mssql:"), ":")
		return strings.EqualFold(expected, fork) && strings.ToLower(lsn) >= strings.ToLower(i.Resolved) && !strings.HasSuffix(file, "/switch")
	case "mysql":
		server, name, ok := strings.Cut(strings.TrimPrefix(file, "gtid/"), "/")
		server, seal, sealed := strings.Cut(server, "~")
		id, err := uuid.Parse(server)
		if !ok || err != nil || id == uuid.Nil || offset < 4 || (!sealed && offset > 1<<32-1) || name == "" || strings.Contains(name, "/") {
			return false
		}
		if sealed {
			hash, ok := strings.CutPrefix(seal, "s1:")
			if !ok || len(hash) != 64 || strings.ToLower(hash) != hash {
				return false
			}
			if _, err := hex.DecodeString(hash); err != nil {
				return false
			}
		}
		if i == nil {
			return true
		}
		if strings.HasPrefix(file, "gtid/") || !strings.EqualFold("mysql:"+server, i.Identity) {
			return false
		}
		// Direct starts are 32-bit, but sealed checkpoints resume by
		// verifying the physical prefix from byte four.
		if !incrementalBinlog.MatchString(name + ":" + strconv.FormatUint(offset, 10)) {
			return false
		}
		// An incremental task cannot rewind into an earlier binlog or
		// before its bound transaction boundary in the same file.
		base, raw, _ := strings.Cut(i.Resolved, ":")
		first, parseErr := strconv.ParseUint(raw, 10, 32)
		if parseErr != nil || first < 4 {
			return false
		}
		if name == base {
			return offset >= first
		}
		dot := strings.LastIndexByte(base, '.')
		if dot < 0 || !strings.HasPrefix(name, base[:dot+1]) {
			return false
		}
		from, e1 := strconv.ParseUint(base[dot+1:], 10, 64)
		to, e2 := strconv.ParseUint(name[dot+1:], 10, 64)
		return e1 == nil && e2 == nil && to > from
	}
	return false
}

func (r *runner) stopPointsComplete(t Task, points []Checkpoint) bool {
	if t.ObjectFailurePolicy != "isolate" {
		return len(points) == len(kinds(t))
	}
	// Compare the persisted, current-run cohort assignments, not the number
	// of tables: multiple objects can share one commit position.
	doc, err := readObjectState(r.store, t, "table")
	if err != nil || len(doc.Objects) == 0 {
		return false
	}
	reported, e1 := time.Parse(time.RFC3339Nano, doc.UpdatedAt)
	started, e2 := time.Parse(time.RFC3339Nano, t.LastStartedAt)
	if e1 != nil || e2 != nil || reported.Before(started) {
		return false
	}
	expected := map[string]bool{}
	for _, obj := range doc.Objects {
		if obj.Cohort == "" || obj.State != "paused" || obj.WorkerPID != 0 {
			return false
		}
		expected[t.ID+"_table.oi."+obj.Cohort] = true
	}
	for _, point := range points {
		if !expected[point.ApplierName] {
			return false
		}
		delete(expected, point.ApplierName)
	}
	return len(expected) == 0
}
