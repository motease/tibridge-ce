// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
)

// TiCDC changefeeds own the remote write cursors. Moving their local
// supervision must not issue pause, reconfigure or recreate a feed.
var errNativeJoined = errors.New("TiCDC monitoring transferred to parent")

func nativeAttached(t Task) bool {
	return t.Engine == "tidb" && t.parentID != "" && t.State == "running" && t.PID == 0 && len(t.PIDs) == 0
}

func nativeOwner(path string, parent, worker int) bool {
	b, err := os.ReadFile(filepath.Join(path, "native.claim"))
	return err == nil && parent > 0 && worker > 0 && string(b) == fmt.Sprintf("%d/%d", parent, worker)
}

func nativeJoinCandidate(root string, parent Task, id string) (Task, nativeState, string, bool) {
	var w Task
	dir := filepath.Join(filepath.Dir(filepath.Dir(filepath.Dir(root))), id)
	raw, err := os.ReadFile(filepath.Join(dir, "task.json"))
	if err != nil || decodeStoredTask(raw, &w) != nil || w.ID != id || w.parentID != parent.ID || w.Engine != "tidb" || w.Source != parent.Source || w.Target != parent.Target || targetEngine(w) != targetEngine(parent) || w.TiDBCDCAddress != parent.TiDBCDCAddress || w.TiDBPDAddress != parent.TiDBPDAddress || w.State != "running" || len(w.Objects) != 1 {
		return Task{}, nativeState{}, "", false
	}
	state, err := readNativeState(filepath.Join(dir, "tidb-native.json"))
	return w, state, dir, err == nil && state.Complete && state.FeedID == w.TiDBChangefeedID && state.Fingerprint == nativeFingerprint(w)
}

type nativeWatch struct {
	pid      int
	floor    uint64
	claimed  bool
	failedAt time.Time
}
type nativeWatches map[string]*nativeWatch

// Freeze the original feed's checkpoint once per candidate. Requiring a
// continuously moving peer checkpoint can starve two equally fast feeds.
func (watches nativeWatches) poll(ctx context.Context, c nativeHTTP, root string, parent Task, state nativeState, frontier uint64) {
	if frontier == 0 {
		return
	}
	entries, _ := os.ReadDir(root)
	for _, e := range entries {
		if !e.IsDir() || !joinWorkerName.MatchString(e.Name()) {
			continue
		}
		id := e.Name()
		path := filepath.Join(root, id)
		token, err := os.ReadFile(filepath.Join(path, "native.ready"))
		if err != nil {
			continue
		}
		pid, err := strconv.Atoi(string(token))
		if err != nil || pid <= 0 {
			continue
		}
		w, s, dir, ok := nativeJoinCandidate(root, parent, id)
		if !ok || s.ClusterID != state.ClusterID || s.TargetClusterID != state.TargetClusterID {
			continue
		}
		entry := watches[id]
		if entry == nil || entry.pid != pid {
			if w.PID != pid {
				continue
			}
			entry = &nativeWatch{pid: pid, floor: max(frontier, s.StartTS, s.SnapshotTS)}
			watches[id] = entry
		}
		if w.PID != pid && !(entry.claimed && nativeAttached(w)) {
			continue
		}
		feed, err := c.feed(ctx, s.FeedID)
		if ctx.Err() != nil {
			return
		}
		if err != nil || !nativeFeedMatches(feed, s, w) || !nativeFeedTimeZoneMatches(feed, w) || feed.State != "normal" || feed.Error != nil {
			if !entry.claimed {
				continue
			}
			if err != nil && nativeTransient(err) {
				if entry.failedAt.IsZero() {
					entry.failedAt = time.Now()
				}
				if w.ErrorStuckMinutes == 0 || time.Since(entry.failedAt) < time.Duration(w.ErrorStuckMinutes)*time.Minute {
					continue
				}
			}
			_ = os.WriteFile(filepath.Join(path, "native.failed"), token, 0600)
			continue
		}
		entry.failedAt = time.Time{}
		if !entry.claimed {
			if feed.CheckpointTS < entry.floor {
				continue
			}
			if err := os.WriteFile(filepath.Join(path, "native.claim"), []byte(fmt.Sprintf("%d/%d", os.Getpid(), pid)), 0600); err != nil {
				continue
			}
			entry.claimed = true
			nativeLog("tidb changefeed joined original monitor", fmt.Sprintf("[changefeed=%s]", s.FeedID))
		}
		if file, err := os.OpenFile(filepath.Join(dir, "table.log"), os.O_APPEND|os.O_WRONLY, 0600); err == nil {
			fmt.Fprintf(file, "[%s] [INFO] [%q] [checkpointPosition=tso:%d] [checkpointLagSeconds=%.3f]\n", time.Now().Format("2006/01/02 15:04:05.000 -07:00"), "tidb native checkpoint", feed.CheckpointTS, nonNegative(time.Since(time.UnixMilli(int64(feed.CheckpointTS>>18))).Seconds()))
			file.Close()
		}
	}
}

// A worker announces readiness only from the verified, post-snapshot watch
// loop. The PID pair fences old acknowledgements on pause/restart.
func nativeHandoff(root string, t Task) bool {
	if root == "" || os.Getenv("TIBRIDGE_JOIN_WORKER") != t.ID || !joinWorkerName.MatchString(t.ID) {
		return false
	}
	dir := filepath.Join(root, t.ID)
	if os.MkdirAll(dir, 0700) != nil {
		return false
	}
	if os.WriteFile(filepath.Join(dir, "native.ready"), []byte(strconv.Itoa(os.Getpid())), 0600) != nil {
		return false
	}
	b, err := os.ReadFile(filepath.Join(dir, "native.claim"))
	if err != nil {
		return false
	}
	a, _, _ := strings.Cut(string(b), "/")
	owner, _ := strconv.Atoi(a)
	return nativeOwner(dir, owner, os.Getpid()) && processAlive(owner)
}

func (r *runner) acceptNativeMonitor(w Task, pid int) bool {
	if w.Engine != "tidb" || w.parentID == "" || w.State != "running" || r.closing {
		return false
	}
	parent, ok := r.store.get(w.parentID)
	if !ok || parent.State != "running" || !nativeOwner(filepath.Join(r.store.joinRoot(parent.ID), w.ID), parent.PID, pid) {
		return false
	}
	return r.store.update(w.ID, func(t *Task) error { t.PID = 0; t.PIDs = nil; t.AutoResume = false; return nil }) == nil
}

const nativeMonitorLost = "新增表的 TiCDC 交接记录或集群身份异常，请核对原 changefeed 和本地恢复点"

// An attached worker no longer has a process that can report a broken
// watch. Check the local ownership proof even if the watch directory was
// removed. Only an error from this exact monitor may trigger a retry.
func (r *runner) checkNativeMonitor(t Task) {
	parent, ok := r.store.get(t.parentID)
	if !ok {
		return
	}
	root := r.store.joinRoot(parent.ID)
	dir := filepath.Join(root, t.ID)
	token, _ := os.ReadFile(filepath.Join(dir, "native.ready"))
	pid, _ := strconv.Atoi(string(token))
	w, state, _, valid := nativeJoinCandidate(root, parent, t.ID)
	main, err := readNativeState(r.store.path(parent.ID, "tidb-native.json"))
	valid = valid && nativeAttached(w) && w.TiDBChangefeedID == t.TiDBChangefeedID &&
		state.Fingerprint == nativeFingerprint(t) && err == nil && state.ClusterID == main.ClusterID &&
		state.TargetClusterID == main.TargetClusterID && nativeOwner(dir, parent.PID, pid)
	if valid {
		failed, err := os.ReadFile(filepath.Join(dir, "native.failed"))
		if err != nil || string(failed) != string(token) {
			return
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	current, ok := r.store.get(t.ID)
	owner, exists := r.store.get(parent.ID)
	if r.closing || !ok || !nativeAttached(current) || current.LastStartedAt != t.LastStartedAt ||
		!exists || owner.State != parent.State || owner.PID != parent.PID {
		return
	}
	_ = r.store.update(t.ID, func(task *Task) error {
		task.State, task.AutoResume, task.NextRestartAt = "failed", valid, ""
		task.Error = nativeMonitorLost
		if valid {
			task.Error = "新增表的 TiCDC 状态异常，请检查 changefeed"
		}
		task.LastExitReason = task.Error
		return nil
	})
}

// Bound concurrent calls to a single TiCDC cluster. Attempt every worker
// even if a sibling failed, and report failures in task order.
func stopTableWorkers(workers []Task, stop func(Task) error) error {
	var group errgroup.Group
	group.SetLimit(4)
	failures := make([]error, len(workers))
	for i, w := range workers {
		run := func() error {
			if err := stop(w); err != nil {
				failures[i] = fmt.Errorf("%s: %w", w.Name, err)
			}
			return nil
		}
		if nativeTiDBTask(w) {
			group.Go(run)
		} else {
			run()
		}
	}
	_ = group.Wait()
	return errors.Join(failures...)
}

type nativePause struct {
	done chan struct{}
	err  error
}

// Called with r.mu held. The task reservation prevents start, reset and
// deletion while we release the global lock for TiCDC. Parent exit and a
// concurrent manual stop share the same confirmed pause.
func (r *runner) pauseNativeLocked(t Task) error {
	id := t.ID
	if active := r.nativePauses[id]; active != nil {
		r.mu.Unlock()
		<-active.done
		r.mu.Lock()
		return active.err
	}
	if r.preflight[id] || r.resyncing[id] {
		return errors.New("任务正在启动或重新全量，请稍后重试")
	}
	if r.nativePauses == nil {
		r.nativePauses = make(map[string]*nativePause)
	}
	call := &nativePause{done: make(chan struct{})}
	r.nativePauses[id] = call
	r.preflight[id] = true
	r.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	path := r.store.path(id, "tidb-native.json")
	call.err = pauseTiDBTaskWithState(ctx, t, path, r.monitorClaimed(t))
	cancel()
	r.mu.Lock()
	delete(r.preflight, id)
	delete(r.nativePauses, id)
	current, ok := r.store.get(id)
	if !ok || current.parentID != t.parentID || current.LastStartedAt != t.LastStartedAt || current.TiDBChangefeedID != t.TiDBChangefeedID || nativeFingerprint(current) != nativeFingerprint(t) {
		call.err = errors.New("暂停期间任务身份已变化，请重新确认 changefeed 状态")
	}
	close(call.done)
	return call.err
}

// Once a worker handed over supervision, a failed local health check
// neither releases the remote writer nor makes its identity optional.
func (r *runner) monitorClaimed(t Task) bool {
	if t.parentID == "" || !nativeTiDBTask(t) {
		return false
	}
	if nativeAttached(t) || t.Error == nativeMonitorLost {
		return true
	}
	_, err := os.Stat(filepath.Join(r.store.joinRoot(t.parentID), t.ID, "native.claim"))
	return !os.IsNotExist(err)
}

func detachedMonitor(t Task) bool {
	return t.PID == 0 && len(t.PIDs) == 0 && (t.State == "running" || t.State == "failed" || t.State == "interrupted")
}

// Called with r.mu held and the exiting parent still registered. Keep the
// parent reserved until every attached monitor has finished detaching.
func (r *runner) detachNativeMonitors(parent Task) {
	workers := r.store.tableWorkers(parent.ID)
	r.mu.Unlock()
	defer r.mu.Lock()
	_ = stopTableWorkers(workers, func(snapshot Task) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		w, ok := r.store.get(snapshot.ID)
		if !ok || w.parentID != parent.ID || !detachedMonitor(w) || !r.monitorClaimed(w) || len(r.processes[w.ID]) > 0 || r.preflight[w.ID] && r.nativePauses[w.ID] == nil {
			return nil
		}
		err := r.pauseNativeLocked(w)
		return r.store.update(w.ID, func(t *Task) error {
			if !detachedMonitor(*t) || t.parentID != parent.ID || t.LastStartedAt != w.LastStartedAt || t.TiDBChangefeedID != w.TiDBChangefeedID {
				return nil
			}
			t.State, t.AutoResume = "interrupted", true
			if r.pausing[parent.ID] {
				t.State, t.AutoResume = "paused", false
			}
			if r.stopping[parent.ID] {
				t.State, t.AutoResume = "stopped", false
			}
			if err != nil {
				t.State, t.Error = "failed", "无法确认新增表的 TiCDC 已暂停"
				if w.Error == nativeMonitorLost {
					t.AutoResume, t.Error = false, nativeMonitorLost
				}
			}
			return nil
		})
	})
}
