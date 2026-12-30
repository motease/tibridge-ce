// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package externalsource

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"time"

	"github.com/pingcap/log"
	"go.uber.org/zap"
)

// A receipt uses the source's native cursor. CommitSeq alone is local to
// an applier and is never compared between independent readers.
type JoinReceipt struct {
	WorkerID string `json:"-"` // Derived from the committed directory, never from the offer.
	Engine   string
	Rule     TableRule
	Position Position
	End      uint64
	Instance string
}
type JoinInstall func(JoinReceipt)
type JoinPrepare func(context.Context, JoinReceipt) (JoinInstall, error)
type joinJob struct {
	dir     string
	request JoinReceipt
	install JoinInstall
}

type TableJoin struct {
	offered                     Position
	root, engine, worker, offer string
	rule                        TableRule
	Replay                      []JoinReceipt
	Persisted                   func() Checkpoint
	PrepareRoute                func(context.Context, TableRule) (func(), error)
	jobs                        chan joinJob
	pending                     []joinJob
	next                        time.Time
}

var ErrTableJoined = errors.New("table handed to original capture")
var joinName = regexp.MustCompile("^add_[0-9a-f]{24}$")

func syncJoinDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func readJoin(path string) (JoinReceipt, error) {
	var r JoinReceipt
	b, err := os.ReadFile(path)
	if err != nil {
		return r, err
	}
	if err = json.Unmarshal(b, &r); err != nil {
		return r, err
	}
	if r.Engine == "" || r.Rule.Source == "" || r.Rule.TargetTable == "" || r.End == 0 || r.Position.File == "" {
		return r, fmt.Errorf("invalid table handoff in %s", path)
	}
	return r, nil
}

// ReadJoinedTables returns immutable handoffs in directory order. The
// coordinator can skip receipts it has already verified during this run.
func ReadJoinedTables(root, engine string, known map[string]bool) ([]JoinReceipt, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	var receipts []JoinReceipt
	for _, entry := range entries {
		name := entry.Name()
		if known[name] || !entry.IsDir() || !joinName.MatchString(name) {
			continue
		}
		r, err := readJoin(filepath.Join(root, name, "joined"))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if r.Engine != engine {
			return nil, fmt.Errorf("different source engine in table handoff")
		}
		r.WorkerID = name
		receipts = append(receipts, r)
	}
	return receipts, nil
}

// OpenTableJoin runs before the pipeline opens any writer. A restarted
// worker revokes its stale offer before replaying from its own checkpoint.
func OpenTableJoin(root, worker, engine string, mapping *MappingConfig) (*TableJoin, error) {
	j := &TableJoin{root: root, engine: engine, worker: worker, jobs: make(chan joinJob, 16)}
	if worker != "" {
		if !joinName.MatchString(worker) || len(mapping.Tables) != 1 {
			return nil, fmt.Errorf("invalid table handoff identity")
		}
		j.rule = mapping.Tables[0]
		j.root = filepath.Join(root, worker)
		if err := os.MkdirAll(j.root, 0700); err != nil {
			return nil, err
		}
		entries, err := os.ReadDir(j.root)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "offer-") {
				j.offer = filepath.Join(j.root, entry.Name())
				if err := j.Withdraw(); err != nil {
					return nil, err
				}
			}
		}
		if _, err := os.Stat(filepath.Join(j.root, "joined")); err == nil {
			return nil, ErrTableJoined
		} else if !os.IsNotExist(err) {
			return nil, err
		}
		return j, nil
	}
	receipts, err := ReadJoinedTables(root, engine, nil)
	if err != nil {
		return nil, err
	}
	for _, r := range receipts {
		found := false
		for _, rule := range mapping.Tables {
			if strings.EqualFold(rule.Source, r.Rule.Source) {
				if !reflect.DeepEqual(rule, r.Rule) {
					return nil, fmt.Errorf("mapping changed since handoff of %s", rule.Source)
				}
				found = true
				break
			}
		}
		if !found {
			mapping.Tables = append(mapping.Tables, r.Rule)
		}
	}
	j.Replay = receipts
	return j, nil
}

func (j *TableJoin) Worker() bool { return j != nil && j.worker != "" }

// The caller must withdraw before submitting any new rows, including
// partial transactions. Rename and unlink race on a unique offer name.
func (j *TableJoin) Withdraw() error {
	if j == nil || j.offer == "" {
		return nil
	}
	if err := os.Remove(j.offer); err != nil {
		if os.IsNotExist(err) {
			if _, e := os.Stat(filepath.Join(j.root, "joined")); e == nil {
				return ErrTableJoined
			}
		}
		return err
	}
	j.offer = ""
	return syncJoinDir(j.root)
}
func (j *TableJoin) Offer(cp Checkpoint, instance string) error {
	if j.offer != "" {
		if _, err := os.Stat(j.offer); err != nil {
			return j.Withdraw()
		}
		if cp.Position == j.offered {
			return nil
		}
		if err := j.Withdraw(); err != nil {
			return err
		}
	}
	if cp.CommitSeq == 0 || cp.Position.File == "" {
		return nil
	}
	r := JoinReceipt{Engine: j.engine, Rule: j.rule, Position: cp.Position, End: cp.CommitSeq, Instance: instance}
	f, err := os.CreateTemp(j.root, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(r)
	if err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	path := filepath.Join(j.root, "offer-"+filepath.Base(f.Name()))
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	j.offer = path
	j.offered = cp.Position
	return syncJoinDir(j.root)
}

// All catalog and target I/O is off the original capture loop.
func (j *TableJoin) Watch(ctx context.Context, prepare JoinPrepare) func() {
	if j == nil || j.Worker() {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		seen := map[string]bool{}
		ticker := time.NewTicker(400 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			list, _ := os.ReadDir(j.root)
			for _, e := range list {
				if !e.IsDir() || !joinName.MatchString(e.Name()) || seen[e.Name()] {
					continue
				}
				dir := filepath.Join(j.root, e.Name())
				if _, err := os.Stat(filepath.Join(dir, "joined")); err == nil {
					seen[e.Name()] = true
					continue
				}
				r, _, ok := j.ready(dir)
				if !ok {
					continue
				}
				work, stop := context.WithTimeout(ctx, 12*time.Second)
				route, err := j.PrepareRoute(work, r.Rule)
				var install JoinInstall
				if err == nil {
					install, err = prepare(work, r)
				}
				stop()
				if err != nil {
					if ctx.Err() == nil {
						log.Warn("table remains on separate reader", zap.String("table", r.Rule.Source), zap.Error(err))
					}
					continue
				}
				job := joinJob{dir, r, func(receipt JoinReceipt) { route(); install(receipt) }}
				select {
				case <-ctx.Done():
					return
				case j.jobs <- job:
					seen[e.Name()] = true
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}
func (j *TableJoin) ready(dir string) (JoinReceipt, string, bool) {
	files, _ := os.ReadDir(dir)
	for _, e := range files {
		if !strings.HasPrefix(e.Name(), "offer-") {
			continue
		}
		name := filepath.Join(dir, e.Name())
		r, err := readJoin(name)
		if err == nil && r.Engine == j.engine {
			return r, name, true
		}
	}
	return JoinReceipt{}, "", false
}
func (j *TableJoin) Pending() bool { return j != nil && (len(j.pending) > 0 || len(j.jobs) > 0) }

// Claim runs only at a closed transaction/window boundary. The parent
// starts routing only after the ownership change is durable.
func (j *TableJoin) Claim(covers func(JoinReceipt) bool) error {
	if !j.Pending() || time.Now().Before(j.next) {
		return nil
	}
	j.next = time.Now().Add(100 * time.Millisecond)
	select {
	case job := <-j.jobs:
		j.pending = append(j.pending, job)
	default:
	}
	for i, job := range j.pending {
		r, path, ok := j.ready(job.dir)
		if !ok || r.Instance != job.request.Instance || !reflect.DeepEqual(r.Rule, job.request.Rule) || !covers(r) {
			continue
		}
		if err := os.Rename(path, filepath.Join(job.dir, "joined")); err != nil {
			continue
		}
		if err := syncJoinDir(job.dir); err != nil {
			return err
		}
		job.install(r)
		j.pending = append(j.pending[:i], j.pending[i+1:]...)
		log.Info("table joined original reader", zap.String("engine", r.Engine), zap.String("source", r.Rule.Source), zap.Stringer("position", r.Position))
		break
	}
	return nil
}
