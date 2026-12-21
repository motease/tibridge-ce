// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgreslogical

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// LiveJoin runs only on a dedicated base-table stream. Prepare validates
// the new destination off the reader goroutine. Its returned function
// installs the already validated route at a transaction boundary.
type LiveJoin struct {
	Root    string
	Worker  string
	Rule    externalsource.TableRule
	Prepare func(context.Context, externalsource.TableRule) (func(), error)
}

var ErrJoined = errors.New("PostgreSQL table handed to the original stream")

type receipt struct {
	Rule externalsource.TableRule `json:"rule"`
	OID  uint32                   `json:"oid"`
	End  uint64                   `json:"end"`
}

type preparedJoin struct {
	dir     string
	rule    externalsource.TableRule
	table   Table
	floor   uint64
	install func()
}

type liveStream struct {
	config    *LiveJoin
	dir       string
	ready     string
	lastWrite uint64
	next      time.Time
	nextCut   time.Time
	done      chan struct{}
	prepared  chan preparedJoin
	pending   map[uint32]preparedJoin
	// A replay can begin before the new table's durable boundary. This
	// exclusion applies only to that table, including in mixed transactions.
	through map[string]uint64
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func publishReceipt(path string, rec receipt) error {
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func readReceipt(path string) (receipt, error) {
	var rec receipt
	b, err := os.ReadFile(path)
	if err != nil {
		return rec, err
	}
	err = json.Unmarshal(b, &rec)
	if err == nil && (rec.OID == 0 || rec.Rule.Source == "" || rec.Rule.TargetTable == "") {
		err = fmt.Errorf("invalid table handoff record")
	}
	return rec, err
}

func newLiveStream(ctx context.Context, cfg *Config, asm *assembler) (*liveStream, error) {
	j := cfg.LiveJoin
	if j == nil {
		return nil, nil
	}
	live := &liveStream{config: j, dir: j.Root, prepared: make(chan preparedJoin, 8), pending: make(map[uint32]preparedJoin), through: make(map[string]uint64)}
	if j.Worker != "" {
		if len(cfg.Tables) != 1 || !ValidName(j.Worker) {
			return nil, fmt.Errorf("invalid PostgreSQL table worker")
		}
		live.dir = filepath.Join(j.Root, j.Worker)
		if err := os.MkdirAll(live.dir, 0700); err != nil {
			return nil, err
		}
		// Withdraw offers left by a crashed process before it can write again.
		entries, err := os.ReadDir(live.dir)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "ready-") {
				live.ready = filepath.Join(live.dir, e.Name())
				if err := live.withdraw(); err != nil {
					return nil, err
				}
			}
		}
		if _, err := os.Stat(filepath.Join(live.dir, "joined")); err == nil {
			return nil, ErrJoined
		} else if !os.IsNotExist(err) {
			return nil, err
		}
		err = publishReceipt(filepath.Join(live.dir, "request"), receipt{Rule: j.Rule, OID: cfg.Tables[0].OID})
		return live, err
	}
	entries, err := os.ReadDir(j.Root)
	if err != nil {
		return nil, err
	}
	// Recover the irrevocable transfer even if the controller died before
	// incorporating the mapping in the main task file.
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		path := filepath.Join(j.Root, e.Name(), "joined")
		rec, err := readReceipt(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if rec.End == 0 {
			return nil, fmt.Errorf("invalid PostgreSQL joined position")
		}
		t, ok := asm.tracked[rec.OID]
		if !ok {
			job, err := prepareJoin(ctx, *cfg, rec, false)
			if err != nil {
				return nil, err
			}
			live.install(cfg, asm, job, rec.End)
		} else {
			source := SourceName(cfg.Database, t)
			if !strings.EqualFold(source, rec.Rule.Source) && !strings.EqualFold(t.String(), rec.Rule.Source) {
				return nil, fmt.Errorf("PostgreSQL joined table identity changed")
			}
			live.through[source] = rec.End
		}
	}
	live.done = make(chan struct{})
	go live.discover(ctx, *cfg)
	return live, nil
}

// WAL before publication expansion may be absent from the parent stream.
// Wait for prior writers and sample an insert LSN after membership changes.
// This never takes a write-blocking table lock.
func prepareJoin(ctx context.Context, cfg Config, rec receipt, expand bool) (preparedJoin, error) {
	var job preparedJoin
	install, err := cfg.LiveJoin.Prepare(ctx, rec.Rule)
	if err != nil {
		return job, err
	}
	tables, err := SetupBaseTables(ctx, cfg.Conn, cfg.Publication, []string{rec.Rule.Source}, expand)
	if err != nil {
		return job, err
	}
	if len(tables) != 1 || tables[0].OID != rec.OID {
		return job, fmt.Errorf("PostgreSQL handoff relation changed")
	}
	job = preparedJoin{rule: rec.Rule, table: tables[0], install: install}
	if !expand {
		return job, nil
	}
	conn, err := pgconn.ConnectConfig(ctx, cfg.Conn)
	if err != nil {
		return job, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	rows, err := query(ctx, conn, `WITH RECURSIVE members(oid) AS (
 SELECT $1::oid UNION SELECT inhrelid FROM pg_inherits JOIN members ON inhparent=members.oid
 )
 SELECT pg_current_wal_insert_lsn()::text
 WHERE NOT EXISTS (SELECT 1 FROM pg_locks WHERE relation IN (SELECT oid FROM members) AND granted
 AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
 AND mode IN ('RowExclusiveLock','ShareRowExclusiveLock','ExclusiveLock','AccessExclusiveLock'))`, strconv.FormatUint(uint64(rec.OID), 10))
	if err != nil {
		return job, err
	}
	if len(rows) != 1 {
		return job, fmt.Errorf("waiting for existing PostgreSQL writers")
	}
	pos, err := pglogrepl.ParseLSN(rows[0][0])
	job.floor = uint64(pos)
	return job, err
}

// Bind the request to the actual publications before changing membership.
// A stale worker directory must never create a missing parent publication.
func prepareWorker(ctx context.Context, cfg Config, worker string, rec receipt) (preparedJoin, error) {
	if !ValidName(worker) || len(cfg.Tables) == 0 {
		return preparedJoin{}, fmt.Errorf("invalid PostgreSQL join worker")
	}
	tables, err := SetupBaseTables(ctx, cfg.Conn, "ticdc_"+worker+"_table", []string{rec.Rule.Source}, false)
	if err != nil {
		return preparedJoin{}, err
	}
	if len(tables) != 1 || tables[0].OID != rec.OID {
		return preparedJoin{}, fmt.Errorf("PostgreSQL worker relation changed")
	}
	if _, err := SetupBaseTables(ctx, cfg.Conn, cfg.Publication, []string{cfg.Tables[0].String()}, false); err != nil {
		return preparedJoin{}, err
	}
	return prepareJoin(ctx, cfg, rec, true)
}

func (l *liveStream) discover(ctx context.Context, cfg Config) {
	defer close(l.done)
	seen := map[string]bool{}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		entries, err := os.ReadDir(l.dir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "add_") || seen[entry.Name()] {
				continue
			}
			dir := filepath.Join(l.dir, entry.Name())
			if _, err := os.Stat(filepath.Join(dir, "joined")); !os.IsNotExist(err) {
				seen[entry.Name()] = err == nil
				continue
			}
			rec, err := readReceipt(filepath.Join(dir, "request"))
			if err != nil {
				continue
			}
			work, cancel := context.WithTimeout(ctx, 10*time.Second)
			job, err := prepareWorker(work, cfg, entry.Name(), rec)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					log.Info("postgres table remains on its independent stream", zap.String("table", rec.Rule.Source), zap.Error(err))
				}
				continue
			}
			job.dir = dir
			// Ask the worker to expose a stable checkpoint even if new rows
			// arrive faster than the target can commit an individual write.
			if err := publishReceipt(filepath.Join(dir, "prepared"), receipt{OID: rec.OID, Rule: rec.Rule, End: job.floor}); err != nil {
				continue
			}
			select {
			case l.prepared <- job:
				seen[entry.Name()] = true
			case <-ctx.Done():
				return
			}
		}
	}
}

// Only one rename can win. A worker MUST withdraw its offer before
// submitting any later transaction. A successful parent rename therefore
// fences that writer even if either process exits before notification.
func (l *liveStream) withdraw() error {
	if l.ready == "" {
		return nil
	}
	if err := os.Remove(l.ready); err != nil {
		if os.IsNotExist(err) {
			if _, e := os.Stat(filepath.Join(l.dir, "joined")); e == nil {
				return ErrJoined
			}
		}
		return err
	}
	l.ready = ""
	return syncDir(l.dir)
}

func (l *liveStream) tick(cfg *Config, asm *assembler, durable persisted) error {
	if time.Now().Before(l.next) || asm.txn != nil {
		return nil
	}
	// Poll quickly only during a pending handoff. Neither reader sleeps
	// here and a busy stream still checks between committed transactions.
	interval := 150 * time.Millisecond
	if l.config.Worker != "" || len(l.pending) > 0 || len(l.prepared) > 0 {
		interval = 10 * time.Millisecond
	}
	l.next = time.Now().Add(interval)
	if l.config.Worker != "" {
		if l.ready != "" {
			if _, err := os.Stat(l.ready); err != nil {
				return l.withdraw()
			}
		}
		p := durable.Persisted().Position
		if p.File != positionFile || p.Offset == 0 || p.Offset < l.lastWrite {
			return nil
		}
		path := filepath.Join(l.dir, "ready-"+strconv.FormatUint(p.Offset, 10))
		if path == l.ready {
			return nil
		}
		if err := l.withdraw(); err != nil {
			return err
		}
		l.ready = path
		return publishReceipt(path, receipt{Rule: l.config.Rule, OID: cfg.Tables[0].OID, End: p.Offset})
	}
	select {
	case job := <-l.prepared:
		if _, ok := asm.tracked[job.table.OID]; !ok {
			l.pending[job.table.OID] = job
		}
	default:
	}
	return l.claim(cfg, asm, 0)
}

// A loaded sink may need several flushes and a checkpoint write to drain
// the last batch. Bound the attempt, and let the worker keep streaming
// between attempts. Only the temporary reader waits for the sink.
const joinCommitBudget = 1500 * time.Millisecond

// The parent only observes persisted offers. If it has already skipped a
// later commit it will reject this offer and the worker will retry.
func (l *liveStream) settle(ctx context.Context, cfg *Config, asm *assembler, durable persisted) error {
	if l.config.Worker == "" || l.lastWrite == 0 || time.Now().Before(l.nextCut) {
		return nil
	}
	l.nextCut = time.Now().Add(5 * time.Second)
	prep, err := readReceipt(filepath.Join(l.dir, "prepared"))
	if err != nil || prep.OID != cfg.Tables[0].OID || prep.End > l.lastWrite || !reflect.DeepEqual(prep.Rule, l.config.Rule) {
		return nil
	}
	timer := time.NewTimer(joinCommitBudget)
	defer timer.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	l.next = time.Time{}
	for {
		if err := l.tick(cfg, asm, durable); err != nil {
			return err
		}
		if l.ready != "" {
			// Buffered WAL can otherwise revoke the offer in the next iteration
			// before the parent even observes it. Only this temporary reader waits.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(120 * time.Millisecond):
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		case <-ticker.C:
		}
	}
}

// Try once before ignoring this relation in the transaction. Waiting here
// would stall all other relations on the same WAL reader. A missed offer
// is safe: commit records the ignored LSN before the next claim.
func (l *liveStream) firstChange(cfg *Config, asm *assembler, oid uint32) error {
	if _, ok := l.pending[oid]; !ok {
		return nil
	}
	return l.claim(cfg, asm, oid)
}

func (l *liveStream) claim(cfg *Config, asm *assembler, only uint32) error {
	for oid, job := range l.pending {
		if only != 0 && oid != only {
			continue
		}
		entries, err := os.ReadDir(job.dir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if !strings.HasPrefix(entry.Name(), "ready-") {
				continue
			}
			path := filepath.Join(job.dir, entry.Name())
			rec, err := readReceipt(path)
			if err != nil || rec.OID != oid || rec.End == 0 || !reflect.DeepEqual(rec.Rule, job.rule) || entry.Name() != "ready-"+strconv.FormatUint(rec.End, 10) || rec.End < job.floor || rec.End < asm.ignored[oid] {
				continue
			}
			if err := os.Rename(path, filepath.Join(job.dir, "joined")); err != nil {
				continue
			}
			if err := syncDir(job.dir); err != nil {
				return err
			}
			l.install(cfg, asm, job, rec.End)
			delete(l.pending, oid)
			log.Info("postgres table joined original replication stream", zap.Stringer("table", job.table), zap.Uint64("through", rec.End))
			break
		}
	}
	return nil
}

func (l *liveStream) install(cfg *Config, asm *assembler, job preparedJoin, end uint64) {
	job.install()
	table := job.table
	cfg.Tables = append(cfg.Tables, table)
	asm.tracked[table.OID] = table
	asm.names[table.String()] = table
	source := SourceName(cfg.Database, table)
	if rel := asm.relations[table.OID]; rel != nil {
		rel.tracked = true
		rel.source = source
	}
	l.through[source] = end
	delete(asm.ignored, table.OID)
}

func (l *liveStream) beforeApply(txn *externalsource.Txn) error {
	if l.config.Worker != "" {
		if err := l.withdraw(); err != nil {
			return err
		}
		l.lastWrite = txn.CommitSeq
	} else if len(l.through) > 0 {
		rows := txn.Rows[:0]
		for _, row := range txn.Rows {
			if limit, joined := l.through[row.SourceTable]; !joined || txn.CommitSeq > limit {
				rows = append(rows, row)
			}
		}
		txn.Rows = rows
	}
	return nil
}
