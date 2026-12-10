// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package oraclelogminer

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleslice"
	"github.com/pingcap/ticdc/pkg/externalsource/parallelsnapshot"
	"go.uber.org/zap"
)

// snapshotObjects marks a checkpoint of a parallel snapshot read object by
// object as of its SCN, "snapshot:<restart SCN>/objects:<digest of the
// objects>.<progress record>": a restart reads the record
// (SnapshotParallel.Progress) and reads the objects not done yet, of those
// being read the slices not done yet, by the plans it recorded.
const snapshotObjects = "/objects:"

// planBudget bounds the slice planning of an object of a snapshot read
// object by object, which reads the bounds of its slices from a base table.
var planBudget = 2 * time.Minute

// objectPlan is the plan of an object a progress record keeps: its slices,
// none when it is read whole.
type objectPlan struct {
	Slices *oracleslice.Plan `json:"slices,omitempty"`
	Reason string            `json:"reason,omitempty"`
	// Query includes the exact captured source clock, stable across restarts.
	Query         string `json:"query,omitempty"`
	ClockTemplate string `json:"clock_template,omitempty"`
}

// objectPlanner plans and reads the objects of a parallel snapshot read
// object by object.
type objectPlanner struct {
	m         *miner
	db        *sql.DB
	objects   []SnapshotTable
	perObject int
	minRows   int64
	scn       uint64
	asIs      bool
	catalog   string
	batchRows *atomic.Int64
	// objs are the objects planned, each set by the goroutine of the
	// snapshot (Planned) before its slices are read; planned holds them
	// from the plan to there, each written by the session that planned it.
	objs, planned []*parallelObject
	// conns are the sessions that planned, kept for the next plans.
	conns chan *sql.Conn
	// watch tells the objects being read, and the slowest.
	watch *parallelsnapshot.Watch
}

func (p *objectPlanner) conn(ctx context.Context) (*sql.Conn, error) {
	select {
	case conn := <-p.conns:
		return conn, nil
	default:
	}
	conn, err := p.m.snapshotConn(ctx, p.db)
	if err != nil {
		return nil, err
	}
	if err := oracleslice.Session(ctx, conn); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

func (p *objectPlanner) release(conn *sql.Conn) {
	select {
	case p.conns <- conn:
	default:
		conn.Close()
	}
}

func (p *objectPlanner) close() {
	for _, obj := range p.planned {
		if obj != nil && obj.verifier != nil {
			_ = obj.verifier.Close()
			obj.verifier = nil
		}
	}
	for {
		select {
		case conn := <-p.conns:
			conn.Close()
		default:
			return
		}
	}
}

func (p *objectPlanner) boundSCN() uint64 {
	if p.asIs {
		return 0
	}
	return p.scn
}

func (p *objectPlanner) Plan(ctx context.Context, i int) (int, []byte, error) {
	p.watch.Start(i)
	conn, err := p.conn(ctx)
	if err != nil {
		return 0, nil, err
	}
	object, err := freezeSnapshotClock(ctx, conn, p.objects[i])
	if err != nil {
		conn.Close()
		return 0, nil, err
	}
	obj, broken, err := p.m.planObject(ctx, conn, object, p.perObject, p.minRows, p.boundSCN(), planBudget)
	if err != nil {
		conn.Close()
		return 0, nil, err
	}
	if broken {
		conn.Close()
		conn = nil
	} else {
		defer p.release(conn)
	}

	// Retain a NULL partition even when the source column is NOT NULL: a
	// drifted target may contain extra NULL rows that recovery must remove.
	if p.m.cfg.SnapshotShards != nil && obj.plan != nil && !obj.plan.Null {
		obj.plan.Null = true
		obj.jobs = obj.plan.Slices()
	}
	data, err := json.Marshal(objectPlan{Slices: obj.plan, Reason: obj.reason, Query: obj.st.query, ClockTemplate: object.SnapshotClockQuery})
	if err != nil {
		return 0, nil, err
	}
	obj.verifier, err = p.shardVerifier(ctx, i, data, conn)
	if err != nil {
		return 0, nil, err
	}
	p.planned[i] = obj
	return obj.jobs, data, nil
}

func (p *objectPlanner) Resume(ctx context.Context, i int, data []byte) (int, error) {
	var plan objectPlan
	if err := json.Unmarshal(data, &plan); err != nil {
		return 0, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(fmt.Sprintf(
			"invalid snapshot plan of %s: %v", p.objects[i].Name, err))
	}
	object, err := resumeSnapshotQuery(p.objects[i], plan)
	if err != nil {
		return 0, err
	}
	owner, table, err := SplitTable(p.objects[i].Name)
	if err != nil {
		return 0, err
	}
	conn, err := p.conn(ctx)
	if err != nil {
		return 0, err
	}
	st := &snapshotTable{owner: owner, table: table, orderBy: p.objects[i].OrderBy}
	if err := st.describe(ctx, conn, p.m.cfg.LOBMaxBytes, false, p.m.cfg.IgnoreColumns[strings.ToUpper(owner+"."+table)]); err != nil {
		conn.Close()
		return 0, err
	}
	if p.objects[i].ClockSCN && plan.Slices != nil {
		conn.Close()
		return 0, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("SCN clock View cannot resume physical View slices")
	}
	if err := st.useQuery(ctx, conn, object, p.m.cfg.LOBMaxBytes, false); err != nil {
		conn.Close()
		return 0, err
	}
	p.release(conn)
	obj := &parallelObject{st: st, plan: plan.Slices, jobs: 1, reason: plan.Reason}
	if plan.Slices != nil {
		obj.jobs = plan.Slices.Slices()
	}
	p.objs[i] = obj
	return obj.jobs, nil
}

// Read reads a slice from its start: its batches are numbered by the
// ordinals of the snapshot, which a restart hands out again.
func (p *objectPlanner) Read(ctx context.Context, i, s int, _ []byte,
	emit func([]externalsource.RowChange, []byte) error,
) error {
	o := p.objs[i]
	p.watch.Start(i)
	return p.m.copySlice(ctx, p.db, o, s, p.scn, p.asIs, p.catalog, p.batchRows, func(rows []externalsource.RowChange) error {
		return emit(rows, nil)
	})
}

// copyParallelObjects copies objects as of scn, or as they are (asIs), in
// slices that SnapshotParallel.Workers sessions read at once, as
// copyParallel does, but plans each object only when a session is free for
// it and reads its slices as soon as it is planned, so that an object slow
// to plan or to read holds back no other (parallelsnapshot.RunObjects).
// Each batch is checkpointed with a progress record that the store keeps,
// which a restart of a snapshot as of scn resumes object by object.
//
// A hybrid snapshot (hc) hands its batches and the objects copied to its
// stream instead, which writes them with its own progress records.
func (m *miner) copyParallelObjects(ctx context.Context, db *sql.DB, objects []SnapshotTable, scn uint64, asIs bool,
	sink externalsource.TxnSink, hc *hybridCopies,
) error {
	par := m.cfg.SnapshotParallel
	workers := max(1, par.Workers)
	perObject := par.Slices
	if perObject <= 0 {
		perObject = 2 * workers
	}
	store := par.Progress
	if asIs || hc != nil {
		// a snapshot of the rows as they are does not resume; a hybrid one
		// keeps the progress its stream writes
		store = nil
	}
	digest := objectsDigest(objects, scn)
	fileBase, progress, resumed := strings.Cut(m.snapshotFile, snapshotObjects)
	state := parallelsnapshot.NewState(len(objects))
	if hc != nil {
		state = hc.state
	}
	var keep uint64
	var proofs map[int]*objectShardProof
	if resumed && store != nil {
		d, idText, _ := strings.Cut(progress, ".")
		id, err := strconv.ParseUint(idText, 10, 64)
		var data []byte
		if d == digest && err == nil {
			if data, err = store.Load(ctx, id); err != nil {
				return err
			}
		}
		if data != nil {
			if state, err = parallelsnapshot.DecodeState(data, len(objects)); err != nil {
				return err
			}
			proofs, err = snapshotProofs(data)
			if err != nil {
				return err
			}
			keep = id
		} else {
			for _, object := range objects {
				if object.SnapshotClockQuery != "" {
					return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("snapshot clock proof is missing or changed; explicitly restart the full snapshot instead of mixing clock values")
				}
			}
			log.Warn("oracle logminer snapshot reads every object again: its objects differ from those of the checkpoint, "+
				"or the target holds no progress of them", zap.String("checkpoint", m.snapshotFile), zap.String("digest", digest))
		}
	}
	var next uint64
	if store != nil {
		if err := store.Clear(ctx, keep); err != nil {
			return err
		}
		var err error
		if next, err = store.Next(ctx); err != nil {
			return err
		}
	}
	base := m.snapshotSeq & maxOrdinal
	if hc != nil {
		// the stream numbers the batches
		base = 0
	}
	if base >= heartbeatOrder {
		return errSnapshotBatches(scn)
	}
	// Batches grow as they use up the ordinals below the heartbeat: the
	// rows of the objects are not known before they are read.
	var batchRows atomic.Int64
	batchRows.Store(grownBatchRows(1000, base+1))
	catalog := ""
	if m.cfg.PDB != "" {
		catalog = strings.ToUpper(m.cfg.PDB) + "."
	}
	names := make([]string, len(objects))
	copied := make([]bool, len(objects))
	for i, o := range objects {
		names[i], copied[i] = o.Name, state.Objects[i].Done
	}
	planner := &objectPlanner{
		m: m, db: db, objects: objects, perObject: perObject, minRows: par.MinRows, scn: scn, asIs: asIs,
		catalog: catalog, batchRows: &batchRows, objs: make([]*parallelObject, len(objects)),
		planned: make([]*parallelObject, len(objects)), conns: make(chan *sql.Conn, workers),
		watch: parallelsnapshot.NewWatch("oracle logminer", names, copied),
	}
	defer planner.close()
	s := &objectsSink{
		ctx: ctx, m: m, sink: sink, scn: scn, store: store, file: fileBase + snapshotObjects + digest + ".",
		proofs: proofs, record: keep, next: next, dirty: keep == 0, state: state, planner: planner, hybrid: hc,
		base: base, batchRows: &batchRows,
		start: time.Now(), lastLogged: time.Now(),
	}
	defer s.closeShards()
	if err := s.prepareShards(resumed && keep != 0); err != nil {
		return err
	}
	done, planned := state.Counts()
	log.Info("oracle logminer parallel snapshot starts", zap.Uint64("scn", scn), zap.Bool("asIs", asIs),
		zap.Int("workers", workers), zap.Int("objects", len(objects)), zap.Int("objectsDone", done),
		zap.Int("objectsResumed", planned), zap.String("progress", "objects"))
	resumedFrom := ""
	if done+planned > 0 {
		resumedFrom = m.snapshotFile
	}
	planner.watch.Describe(workers, resumedFrom, planned)
	if hc != nil {
		hc.h.watch.Store(planner.watch)
		planner.watch.Streaming(hc.h.streamingAtStart)
	}
	stop := planner.watch.Run(ctx)
	err := parallelsnapshot.RunObjects(ctx, workers, planner, state, s)
	stop()
	if err != nil {
		return err
	}
	planner.watch.Finished()
	log.Info("oracle logminer parallel snapshot finished", zap.Uint64("scn", scn), zap.Int("objects", len(objects)),
		zap.Int64("rows", s.rows), zap.Duration("duration", time.Since(s.start).Round(time.Second)))
	return nil
}

// objectsSink applies the batches of a snapshot read object by object, each
// checkpointed with a progress record of the objects and slices done before
// it, saved before the batch when they changed.
type objectsSink struct {
	ctx       context.Context
	m         *miner
	sink      externalsource.TxnSink
	scn       uint64
	store     externalsource.SnapshotProgressStore
	file      string
	planner   *objectPlanner
	state     *parallelsnapshot.State
	proofs    map[int]*objectShardProof
	verifiers map[int]SnapshotShardVerifier
	// record is the progress record the batches name, next the id of the
	// next one; dirty tells that the state changed since record.
	record, next uint64
	pruned       uint64
	dirty        bool
	// hybrid, when set, takes the batches instead of the sink.
	hybrid *hybridCopies

	base, batch uint64
	batchRows   *atomic.Int64

	objectsDone, slicesDone int
	rows, loggedRows        int64
	start, lastLogged       time.Time
}

func (s *objectsSink) name(i int) string { return s.planner.objects[i].Name }

func (s *objectsSink) Planned(i int) error {
	o := s.planner.planned[i]
	s.planner.objs[i], s.planner.planned[i] = o, nil
	if plan := o.plan; plan != nil {
		log.Info("oracle logminer snapshot reads an object in slices",
			zap.String("object", s.name(i)), zap.String("column", plan.Column), zap.Int("slices", o.jobs),
			zap.String("boundsFrom", plan.Driver), zap.Int64("boundsTableRows", plan.DriverRows),
			zap.Duration("planned", o.planned))
	} else {
		log.Info("oracle logminer snapshot reads an object whole",
			zap.String("object", s.name(i)), zap.String("reason", o.reason), zap.Duration("planned", o.planned))
	}
	verifier := o.verifier
	o.verifier = nil
	if verifier != nil {
		s.verifiers[i] = verifier
		s.proofs[i] = &objectShardProof{Plan: s.state.Objects[i].Plan, Slices: map[int][]byte{}}
	}
	s.dirty = true
	return nil
}

func (s *objectsSink) Batch(i, part int, rows []externalsource.RowChange) error {
	if s.hybrid != nil {
		var state []byte
		if s.dirty {
			state, s.dirty = s.state.Encode(), false
		}
		if err := s.hybrid.h.put(s.ctx, hybridItem{object: i, rows: rows, state: state}); err != nil {
			return err
		}
		s.planner.watch.Add(i, int64(len(rows)))
		s.rows += int64(len(rows))
		s.logProgress()
		return s.m.cfg.SnapshotPacer.AfterBatch(s.ctx)
	}
	pos := externalsource.Position{File: s.m.snapshotFile, Offset: s.scn}
	if s.store != nil {
		if s.dirty {
			// saved before the batch that names it is written
			raw, err := s.encodeProgress()
			if err != nil {
				return err
			}
			if err := s.store.Save(s.ctx, s.next, raw); err != nil {
				return err
			}
			s.record, s.dirty = s.next, false
			s.next++
		}
		pos.File = s.file + strconv.FormatUint(s.record, 10)
	}
	s.batch++
	ordinal := s.base + s.batch
	seq, err := CommitSeq(s.scn, ordinal)
	if err != nil || ordinal >= heartbeatOrder {
		return errSnapshotBatches(s.scn)
	}
	// Resume at the size implied by the durable ordinal, without resetting
	// growth or repeatedly doubling after the planning threshold. Byte limits
	// still bound batches containing large values.
	s.batchRows.Store(max(s.batchRows.Load(), grownBatchRows(1000, ordinal+1)))
	if verifier := s.verifiers[i]; verifier != nil && len(rows) > 0 {
		if err := verifier.Observe(part, rows); err != nil {
			return err
		}
	}
	if _, err := s.sink.Apply(s.ctx, &externalsource.Txn{
		CommitSeq: seq, Position: pos, Rows: rows, Snapshot: true,
	}); err != nil {
		return err
	}
	s.planner.watch.Add(i, int64(len(rows)))
	s.rows += int64(len(rows))
	s.logProgress()
	return s.m.cfg.SnapshotPacer.AfterBatch(s.ctx)
}

func (s *objectsSink) SliceDone(i, part int) error {
	s.slicesDone++
	s.dirty = true
	return s.completeShard(i, part)
}

func (s *objectsSink) ObjectDone(i int) error {
	s.objectsDone++
	s.dirty = true
	if s.hybrid != nil {
		// the stream gives its changes to the sink from here
		s.dirty = false
		if err := s.hybrid.h.put(s.ctx, hybridItem{object: i, done: true, state: s.state.Encode()}); err != nil {
			return err
		}
	}
	rows, took := s.planner.watch.Done(i)
	if o := s.planner.objs[i]; o != nil {
		log.Info("oracle logminer snapshot copied a table",
			zap.String("table", o.st.owner+"."+o.st.table), zap.Uint64("scn", s.scn), zap.Int64("rows", rows),
			zap.Int("slices", o.jobs), zap.Duration("duration", took))
	}
	return nil
}

// Interval is how often the snapshot logs its progress.
func (s *objectsSink) Interval() time.Duration { return s.m.cfg.Progress }

// Tick logs the progress while no slice hands rows over.
func (s *objectsSink) Tick() error {
	s.logProgress()
	return s.pruneShards()
}

// logProgress logs how far the snapshot got, once every Progress.
func (s *objectsSink) logProgress() {
	p := s.m.cfg.Progress
	if p <= 0 || time.Since(s.lastLogged) < p {
		return
	}
	window := time.Since(s.lastLogged)
	done, planned := s.state.Counts()
	reading, slowest, since := s.planner.watch.Reading()
	log.Info("oracle logminer snapshot progress",
		zap.Uint64("scn", s.scn), zap.Int64("rowsRead", s.rows), zap.Int("slicesDone", s.slicesDone),
		zap.Int("objectsDone", done), zap.Int("objects", len(s.state.Objects)), zap.Int("objectsPlanned", planned),
		zap.Int("objectsReading", reading), zap.String("slowestObject", slowest),
		zap.Int64("slowestElapsedSeconds", int64(since.Seconds())),
		zap.Int64("rowsPerSecond", int64(float64(s.rows)/time.Since(s.start).Seconds())),
		zap.Int64("windowRowsPerSecond", int64(float64(s.rows-s.loggedRows)/window.Seconds())))
	s.lastLogged, s.loggedRows = time.Now(), s.rows
}
