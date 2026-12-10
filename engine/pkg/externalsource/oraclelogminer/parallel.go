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
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleslice"
	"github.com/pingcap/ticdc/pkg/externalsource/parallelsnapshot"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// parallelObject is an object of a parallel snapshot with its slices, jobs
// first to first+jobs-1.
type parallelObject struct {
	verifier    SnapshotShardVerifier
	st          *snapshotTable
	plan        *oracleslice.Plan
	first, jobs int
	done        int
	rows        int64
	// reason tells why no column slices it, planned how long that took.
	reason  string
	planned time.Duration
	// started is when its first slice started, in Unix nanoseconds.
	started atomic.Int64
}

// planObjects describes the objects and plans their slices, on up to
// workers sessions at once, so that an object slow to plan holds back only
// its own session: the plans come in the order of the objects, as the
// checkpoint of the snapshot names them.
func (m *miner) planObjects(ctx context.Context, db *sql.DB, objects []SnapshotTable, workers, perObject int,
	minRows int64, boundSCN uint64,
) ([]*parallelObject, error) {
	objs := make([]*parallelObject, len(objects))
	// at most workers sessions, each kept for the next object
	conns := make(chan *sql.Conn, workers)
	defer func() {
		close(conns)
		for conn := range conns {
			conn.Close()
		}
	}()
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(workers)
	for i, o := range objects {
		g.Go(func() error {
			var conn *sql.Conn
			select {
			case conn = <-conns:
			default:
				c, err := m.snapshotConn(gctx, db)
				if err != nil {
					return err
				}
				if err := oracleslice.Session(gctx, c); err != nil {
					c.Close()
					return err
				}
				conn = c
			}
			obj, _, err := m.planObject(gctx, conn, o, perObject, minRows, boundSCN, 0)
			if err != nil {
				conn.Close()
				return err
			}
			conns <- conn
			objs[i] = obj
			return nil
		})
	}
	return objs, g.Wait()
}

// planObject describes an object and plans its slices. A budget bounds the
// planning, which reads the bounds of the slices from a base table: an
// object it does not plan in time is read whole, and broken tells that the
// session, whose query was cancelled, is not to be used again.
func (m *miner) planObject(ctx context.Context, conn *sql.Conn, o SnapshotTable, perObject int, minRows int64,
	boundSCN uint64, budget time.Duration,
) (obj *parallelObject, broken bool, err error) {
	if o.SnapshotClockQuery != "" && !o.queryRequired {
		return nil, false, errUnsupported("clock-dependent sliced snapshots require persisted object progress; start a new snapshot with the object progress store")
	}
	start := time.Now()
	owner, table, err := SplitTable(o.Name)
	if err != nil {
		return nil, false, err
	}
	st := &snapshotTable{owner: owner, table: table, orderBy: o.OrderBy}
	if err := st.describe(ctx, conn, m.cfg.LOBMaxBytes, false, m.cfg.IgnoreColumns[strings.ToUpper(owner+"."+table)]); err != nil {
		return nil, false, err
	}
	if err := st.useQuery(ctx, conn, o, m.cfg.LOBMaxBytes, false); err != nil {
		return nil, false, err
	}
	if o.ClockSCN {
		return &parallelObject{st: st, jobs: 1, reason: "SCN clock View uses its complete pinned query"}, false, nil
	}
	if o.NoSlicesReason != "" {
		return &parallelObject{st: st, jobs: 1, reason: o.NoSlicesReason}, false, nil
	}
	cols, err := sliceColumns(ctx, conn, owner, table)
	if err != nil {
		return nil, false, err
	}
	if o.BoundColumn != "" {
		filtered := cols[:0]
		for _, c := range cols {
			if strings.EqualFold(c.Name, o.BoundColumn) {
				filtered = append(filtered, c)
			}
		}
		cols = filtered
	}
	planCtx := ctx
	if budget > 0 {
		var cancel context.CancelFunc
		planCtx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	plan, reason, err := oracleslice.Slice(planCtx, conn, oracleslice.Request{
		Owner: owner, Name: table, Query: st.query, Columns: cols,
		BoundColumn: o.BoundColumn, BoundExpression: o.BoundExpression, BoundMarker: o.BoundMarker,
		Candidates: append(append([]string(nil), o.SliceColumns...), o.OrderBy...),
		Slices:     perObject, MinRows: minRows, SCN: boundSCN,
	})
	if err != nil && ctx.Err() == nil && planCtx.Err() != nil {
		log.Warn("oracle logminer snapshot reads an object whole that it could not plan in slices in time",
			zap.String("object", o.Name), zap.Duration("budget", budget), zap.Error(err))
		plan, reason, err, broken = nil, fmt.Sprintf("no slices planned within %s", budget), nil, true
	}
	if err != nil {
		return nil, false, err
	}
	obj = &parallelObject{st: st, plan: plan, jobs: 1, reason: reason, planned: time.Since(start).Round(time.Millisecond)}
	if plan != nil {
		obj.jobs = plan.Slices()
	}
	return obj, broken, nil
}

// copyParallel copies objects as of scn, or as they are (asIs), in slices of
// the values of a column of each (oracleslice.Slice), which
// SnapshotParallel.Workers sessions read at once; an object no column
// slices is one slice. Each batch is checkpointed with the slices whose
// batches all came before it, which a restart of a snapshot as of scn does
// not read again; the others it reads from their start. A snapshot as the
// rows are cannot resume (CurrentSnapshot).
func (m *miner) copyParallel(ctx context.Context, db *sql.DB, objects []SnapshotTable, scn uint64, asIs bool,
	sink externalsource.TxnSink,
) error {
	par := m.cfg.SnapshotParallel
	workers := max(1, par.Workers)
	perObject := par.Slices
	if perObject <= 0 {
		perObject = 2 * workers
	}
	boundSCN := scn
	if asIs {
		boundSCN = 0
	}
	planning := time.Now()
	objs, err := m.planObjects(ctx, db, objects, workers, perObject, par.MinRows, boundSCN)
	if err != nil {
		return err
	}
	var (
		jobs     int
		estimate int64
		keys     = []string{strconv.FormatUint(scn, 10)}
	)
	for i, obj := range objs {
		obj.first = jobs
		if plan := obj.plan; plan != nil {
			estimate += plan.DriverRows
			log.Info("oracle logminer snapshot reads an object in slices",
				zap.String("object", objects[i].Name), zap.String("column", plan.Column), zap.Int("slices", obj.jobs),
				zap.String("boundsFrom", plan.Driver), zap.Int64("boundsTableRows", plan.DriverRows),
				zap.Duration("planned", obj.planned))
		} else {
			log.Info("oracle logminer snapshot reads an object whole",
				zap.String("object", objects[i].Name), zap.String("reason", obj.reason), zap.Duration("planned", obj.planned))
		}
		jobs += obj.jobs
		keys = append(keys, objects[i].Name, obj.plan.Key())
		if objects[i].ClockSCN {
			keys = append(keys, "scn-clock-v1", objects[i].Query)
		}
	}
	digest := parallelsnapshot.Digest(keys...)
	fileBase, progress, resumed := strings.Cut(m.snapshotFile, snapshotSlices)
	done := make([]bool, jobs)
	if resumed && !asIs {
		if d, encoded, _ := strings.Cut(progress, "."); d == digest {
			if done, err = parallelsnapshot.Decode(encoded, jobs); err != nil {
				return err
			}
		} else {
			log.Warn("oracle logminer snapshot reads every slice again: its objects or slices differ from those of the checkpoint",
				zap.String("checkpoint", m.snapshotFile), zap.String("digest", digest))
		}
	}
	base := m.snapshotSeq & maxOrdinal
	if base >= heartbeatOrder {
		return errSnapshotBatches(scn)
	}
	// Batches grow as they use up the ordinals below the heartbeat; there
	// is no row count of a View without reading it.
	var batchRows atomic.Int64
	batchRows.Store(max(grownBatchRows(1000, base+1), estimate/int64((heartbeatOrder-base)/4+1)))
	catalog := ""
	if m.cfg.PDB != "" {
		catalog = strings.ToUpper(m.cfg.PDB) + "."
	}
	owner := make([]*parallelObject, jobs)
	for _, o := range objs {
		for j := o.first; j < o.first+o.jobs; j++ {
			owner[j] = o
		}
	}
	runJobs := make([]parallelsnapshot.Job, jobs)
	for j := range runJobs {
		o := owner[j]
		slice := j - o.first
		runJobs[j] = func(ctx context.Context, emit func([]externalsource.RowChange) error) error {
			o.started.CompareAndSwap(0, time.Now().UnixNano())
			return m.copySlice(ctx, db, o, slice, scn, asIs, catalog, &batchRows, emit)
		}
	}
	ps := &parallelSink{
		ctx: ctx, m: m, sink: sink, scn: scn, asIs: asIs, file: fileBase + snapshotSlices + digest + ".",
		base: base, batchRows: &batchRows, done: done, owner: owner,
		objects: len(objs), jobs: jobs, start: time.Now(), lastLogged: time.Now(),
	}
	for _, o := range objs {
		for j := o.first; j < o.first+o.jobs; j++ {
			if done[j] {
				o.done++
				ps.slicesDone++
			}
		}
		if o.done == o.jobs {
			ps.objectsDone++
		}
	}
	log.Info("oracle logminer parallel snapshot starts", zap.Uint64("scn", scn), zap.Bool("asIs", asIs),
		zap.Int("workers", workers), zap.Int("objects", len(objs)), zap.Int("slices", jobs),
		zap.Int("slicesDone", ps.slicesDone), zap.Int64("batchRows", batchRows.Load()),
		zap.Duration("planning", time.Since(planning).Round(time.Millisecond)))
	if err := parallelsnapshot.Run(ctx, workers, runJobs, done, ps); err != nil {
		return err
	}
	log.Info("oracle logminer parallel snapshot finished", zap.Uint64("scn", scn), zap.Int("objects", len(objs)),
		zap.Int("slices", jobs), zap.Int64("rows", ps.rows), zap.Duration("duration", time.Since(ps.start).Round(time.Second)))
	return nil
}

// copySlice reads slice of o and hands its rows over in batches.
func (m *miner) copySlice(ctx context.Context, db *sql.DB, o *parallelObject, slice int, scn uint64, asIs bool,
	catalog string, batchRows *atomic.Int64, emit func([]externalsource.RowChange) error,
) error {
	// The slices of an object are read at once, each scanning its rows into
	// buffers of its own.
	st := *o.st
	st.reader = o.st.reader.Clone()
	if st.reader.HasLOB() && m.cfg.LOBDB != nil {
		db = m.cfg.LOBDB
	}
	conn, err := m.snapshotConn(ctx, db)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := oracleslice.Session(ctx, conn); err != nil {
		return err
	}
	frozen, err := st.atClock(ctx, conn, scn, asIs, false)
	if err != nil {
		return err
	}
	st = *frozen
	done, err := st.readAt(ctx, conn, scn, asIs)
	if err != nil {
		return err
	}
	defer done()
	from, args := st.snapshotFrom(scn, asIs, false)
	source := catalog + st.owner + "." + st.table
	read := func(where string, bounds []string) (bool, error) {
		return readSnapshotRange(ctx, conn, &st, source, from, args, where, bounds, batchRows, emit, asIs)
	}
	if o.plan != nil && m.cfg.SnapshotParallel.SliceRows > 0 && o.plan.DriverColumn != "" {
		return copySnapshotPages(ctx, conn, o.plan, slice, scn, asIs, m.cfg.SnapshotParallel.SliceRows, len(args)+1, read)
	}
	where := ""
	var bounds []string
	if o.plan != nil {
		where, bounds = o.plan.Where(slice, len(args)+1)
	}
	_, err = read(where, bounds)
	return err
}

// readSnapshotRange never retries a query after handing any rows to emit.
// A failed partial page must be recovered through the durable checkpoint.
func readSnapshotRange(ctx context.Context, conn *sql.Conn, st *snapshotTable, source, from string,
	baseArgs []any, where string, bounds []string, batchRows *atomic.Int64,
	emit func([]externalsource.RowChange) error, asIs bool,
) (delivered bool, err error) {
	if st.boundMarker != "" && where != "" {
		predicate := strings.ReplaceAll(where, quoteOracle(st.boundColumn), st.boundExpression)
		from = "(" + strings.Replace(st.query, st.boundMarker, "("+predicate+")", 1) + ") VCDC_VIEW"
		where = ""
	}
	args := append([]any(nil), baseArgs...)
	if where != "" {
		from += " WHERE " + where
	}
	for _, bound := range bounds {
		args = append(args, bound)
	}
	if err := st.checkLong(ctx, conn, asIs, from, args); err != nil {
		return false, err
	}
	q := "SELECT " + st.reader.SelectList() + " FROM " + from
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var (
		batch      []externalsource.RowChange
		batchBytes int64
		read       int64
	)
	for rows.Next() {
		cols, err := st.reader.Scan(rows)
		if err != nil {
			if errors.ErrExternalSourceConvertValue.Equal(err) {
				return delivered, errors.Annotatef(err, "snapshot of %s.%s, row %d", st.owner, st.table, read+1)
			}
			return delivered, err
		}
		read++
		batch = append(batch, externalsource.RowChange{SourceTable: source, Op: externalsource.OpInsert, After: cols})
		batchBytes += valueBytes(cols)
		if int64(len(batch)) >= batchRows.Load() || batchBytes >= snapshotBatchBytes {
			delivered = true
			if err := emit(batch); err != nil {
				return delivered, err
			}
			batch, batchBytes = nil, 0
		}
	}
	if err := rows.Err(); err != nil {
		return delivered, err
	}
	if len(batch) > 0 {
		return true, emit(batch)
	}
	return delivered, nil
}

// parallelSink applies the batches of a parallel snapshot in the order they
// come, each checkpointed with the slices done before it.
type parallelSink struct {
	ctx         context.Context
	m           *miner
	sink        externalsource.TxnSink
	scn         uint64
	asIs        bool
	file        string
	base        uint64
	batch       uint64
	batchRows   *atomic.Int64
	done        []bool
	owner       []*parallelObject
	objects     int
	jobs        int
	objectsDone int
	slicesDone  int
	rows        int64
	loggedRows  int64
	start       time.Time
	lastLogged  time.Time
}

func (s *parallelSink) Batch(job int, rows []externalsource.RowChange) error {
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
	pos := externalsource.Position{File: s.m.snapshotFile, Offset: s.scn}
	if !s.asIs {
		pos.File = s.file + parallelsnapshot.Encode(s.done)
	}
	if _, err := s.sink.Apply(s.ctx, &externalsource.Txn{
		CommitSeq: seq, Position: pos, Rows: rows, Snapshot: true,
	}); err != nil {
		return err
	}
	o := s.owner[job]
	o.rows += int64(len(rows))
	s.rows += int64(len(rows))
	s.logProgress()
	return s.m.cfg.SnapshotPacer.AfterBatch(s.ctx)
}

// Interval is how often the snapshot logs its progress.
func (s *parallelSink) Interval() time.Duration { return s.m.cfg.Progress }

// Tick logs the progress while no slice hands rows over.
func (s *parallelSink) Tick() error {
	s.logProgress()
	return nil
}

// logProgress logs how far the snapshot got, once every Progress.
func (s *parallelSink) logProgress() {
	if p := s.m.cfg.Progress; p > 0 && time.Since(s.lastLogged) >= p {
		window := time.Since(s.lastLogged)
		reading, slowest, since := s.reading()
		log.Info("oracle logminer snapshot progress",
			zap.Uint64("scn", s.scn), zap.Int64("rowsRead", s.rows),
			zap.Int("slicesDone", s.slicesDone), zap.Int("slices", s.jobs),
			zap.Int("objectsDone", s.objectsDone), zap.Int("objects", s.objects),
			zap.Int("objectsReading", reading), zap.String("slowestObject", slowest),
			zap.Int64("slowestElapsedSeconds", int64(since.Seconds())),
			zap.Int64("rowsPerSecond", int64(float64(s.rows)/time.Since(s.start).Seconds())),
			zap.Int64("windowRowsPerSecond", int64(float64(s.rows-s.loggedRows)/window.Seconds())))
		s.lastLogged, s.loggedRows = time.Now(), s.rows
	}
}

// reading returns how many objects have slices started but not all done,
// and the one of them that started first, with how long ago.
func (s *parallelSink) reading() (int, string, time.Duration) {
	var (
		n       int
		slowest string
		first   int64
	)
	seen := make(map[*parallelObject]bool)
	for _, o := range s.owner {
		if seen[o] {
			continue
		}
		seen[o] = true
		started := o.started.Load()
		if started == 0 || o.done == o.jobs {
			continue
		}
		n++
		if first == 0 || started < first {
			slowest, first = o.st.owner+"."+o.st.table, started
		}
	}
	if first == 0 {
		return n, "", 0
	}
	return n, slowest, time.Since(time.Unix(0, first))
}

func (s *parallelSink) Done(job int) error {
	o := s.owner[job]
	o.done++
	s.slicesDone++
	if o.done == o.jobs {
		s.objectsDone++
		log.Info("oracle logminer snapshot copied a table",
			zap.String("table", o.st.owner+"."+o.st.table), zap.Uint64("scn", s.scn), zap.Int64("rows", o.rows),
			zap.Int("slices", o.jobs))
		if s.objectsDone == s.objects {
			log.Info("oracle logminer snapshot finished",
				zap.Int("objects", s.objects), zap.Int64("rows", s.rows), zap.Uint64("scn", s.scn))
		}
	}
	return nil
}

// sliceColumns describes the columns of an object as oracleslice needs.
func sliceColumns(ctx context.Context, conn *sql.Conn, owner, table string) ([]oracleslice.Column, error) {
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_TYPE, NULLABLE FROM ALL_TAB_COLS
 WHERE OWNER = :1 AND TABLE_NAME = :2 AND `+oracleschema.ReplicatedColumnsSQL+` ORDER BY COLUMN_ID`, owner, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []oracleslice.Column
	for rows.Next() {
		var c oracleslice.Column
		var nullable string
		if err := rows.Scan(&c.Name, &c.DataType, &nullable); err != nil {
			return nil, err
		}
		c.Nullable = nullable != "N"
		cols = append(cols, c)
	}
	return cols, rows.Err()
}
