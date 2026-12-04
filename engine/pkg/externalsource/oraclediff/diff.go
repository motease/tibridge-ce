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

// Package oraclediff compares the Oracle tables and Views of an
// oracle-applier mapping with their TiDB target tables, and writes or
// applies the SQL that makes the targets equal to Oracle again.
//
// Each table is split into chunks on its leading key column. Both sides of
// a chunk are read in key order and merged. Oracle values are read in the
// text formats of the applier's snapshot and converted to the target column
// types by the applier's converter, so a target row is equal exactly when
// it holds what the applier writes for the Oracle row. Rows that differ are
// read again by key after a pause, which drops the changes that were still
// on their way through the applier. A repair reads each batch of rows again
// right before it writes them, and compares them again afterwards.
// TenSafe modified this file for TiBridge Community Edition.

package oraclediff

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/sijms/go-ora/v2/network"
	"go.uber.org/zap"
)

const (
	// attempts bounds the tries of a read or write that fails with a
	// transient error; every retry starts a new Oracle session. The pauses
	// between tries grow from 1s to 15s, half a minute in all, which rides
	// out a restart or a failover of Oracle or TiDB.
	attempts = 6
	// repairRounds bounds how often a row is repaired again because Oracle
	// or the applier changed it while it was repaired.
	repairRounds = 3
)

// Options configures a comparison.
type Options struct {
	// Shards resumes verified partitions of an exclusively owned fixed SCN result.
	Shards  *ShardProgress
	Mapping *externalsource.MappingConfig
	// BaseTablesOnly admits ordinary tables before comparing their contents.
	BaseTablesOnly bool
	// Sources limits the comparison to these mapping sources; empty compares
	// every table rule.
	Sources []string
	// Oracle opens sessions that read the mapping sources. PDB, when set, is
	// the container they switch to.
	Oracle *sql.DB
	// OracleLOB, when set, opens the sessions that read the rows of tables
	// with LOB columns, with fewer rows per round trip: their LOB values
	// come with the rows.
	OracleLOB *sql.DB
	PDB       string
	TiDB      *sql.DB
	// Threads is the number of chunks compared at once, each with its own
	// Oracle session.
	Threads int
	// ChunkRows is the number of rows per chunk; 0 compares each table as
	// one chunk.
	ChunkRows int
	// Recheck is how many times the differences are read again,
	// RecheckInterval apart, before they are reported.
	Recheck         int
	RecheckInterval time.Duration
	// MaxDiffs stops the comparison of a table at this many differences.
	MaxDiffs int
	// Scan is what the comparison reads of the whole tables.
	Scan tablediff.Scan
	// Keys lists by mapping source the rows compared whole besides the
	// scan, such as those that changed lately: each key holds the Oracle
	// names and the text values of the key columns, in the snapshot formats.
	Keys map[string][][]externalsource.Column
	// Whole names the mapping sources whose every row is compared whole
	// whatever Scan, such as small tables without a watermark column.
	Whole map[string]bool
	// Rolling compares one Rolling-th of the chunks of each table read whole,
	// from the cursor of the table in Cursors (tablediff.RollingCursor).
	Rolling int
	Cursors map[string]tablediff.RollingCursor
	// Ranges bound, by mapping source, the rows compared, on both sides
	// (tablediff.Options.Ranges); key sums and fingerprints are not used.
	Ranges  map[string]tablediff.Range
	Filters map[string][]tablediff.Filter
	// Fingerprint is when the tables read whole are compared by the
	// fingerprints of ranges of their keys first (fingerprint.go); empty is
	// off.
	Fingerprint tablediff.FingerprintMode
	// Fix repairs the differences in the target instead of only writing the
	// SQL that repairs them.
	Fix                    bool
	SkipRepairVerification bool
	// RowKeySCN, when set, reads the tables keyed by row hash as of this
	// SCN: a LogMiner capture that skips the commits up to it takes them
	// over.
	RowKeySCN uint64
	// AsOfSCN, when set, reads every Oracle table and View as of this SCN
	// (flashback query): the target of a load of a point in time, such as
	// an export, is compared with Oracle as it was then.
	AsOfSCN uint64
	// SerialRepair reuses a single source session for compare and repair. Shared
	// View fusion cannot reserve another session while holding its first slot.
	SerialRepair bool
	// TargetWritersStopped is the controller's exclusive writer contract.
	// Only targets proven free of triggers, foreign keys and alternate unique
	// indexes may verify a complete repair by its changed physical identities.
	TargetWritersStopped bool
	// SpillRowKeyRows stages missing content-row payloads in an attempt-local
	// file instead of retaining the complete missing result in memory. The
	// target is changed only after the source read finishes successfully.
	SpillRowKeyRows bool
	// RowKeySnapshot marks newly filled content rows as snapshot history.
	// Existing matching rows and their operation markers remain untouched.
	RowKeySnapshot bool
	// OutputDir receives one fix file per table with differences, and the
	// log of every repair.
	OutputDir string
	// TimeZone is the TiDB session time zone of the applier, which TIMESTAMP
	// columns depend on.
	TimeZone string
	// LOBMaxBytes bounds a CLOB, NCLOB or BLOB value read from Oracle; a
	// larger one fails its table. LOBValues writes LOB values into the fix
	// files and repair logs, which otherwise show their size and SHA-256.
	LOBMaxBytes int64
	LOBValues   bool
	// Progress, when set, receives phase transitions and periodic updates
	// every ProgressInterval.
	Progress         func(Progress)
	ProgressInterval time.Duration
	// ViewClock, when set, tells of a View with rows that differ whether it
	// reads the clock, and which of the Oracle columns that differ compute
	// from it; nil when they do not read it.
	ViewClock func(ctx context.Context, owner, name string, columns []string) (*ViewClock, error)
	// ViewSlices names by mapping source, "" for every other one, the
	// column a table keyed by row hash is compared by ranges of
	// (compareRowKeyRanges); ViewSlice, when set, returns the one the plan
	// of a View slices it by, "" for none.
	ViewSlices map[string]string
	ViewSlice  func(ctx context.Context, rule externalsource.TableRule) (string, error)
	// ViewStreamOuterFilter keeps bounded SCN stream predicates outside a View.
	// Opt in when predicate pushdown causes expensive remote nested loops.
	ViewStreamOuterFilter bool
	// Datafile, when set, reads the source rows from the datafile copies of
	// an export directory instead of Oracle (datafile.go).
	Datafile *Datafile
}

// ViewClock is what a View reads of the clock (Options.ViewClock): the
// values of the columns that compute from it change with time alone, which
// no change of its tables tells.
type ViewClock struct {
	// Clock names what the View reads of the clock, as SYSDATE, or
	// COMM.F: SYSDATE for a function that reads it.
	Clock []string
	// Columns are the columns asked about that compute from the clock.
	Columns []string
	// Traced is set when every column asked about was traced: a column
	// left out of Columns then does not read the clock.
	Traced bool
}

// Progress describes the current comparison phase and its cumulative work.
type Progress struct {
	Phase                string
	Tables, TablesDone   int
	Chunks, ChunksDone   int
	OracleRows, TiDBRows int64
	Written, Deleted     int64
}

// Result is the outcome of one table.
type Result struct {
	Source string
	// Target is SCHEMA.TABLE, set once the mapping is resolved.
	Target               string
	OracleRows, TiDBRows int64
	// KeysOnly is set when the scan read the key columns only
	// (tablediff.ScanKeys), and KeyRows counts the rows of Options.Keys
	// compared whole.
	KeysOnly bool
	KeyRows  int
	// KeySums is set when the keys were compared by the sums of ranges
	// (keysums.go), of which RangesRead differed and were read key by key.
	KeySums    bool
	RangesRead int
	// Rolling is where the next rolling comparison of the table starts,
	// Slice what this one compared, and NotDue is set for a View, compared
	// whole once every Rolling runs, when this run is not its turn.
	Rolling *tablediff.RollingCursor
	Slice   string
	NotDue  bool
	// Fingerprinted is set when the rows were compared by the fingerprints
	// of ranges, of which RangesRead differed and were read row by row;
	// NoFingerprint tells why a table was not.
	Fingerprinted bool
	NoFingerprint string
	// Missing rows are only in Oracle, Extra rows only in TiDB, and Changed
	// rows differ, after the rechecks.
	Missing, Extra, Changed int
	// InFlight rows differed but changed in Oracle or TiDB while they were
	// rechecked or repaired: they are still being written or replicated, so
	// they are not counted as differences and not repaired (again).
	InFlight int
	// Truncated is set when the comparison stopped at MaxDiffs differences.
	Truncated bool
	// Repaired is set when Fix ran on the table: Written target rows were
	// written and Deleted ones deleted, and Remaining differences were left
	// after the repair rounds. RepairLog holds the statements that ran.
	Repaired                    bool
	Written, Deleted, Remaining int
	RepairLog                   string
	// FixFile makes the target equal to Oracle for the differences left.
	FixFile string
	// Lossy rows, among the differences left, hold Oracle values that their
	// target columns cannot hold exactly: no repair makes them equal, and
	// the fix file lists them without statements.
	Lossy int
	// Rounded counts by column the numbers of Views rounded to the scale of
	// their target column, as the View applier writes them: they compare
	// equal, and differ from Oracle beyond the digits TiDB keeps.
	Rounded map[string]int64
	// ChangedColumns counts by target column the rows different that
	// differ in it, and Clock, when the table is a View that reads the
	// clock, names those of them that compute from it.
	ChangedColumns map[string]int
	Clock          *ViewClock
	// Structure lists how the target table differs from the structure of
	// the Oracle table (externalsource.StructureNotes); it does not make the
	// rows differ.
	Structure []string
	// Copies is set when the source rows came from datafile copies
	// (Options.Datafile), not from Oracle.
	Copies bool
	Err    error
}

// Equal reports whether the whole table was compared and is equal now.
func (r *Result) Equal() bool {
	if r.Err != nil || r.Truncated || r.InFlight > 0 {
		return false
	}
	if r.Repaired {
		return r.Remaining == 0
	}
	return r.Missing+r.Extra+r.Changed == 0
}

type job struct {
	result *Result
	table  *table
	// scan is the table as the chunks read it: table, or its key columns
	// (tablediff.ScanKeys); keys are the rows of Options.Keys.
	scan   *table
	keys   [][]types.Datum
	chunks []chunk

	mu    sync.Mutex
	diffs []*difference

	// stream repairs the differences of each chunk as it is compared
	// (fixChunk) instead of those of the table at its end, so no limit of
	// differences stops the repair: the table is read once. repairMu guards
	// the counts of the repairs of its chunks and their shared journal,
	// which takes one batch after the other; remaining
	// keeps up to Options.MaxDiffs of the differences left, of
	// remainingRows, and counts the columns of the rows that differed.
	stream        bool
	repairMu      sync.Mutex
	journal       *repairLog
	remaining     []*difference
	remainingRows int
	counts        []int
}

func (j *job) fail(err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.result.Err == nil {
		j.result.Err = err
	}
}

func (j *job) done() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.result.Err != nil || j.result.Truncated
}

// room returns how many more differences the table keeps.
func (j *job) room(limit int) int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return limit - len(j.diffs)
}

// add keeps the differences of a compared chunk, up to limit for the table.
func (j *job) add(diffs []*difference, stats mergeStats, limit int) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if n := max(limit-len(j.diffs), 0); len(diffs) > n {
		diffs = diffs[:n]
		j.result.Truncated = true
	}
	if stats.stopped {
		j.result.Truncated = true
	}
	j.diffs = append(j.diffs, diffs...)
	j.result.OracleRows += stats.oracleRows
	j.result.TiDBRows += stats.tidbRows
}

type runner struct {
	o      *Options
	router *externalsource.Router
	loader *externalsource.SchemaLoader
	start  time.Time

	phase, tablesDone, written, deleted atomic.Int64
	tables                              int
	chunks, chunksDone                  atomic.Int64
	oracleRows, tidbRows                atomic.Int64

	// repairs takes the differences of the chunks compared to the workers
	// that repair them (startRepairs).
	repairs chan repairItem
}

// repairItem is the differences of a chunk found at found.
type repairItem struct {
	job   *job
	diffs []*difference
	found time.Time
}

// Run compares the tables and returns one result per table in mapping order.
// It fails only on invalid options; a table that cannot be compared has its
// error in its result.
func Run(ctx context.Context, o *Options) ([]*Result, error) {
	if o.Threads < 1 || o.MaxDiffs < 1 || o.ChunkRows < 0 || o.Recheck < 0 || o.OutputDir == "" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"threads and max diffs must be positive, chunk rows and rechecks not negative, and the output directory set")
	}
	if err := validateShards(o); err != nil {
		return nil, err
	}
	router, err := externalsource.NewRouter(o.Mapping)
	if err != nil {
		return nil, err
	}
	sources, err := selectSources(o.Mapping, o.Sources)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(o.OutputDir, 0o755); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "create the output directory")
	}
	r := &runner{o: o, router: router, loader: externalsource.NewSchemaLoader(o.TiDB), start: time.Now()}
	jobs := make([]*job, len(sources))
	results := make([]*Result, len(sources))
	for i, s := range sources {
		results[i] = &Result{Source: s}
		jobs[i] = &job{result: results[i]}
	}
	r.tables = len(jobs)
	stop := r.reportProgress()
	defer stop()
	r.emitProgress()
	if o.Shards != nil {
		r.runShards(ctx, jobs)
	} else if o.Datafile != nil {
		r.runDatafile(ctx, jobs)
	} else {
		r.runOracle(ctx, jobs)
	}
	r.phase.Store(3)
	r.emitProgress()
	for _, res := range results {
		if res.Err != nil {
			log.Warn("oracle diff could not compare a table",
				zap.String("source", res.Source), zap.String("repairLog", res.RepairLog), zap.Error(res.Err))
			continue
		}
		log.Info("oracle diff compared a table",
			zap.String("source", res.Source), zap.String("target", res.Target),
			zap.Int64("oracleRows", res.OracleRows), zap.Int64("tidbRows", res.TiDBRows),
			zap.Int("missing", res.Missing), zap.Int("extra", res.Extra), zap.Int("changed", res.Changed),
			zap.Int("inFlight", res.InFlight), zap.Bool("truncated", res.Truncated), zap.Int("written", res.Written), zap.Int("deleted", res.Deleted),
			zap.Int("remaining", res.Remaining), zap.String("fixFile", res.FixFile), zap.String("repairLog", res.RepairLog),
			zap.Any("rounded", res.Rounded))
	}
	log.Info("oracle diff finished", zap.Duration("duration", time.Since(r.start)))
	return results, nil
}

// runOracle compares the tables of jobs with Oracle: each is split into
// chunks, which are compared, and then rechecked and repaired.
func (r *runner) runOracle(ctx context.Context, jobs []*job) {
	o := r.o
	r.parallel(ctx, len(jobs), func(ctx context.Context, s *session, i int) { r.plan(ctx, s, jobs[i]) })
	stream := false
	for _, j := range jobs {
		// a table compared whole repairs its chunks as it goes; a key scan
		// or a list of keys rereads its rows at the end (finish)
		j.stream = o.Fix && j.table != nil && j.table.targetCols == nil && j.scan == j.table && len(j.keys) == 0
		stream = stream || j.stream
	}
	type task struct {
		job   *job
		chunk chunk
	}
	var tasks []task
	for _, j := range jobs {
		for _, c := range j.chunks {
			tasks = append(tasks, task{job: j, chunk: c})
		}
	}
	r.chunks.Store(int64(len(tasks)))
	log.Info("oracle diff started comparing",
		zap.Int("tables", len(jobs)), zap.Int("chunks", len(tasks)), zap.Int("threads", o.Threads), zap.Bool("fix", o.Fix))
	r.phase.Store(1)
	r.emitProgress()
	waitRepairs := func() {}
	if stream && !o.SerialRepair {
		waitRepairs = r.startRepairs(ctx)
	}
	r.parallel(ctx, len(tasks), func(ctx context.Context, s *session, i int) {
		r.compare(ctx, s, tasks[i].job, tasks[i].chunk)
	})
	waitRepairs()
	r.phase.Store(2)
	r.emitProgress()
	r.parallel(ctx, len(jobs), func(ctx context.Context, s *session, i int) {
		r.finish(ctx, s, jobs[i])
		r.tablesDone.Add(1)
	})
}

func (r *runner) progress() Progress {
	phases := [...]string{"planning", "comparing", "rechecking-repairing", "finished"}
	phase := int(r.phase.Load())
	return Progress{
		Phase: phases[phase], Tables: r.tables, TablesDone: int(r.tablesDone.Load()),
		Chunks: int(r.chunks.Load()), ChunksDone: int(r.chunksDone.Load()),
		OracleRows: r.oracleRows.Load(), TiDBRows: r.tidbRows.Load(),
		Written: r.written.Load(), Deleted: r.deleted.Load(),
	}
}

func (r *runner) emitProgress() {
	if r.o.Progress != nil {
		r.o.Progress(r.progress())
	}
}

// reportProgress hands progress to Options.Progress periodically until the
// returned function is called. Run emits phase transitions separately.
func (r *runner) reportProgress() func() {
	if r.o.Progress == nil || r.o.ProgressInterval <= 0 {
		return func() {}
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(r.o.ProgressInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				r.emitProgress()
			}
		}
	}()
	return func() {
		close(done)
		wg.Wait()
	}
}

// selectSources returns the mapping sources to compare.
func selectSources(m *externalsource.MappingConfig, only []string) ([]string, error) {
	if len(m.Tables) == 0 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"oracle-diff needs explicit table rules; auto_map is not supported")
	}
	if len(only) == 0 {
		sources := make([]string, len(m.Tables))
		for i, t := range m.Tables {
			sources[i] = t.Source
		}
		return sources, nil
	}
	lastTwo := func(s string) string {
		parts := strings.Split(strings.ToUpper(strings.TrimSpace(s)), ".")
		return strings.Join(parts[max(0, len(parts)-2):], ".")
	}
	var sources []string
	for _, name := range only {
		found := ""
		for _, t := range m.Tables {
			if lastTwo(t.Source) == lastTwo(name) {
				found = t.Source
			}
		}
		if found == "" {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("table %s is not a source of the mapping", name))
		}
		sources = append(sources, found)
	}
	return sources, nil
}

// session is a worker's Oracle session, opened when first needed.
type session struct {
	r        *runner
	db       *sql.DB
	conn     *sql.Conn
	borrowed bool // caller owns the planning session; never close or retry it
	// lobs reads the rows of tables with LOB columns (Options.OracleLOB).
	lobs *session
}

// forTable returns the session that reads the rows of t.
func (s *session) forTable(t *table) *session {
	if s.borrowed {
		return s
	}
	if s.r.o.SerialRepair {
		wanted := s.r.o.Oracle
		if t.hasLOB && s.r.o.OracleLOB != nil {
			wanted = s.r.o.OracleLOB
		}
		current := s.db
		if current == nil {
			current = s.r.o.Oracle
		}
		if current != wanted {
			// Release the metadata/previous table session before reserving
			// another slot. Non LOB tables retain the normal fetch batch.
			s.reset()
			s.db = wanted
		}
		return s
	}
	if !t.hasLOB || s.r.o.OracleLOB == nil {
		return s
	}
	if s.lobs == nil {
		s.lobs = &session{r: s.r, db: s.r.o.OracleLOB}
	}
	return s.lobs
}

func (s *session) get(ctx context.Context) (*sql.Conn, error) {
	if s.conn != nil {
		return s.conn, nil
	}
	db := s.db
	if db == nil {
		db = s.r.o.Oracle
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, oracleError(err, "connect")
	}
	if err := prepareSession(ctx, conn, s.r.o.PDB); err != nil {
		conn.Close()
		return nil, err
	}
	s.conn = conn
	return conn, nil
}

// reset drops a session that a failed or canceled read may have left busy.
func (s *session) reset() {
	if s.conn != nil {
		s.conn.Close()
		s.conn = nil
	}
}

// textOrder reports whether text keys sort by their UTF-8 bytes in Oracle
// (table.utf8Order): when the database character set is not UTF-8, as
// ZHS16GBK, whose bytes sort Chinese otherwise than TiDB.
func textOrder(ctx context.Context, conn *sql.Conn) (bool, error) {
	var cs string
	if err := conn.QueryRowContext(ctx, "SELECT VALUE FROM NLS_DATABASE_PARAMETERS WHERE PARAMETER = 'NLS_CHARACTERSET'").
		Scan(&cs); err != nil {
		return false, oracleError(err, "read the character set")
	}
	return cs != "AL32UTF8" && cs != "UTF8", nil
}

// prepareSession switches to the container and sets the text formats of
// the snapshot. Keys are sorted and compared by their bytes, as in TiDB's
// binary collations.
func prepareSession(ctx context.Context, conn *sql.Conn, pdb string) error {
	var stmts []string
	if pdb != "" {
		stmts = append(stmts, "ALTER SESSION SET CONTAINER = "+quoteOracle(strings.ToUpper(pdb)))
	}
	stmts = append(stmts, "ALTER SESSION SET NLS_SORT = BINARY", "ALTER SESSION SET NLS_COMP = BINARY")
	for _, stmt := range stmts {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return oracleError(err, stmt)
		}
	}
	return oracleError(oraclelogminer.SetSessionFormats(ctx, conn), "set the session formats")
}

// withOracle runs fn on the worker's Oracle session, and again on a new
// session while it fails with a transient error.
func (r *runner) withOracle(ctx context.Context, s *session, what string, fn func(conn *sql.Conn) error) error {
	if s.borrowed {
		return fn(s.conn)
	}
	return retry(ctx, what, s.reset, func() error {
		conn, err := s.get(ctx)
		if err != nil {
			return err
		}
		return fn(conn)
	})
}

// retry runs fn until it succeeds, fails with an error that is not
// transient, or ran attempts times; reset runs after every failure. A read
// timeout is retried once only: the database sent nothing for the whole
// timeout, which a query that needs longer to return its first row, such as
// an aggregate View, does every time, while it keeps running on the server.
func retry(ctx context.Context, what string, reset func(), fn func() error) error {
	timeouts := 0
	for attempt := 1; ; attempt++ {
		err := fn()
		if err == nil {
			return nil
		}
		if reset != nil {
			reset()
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			if timeouts++; timeouts > 1 {
				return errors.WrapError(errors.ErrExternalSourceDiff, err, what+": no data within the read timeout twice; "+
					"a query that needs longer to return its first row needs a larger --oracle-read-timeout or --tidb-read-timeout")
			}
		}
		if attempt >= attempts || !transient(err) || ctx.Err() != nil {
			return err
		}
		log.Warn("oracle diff retries after a transient error",
			zap.String("what", what), zap.Int("attempt", attempt), zap.Error(externalsource.RedactError(err)))
		if sleep(ctx, min(time.Second<<(attempt-1), 15*time.Second)) != nil {
			return err
		}
	}
}

// transient reports whether a failed call may succeed on a new session: an
// Oracle or TiDB call that failed for a reason other than a missing object,
// missing privileges or invalid SQL. A value that cannot be converted and
// keys out of order fail the same way every time.
func transient(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var e *errors.Error
	if errors.As(err, &e) {
		switch e.ID() {
		case errors.ErrExternalSourceFeed.ID(), errors.ErrMySQLQueryError.ID(), errors.ErrMySQLTxnError.ID():
		default:
			return false
		}
	}
	var oe *network.OracleError
	if errors.As(err, &oe) {
		switch oe.ErrCode {
		// invalid identifier, missing object, bad credentials, missing
		// privileges, invalid number or date
		case 904, 942, 1017, 1031, 1435, 1722, 1858, 1861, 28000:
			return false
		}
	}
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		switch me.Number {
		// access denied, unknown database, column or table, syntax,
		// invalid value; the memory quota of a query, which the smallest
		// page of the target still exceeded
		case 1044, 1045, 1049, 1054, 1064, 1142, 1146, 1292, 1366, 1406, tidbMemoryQuotaExceeded:
			return false
		}
	}
	return true
}

// tidbMemoryQuotaExceeded is the TiDB error of a query cancelled because it
// used more than tidb_mem_quota_query.
const tidbMemoryQuotaExceeded = 8175

func memoryQuotaExceeded(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == tidbMemoryQuotaExceeded
}

// parallel runs fn for 0..n-1 on up to Threads workers with a session each.
func (r *runner) parallel(ctx context.Context, n int, fn func(ctx context.Context, s *session, i int)) {
	items := make(chan int, n)
	for i := range n {
		items <- i
	}
	close(items)
	var wg sync.WaitGroup
	for range min(r.o.Threads, n) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := &session{r: r}
			defer func() {
				s.reset()
				if s.lobs != nil {
					s.lobs.reset()
				}
			}()
			for i := range items {
				fn(ctx, s, i)
			}
		}()
	}
	wg.Wait()
}

// plan resolves a table and splits it into chunks.
func (r *runner) plan(ctx context.Context, s *session, j *job) {
	t, err := r.newTable(ctx, s, j.result.Source)
	if err != nil {
		j.fail(err)
		return
	}
	j.table = t
	j.result.Target = t.schema + "." + t.targetTable
	j.result.Structure = t.structure
	if t.targetCols != nil {
		// compared and repaired whole, by the keys of its rows
		r.phase.Store(1)
		r.compareRowKeys(ctx, s, j)
		return
	}
	if keys := r.o.Keys[j.result.Source]; len(keys) > 0 {
		if j.keys, err = t.keyDatums(keys); err != nil {
			j.fail(err)
			return
		}
	}
	scan := r.o.Scan
	if r.o.Whole[j.result.Source] {
		scan = tablediff.ScanRows
	}
	switch scan {
	case tablediff.ScanNone:
		return
	case tablediff.ScanKeys:
		j.scan = t.keysOnly()
		j.result.KeysOnly = true
		ranges, rows, err := r.keySumChunks(ctx, s, j.scan, t.view)
		if err != nil {
			j.fail(err)
			return
		}
		if ranges != nil {
			// only the ranges whose sums differ are read key by key
			j.chunks = ranges
			j.result.OracleRows, j.result.TiDBRows = rows, rows
			j.result.KeySums, j.result.RangesRead = true, len(ranges)
			return
		}
	default:
		j.scan = t
		if r.o.Fingerprint != "" && r.o.Fingerprint != tablediff.FingerprintOff && r.o.Rolling == 0 {
			ranges, rows, reason, err := r.fingerprintChunks(ctx, s, t)
			if err != nil {
				j.fail(err)
				return
			}
			if ranges != nil {
				// only the ranges whose fingerprints differ are read row by row
				j.chunks = ranges
				j.result.OracleRows, j.result.TiDBRows = rows, rows
				j.result.Fingerprinted, j.result.RangesRead = true, len(ranges)
				return
			}
			j.result.NoFingerprint = reason
		}
	}
	var (
		bounds []types.Datum
		texts  []string
	)
	rolling := r.o.Rolling > 0 && scan == tablediff.ScanRows
	if rolling {
		if bounds, texts, err = r.rollingBounds(j.scan, j.result.Source); err != nil {
			j.fail(err)
			return
		}
	}
	// A rolling comparison compares a View whole: a range of its key
	// computes all of it.
	if r.o.ChunkRows > 0 && !(rolling && t.view) && texts == nil {
		err := r.withOracle(ctx, s, "split "+t.source, func(conn *sql.Conn) error {
			var err error
			bounds, texts, err = j.scan.boundaryTexts(ctx, conn, r.o.ChunkRows)
			return err
		})
		if err != nil {
			j.fail(err)
			return
		}
	}
	if rolling {
		if err := r.rollingSlice(j, bounds, texts); err != nil {
			j.fail(err)
		}
		return
	}
	j.chunks = chunks(bounds)
}

func (r *runner) newTable(ctx context.Context, s *session, source string) (*table, error) {
	rule, _, err := r.router.Resolve(source)
	if err != nil {
		return nil, err
	}
	owner, name, err := oraclelogminer.SplitTable(source)
	if err != nil {
		return nil, err
	}
	if r.o.BaseTablesOnly {
		err := r.withOracle(ctx, s, "check "+source, func(conn *sql.Conn) error {
			return oracleschema.RequireBaseTable(ctx, conn, owner, name)
		})
		if err != nil {
			return nil, err
		}
	}
	var target *externalsource.TargetTable
	err = retry(ctx, "load "+rule.TargetSchema+"."+rule.TargetTable, nil, func() error {
		var err error
		target, err = r.loader.Get(ctx, rule.TargetSchema, rule.TargetTable)
		return err
	})
	if err != nil {
		return nil, err
	}
	var (
		described  []oracleColumn
		view       bool
		utf8Order  bool
		uniques    []externalsource.SourceUnique
		virtual    []string
		definition string
	)
	err = r.withOracle(ctx, s, "describe "+source, func(conn *sql.Conn) error {
		var err error
		if described, err = describeOracle(ctx, conn, owner, name); err != nil {
			return err
		}
		if utf8Order, err = textOrder(ctx, conn); err != nil {
			return err
		}
		if !r.o.BaseTablesOnly {
			if view, err = oracleView(ctx, conn, owner, name); err != nil || view {
				if err == nil && view && r.o.Shards != nil {
					if err = conn.QueryRowContext(ctx, "SELECT TEXT FROM ALL_VIEWS WHERE OWNER = :1 AND VIEW_NAME = :2", owner, name).Scan(&definition); err != nil {
						return oracleError(err, "bind snapshot View definition")
					}
				}
				return err
			}
		}
		// the structure a table has beyond its rows
		cols, _, err := oracleschema.Describe(ctx, conn, owner, name)
		if err != nil {
			return err
		}
		if uniques, err = oracleschema.UniqueIndexes(ctx, conn, owner, name, cols); err != nil {
			return err
		}
		virtual, err = oracleschema.VirtualColumns(ctx, conn, owner, name)
		return err
	})
	if err != nil {
		return nil, err
	}
	if err := rule.ValidateTargetContext(ctx, target); err != nil {
		return nil, err
	}
	t, err := newTable(source, owner, name, rule, target, described, r.o.LOBMaxBytes, r.o.LOBValues)
	if err != nil {
		return nil, err
	}
	if r.o.AsOfSCN != 0 {
		t.asOf = " AS OF SCN " + strconv.FormatUint(r.o.AsOfSCN, 10)
	}
	if err := uncompared(source, rule, t.Uncompared, r.o.Mapping.SchemaDrift); err != nil {
		return nil, err
	}
	if !view {
		t.structure = externalsource.StructureNotes(uniques, virtual, func(c string) (string, bool) {
			name, ignored := rule.TargetColumn(c)
			return name, !ignored
		}, externalsource.TargetUniqueKeys(target))
	}
	// Oracle values are compared as the applier writes them, unless the
	// mapping sets exact_numbers: those of tables as they are, and the
	// computed ones of Views rounded to the target. A number of a table
	// that its target column cannot hold exactly makes its row differ
	// (Result.Lossy), even where the applier rounds it (round_numbers).
	t.view, t.utf8Order, t.definition = view, utf8Order, definition
	t.oracleConv.ExactNumbers = r.o.Mapping.ExactNumbersOr(!view)
	if view {
		if columns := unboundedViewNumberColumns(t); len(columns) != 0 {
			t.oracleConv.Rounded = externalsource.NewRoundCounter()
			t.oracleConv.RoundColumns = columns
		}
	}
	if err := t.bindFilters(r.o.Filters[source]); err != nil {
		return nil, err
	}
	if rg, ok := r.o.Ranges[source]; ok {
		if t.rng, err = t.bound(rg); err != nil {
			return nil, err
		}
	}
	return t, nil
}

// unboundedViewNumberColumns follows the applier's automatic type mapping:
// an Oracle View NUMBER without fixed precision becomes DECIMAL(65,30).
// Fixed NUMBER outputs get narrower target types and remain strict.
func unboundedViewNumberColumns(t *table) map[string]struct{} {
	columns := map[string]struct{}{}
	for _, column := range t.cols {
		if strings.EqualFold(strings.TrimSpace(column.oracleType), "NUMBER") &&
			strings.EqualFold(column.target.FieldType.String(), "decimal(65,30)") {
			columns["."+strings.ToUpper(column.target.Name.O)] = struct{}{}
		}
	}
	return columns
}

// uncompared fails a table whose target lacks source columns: the applier
// stops on such a column, unless the mapping drops them (ignore-additive),
// and the target misses its values, which no comparison of the other
// columns shows.
func uncompared(source string, rule *externalsource.ResolvedRule, cols []string, drift externalsource.SchemaDriftPolicy) error {
	if len(cols) == 0 {
		return nil
	}
	missing := strings.Join(cols, ", ")
	if drift != externalsource.SchemaDriftIgnoreAdditive {
		return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(fmt.Sprintf(
			"%s: source columns %s do not exist in the target table %s.%s, which lacks their values",
			source, missing, rule.TargetSchema, rule.TargetTable))
	}
	log.Warn("oracle diff does not compare source columns that the target table lacks, as schema_drift is ignore-additive",
		zap.String("source", source), zap.String("columns", missing))
	return nil
}

// boundaries returns the leading key value of every rows-th Oracle row in
// key order, without repeats.
func (t *table) boundaries(ctx context.Context, conn *sql.Conn, rows int) ([]types.Datum, error) {
	bounds, _, err := t.boundaryTexts(ctx, conn, rows)
	return bounds, err
}

// boundaryTexts returns the boundaries with the Oracle text of each.
func (t *table) boundaryTexts(ctx context.Context, conn *sql.Conn, rows int) ([]types.Datum, []string, error) {
	lead := t.cols[t.keys[0]]
	col := quoteOracle(lead.source)
	// a key column is never a LOB
	expr, err := oraclelogminer.SelectExpr(lead.source, lead.oracleType)
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, t.source)
	}
	q := fmt.Sprintf("SELECT %s FROM (SELECT %s, ROW_NUMBER() OVER (ORDER BY %s) RN FROM %s) WHERE MOD(RN, :1) = 0 ORDER BY RN",
		expr, col, t.orderExpr(lead), t.oracleObject())
	rs, err := conn.QueryContext(ctx, q, rows)
	if err != nil {
		return nil, nil, oracleError(err, "split "+t.source)
	}
	defer rs.Close()
	var (
		bounds []types.Datum
		texts  []string
	)
	for rs.Next() {
		var v sql.NullString
		if err := rs.Scan(&v); err != nil {
			return nil, nil, oracleError(err, "split "+t.source)
		}
		d, _, err := lead.oracleDatum(t.oracleConv, externalsource.Column{Name: lead.source, Value: v.String, Null: !v.Valid})
		if err != nil {
			return nil, nil, err
		}
		if n := len(bounds); n > 0 {
			c, err := compareDatums(&bounds[n-1], &d)
			if err != nil {
				return nil, nil, err
			}
			if c >= 0 {
				continue
			}
		}
		bounds, texts = append(bounds, d), append(texts, v.String)
	}
	return bounds, texts, oracleError(rs.Err(), "split "+t.source)
}

// compare merges one chunk of a table, again from its start when a read
// fails with a transient error.
func (r *runner) compare(ctx context.Context, s *session, j *job, c chunk) {
	defer r.chunksDone.Add(1)
	if j.done() {
		return
	}
	room := j.room(r.o.MaxDiffs)
	if j.stream {
		// one more tells a chunk of more differences than one repair takes
		room = r.o.MaxDiffs + 1
	}
	var (
		stats mergeStats
		diffs []*difference
	)
	err := r.withOracle(ctx, s.forTable(j.scan), "compare "+j.table.source, func(conn *sql.Conn) error {
		var err error
		stats, diffs, err = r.compareChunk(ctx, conn, j.scan, c, room)
		return err
	})
	if err != nil {
		j.fail(err)
		return
	}
	if stats.stopped {
		// The Oracle read was canceled halfway.
		s.forTable(j.scan).reset()
	}
	if j.stream {
		// a chunk of more differences than one repair takes is compared
		// again by the next pass (Command)
		full := len(diffs) > r.o.MaxDiffs
		j.add(nil, stats, r.o.MaxDiffs)
		if full {
			diffs = diffs[:r.o.MaxDiffs]
			j.truncate()
		}
		if len(diffs) == 0 {
			return
		}
		if r.o.SerialRepair {
			if err := r.fixChunk(ctx, s, j, diffs, time.Now()); err != nil {
				j.fail(err)
			}
			return
		}
		select {
		case r.repairs <- repairItem{job: j, diffs: diffs, found: time.Now()}:
		case <-ctx.Done():
			j.fail(ctx.Err())
		}
		return
	}
	j.add(diffs, stats, r.o.MaxDiffs)
}

// truncate marks that the comparison of the table stopped at MaxDiffs.
func (j *job) truncate() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.result.Truncated = true
}

// repairWorkers is how many workers repair the chunks of a run of threads.
func repairWorkers(threads int) int { return max(1, threads/2) }

// startRepairs starts the workers that recheck and repair the differences
// of the chunks compared (fixChunk) while the comparison goes on: a chunk
// waits for its rechecks there, not in the thread that compares, and the
// handoff is bounded, so the differences held are too. The returned
// function waits for the repairs of every chunk handed.
func (r *runner) startRepairs(ctx context.Context) func() {
	r.repairs = make(chan repairItem, r.o.Threads)
	var wg sync.WaitGroup
	for range repairWorkers(r.o.Threads) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := &session{r: r}
			defer func() {
				s.reset()
				if s.lobs != nil {
					s.lobs.reset()
				}
			}()
			for item := range r.repairs {
				if err := r.fixChunk(ctx, s, item.job, item.diffs, item.found); err != nil {
					item.job.fail(err)
				}
			}
		}()
	}
	return func() {
		close(r.repairs)
		wg.Wait()
	}
}

// fixChunk rechecks and repairs the differences of one chunk found at found
// as finish does those of a table, and keeps what is left for the fix file:
// the memory and the repair of a table no longer stop at MaxDiffs
// differences.
func (r *runner) fixChunk(ctx context.Context, s *session, j *job, diffs []*difference, found time.Time) error {
	t := j.table
	// Every recheck reads the rows that still differ, moving or not; the
	// last one decides which rows are confirmed. The first counts from when
	// the chunk was compared: the wait in the queue is part of it.
	var moving []*difference
	wait := time.Until(found.Add(r.o.RecheckInterval))
	for round := 0; round < r.o.Recheck && len(diffs)+len(moving) > 0; round++ {
		if err := sleep(ctx, wait); err != nil {
			return errors.WrapError(errors.ErrExternalSourceDiff, err, "recheck "+j.result.Source)
		}
		all := append(append(make([]*difference, 0, len(diffs)+len(moving)), diffs...), moving...)
		fresh, err := r.recheck(ctx, s, t, all)
		if err == nil {
			diffs, moving, err = settle(all, fresh)
		}
		if err != nil {
			return err
		}
		wait = r.o.RecheckInterval
	}
	// No repair makes a row equal whose Oracle values the target cannot
	// hold exactly: those rows are left as they are.
	var lossy []*difference
	repair := diffs[:0:0]
	for _, d := range diffs {
		if t.lossyRow(d.oracle) {
			lossy = append(lossy, d)
		} else {
			repair = append(repair, d)
		}
	}
	counts := changedCounts(t, diffs)
	j.repairMu.Lock()
	res := j.result
	res.Repaired = true
	res.InFlight += len(moving)
	missing, extra, changedRows := count(diffs)
	res.Missing, res.Extra, res.Changed = res.Missing+missing, res.Extra+extra, res.Changed+changedRows
	res.Lossy += len(lossy)
	if j.counts == nil {
		j.counts = make([]int, len(counts))
	}
	for i, c := range counts {
		j.counts[i] += c
	}
	if j.journal == nil {
		j.journal = &repairLog{
			path:   filepath.Join(r.o.OutputDir, repairLogName(t.schema, t.targetTable, r.start)),
			header: t.repairLogHeader(r.start, r.o.TimeZone),
		}
	}
	journal := j.journal
	j.repairMu.Unlock()
	left, err := r.repair(ctx, s, j, repair, journal)
	if err != nil {
		return err
	}
	left = append(left, lossy...)
	j.repairMu.Lock()
	defer j.repairMu.Unlock()
	j.remainingRows += len(left)
	if n := min(len(left), r.o.MaxDiffs-len(j.remaining)); n > 0 {
		j.remaining = append(j.remaining, left[:n]...)
	}
	return nil
}

// compareChunk reads both sides of a chunk concurrently and merges them,
// keeping up to room differences.
func (r *runner) compareChunk(ctx context.Context, conn *sql.Conn, t *table, c chunk, room int,
) (mergeStats, []*difference, error) {
	oracleWhere, oracleArgs, err := t.oracleRange(c)
	if err != nil {
		return mergeStats{}, nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg                 sync.WaitGroup
		oracleErr, tidbErr error
		buffer             = 1024
	)
	if t.hasLOB {
		// rows of LOBs are large
		buffer = 16
	}
	var (
		oracleRows = newCompareRows(buffer)
		tidbRows   = newCompareRows(buffer)
	)
	var digest ShardDigest
	send := func(q *compareRows) func([]types.Datum) error {
		return func(row []types.Datum) error {
			if err := q.send(ctx, row); err != nil {
				return err
			}
			if q == oracleRows {
				if r.o.Shards != nil {
					if err := digest.add(row[:len(t.cols)]); err != nil {
						return err
					}
				}
				r.oracleRows.Add(1)
			} else {
				r.tidbRows.Add(1)
			}
			return nil
		}
	}
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer close(oracleRows.rows)
		oracleErr = t.readOracle(ctx, conn, oracleWhere, oracleArgs, send(oracleRows))
	}()
	go func() {
		defer wg.Done()
		defer close(tidbRows.rows)
		tidbErr = t.readTiDBChunk(ctx, r.o.TiDB, c, send(tidbRows))
	}()
	// The error of a reader is set before its channel is closed.
	next := func(q *compareRows, errp *error) func() ([]types.Datum, error) {
		return func() ([]types.Datum, error) {
			if row, ok := q.next(); ok {
				return row, nil
			}
			return nil, *errp
		}
	}
	var diffs []*difference
	stats, err := t.merge(next(oracleRows, &oracleErr), next(tidbRows, &tidbErr), func(d *difference) bool {
		if len(diffs) >= room {
			return false
		}
		diffs = append(diffs, d)
		return true
	})
	cancel()
	wg.Wait()
	stats.digest = digest
	return stats, diffs, err
}

// compareKeys compares the rows of the keys of a job whole, and returns
// diffs with their differences added, up to MaxDiffs.
func (r *runner) compareKeys(ctx context.Context, s *session, j *job, diffs []*difference) ([]*difference, error) {
	t := j.table
	have := make(map[string]bool, len(diffs))
	for _, d := range diffs {
		have[keyString(d.key)] = true
	}
	for start := 0; start < len(j.keys); start += keyBatch {
		keys := j.keys[start:min(start+keyBatch, len(j.keys))]
		var fresh []*difference
		err := r.withOracle(ctx, s.forTable(t), "compare keys of "+t.source, func(conn *sql.Conn) error {
			var err error
			fresh, err = t.reread(ctx, conn, r.o.TiDB, keys)
			return err
		})
		if err != nil {
			return nil, err
		}
		j.result.KeyRows += len(keys)
		for _, d := range fresh {
			if k := keyString(d.key); !have[k] {
				have[k] = true
				diffs = append(diffs, d)
			}
		}
		if len(diffs) >= r.o.MaxDiffs {
			j.result.Truncated = true
			return diffs[:r.o.MaxDiffs], nil
		}
	}
	return diffs, nil
}

// recheck reads the rows of diffs again by key and returns the differences
// that remain, with the values read now.
func (r *runner) recheck(ctx context.Context, s *session, t *table, diffs []*difference) ([]*difference, error) {
	var remain []*difference
	for _, keys := range batches(diffs) {
		var fresh []*difference
		err := r.withOracle(ctx, s.forTable(t), "recheck "+t.source, func(conn *sql.Conn) error {
			var err error
			fresh, err = t.reread(ctx, conn, r.o.TiDB, keys)
			return err
		})
		if err != nil {
			return nil, err
		}
		remain = append(remain, fresh...)
	}
	return remain, nil
}

// repair writes the Oracle rows of diffs into the target and deletes the
// target rows that Oracle does not have. Each batch is read again from both
// sides right before it is written, so a row gets the Oracle value of that
// moment. The rows are compared again afterwards. A row that differs again
// while Oracle still holds what was written was overwritten, and is repaired
// again, up to repairRounds times; a row that changed in Oracle since, or
// that was equal when its batch was read, is still being replicated and
// counts as in flight. journal records every batch; the differences left
// are returned.
func (r *runner) repair(ctx context.Context, s *session, j *job, diffs []*difference, journal *repairLog,
) ([]*difference, error) {
	t, res := j.table, j.result
	for round := 1; round <= repairRounds && len(diffs) > 0; round++ {
		header := fmt.Sprintf("-- round %d\n", round)
		// the Oracle rows written in this round, nil for deleted rows
		wrote := make(map[string][]types.Datum)
		for _, keys := range batches(diffs) {
			var fresh []*difference
			err := r.withOracle(ctx, s.forTable(t), "repair "+t.source, func(conn *sql.Conn) error {
				var err error
				fresh, err = t.reread(ctx, conn, r.o.TiDB, keys)
				return err
			})
			if err != nil {
				return nil, err
			}
			if len(fresh) == 0 {
				continue
			}
			var stmts strings.Builder
			stmts.WriteString(header)
			header = ""
			if err := t.statements(&stmts, fresh); err != nil {
				return nil, err
			}
			// the journal takes one batch after the other: the repairs of
			// the chunks of a table share it (fixChunk)
			j.repairMu.Lock()
			err = r.writeBatch(ctx, t, journal, stmts.String(), fresh)
			if err == nil {
				for _, d := range fresh {
					if t.lossyRow(d.oracle) {
						// left as it is (statements)
						continue
					}
					wrote[keyString(d.key)] = d.oracle
					if d.kind == extra {
						res.Deleted++
						r.deleted.Add(1)
					} else {
						res.Written++
						r.written.Add(1)
					}
				}
			}
			j.repairMu.Unlock()
			if err != nil {
				return nil, err
			}
		}
		if r.o.SkipRepairVerification {
			return nil, nil
		}
		remain, err := r.recheck(ctx, s, t, diffs)
		if err != nil {
			return nil, err
		}
		var moving int
		if diffs, moving, err = overwritten(wrote, remain); err != nil {
			return nil, err
		}
		j.repairMu.Lock()
		res.InFlight += moving
		j.repairMu.Unlock()
	}
	return diffs, nil
}

// writeBatch journals the statements of a batch, writes its rows and marks
// it committed.
func (r *runner) writeBatch(ctx context.Context, t *table, journal *repairLog, stmts string, fresh []*difference) error {
	if err := journal.batch(stmts); err != nil {
		return err
	}
	if err := retry(ctx, "repair "+t.source, nil, func() error { return t.write(ctx, r.o.TiDB, fresh) }); err != nil {
		return err
	}
	return journal.committed()
}

// overwritten returns the rows that differ after a repair round although
// Oracle still holds what was written: they were overwritten and are
// repaired again. The other rows changed in Oracle since, or were equal when
// their batch was read; they are counted as moving.
func overwritten(wrote map[string][]types.Datum, remain []*difference) ([]*difference, int, error) {
	var again []*difference
	moving := 0
	for _, d := range remain {
		w, ok := wrote[keyString(d.key)]
		same := false
		if ok {
			var err error
			if same, err = sameRow(w, d.oracle); err != nil {
				return nil, 0, err
			}
		}
		if same {
			again = append(again, d)
		} else {
			moving++
		}
	}
	return again, moving, nil
}

// finish rechecks the differences of a table, repairs them with Fix, and
// writes the fix file of the differences left.
func (r *runner) finish(ctx context.Context, s *session, j *job) {
	res := j.result
	if j.table != nil && j.table.oracleConv.Rounded != nil {
		res.Rounded = j.table.oracleConv.Rounded.Counts()
	}
	if j.stream {
		if j.journal != nil {
			res.RepairLog = j.journal.path
			if err := j.journal.close(); err != nil && res.Err == nil {
				res.Err = err
			}
		}
		if res.Err != nil {
			return
		}
		res.Remaining = j.remainingRows
		if res.Changed > 0 {
			r.explainCounts(ctx, j.table, res, j.counts)
		}
		sortDiffs(j.remaining)
		r.writeFixFile(j, j.remaining)
		return
	}
	if res.Err != nil || (j.table != nil && j.table.targetCols != nil) {
		return
	}
	diffs, err := combine(j.diffs, j.scan.equalTargetRows)
	if err != nil {
		res.Err = err
		return
	}
	if j.scan != nil && j.scan != j.table && len(diffs) > 0 {
		// The rows that the keys found missing or extra, read whole.
		if diffs, err = r.recheck(ctx, s, j.table, diffs); err != nil {
			res.Err = err
			return
		}
	}
	if len(j.keys) > 0 {
		if diffs, err = r.compareKeys(ctx, s, j, diffs); err != nil {
			res.Err = err
			return
		}
	}
	// Every recheck reads the rows that still differ, moving or not; the
	// last one decides which rows are confirmed.
	var moving []*difference
	for round := 0; round < r.o.Recheck && len(diffs)+len(moving) > 0; round++ {
		if err := sleep(ctx, r.o.RecheckInterval); err != nil {
			res.Err = errors.WrapError(errors.ErrExternalSourceDiff, err, "recheck "+res.Source)
			return
		}
		all := append(append(make([]*difference, 0, len(diffs)+len(moving)), diffs...), moving...)
		fresh, err := r.recheck(ctx, s, j.table, all)
		if err == nil {
			diffs, moving, err = settle(all, fresh)
		}
		if err != nil {
			res.Err = err
			return
		}
	}
	res.InFlight = len(moving)
	sortDiffs(diffs)
	res.Missing, res.Extra, res.Changed = count(diffs)
	r.explain(ctx, j.table, res, diffs)
	if r.o.Fix && len(diffs) > 0 {
		// No repair makes a row equal whose Oracle values the target
		// cannot hold exactly: those rows are left as they are.
		var lossy []*difference
		repair := diffs[:0:0]
		for _, d := range diffs {
			if j.table.lossyRow(d.oracle) {
				lossy = append(lossy, d)
			} else {
				repair = append(repair, d)
			}
		}
		diffs = repair
		res.Repaired = true
		journal := &repairLog{
			path:   filepath.Join(r.o.OutputDir, repairLogName(j.table.schema, j.table.targetTable, r.start)),
			header: j.table.repairLogHeader(r.start, r.o.TimeZone),
		}
		diffs, err = r.repair(ctx, s, j, diffs, journal)
		if journal.f != nil {
			res.RepairLog = journal.path
		}
		if cerr := journal.close(); cerr != nil && err == nil {
			err = cerr
		}
		if err != nil {
			res.Err = err
			return
		}
		diffs = append(diffs, lossy...)
		res.Remaining = len(diffs)
		sortDiffs(diffs)
	}
	for _, d := range diffs {
		if j.table.lossyRow(d.oracle) {
			res.Lossy++
		}
	}
	r.writeFixFile(j, diffs)
}

// writeFixFile writes the fix file of the differences of a table left, or
// removes that of an earlier run when none is.
func (r *runner) writeFixFile(j *job, diffs []*difference) {
	res := j.result
	path := filepath.Join(r.o.OutputDir, fixFileName(j.table.schema, j.table.targetTable))
	if len(diffs) == 0 {
		// A fix file of an earlier run is stale now.
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			res.Err = errors.WrapError(errors.ErrExternalSourceDiff, err, "remove "+path)
		}
		return
	}
	text, err := j.table.fixSQL(diffs, r.o.TimeZone)
	if err != nil {
		res.Err = err
		return
	}
	if c := res.Clock; c != nil && len(c.Columns) != 0 {
		// after the two lines that tell the target and the counts
		head := strings.SplitAfterN(text, "\n", 3)
		if len(head) == 3 {
			text = head[0] + head[1] + "-- " + strings.Join(c.Columns, ", ") + " compute from the clock (" +
				strings.Join(c.Clock, ", ") + "): their values change with time alone, and the View applier reads them again\n" +
				"-- every --view-clock-refresh; a repair of them holds only until the clock changes them again.\n" + head[2]
		}
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		res.Err = errors.WrapError(errors.ErrExternalSourceDiff, err, "write "+path)
		return
	}
	res.FixFile = path
}

// repairLog is the file of the statements a repair runs. A batch is written
// before it runs and marked once it committed, so the log also shows a batch
// that a crash interrupted. The file is created with the first batch.
type repairLog struct {
	path   string
	header string
	f      *os.File
}

func (l *repairLog) batch(stmts string) error {
	if l.f == nil {
		f, err := os.OpenFile(l.path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceDiff, err, "create "+l.path)
		}
		l.f = f
		stmts = l.header + stmts
	}
	_, err := l.f.WriteString(stmts)
	return errors.WrapError(errors.ErrExternalSourceDiff, err, "write "+l.path)
}

func (l *repairLog) committed() error {
	_, err := l.f.WriteString("-- committed\n")
	return errors.WrapError(errors.ErrExternalSourceDiff, err, "write "+l.path)
}

func (l *repairLog) close() error {
	if l.f == nil {
		return nil
	}
	return errors.WrapError(errors.ErrExternalSourceDiff, l.f.Close(), "close "+l.path)
}

func sortDiffs(diffs []*difference) {
	sort.SliceStable(diffs, func(a, b int) bool {
		c, _ := compareKeys(diffs[a].key, diffs[b].key)
		return c < 0
	})
}

// explain counts the columns the rows different differ in, and, of a View
// that reads the clock, names those that compute from it: their values
// change with time alone, as the View applier reads them again only now and
// then (--view-clock-refresh).
func (r *runner) explain(ctx context.Context, t *table, res *Result, diffs []*difference) {
	if res.Changed == 0 {
		return
	}
	r.explainCounts(ctx, t, res, changedCounts(t, diffs))
}

// changedCounts counts, by column, the rows of diffs changed there.
func changedCounts(t *table, diffs []*difference) []int {
	counts := make([]int, len(t.cols))
	for _, d := range diffs {
		if d.kind != changed {
			continue
		}
		for i := range t.cols {
			if c, err := compareDatums(&d.oracle[i], &d.tidb[i]); err == nil && c != 0 {
				counts[i]++
			}
		}
	}
	return counts
}

// explainCounts names the columns of counts, and the clock a View reads.
func (r *runner) explainCounts(ctx context.Context, t *table, res *Result, counts []int) {
	res.ChangedColumns = map[string]int{}
	var sources []string
	for i, c := range t.cols {
		if counts[i] > 0 {
			res.ChangedColumns[c.target.Name.O] = counts[i]
			sources = append(sources, c.source)
		}
	}
	if !t.view || r.o.ViewClock == nil {
		return
	}
	clock, err := r.o.ViewClock(ctx, t.owner, t.name, sources)
	if err != nil {
		log.Warn("oracle diff could not tell whether a View reads the clock",
			zap.String("view", t.source), zap.Error(err))
		return
	}
	if clock == nil || len(clock.Clock) == 0 {
		return
	}
	// name the columns as the counts do
	names := make([]string, 0, len(clock.Columns))
	for _, name := range clock.Columns {
		for _, c := range t.cols {
			if c.source == name {
				names = append(names, c.target.Name.O)
				break
			}
		}
	}
	res.Clock = &ViewClock{Clock: clock.Clock, Columns: names, Traced: clock.Traced}
}

func count(diffs []*difference) (missingRows, extraRows, changedRows int) {
	for _, d := range diffs {
		switch d.kind {
		case missing:
			missingRows++
		case extra:
			extraRows++
		case changed:
			changedRows++
		}
	}
	return missingRows, extraRows, changedRows
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
