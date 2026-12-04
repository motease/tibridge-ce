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

// Package tablediff compares the source tables of an external source
// applier's mapping with their TiDB target tables, and writes or applies the
// SQL that makes the targets equal to the source again. A Source reads the
// source database.
//
// Each table is split into chunks on its leading key column. Both sides of
// a chunk are read in key order and merged. Source values are read in the
// text formats of the applier's snapshot and converted to the target column
// types by the applier's converter, so a target row is equal exactly when
// it holds what the applier writes for the source row. Rows that differ are
// read again by key after a pause, which drops the changes that were still
// on their way through the applier. A repair reads each batch of rows again
// right before it writes them, and compares them again afterwards.
package tablediff

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/tidb/pkg/types"
	"go.uber.org/zap"
)

const (
	// attempts bounds the tries of a read or write that fails with a
	// transient error; every retry starts a new source session. The pauses
	// between tries grow from 1s to 15s, half a minute in all, which rides
	// out a restart or a failover of the source or TiDB.
	attempts = 6
	// repairRounds bounds how often a row is repaired again because the
	// source or the applier changed it while it was repaired.
	repairRounds = 3
)

// Options configures a comparison.
// Range bounds the compared rows of a table: those whose Column, a source
// column, is from From up to To, both included, as text of the source; an
// empty bound is open.
type Range struct {
	Column, From, To string
}

type Options struct {
	// Ranges bound, by mapping source, the rows compared, on both sides, as
	// the watermarks of a snapshot of a range; key sums and fingerprints,
	// which take every row, are not used then.
	Ranges  map[string]Range
	Filters map[string][]Filter
	// Tool names the command in fix files and repair logs.
	Tool    string
	Mapping *externalsource.MappingConfig
	// Sources limits the comparison to these mapping sources; empty compares
	// every table rule.
	Sources []string
	Source  Source
	// TiDB is the target database: TiDB, or the database of Dialect.
	TiDB *sql.DB
	// Dialect is set for a target that is not MySQL compatible.
	Dialect sqltarget.Dialect
	// TimeoutFlags names the flags of the read timeouts, for the message of
	// a read that timed out twice.
	TimeoutFlags string
	// Threads is the number of chunks compared at once, each with its own
	// source session.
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
	Scan Scan
	// Keys lists by mapping source the rows compared whole besides the
	// scan, such as those that changed lately: each key holds the source
	// names and the text values of the key columns, in the formats Read
	// passes.
	Keys map[string][][]externalsource.Column
	// Whole names the mapping sources whose every row is compared whole
	// whatever Scan, such as small tables without a watermark column.
	Whole map[string]bool
	// RowKeyGates, when set, reads every table keyed by row hash as of a
	// point of the log of the source (GatedSession), whose gate it keeps
	// before the repair: a log-based capture that takes the table over
	// skips its changes up to the gate.
	RowKeyGates externalsource.RowKeyGates
	// Rolling compares one Rolling-th of the chunks of each table read whole
	// (ScanRows), from the cursor of the table in Cursors, so that Rolling
	// runs compare every row (rolling.go).
	Rolling int
	Cursors map[string]RollingCursor
	// Fingerprint is when the tables read whole are compared by the
	// fingerprints of ranges of their keys first (fingerprint.go); empty is
	// off.
	Fingerprint FingerprintMode
	// Fix repairs the differences in the target instead of only writing the
	// SQL that repairs them.
	Fix                    bool
	SkipRepairVerification bool
	// OutputDir receives one fix file per table with differences, and the
	// log of every repair.
	OutputDir string
	// TimeZone is the TiDB session time zone of the applier, which TIMESTAMP
	// columns depend on.
	TimeZone string
	// LOBValues writes the contents of large objects into the fix files and
	// repair logs, which otherwise show their size and SHA-256.
	LOBValues bool
	// Progress, when set, receives phase transitions and periodic updates
	// every ProgressInterval.
	Progress         func(Progress)
	ProgressInterval time.Duration
}

// Scan is what a comparison reads of the whole tables.
type Scan int

const (
	// ScanRows reads every compared column of every row.
	ScanRows Scan = iota
	// ScanKeys reads the key columns of every row only, which the source
	// and TiDB read from the key index: it finds the rows missing in the
	// target and those only in it, which are then read whole, but not the
	// rows whose other columns differ.
	ScanKeys
	// ScanNone reads no whole table: only the rows of Options.Keys are
	// compared.
	ScanNone
)

// Progress describes the current comparison phase and its cumulative work.
type Progress struct {
	Phase                string
	Tables, TablesDone   int
	Chunks, ChunksDone   int
	SourceRows, TiDBRows int64
	Written, Deleted     int64
}

// Result is the outcome of one table.
type Result struct {
	Source string
	// Target is SCHEMA.TABLE, set once the mapping is resolved.
	Target               string
	SourceRows, TiDBRows int64
	// KeysOnly is set when the scan read the key columns only (ScanKeys),
	// and KeyRows counts the rows of Options.Keys compared whole.
	KeysOnly bool
	KeyRows  int
	// KeySums is set when the keys were compared by the sums of ranges
	// (keysums.go), of which RangesRead differed and were read key by key.
	KeySums    bool
	RangesRead int
	// Rolling is where the next rolling comparison of the table starts,
	// and Slice tells what this one compared; NotDue is set for a table
	// that cannot be split, compared once every Rolling runs, when this run
	// is not its turn.
	Rolling *RollingCursor
	Slice   string
	NotDue  bool
	// Fingerprinted is set when the rows were compared by the fingerprints
	// of ranges, of which RangesRead differed and were read row by row;
	// NoFingerprint tells why a table was not.
	Fingerprinted bool
	NoFingerprint string
	// Missing rows are only in the source, Extra rows only in TiDB, and
	// Changed rows differ, after the rechecks.
	Missing, Extra, Changed int
	// InFlight rows differed but changed in the source or TiDB while they
	// were rechecked or repaired: they are still being written or
	// replicated, so they are not counted as differences and not repaired
	// (again).
	InFlight int
	// Truncated is set when the comparison stopped at MaxDiffs differences.
	Truncated bool
	// Repaired is set when Fix ran on the table: Written target rows were
	// written and Deleted ones deleted, and Remaining differences were left
	// after the repair rounds. RepairLog holds the statements that ran.
	Repaired                    bool
	Written, Deleted, Remaining int
	RepairLog                   string
	// FixFile makes the target equal to the source for the differences left.
	FixFile string
	// Cut counts by source column the values that lost digits that TiDB does
	// not keep (Column.CutsTime), and Offsets those that lost their UTC
	// offset (Column.Offset): they compare as the applier writes them, and
	// differ from the source, which no repair changes (Lossy).
	Cut, Offsets map[string]int64
	// Structure lists how the target table differs from the structure of
	// the source table (Table.Structure); it does not make the rows differ.
	Structure []string
	Err       error
}

// Lossy reports whether source values lost digits or offsets that the
// target does not keep, though the rows may compare equal as written.
func (r *Result) Lossy() bool { return len(r.Cut) > 0 || len(r.Offsets) > 0 }

// Equal reports whether the whole table was compared and is equal now, as
// the applier writes the values (see Lossy).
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
	// (ScanKeys); keys are the rows of Options.Keys.
	scan   *table
	keys   [][]types.Datum
	chunks []chunk

	mu    sync.Mutex
	diffs []*difference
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
	j.result.SourceRows += stats.sourceRows
	j.result.TiDBRows += stats.tidbRows
	scan := j.scan
	if scan == nil {
		scan = j.table
	}
	count := func(m *map[string]int64, by []int64) {
		for i, n := range by {
			if n > 0 {
				if *m == nil {
					*m = make(map[string]int64)
				}
				(*m)[scan.cols[i].source.Name] += n
			}
		}
	}
	count(&j.result.Cut, stats.cut)
	count(&j.result.Offsets, stats.offsets)
}

type runner struct {
	o      *Options
	router *externalsource.Router
	loader externalsource.TableSource
	start  time.Time

	phase, tablesDone, written, deleted atomic.Int64
	tables                              int
	chunks, chunksDone                  atomic.Int64
	sourceRows, tidbRows                atomic.Int64
}

// Run compares the tables and returns one result per table in mapping order.
// It fails only on invalid options; a table that cannot be compared has its
// error in its result.
func Run(ctx context.Context, o *Options) ([]*Result, error) {
	if o.Source == nil || o.TiDB == nil || o.Threads < 1 || o.MaxDiffs < 1 || o.ChunkRows < 0 || o.Recheck < 0 || o.OutputDir == "" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the databases are needed, threads and max diffs must be positive, chunk rows and rechecks not negative, and the output directory set")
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
	r := &runner{o: o, router: router, start: time.Now()}
	if o.Dialect != nil {
		r.loader = externalsource.NewSQLTargetTables(o.Dialect, o.TiDB)
	} else {
		r.loader = externalsource.NewSchemaLoader(o.TiDB)
	}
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
	r.parallel(ctx, len(jobs), func(ctx context.Context, s *session, i int) { r.plan(ctx, s, jobs[i]) })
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
	database := o.Source.Name()
	log.Info("table diff started comparing", zap.String("database", database),
		zap.Int("tables", len(jobs)), zap.Int("chunks", len(tasks)), zap.Int("threads", o.Threads), zap.Bool("fix", o.Fix))
	r.phase.Store(1)
	r.emitProgress()
	r.parallel(ctx, len(tasks), func(ctx context.Context, s *session, i int) {
		r.compare(ctx, s, tasks[i].job, tasks[i].chunk)
	})
	r.phase.Store(2)
	r.emitProgress()
	r.parallel(ctx, len(jobs), func(ctx context.Context, s *session, i int) {
		r.finish(ctx, s, jobs[i])
		r.tablesDone.Add(1)
	})
	r.phase.Store(3)
	r.emitProgress()
	for _, res := range results {
		if res.Err != nil {
			log.Warn("table diff could not compare a table", zap.String("database", database),
				zap.String("source", res.Source), zap.String("repairLog", res.RepairLog), zap.Error(res.Err))
			continue
		}
		log.Info("table diff compared a table", zap.String("database", database),
			zap.String("source", res.Source), zap.String("target", res.Target),
			zap.Int64("sourceRows", res.SourceRows), zap.Int64("tidbRows", res.TiDBRows),
			zap.Int("missing", res.Missing), zap.Int("extra", res.Extra), zap.Int("changed", res.Changed),
			zap.Int("inFlight", res.InFlight), zap.Bool("truncated", res.Truncated), zap.Int("written", res.Written), zap.Int("deleted", res.Deleted),
			zap.Int("remaining", res.Remaining), zap.String("fixFile", res.FixFile), zap.String("repairLog", res.RepairLog),
			zap.Any("cutValues", res.Cut), zap.Any("offsetsLost", res.Offsets))
	}
	log.Info("table diff finished", zap.String("database", database), zap.Duration("duration", time.Since(r.start)))
	return results, nil
}

func (r *runner) progress() Progress {
	phases := [...]string{"planning", "comparing", "rechecking-repairing", "finished"}
	phase := int(r.phase.Load())
	return Progress{
		Phase: phases[phase], Tables: r.tables, TablesDone: int(r.tablesDone.Load()),
		Chunks: int(r.chunks.Load()), ChunksDone: int(r.chunksDone.Load()),
		SourceRows: r.sourceRows.Load(), TiDBRows: r.tidbRows.Load(),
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

// selectSources returns the mapping sources to compare. only names them as
// the mapping does, or by their last two parts, SCHEMA.TABLE.
func selectSources(m *externalsource.MappingConfig, only []string) ([]string, error) {
	if len(m.Tables) == 0 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the comparison needs explicit table rules; auto_map is not supported")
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

// session is a worker's source session, opened when first needed.
type session struct {
	r    *runner
	sess Session
}

func (s *session) get(ctx context.Context) (Session, error) {
	if s.sess != nil {
		return s.sess, nil
	}
	sess, err := s.r.o.Source.Open(ctx)
	if err != nil {
		return nil, err
	}
	s.sess = sess
	return sess, nil
}

// reset drops a session that a failed or canceled read may have left busy.
func (s *session) reset() {
	if s.sess != nil {
		s.sess.Close()
		s.sess = nil
	}
}

// withSource runs fn on the worker's source session, and again on a new
// session while it fails with a transient error.
func (r *runner) withSource(ctx context.Context, s *session, what string, fn func(Session) error) error {
	return r.retry(ctx, what, s.reset, func() error {
		sess, err := s.get(ctx)
		if err != nil {
			return err
		}
		return fn(sess)
	})
}

// retry runs fn until it succeeds, fails with an error that is not
// transient, or ran attempts times; reset runs after every failure. A read
// timeout is retried once only: the database sent nothing for the whole
// timeout, which a query that needs longer to return its first row, such as
// an aggregate View, does every time, while it keeps running on the server.
func (r *runner) retry(ctx context.Context, what string, reset func(), fn func() error) error {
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
					"a query that needs longer to return its first row needs a larger "+r.o.TimeoutFlags)
			}
		}
		if attempt >= attempts || !r.transient(err) || ctx.Err() != nil {
			return err
		}
		log.Warn("table diff retries after a transient error",
			zap.String("what", what), zap.Int("attempt", attempt), zap.Error(externalsource.RedactError(err)))
		if sleep(ctx, min(time.Second<<(attempt-1), 15*time.Second)) != nil {
			return err
		}
	}
}

// transient reports whether a failed call may succeed on a new session: a
// source or TiDB call that failed for a reason other than a missing object,
// missing privileges or invalid SQL. A value that cannot be converted and
// keys out of order fail the same way every time.
func (r *runner) transient(err error) bool {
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
	if r.o.Source.Permanent(err) {
		return false
	}
	if r.o.Dialect != nil && (errors.ErrMySQLQueryError.Equal(err) || errors.ErrMySQLTxnError.Equal(err)) {
		// a target call: retry what the target says may succeed again
		return r.o.Dialect.IsRetryable(errors.Cause(err))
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
			defer s.reset()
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
		scan = ScanRows
	}
	switch scan {
	case ScanNone:
		return
	case ScanKeys:
		j.scan = t.keysOnly()
		j.result.KeysOnly = true
		ranges, rows, err := r.keySumChunks(ctx, s, j.scan)
		if err != nil {
			j.fail(err)
			return
		}
		if ranges != nil {
			// only the ranges whose sums differ are read key by key
			j.chunks = ranges
			j.result.SourceRows, j.result.TiDBRows = rows, rows
			j.result.KeySums, j.result.RangesRead = true, len(ranges)
			return
		}
	default:
		j.scan = t
		if r.o.Fingerprint != "" && r.o.Fingerprint != FingerprintOff && r.o.Rolling == 0 {
			ranges, rows, reason, err := r.fingerprintChunks(ctx, s, t)
			if err != nil {
				j.fail(err)
				return
			}
			if ranges != nil {
				// only the ranges whose fingerprints differ are read row by row
				j.chunks = ranges
				j.result.SourceRows, j.result.TiDBRows = rows, rows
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
	rolling := r.o.Rolling > 0 && scan == ScanRows
	if rolling {
		if bounds, texts, err = r.rollingBounds(j.scan, j.result.Source); err != nil {
			j.fail(err)
			return
		}
	}
	if r.o.ChunkRows > 0 && texts == nil {
		err := r.withSource(ctx, s, "split "+t.source, func(sess Session) error {
			var err error
			bounds, texts, err = j.scan.boundaryTexts(ctx, sess, r.o.ChunkRows)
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
	var target *externalsource.TargetTable
	err = r.retry(ctx, "load "+rule.TargetSchema+"."+rule.TargetTable, nil, func() error {
		var err error
		target, err = r.loader.Get(ctx, rule.TargetSchema, rule.TargetTable)
		return err
	})
	if err != nil {
		return nil, err
	}
	var described *Table
	err = r.withSource(ctx, s, "describe "+source, func(sess Session) error {
		var err error
		described, err = sess.Describe(ctx, source)
		return err
	})
	if err != nil {
		return nil, err
	}
	if described != nil {
		described.ExactNumbers = r.o.Mapping.ExactNumbersOr(described.ExactNumbers)
		for i := range described.Columns {
			if rule.LargeObject(described.Columns[i].Name) {
				described.Columns[i].LargeObject = true
			}
		}
	}
	if err := rule.ValidateTargetContext(ctx, target); err != nil {
		return nil, err
	}
	t, err := newTable(r.o.Source, source, rule, target, described)
	if err != nil {
		return nil, err
	}
	// Source times with a UTC offset compare as the wall clocks the applier
	// writes, in its time zone.
	if t.sourceConv.Location, err = time.LoadLocation(r.o.TimeZone); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "--time-zone "+r.o.TimeZone)
	}
	if err := t.bindFilters(r.o.Filters[source]); err != nil {
		return nil, err
	}
	if rg, ok := r.o.Ranges[source]; ok {
		if t.rng, t.rngCol, err = t.bound(rg); err != nil {
			return nil, err
		}
	}
	if r.o.Dialect != nil {
		if err := t.bindTarget(r.o.Dialect, target.Target, r.o.TimeZone); err != nil {
			return nil, err
		}
	}
	if err := uncompared(source, rule, t.uncompared, r.o.Mapping.SchemaDrift); err != nil {
		return nil, err
	}
	t.lobValues = r.o.LOBValues
	if described != nil && described.Structure != nil {
		t.structure = described.Structure(func(c string) (string, bool) {
			name, ignored := rule.TargetColumn(c)
			return name, !ignored
		}, externalsource.TargetUniqueKeys(target))
	}
	return t, nil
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
	log.Warn("table diff does not compare source columns that the target table lacks, as schema_drift is ignore-additive",
		zap.String("source", source), zap.String("columns", missing))
	return nil
}

// boundaries returns the leading key value of every rows-th source row in
// key order, without repeats. A target whose leading key does not sort by
// bytes, text of a collation such as utf8mb4_general_ci, is read as one
// chunk: TiDB would select a range of that key by its collation, which is
// not the range of bytes the source rows of the chunk hold.
func (t *table) boundaries(ctx context.Context, s Session, rows int) ([]types.Datum, error) {
	bounds, _, err := t.boundaryTexts(ctx, s, rows)
	return bounds, err
}

// boundaryTexts returns the boundaries with the source text of each.
func (t *table) boundaryTexts(ctx context.Context, s Session, rows int) ([]types.Datum, []string, error) {
	if t.unordered {
		return nil, nil, nil
	}
	if !sortsByBytes(t.cols[t.keys[0]].target) {
		return nil, nil, nil
	}
	vals, err := s.Split(ctx, t.src, rows)
	if err != nil {
		return nil, nil, err
	}
	lead := t.cols[t.keys[0]]
	var (
		bounds []types.Datum
		texts  []string
	)
	for _, v := range vals {
		d, err := lead.datum(t.sourceConv, v, true)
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
	return bounds, texts, nil
}

// compare merges one chunk of a table, again from its start when a read
// fails with a transient error.
func (r *runner) compare(ctx context.Context, s *session, j *job, c chunk) {
	defer r.chunksDone.Add(1)
	if j.done() {
		return
	}
	room := j.room(r.o.MaxDiffs)
	var (
		stats mergeStats
		diffs []*difference
	)
	err := r.withSource(ctx, s, "compare "+j.table.source, func(sess Session) error {
		var err error
		stats, diffs, err = r.compareChunk(ctx, sess, j.scan, c, room)
		return err
	})
	if err != nil {
		j.fail(err)
		return
	}
	if stats.stopped {
		// The source read was canceled halfway.
		s.reset()
	}
	j.add(diffs, stats, r.o.MaxDiffs)
}

// compareChunk reads both sides of a chunk concurrently and merges them,
// keeping up to room differences.
func (r *runner) compareChunk(ctx context.Context, sess Session, t *table, c chunk, room int,
) (mergeStats, []*difference, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg                 sync.WaitGroup
		sourceErr, tidbErr error
		sourceRows         = make(chan []types.Datum, 1024)
		tidbRows           = make(chan []types.Datum, 1024)
		cut, offsets       []int64
	)
	if t.cuts {
		cut, offsets = make([]int64, len(t.cols)), make([]int64, len(t.cols))
	}
	send := func(ch chan<- []types.Datum) func([]types.Datum) error {
		return func(row []types.Datum) error {
			select {
			case ch <- row:
				if ch == sourceRows {
					r.sourceRows.Add(1)
				} else {
					r.tidbRows.Add(1)
				}
				return nil
			case <-ctx.Done():
				return errors.WrapError(errors.ErrExternalSourceDiff, ctx.Err(), "compare "+t.source)
			}
		}
	}
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer close(sourceRows)
		sourceErr = t.readSource(ctx, sess, Query{Lo: c.lo, Hi: c.hi, Range: t.rng, Filters: t.sourceFilters()}, cut, offsets, send(sourceRows))
	}()
	go func() {
		defer wg.Done()
		defer close(tidbRows)
		tidbErr = t.readTiDBChunk(ctx, r.o.TiDB, c, send(tidbRows))
	}()
	// The error of a reader is set before its channel is closed.
	next := func(ch <-chan []types.Datum, errp *error) func() ([]types.Datum, error) {
		return func() ([]types.Datum, error) {
			if row, ok := <-ch; ok {
				return row, nil
			}
			return nil, *errp
		}
	}
	var diffs []*difference
	merge := t.merge
	if t.unordered {
		merge = t.mergeUnordered
	}
	stats, err := merge(next(sourceRows, &sourceErr), next(tidbRows, &tidbErr), func(d *difference) bool {
		if len(diffs) >= room {
			return false
		}
		diffs = append(diffs, d)
		return true
	})
	cancel()
	wg.Wait()
	stats.cut, stats.offsets = cut, offsets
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
	n := t.keyBatch()
	for start := 0; start < len(j.keys); start += n {
		keys := j.keys[start:min(start+n, len(j.keys))]
		var fresh []*difference
		err := r.withSource(ctx, s, "compare keys of "+t.source, func(sess Session) error {
			var err error
			fresh, err = t.reread(ctx, sess, r.o.TiDB, keys)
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
	for _, keys := range t.batches(diffs) {
		var fresh []*difference
		err := r.withSource(ctx, s, "recheck "+t.source, func(sess Session) error {
			var err error
			fresh, err = t.reread(ctx, sess, r.o.TiDB, keys)
			return err
		})
		if err != nil {
			return nil, err
		}
		remain = append(remain, fresh...)
	}
	return remain, nil
}

// repair writes the source rows of diffs into the target and deletes the
// target rows that the source does not have. Each batch is read again from
// both sides right before it is written, so a row gets the source value of
// that moment. The rows are compared again afterwards. A row that differs
// again while the source still holds what was written was overwritten, and
// is repaired again, up to repairRounds times; a row that changed in the
// source since, or that was equal when its batch was read, is still being
// replicated and counts as in flight. journal records every batch; the
// differences left are returned.
func (r *runner) repair(ctx context.Context, s *session, j *job, diffs []*difference, journal *repairLog,
) ([]*difference, error) {
	t, res := j.table, j.result
	for round := 1; round <= repairRounds && len(diffs) > 0; round++ {
		header := fmt.Sprintf("-- round %d\n", round)
		// the source rows written in this round, nil for deleted rows
		wrote := make(map[string][]types.Datum)
		for _, keys := range t.batches(diffs) {
			var fresh []*difference
			err := r.withSource(ctx, s, "repair "+t.source, func(sess Session) error {
				var err error
				fresh, err = t.reread(ctx, sess, r.o.TiDB, keys)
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
			if err := journal.batch(stmts.String()); err != nil {
				return nil, err
			}
			if err := r.retry(ctx, "repair "+t.source, nil, func() error { return t.write(ctx, r.o.TiDB, fresh) }); err != nil {
				return nil, err
			}
			if err := journal.committed(); err != nil {
				return nil, err
			}
			for _, d := range fresh {
				wrote[keyString(d.key)] = d.source
				if d.kind == extra {
					res.Deleted++
					r.deleted.Add(1)
				} else {
					res.Written++
					r.written.Add(1)
				}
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
		res.InFlight += moving
	}
	return diffs, nil
}

// overwritten returns the rows that differ after a repair round although
// the source still holds what was written: they were overwritten and are
// repaired again. The other rows changed in the source since, or were equal
// when their batch was read; they are counted as moving.
func overwritten(wrote map[string][]types.Datum, remain []*difference) ([]*difference, int, error) {
	var again []*difference
	moving := 0
	for _, d := range remain {
		w, ok := wrote[keyString(d.key)]
		same := false
		if ok {
			var err error
			if same, err = sameRow(w, d.source); err != nil {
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
	if r.o.Fix && len(diffs) > 0 {
		res.Repaired = true
		journal := &repairLog{
			path:   filepath.Join(r.o.OutputDir, repairLogName(j.table.schema, j.table.targetTable, r.start)),
			header: j.table.repairLogHeader(r.o.Tool, r.start, r.o.TimeZone),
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
		res.Remaining = len(diffs)
		sortDiffs(diffs)
	}
	path := filepath.Join(r.o.OutputDir, fixFileName(j.table.schema, j.table.targetTable))
	if len(diffs) == 0 {
		// A fix file of an earlier run is stale now.
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			res.Err = errors.WrapError(errors.ErrExternalSourceDiff, err, "remove "+path)
		}
		return
	}
	text, err := j.table.fixSQL(diffs, r.o.Tool, r.o.TimeZone)
	if err != nil {
		res.Err = err
		return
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
