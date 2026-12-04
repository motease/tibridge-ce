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

// Package watermark captures database tables without a change log: an
// initial snapshot, then the rows whose watermark column grew, read by
// plain queries, as the polling synchronizer jync does. The rows read are
// handed to the applier as committed transactions, the way the log-based
// sources hand theirs, so the target, the checkpoint, the conversion of the
// values and the comparison (sync-cmp) stay those of the other sources.
//
// A table is captured by one of the strategies of Resolve. A window reads
// the rows whose watermark is above the last one and at most the largest one
// read before the window, MAX(column); the next window starts from that
// largest value, less a safety lag for a time column, so that a transaction
// that commits after rows with later times is read again rather than lost.
// The applier writes every row as an upsert, so a row read twice converges,
// and the watermarks are saved only once the checkpoint covers the rows read
// up to them.
//
// The reads are kept to what the changes need, as the source serves the
// applications first: a window is a range of the index of the watermark
// column, and holds no NULL watermarks, which no index range holds; a table
// whose MAX did not move is asked only for its MAX, less and less often
// (MaxPollInterval), and a window is read again only within the safety lag;
// rows read again are not written again.
//
// Deletes leave nothing to read: the keys of a table of at most
// FullCompareMaxRows rows are read now and then (WholeReadInterval), and the
// keys that vanished since are deleted; the first such read after a restart
// compares with the keys of the target instead (jync syncDeletions). The
// deletes of larger tables, and the rows whose watermark stays NULL, are
// repaired by sync-cmp --fix.
package watermark

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"hash/fnv"
	"maps"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// Checkpoint positions: a snapshot position names the table it copies, and
// a stream position is the sequence of its transaction.
const (
	snapshotFile    = "wm-snapshot"
	streamFile      = "wm"
	snapshotV1      = snapshotFile + "/v1/"
	maxPositionFile = 255

	// snapshotViews is the position of a parallel snapshot of Views,
	// followed by the Views copied (parallelsnapshot.Encode).
	snapshotViews = snapshotFile + "/views:"
)

// ErrSnapshotComplete tells the pipeline supervisor that a snapshot-only
// source finished normally after its last checkpoint became durable.
var ErrSnapshotComplete = stderrors.New("watermark snapshot complete")

// SnapshotPosition is the checkpoint position of a new capture that takes a
// snapshot first.
func SnapshotPosition() externalsource.Position { return externalsource.Position{File: snapshotFile} }

// StreamPosition is the checkpoint position of a new capture without a
// snapshot.
func StreamPosition() externalsource.Position { return externalsource.Position{File: streamFile} }

// cacheMaxRows bounds the rows of one window that are remembered so that
// reading them again in the next window, within the safety lag, writes
// nothing.
const cacheMaxRows = 100000

const (
	relatedWakeSpacing  = 10 * time.Second
	relatedWakeCooldown = time.Minute
)

// Column is a source column.
type Column struct {
	Name string
	// Type is the source type, for messages.
	Type string
	Mark MarkType
}

// Table is a captured source table.
type Table struct {
	// Source is the name the rows carry, as the log-based source of the
	// database names them, which the mapping resolves.
	Source  string
	Columns []Column
	// Key are the columns that identify a row. RowKey tells that none do:
	// Key is externalsource.RowKeyColumn, which the target computes from the
	// whole row as it is written, and the snapshot copies the table alone.
	Key    []string
	RowKey bool
	// SnapshotKey orders the snapshot of a table keyed by row hash: a
	// snapshot that stopped resumes after the last of its values it wrote
	// (readRowKeyOrdered). Empty, the snapshot reads the table again.
	SnapshotKey []string
	// SnapshotKeyDefault tells a SnapshotKey taken from the key the mapping
	// rule named, not one set for the snapshot: a View keyed by row hash is
	// then read in one pass, unordered (OrderedRowKey), as ordering a View
	// computes all its rows, twice with the rows of no key value, before
	// the first comes.
	SnapshotKeyDefault bool
	// MarkIndex is an index that starts with the watermark column, which
	// the windows read: one plan serves windows of every size, and a plan
	// made for a large one, a full scan, must not serve the small ones.
	MarkIndex string
	// View is set for a View, whose MAX reads all of it when it joins,
	// filters or aggregates: its windows are open above (openWindow), a
	// range of the watermark column that reaches the index of a base table.
	// BaseIndex names that index as the dependencies of the View tell it.
	View      bool
	BaseIndex string
	// VerifyKey tells that no constraint of the source makes Key unique: a
	// snapshot, which reads the rows in the order of the key, fails on a
	// key value it read before (keyRepeats).
	VerifyKey bool
	// Version names the hidden version of the rows of a table the dialect
	// reads (MarkVersion), empty when it has none.
	Version string
	// impl is what the dialect keeps of the table.
	impl any
}

// Column returns the column of name, in any case, or nil.
func (t *Table) Column(name string) *Column {
	for i := range t.Columns {
		if strings.EqualFold(t.Columns[i].Name, name) {
			return &t.Columns[i]
		}
	}
	return nil
}

// Dialect reads one kind of source database.
type Dialect interface {
	// Describe resolves a mapping source; key, when not empty, names the
	// key columns instead of the primary key or unique index of the table.
	Describe(ctx context.Context, source string, key []string) (*Table, error)
	// Count returns the rows of a table, or limit+1 when it has more.
	Count(ctx context.Context, t *Table, limit int64) (int64, error)
	// Index returns an index of the table that starts with the column,
	// which MAX and the windows read instead of the table; empty when there
	// is none. Of a View, it is an index of a base table the View depends on
	// that starts with a column of that name, as BASE.INDEX, which the
	// windows reach when the View passes the column through.
	Index(ctx context.Context, t *Table, column string) (string, error)
	// Max returns the largest value of the watermark column as watermark
	// text, empty when the column holds no value.
	Max(ctx context.Context, t *Table, s Strategy) (string, error)
	// MaxAll is Max of several tables in one round trip: each MAX reads one
	// end of the index of its watermark column.
	MaxAll(ctx context.Context, tables []*Table, strategies []Strategy) ([]string, error)
	// OpenClock names the clock OpenSince gives the start of the oldest
	// open transaction in for a watermark column, the same for the columns
	// that compare alike; empty when the dialect cannot tell it.
	OpenClock(t *Table, s Strategy) string
	// OpenSince returns, for a time watermark, when the oldest transaction
	// still open on the server began, as watermark text in the clock of the
	// column: its rows carry no earlier watermark. Empty when none is open,
	// or when the dialect cannot tell.
	OpenSince(ctx context.Context, t *Table, s Strategy) (string, error)
	// MarkParam is the n-th parameter, from 1, as a value of the type of
	// the watermark column, and MarkDigits the fraction digits of a time
	// it keeps.
	MarkParam(t *Table, s Strategy, n int) string
	MarkDigits(t *Table, s Strategy) int
	// Quote quotes a column name.
	Quote(name string) string
	// KeyParam is the n-th parameter, from 1, as a value of the key column
	// column, whose text is the value of the target column (KeyArg), so that
	// the source compares it as one of its own values.
	KeyParam(t *Table, column string, n int) string
	// CountWhere counts the rows of a table that match where, with the
	// text parameters args.
	CountWhere(ctx context.Context, t *Table, where string, args []string) (int64, error)
	// DuplicateKeys counts the key values more than one row of a table
	// holds.
	DuplicateKeys(ctx context.Context, t *Table) (int64, error)
	// Read reads the columns of a table, all of them when columns is nil,
	// of the rows that match where, which is empty for all of them, with
	// the text parameters args, in no particular order. A where, which is a
	// window, reads MarkIndex, when the database takes a hint. With mark, fn
	// also gets the watermark text of each row, as Max writes it.
	Read(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args []string,
		fn func(cols []externalsource.Column, mark string) error) error
	// Classify classifies an error of the source, as its log-based source
	// does.
	Classify(err error) error
	Close() error
}

// versionDialect reads the hidden version of the rows (MarkVersion).
type versionDialect interface {
	// VersionExpr is the version of a row as a number that MarkParam
	// compares.
	VersionExpr(t *Table) string
}

// markColumn is the watermark column of a strategy in a condition: the
// expression of a hidden version, or the quoted column.
func markColumn(d Dialect, t *Table, s Strategy) string {
	if v, ok := d.(versionDialect); ok && s.Type == MarkVersion {
		return v.VersionExpr(t)
	}
	return d.Quote(s.Column)
}

// orderedDialect reads rows in key order. Snapshot recovery uses it so that
// the key saved after each durable batch is an exact cursor into the source.
type orderedDialect interface {
	ReadOrdered(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args, order []string,
		fn func(cols []externalsource.Column, mark string) error) error
}

type snapshotKeyValue struct {
	Value string `json:"v"`
	Raw   bool   `json:"r,omitempty"`
}

type snapshotProgress struct {
	table int
	key   []snapshotKeyValue
	// views are the Views a parallel snapshot copied (snapshotViews).
	views string
	// objects is the progress record of a parallel snapshot of tables
	// (snapshotObjects).
	objects string
	// out, when set, takes the batches of the snapshot of the table, each
	// with the progress up to its end, instead of a transaction of each
	// (snapshotApply).
	out func(rows []externalsource.RowChange, at snapshotProgress) error
}

// snapshotApply writes a batch of the snapshot of a table read up to at:
// through the out of progress when it has one, else as a transaction
// checkpointed at at.
func (r *runner) snapshotApply(ctx context.Context, progress *snapshotProgress, rows []externalsource.RowChange,
	at snapshotProgress,
) error {
	if len(rows) == 0 {
		return nil
	}
	if progress.out != nil {
		return progress.out(rows, at)
	}
	p := encodeSnapshotPosition(at, r.cfg.Tables)
	return r.apply(ctx, rows, &p)
}

// ChangeGate is implemented by a dialect that tells, without reading the
// tables, which of them may have changed: a table whose token did not move
// since a settled one is not asked for its MAX.
type ChangeGate interface {
	Changes(ctx context.Context, tables []*Table, strategies []Strategy) ([]GateToken, error)
}

// GateToken changes whenever its table may have changed. Settled tells that
// no write can be in flight under it: no transaction was open and the
// token is not recent, so that a later write moves it.
type GateToken struct {
	Value   string
	Settled bool
}

// MarkStore keeps the watermarks, by source table, next to the checkpoint.
type MarkStore interface {
	Load(ctx context.Context) (map[string]string, error)
	// Save stores watermarks; reset first removes those of every table.
	Save(ctx context.Context, marks map[string]string, reset bool) error
}

// TargetKeys reads the keys of the target rows of a table, which the first
// read of the keys of a table after a restart compares with, having no last
// read to compare with, as jync syncDeletions does. Keys are compared as
// canonical text: the values converted to the target columns, so that the
// texts of the source and of the target driver need not agree.
type TargetKeys interface {
	// Keys returns the keys of the target rows of a source table, whose
	// source key columns are key, by their canonical text, each with the
	// key columns a delete carries.
	Keys(ctx context.Context, source string, key []string) (map[string][]externalsource.Column, error)
	// Canonical returns the canonical text of the key columns of a source
	// row.
	Canonical(ctx context.Context, source string, key []externalsource.Column) (string, error)
}

// Captured is a table with its strategy.
type Captured struct {
	Table    *Table
	Strategy Strategy
	// Small marks a table of at most FullCompareMaxRows rows, whose deletes
	// a read of its keys finds.
	Small bool
	// SnapshotFrom and SnapshotTo, watermark texts, bound the rows of a
	// table with a watermark the snapshot copies, both included; empty is
	// open. The windows start from SnapshotTo, less the safety lag, unless
	// the watermark is earlier: the rows after it come from the windows.
	SnapshotFrom, SnapshotTo string
}

// Config configures a capture.
type Config struct {
	RowErrors *externalsource.RowErrors
	Dialect   Dialect
	Tables    []*Captured
	// Views, with Bindings, make a View pipeline (views.go): the snapshot
	// copies the Views, and Tables are their base tables, whose rows go to
	// the sink as changes; Bindings names by base table the columns a change
	// carries as they were before.
	Views    []*Captured
	Bindings map[string][]string
	// RelatedTables names, by source table, the other base tables of the
	// same Views. A changed hidden-version table schedules these sooner,
	// through one rate-limited queue, rather than waking every table.
	RelatedTables map[string][]string
	// VersionInterval is how often a table captured by its hidden row
	// version (MarkVersion) is read: each window scans the whole table.
	VersionInterval time.Duration
	// KeySweepInterval is how often a View pipeline reads the keys of the
	// base tables that no whole read covers, to find their deletes; 0
	// never.
	KeySweepInterval time.Duration
	// BindingStore, when set, keeps the bindings cache of a View pipeline
	// (bindings.go).
	BindingStore BindingStore
	// OnCache, when set, takes the cached rows of each base table of a View
	// pipeline whenever the cache is built, before any change of them goes
	// to the sink; the rows are not to be changed.
	OnCache func(table string, rows map[string][]externalsource.Column) error
	// DiskBindings uses disposable indexed disk state rebuilt from the durable
	// binding image/journal. OnCacheRows replaces the full-map callback.
	DiskBindings bool
	OnCacheRows  func(table string, rows BindingRows) error
	Marks        MarkStore
	// SnapshotOnly stops after the initial full copy and its final checkpoint
	// are durable. It does not start watermark polling.
	SnapshotOnly bool
	// PollInterval is how often a table that changes is asked for its MAX;
	// one that does not is asked less and less often, up to
	// MaxPollInterval. SafetyLag is how far a time watermark is moved back
	// after a window, and how long a window that does not move is read
	// again.
	PollInterval    time.Duration
	MaxPollInterval time.Duration
	SafetyLag       time.Duration
	// OpenTxnMaxWait bounds how long an open transaction holds the windows
	// of a time watermark back; one open longer is left to the safety lag.
	OpenTxnMaxWait time.Duration
	// WholeReadInterval is how often the tables of KindFull are read whole,
	// and the keys of the Small tables with a watermark are read to find
	// their deletes; 0 reads neither after the snapshot.
	WholeReadInterval time.Duration
	// ViewRefreshDuty paces expensive View windows by their elapsed time.
	// ViewRefreshMaxDelay caps the extra cooldown; zero duty disables it.
	ViewRefreshDuty     float64
	ViewRefreshMaxDelay time.Duration
	// TargetKeys, when set, finds the deletes made before a restart.
	TargetKeys TargetKeys
	// Handoff, when set, hands the capture over to a log-based one.
	Handoff *Handoff
	// BatchRows rows are applied as one transaction.
	BatchRows     int
	SnapshotPacer externalsource.SnapshotPacer
	// SnapshotParallel also bounds concurrent base binding and hash reads.
	// When it has more than one worker, it copies the Views
	// of a View pipeline in slices, in parallel, with a dialect that slices
	// them (Slicer).
	SnapshotParallel externalsource.SnapshotParallel
	// Prepare, when set, makes table i of Tables ready as its parallel
	// snapshot starts, and returns it described, with how it is captured:
	// Tables name their sources only until then, so that a table slow to
	// describe, count or check holds back no other. PlanDigest identifies
	// such tables, which a snapshot resumes only with.
	Prepare    func(ctx context.Context, i int) (*Captured, error)
	PlanDigest string
}

// OrderedRowKey reports whether the snapshot of a table keyed by row hash
// reads it in the order of its SnapshotKey, which it resumes after the
// last value it wrote: but a View whose SnapshotKey the mapping did not set.
func (t *Table) OrderedRowKey() bool {
	return t.RowKey && len(t.SnapshotKey) > 0 && !(t.View && t.SnapshotKeyDefault)
}

// ResumesTablesOf reports whether a checkpoint is of a new snapshot, or of a
// parallel snapshot of tables made ready as it copied them (Config.Prepare)
// whose tables digest identifies.
func ResumesTablesOf(p externalsource.Position, digest string) bool {
	if p.File == snapshotFile && p.Offset == 0 {
		return true
	}
	objects, ok := strings.CutPrefix(p.File, snapshotObjects)
	d, _, _ := strings.Cut(objects, ".")
	return ok && d == digest
}

// persisted is implemented by a sink that knows which checkpoint is durable:
// only what it covers may be saved as a watermark.
type persisted interface {
	Persisted() externalsource.Checkpoint
}

// pendingMark is the watermark of a table after the transaction of seq.
type pendingMark struct {
	seq    uint64
	source string
	mark   string
}

// cached is a row as last applied: the hash of its values.
type cached struct{ hash uint64 }

// state is the capture state of a table.
type state struct {
	*Captured
	// rows are the hashes of the rows of a table of KindFull by key, as the
	// last whole read applied them.
	rows map[string]cached
	// seen are the watermarks of the rows of the last window by key, which
	// the next window, reading its keys and watermarks first, does not read
	// whole again.
	seen map[string]string
	// keys are the keys of the rows of a Small table, with their key
	// columns, which delete them, once a read of them all set keysWhole.
	keys      map[string][]externalsource.Column
	keysWhole bool
	nextWhole time.Time
	// interval is the current poll interval of the table, nextPoll when it
	// is asked again.
	interval time.Duration
	// scanned is how long the last window of a hidden version took.
	scanned         time.Duration
	lastVersionScan time.Time
	nextPoll        time.Time
	// window is the last window read, since when it is read; windowRaw is
	// the MAX it was bounded from, and held tells that an open transaction
	// bounded it.
	windowLow, windowHigh, windowRaw string
	windowSince                      time.Time
	held                             bool
	// gate is the settled token of the change gate, which the table did
	// not move from while its MAX is not asked for.
	gate string
	// nextSweep is when a View pipeline reads the keys of the table again
	// to find its deletes.
	sweepPhase time.Duration
	nextSweep  time.Time
	// bindingsPrimed tells that the initial binding read also hashed the
	// rows of the first window, so no second read is needed.
	bindingsPrimed bool
}

type runner struct {
	// prepared tells the tables made ready (Config.Prepare).
	prepared []bool
	cfg      Config
	d        Dialect
	sink     externalsource.TxnSink
	durable  persisted
	tables   []*state
	seq      uint64
	// marks are the watermarks the next windows start from; saved are those
	// in the store.
	marks, saved map[string]string
	pending      []pendingMark
	// openSince tells whether the open transactions of the source bound
	// the windows; it turns off when the source cannot tell them.
	openSince  bool
	openWarned time.Time
	// opens caches OpenSince by clock for a poll round.
	opens map[string]string
	// gate is off once the dialect failed to tell the changes.
	gateOff bool
	// cache keeps the bindings of the base rows of a View pipeline by base
	// table and key (views.go); byName finds the state of a table.
	bindingDisk        *diskBindings
	pendingBindingDisk *diskBindingTable
	bindingWrites      []bindingWrite
	bindingWriteBytes  int
	cache              map[string]map[string][]externalsource.Column
	byName             map[string]*state
	// journalRows are the bindings the journal holds since the image, the
	// last of the transaction of journalSeq; pendingViews are the changes
	// the comparison of the bindings at the start made.
	journalRows  int
	journalSeq   uint64
	pendingViews []viewBatch
	// partitionedBindings allows compaction to rewrite only changed tables.
	partitionedBindings bool
	dirtyBindings       map[string]bool
	// handoff is what the tables still need before a log-based capture takes
	// over, once it took its position (Handoff).
	handoff *handoffProgress
	// wakeNext is the next slot of the single related-table wake queue.
	wakeNext time.Time
}

// Run copies the tables when start is a snapshot position, then polls them
// until ctx is done or an error occurs.
func Run(ctx context.Context, cfg Config, start externalsource.Checkpoint, sink externalsource.TxnSink) (err error) {
	defer func() {
		if !stderrors.Is(err, ErrSnapshotComplete) {
			err = cfg.Dialect.Classify(err)
		}
	}()
	durable, ok := sink.(persisted)
	if !ok {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the watermark sink cannot tell its durable checkpoint")
	}
	r := newRunner(cfg, sink, durable, start.CommitSeq)
	if cfg.DiskBindings && r.viewMode() {
		if cfg.OnCache != nil {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("disk View bindings require an iterator cache consumer")
		}
		r.bindingDisk, err = openDiskBindings()
		if err != nil {
			return err
		}
		defer func() {
			closeErr := r.bindingDisk.close()
			if err == nil {
				err = closeErr
			}
		}()
	}
	if err := r.checkHandoff(); err != nil {
		return err
	}
	if r.marks, err = cfg.Marks.Load(ctx); err != nil {
		return err
	}
	r.saved = maps.Clone(r.marks)
	if progress, snapshot, decodeErr := decodeSnapshotPosition(start.Position, cfg.Tables); decodeErr != nil {
		return decodeErr
	} else if snapshot {
		if err := r.snapshot(ctx, start, progress); err != nil {
			return err
		}
	} else if start.Position.File == streamFile {
		for _, t := range r.tables {
			if _, ok := r.marks[t.Table.Source]; ok || !marked(t.Strategy) {
				continue
			}
			if r.viewMode() {
				// A checkpoint of a pipeline that polled the Views themselves,
				// or of Views that read another base table now: the windows
				// have nowhere to start from, and the Views are copied again,
				// as a snapshot that starts anew does.
				log.Warn("watermark View capture has no watermark of a base table: it copies the Views again",
					zap.String("table", t.Table.Source))
				if err := r.snapshot(ctx, externalsource.Checkpoint{CommitSeq: start.CommitSeq}, snapshotProgress{}); err != nil {
					return err
				}
				if cfg.SnapshotOnly {
					return r.finishSnapshotOnly(ctx)
				}
				return r.poll(ctx)
			}
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
				"no watermark of " + t.Table.Source + "; delete the checkpoint and restart to take a new snapshot")
		}
		if r.viewMode() {
			if err := r.startBindings(ctx, start, false); err != nil {
				return err
			}
		}
	} else {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"checkpoint position %s was not written by the watermark source", start.Position))
	}
	if cfg.SnapshotOnly {
		return r.finishSnapshotOnly(ctx)
	}
	return r.poll(ctx)
}

func (r *runner) finishSnapshotOnly(ctx context.Context) error {
	deadline := time.Now().Add(flushWait)
	for r.durable.Persisted().CommitSeq < r.seq {
		if time.Now().After(deadline) {
			return errNotFlushed
		}
		if err := externalsource.Wait(ctx, 100*time.Millisecond); err != nil {
			return err
		}
	}
	log.Info("watermark snapshot only capture completed",
		zap.Uint64("commitSeq", r.seq), zap.Int("objects", len(r.cfg.Tables)))
	return ErrSnapshotComplete
}

func newRunner(cfg Config, sink externalsource.TxnSink, durable persisted, seq uint64) *runner {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 2 * time.Second
	}
	cfg.MaxPollInterval = max(cfg.MaxPollInterval, cfg.PollInterval)
	if cfg.BatchRows <= 0 {
		cfg.BatchRows = 1000
	}
	r := &runner{
		cfg: cfg, d: cfg.Dialect, sink: sink, durable: durable, seq: seq,
		marks: map[string]string{}, saved: map[string]string{}, openSince: true,
	}
	now := time.Now()
	for _, c := range cfg.Tables {
		t := &state{
			Captured: c, rows: map[string]cached{}, interval: cfg.PollInterval, nextWhole: now,
			nextSweep: now.Add(cfg.KeySweepInterval),
		}
		if c.Small {
			// the keys the windows read before a read of all of them
			t.keys = map[string][]externalsource.Column{}
		}
		r.tables = append(r.tables, t)
	}
	r.byName = make(map[string]*state, len(r.tables))
	for _, t := range r.tables {
		r.byName[t.Table.Source] = t
	}
	r.prepared = make([]bool, len(r.tables))
	return r
}

func marked(s Strategy) bool { return s.Kind == KindTimestamp || s.Kind == KindIdentity }

// viewMaxBudget bounds reading the largest watermark of a View, which reads
// all of a View that joins, filters or aggregates.
var viewMaxBudget = 30 * time.Second

// clockDialect reads the clock of the source as the watermark text of a time
// column of a table.
type clockDialect interface {
	Clock(ctx context.Context, t *Table, s Strategy) (string, error)
}

// viewMax returns the largest watermark of a table (Dialect.Max). A View
// with a time watermark that gives none within viewMaxBudget gets the clock
// of the source instead: the rows written from then on hold later times.
func viewMax(ctx context.Context, d Dialect, t *Table, s Strategy) (string, error) {
	clock, ok := d.(clockDialect)
	if !t.View || !ok || s.Type != MarkTime {
		return d.Max(ctx, t, s)
	}
	maxCtx, cancel := context.WithTimeout(ctx, viewMaxBudget)
	defer cancel()
	high, err := d.Max(maxCtx, t, s)
	if err == nil || ctx.Err() != nil || maxCtx.Err() == nil {
		return high, err
	}
	log.Warn("watermark capture takes the clock of the source for the largest watermark of a View it could not read "+
		"in time: rows the View holds with later times, or written with a clock behind it, are not read again",
		zap.String("view", t.Source), zap.String("column", s.Column), zap.Duration("budget", viewMaxBudget))
	return clock.Clock(ctx, t, s)
}

// CurrentMarks returns where the windows of a capture without a snapshot
// start: the largest watermark of every table, less the safety lag.
func CurrentMarks(ctx context.Context, d Dialect, tables []*Captured, lag time.Duration) (map[string]string, error) {
	return currentMarks(ctx, d, tables, lag, false)
}

// currentMarks is CurrentMarks; withoutViews leaves the Views out, which a
// snapshot-only capture does not poll.
func currentMarks(ctx context.Context, d Dialect, tables []*Captured, lag time.Duration, withoutViews bool,
) (map[string]string, error) {
	marks := make(map[string]string, len(tables))
	for _, c := range tables {
		if !marked(c.Strategy) {
			continue
		}
		if withoutViews && c.Table.View {
			log.Info("watermark snapshot only capture does not read the largest watermark of a View: "+
				"a capture that goes on from this snapshot takes a new one of it", zap.String("view", c.Table.Source))
			continue
		}
		high, err := viewMax(ctx, d, c.Table, c.Strategy)
		if err != nil {
			return nil, d.Classify(err)
		}
		if high, _, err = boundByOpen(ctx, d, c.Table, c.Strategy, high, 0); err != nil {
			log.Warn("watermark capture cannot see the open transactions of the source; "+
				"a transaction that commits later than the safety lag after it wrote can be missed",
				zap.String("table", c.Table.Source), zap.Error(err))
		}
		if marks[c.Table.Source], err = rewind(c.Strategy.Type, high, lag, d.MarkDigits(c.Table, c.Strategy)); err != nil {
			return nil, err
		}
	}
	return marks, nil
}

// ResolveIndex sets the index that serves the watermark column of a table
// (Table.MarkIndex), or of a View the base index its dependencies tell
// (Table.BaseIndex). A source that cannot tell the dependencies of a View
// leaves BaseIndex empty: it is a diagnosis, not needed to read the View.
func ResolveIndex(ctx context.Context, d Dialect, t *Table, column string) error {
	index, err := d.Index(ctx, t, column)
	if t.View {
		if err != nil {
			log.Warn("watermark capture cannot read the dependencies of a View", zap.String("view", t.Source), zap.Error(err))
		}
		t.BaseIndex = index
		return nil
	}
	t.MarkIndex = index
	return err
}

// Marked reports whether a strategy follows a watermark column.
func Marked(s Strategy) bool { return marked(s) }

// ChangedKeys passes to fn the keys and the watermarks of the rows of a
// table whose watermark is at least from, read from the index of the
// watermark column; of every row when from is empty.
func ChangedKeys(ctx context.Context, d Dialect, c *Captured, from string,
	fn func(key []externalsource.Column, mark string) error,
) error {
	tbl, s := c.Table, c.Strategy
	where, args := "", []string(nil)
	if from != "" {
		where, args = markColumn(d, tbl, s)+" >= "+d.MarkParam(tbl, s, 1), []string{from}
	}
	err := d.Read(ctx, tbl, tbl.Key, &s, where, args, func(cols []externalsource.Column, mark string) error {
		_, key, err := keyOf(tbl, cols)
		if err != nil {
			return err
		}
		return fn(key, mark)
	})
	return d.Classify(err)
}

// Rewind moves a time watermark back by lag; other watermarks stay.
func Rewind(d Dialect, c *Captured, mark string, lag time.Duration) (string, error) {
	return rewind(c.Strategy.Type, mark, lag, d.MarkDigits(c.Table, c.Strategy))
}

// Later returns the later of two watermarks of a table; empty is the
// earliest.
func Later(c *Captured, a, b string) (string, error) {
	after, err := markAfter(c.Strategy.Type, b, a)
	if after {
		return b, err
	}
	return a, err
}

// BoundByOpen bounds a watermark of a table by the oldest transaction open
// on the source, as the capture does.
func BoundByOpen(ctx context.Context, d Dialect, c *Captured, high string) (string, error) {
	high, _, err := boundByOpen(ctx, d, c.Table, c.Strategy, high, 0)
	return high, err
}

// snapshot copies the tables from the one of index from, each in one read.
// A new snapshot first saves the watermarks the windows start from, taken
// before any row is read, so that the rows changed while it copies are read
// again; a restarted one keeps them and copies again the table it was
// copying.
func (r *runner) snapshot(ctx context.Context, start externalsource.Checkpoint, progress snapshotProgress) error {
	from := progress.table
	// A new snapshot copies its tables in parallel when it can, and one
	// resumes as it started. Each table takes its watermark then, as it
	// starts (tablePlanner), so that a slow MAX holds back no other table.
	parallel := !r.viewMode() && (progress.objects != "" || from == 0 && len(progress.key) == 0 && r.parallelTables())
	missing := false
	for _, t := range r.tables {
		if _, ok := r.marks[t.Table.Source]; !ok && marked(t.Strategy) {
			missing = true
		}
	}
	if !parallel && r.cfg.Prepare != nil {
		if err := r.prepareRest(ctx); err != nil {
			return err
		}
		missing = false
		for _, t := range r.tables {
			if _, ok := r.marks[t.Table.Source]; !ok && marked(t.Strategy) {
				missing = true
			}
		}
	}
	if missing && !parallel {
		current, err := currentMarks(ctx, r.d, r.cfg.Tables, r.cfg.SafetyLag, r.cfg.SnapshotOnly)
		if err != nil {
			return err
		}
		if !r.viewMode() {
			if err := r.startAtSnapshotEnd(current); err != nil {
				return err
			}
		}
		for source, mark := range current {
			if _, ok := r.marks[source]; !ok {
				r.marks[source] = mark
			}
		}
		if err := r.cfg.Marks.Save(ctx, r.marks, false); err != nil {
			return err
		}
		r.saved = maps.Clone(r.marks)
	}
	began := time.Now()
	var total int64
	if r.viewMode() {
		// The bindings and the Views are read after the windows' start, so
		// that the windows read the base rows that changed meanwhile again;
		// a snapshot that resumes compares the bindings of the Views it
		// copied before.
		if err := r.startBindings(ctx, start, from == 0 && !viewsCopied(progress.views)); err != nil {
			return err
		}
		n, err := r.copyViews(ctx, progress)
		if err != nil {
			return err
		}
		total = n
	} else if progress.objects == "" && len(progress.key) > 0 && from < len(r.tables) {
		log.Info("watermark snapshot resumes within a table", zap.Int("tableIndex", from),
			zap.Int("tables", len(r.tables)), zap.String("table", r.tables[from].Table.Source))
	} else if progress.objects == "" && from > 0 && len(r.tables) > 0 {
		log.Info("watermark snapshot resumes", zap.Int("tablesCopied", from), zap.Int("tables", len(r.tables)),
			zap.String("table", r.tables[min(from, len(r.tables)-1)].Table.Source))
	}
	if parallel {
		n, err := r.copyTablesParallel(ctx, progress)
		if err != nil {
			return err
		}
		total = n
	}
	for i := from; i < len(r.tables) && !r.viewMode() && !parallel; i++ {
		t := r.tables[i]
		if i > from {
			if err := r.cfg.SnapshotPacer.BetweenObjects(ctx); err != nil {
				return err
			}
		}
		cursor := []snapshotKeyValue(nil)
		if i == from {
			cursor = progress.key
		}
		n, err := r.readWhole(ctx, t, &snapshotProgress{table: i, key: cursor})
		if err != nil {
			return err
		}
		total += n
		// The snapshot was a whole read.
		t.nextWhole = time.Now().Add(r.cfg.WholeReadInterval)
		log.Info("watermark snapshot copied a table", zap.String("table", t.Table.Source),
			zap.Stringer("strategy", t.Strategy), zap.Int64("rows", n))
	}
	r.seq++
	// The end of the snapshot, which the windows start after.
	if _, err := r.sink.Apply(ctx, &externalsource.Txn{CommitSeq: r.seq, Position: r.position()}); err != nil {
		return err
	}
	log.Info("watermark snapshot finished", zap.Int("tables", len(r.tables)), zap.Int64("rows", total),
		zap.Duration("duration", time.Since(began).Round(time.Second)))
	return nil
}

func snapshotPlan(tables []*Captured) string {
	return plan(tables, true)
}

// plan hashes the order, keys and ranges of the tables of a snapshot; a
// snapshot that started before tables keyed by row hash had snapshot keys
// has the plan without them.
func plan(tables []*Captured, snapshotKeys bool) string {
	h := sha256.New()
	for _, captured := range tables {
		t := captured.Table
		_, _ = fmt.Fprintf(h, "%s\x00%s\x00%s\x00%s", t.Source,
			strings.Join(t.Key, "\x00"), captured.SnapshotFrom, captured.SnapshotTo)
		if snapshotKeys && len(t.SnapshotKey) > 0 {
			_, _ = fmt.Fprintf(h, "\x00snapshot key\x00%s", strings.Join(t.SnapshotKey, "\x00"))
		}
		h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}

// cursorKey returns the columns the snapshot cursor of a table holds.
func cursorKey(t *Table) []string {
	if t.RowKey {
		return t.SnapshotKey
	}
	return t.Key
}

func encodeSnapshotPosition(progress snapshotProgress, tables []*Captured) externalsource.Position {
	file := snapshotV1 + snapshotPlan(tables) + "/"
	if len(progress.key) > 0 && !(progress.table < len(tables) && len(cursorKey(tables[progress.table].Table)) == 0) {
		data, err := json.Marshal(progress.key)
		if err != nil {
			panic(err) // snapshotKeyValue contains only strings and booleans
		}
		candidate := file + base64.RawURLEncoding.EncodeToString(data)
		if len(candidate) <= maxPositionFile {
			file = candidate
		}
	}
	return externalsource.Position{File: file, Offset: uint64(progress.table)}
}

func decodeSnapshotPosition(position externalsource.Position, tables []*Captured) (snapshotProgress, bool, error) {
	if position.File == snapshotFile {
		if position.Offset > uint64(len(tables)) {
			return snapshotProgress{}, true, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
				fmt.Sprintf("snapshot table index %d exceeds %d tables", position.Offset, len(tables)))
		}
		return snapshotProgress{table: int(position.Offset)}, true, nil
	}
	if views, ok := strings.CutPrefix(position.File, snapshotViews); ok {
		return snapshotProgress{table: int(position.Offset), views: views}, true, nil
	}
	if objects, ok := strings.CutPrefix(position.File, snapshotObjects); ok {
		return snapshotProgress{table: int(position.Offset), objects: objects}, true, nil
	}
	rest, ok := strings.CutPrefix(position.File, snapshotV1)
	if !ok {
		return snapshotProgress{}, false, nil
	}
	planned, encoded, ok := strings.Cut(rest, "/")
	legacy := ok && planned != "" && planned != snapshotPlan(tables) && planned == plan(tables, false)
	if !ok || planned == "" || planned != snapshotPlan(tables) && !legacy || position.Offset >= uint64(len(tables)) {
		return snapshotProgress{}, true, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
			"watermark snapshot plan changed; restore the original object order, keys and range, or restart the full snapshot")
	}
	progress := snapshotProgress{table: int(position.Offset)}
	if encoded == "" || legacy && tables[progress.table].Table.RowKey {
		// a snapshot that started without the snapshot key of a table
		// keyed by row hash reads it again
		return progress, true, nil
	}
	data, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || json.Unmarshal(data, &progress.key) != nil || len(progress.key) != len(cursorKey(tables[progress.table].Table)) {
		return snapshotProgress{}, true, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
			"invalid watermark snapshot key cursor")
	}
	return progress, true, nil
}

func (r *runner) position() externalsource.Position {
	return externalsource.Position{File: streamFile, Offset: r.seq}
}

// poll reads the tables that are due, every PollInterval, until ctx is
// done.
func (r *runner) poll(ctx context.Context) error {
	for _, t := range r.tables {
		fields := []zap.Field{
			zap.String("table", t.Table.Source), zap.Stringer("strategy", t.Strategy),
			zap.String("reason", t.Strategy.Reason), zap.String("watermark", r.marks[t.Table.Source]),
		}
		if t.Strategy.Kind == KindIdentity || t.Strategy.Kind == KindNone {
			log.Warn("watermark capture cannot see every change of a table", fields...)
		} else {
			log.Info("watermark capture polls a table", fields...)
		}
	}
	log.Info("watermark polling started", zap.Int("tables", len(r.tables)),
		zap.Duration("pollInterval", r.cfg.PollInterval), zap.Duration("safetyLag", r.cfg.SafetyLag))
	if err := r.applyPendingViews(ctx); err != nil {
		return err
	}
	r.staggerPeriodicReads(time.Now())
	if r.cfg.Handoff != nil && r.cfg.Handoff.Polling != nil {
		// Row hash tables may be repaired as soon as the log takes its
		// position. Their last snapshot batches must already be durable.
		if err := r.drainHandoff(ctx); err != nil {
			return err
		}
		r.cfg.Handoff.Polling()
	}
	for {
		if err := r.saveMarks(ctx); err != nil {
			return err
		}
		if err := r.stepHandoff(ctx, time.Now()); err != nil {
			return err
		}
		if err := r.compactBindings(ctx); err != nil {
			return err
		}
		applied := r.seq
		if err := r.round(ctx, time.Now()); err != nil {
			return err
		}
		if r.seq == applied {
			// The checkpoint moves while nothing changes, and covers the
			// watermarks of the windows that read nothing.
			r.seq++
			if _, err := r.sink.Apply(ctx, &externalsource.Txn{CommitSeq: r.seq, Position: r.position()}); err != nil {
				return err
			}
		}
		if err := externalsource.Wait(ctx, r.cfg.PollInterval); err != nil {
			return nil
		}
	}
}

// staggerPeriodicReads spreads full-table hidden-version scans and View key
// sweeps over their period. Their phases are derived from the sorted source
// names, so a restart keeps the schedule stable and does not make every base
// table read at once again.
func (r *runner) staggerPeriodicReads(now time.Time) {
	var versions, sweeps []*state
	for _, t := range r.tables {
		if t.Strategy.Type == MarkVersion && r.cfg.VersionInterval > 0 {
			versions = append(versions, t)
		}
		if r.sweeps(t) && r.cfg.KeySweepInterval > 0 {
			sweeps = append(sweeps, t)
		}
	}
	staggerStates(versions, r.cfg.VersionInterval, now, func(t *state, _ time.Duration, next time.Time) {
		t.nextPoll = next
	})
	staggerStates(sweeps, r.cfg.KeySweepInterval, now, func(t *state, phase time.Duration, next time.Time) {
		t.sweepPhase, t.nextSweep = phase, next
	})
}

func staggerStates(states []*state, period time.Duration, now time.Time,
	set func(*state, time.Duration, time.Time),
) {
	if period <= 0 || len(states) == 0 {
		return
	}
	sort.Slice(states, func(i, j int) bool {
		return states[i].Table.Source < states[j].Table.Source
	})
	for i, t := range states {
		phase := time.Duration(int64(period) * int64(i) / int64(len(states)))
		set(t, phase, nextPeriodic(now, period, phase))
	}
}

func nextPeriodic(now time.Time, period, phase time.Duration) time.Time {
	next := now.Truncate(period).Add(phase)
	if !next.After(now) {
		next = next.Add(period)
	}
	return next
}

// round reads what is due at now: the tables whose change gate did not
// settle are asked for their MAX at once, then their windows are read, then
// the whole reads that are due.
func (r *runner) round(ctx context.Context, now time.Time) error {
	r.opens = map[string]string{}
	var due, views []*state
	for _, t := range r.tables {
		if !marked(t.Strategy) || now.Before(t.nextPoll) {
			continue
		}
		if t.Table.View {
			// The writes of its base tables change a View: no gate tells
			// them, and its MAX would read all of it.
			views = append(views, t)
			continue
		}
		due = append(due, t)
	}
	for _, t := range views {
		started := time.Now()
		moved, err := r.openWindow(ctx, t, now)
		if err != nil {
			return err
		}
		r.backOff(t, now, moved)
		finished := time.Now()
		r.paceView(t, finished, finished.Sub(started))
	}
	tokens, err := r.gate(ctx, due)
	if err != nil {
		return err
	}
	var (
		asked      []*state
		tables     []*Table
		strategies []Strategy
	)
	for i, t := range due {
		if tokens != nil && tokens[i].Value != "" && tokens[i].Value == t.gate && r.settled(t, now) {
			// nothing changed the table since its settled window
			r.backOff(t, now, false)
			continue
		}
		asked = append(asked, t)
		tables, strategies = append(tables, t.Table), append(strategies, t.Strategy)
	}
	var highs []string
	if len(tables) > 0 {
		if highs, err = r.d.MaxAll(ctx, tables, strategies); err != nil {
			return err
		}
	}
	for i, t := range asked {
		started := time.Now()
		seq := r.seq
		moved, err := r.window(ctx, t, now, highs[i])
		if err != nil {
			return err
		}
		if t.Strategy.Type == MarkVersion {
			t.scanned = time.Since(started)
			t.lastVersionScan = now
		}
		r.backOff(t, now, moved)
		if t.Strategy.Type == MarkVersion && r.seq != seq {
			r.wakeRelated(t, now)
		}
	}
	if tokens != nil {
		// A token settles once the window read after it was not held back:
		// a write after the token moves it.
		for i, t := range due {
			if tokens[i].Settled && !t.held {
				t.gate = tokens[i].Value
			} else {
				t.gate = ""
			}
		}
	}
	for _, t := range r.tables {
		if r.sweeps(t) && (r.handoffWantsSweep(t.Table.Source) || r.cfg.KeySweepInterval > 0 && !now.Before(t.nextSweep)) {
			if r.cfg.KeySweepInterval > 0 {
				t.nextSweep = nextPeriodic(now, r.cfg.KeySweepInterval, t.sweepPhase)
			}
			seq := r.seq
			if err := r.sweepDeletes(ctx, t); err != nil {
				return err
			}
			r.coverSweep(t.Table.Source)
			if r.seq != seq {
				r.wakeRelated(t, now)
			}
		}
		if !r.handoffWantsWhole(t.Table.Source) && (r.cfg.WholeReadInterval <= 0 || now.Before(t.nextWhole)) {
			continue
		}
		t.nextWhole = now.Add(r.cfg.WholeReadInterval)
		switch {
		case t.Strategy.Kind == KindFull:
			if _, err := r.readWhole(ctx, t, nil); err != nil {
				return err
			}
			r.coverWhole(t.Table.Source)
		case marked(t.Strategy) && t.Small:
			if err := r.readKeys(ctx, t); err != nil {
				return err
			}
			if t.keysWhole {
				// not before the targets held every row handed to the sink
				r.coverWhole(t.Table.Source)
			}
		}
	}
	return nil
}

// wakeRelated accelerates the other hidden-version base tables of Views that
// read changed. One global slot every relatedWakeSpacing keeps the scans
// single-file; an already earlier scan is left alone, and a recently scanned
// table keeps a cooldown before it can be accelerated again.
func (r *runner) wakeRelated(changed *state, now time.Time) {
	related := append([]string(nil), r.cfg.RelatedTables[changed.Table.Source]...)
	sort.Strings(related)
	for _, source := range related {
		t := r.byName[source]
		if t == nil || t == changed || t.Strategy.Type != MarkVersion {
			continue
		}
		slot := maxTime(now, r.wakeNext).Add(relatedWakeSpacing)
		if earliest := t.lastVersionScan.Add(relatedWakeCooldown); earliest.After(slot) {
			slot = earliest
		}
		if !t.nextPoll.IsZero() && !slot.Before(t.nextPoll) {
			continue
		}
		t.nextPoll = slot
		r.wakeNext = slot
	}
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// settled reports whether the last window of a table needs no further
// read: it was read again for the safety lag, and no open transaction held
// it back.
func (r *runner) settled(t *state, now time.Time) bool {
	return !t.held && t.windowLow == r.marks[t.Table.Source] && now.Sub(t.windowSince) > r.cfg.SafetyLag
}

func (r *runner) backOff(t *state, now time.Time, moved bool) {
	if moved {
		t.interval = r.cfg.PollInterval
	} else {
		t.interval = min(2*t.interval, r.cfg.MaxPollInterval)
	}
	t.nextPoll = now.Add(t.interval)
	if t.Strategy.Type == MarkVersion {
		// every window of a hidden version scans the whole table: it is read
		// every VersionInterval, and at most a tenth of the time
		t.nextPoll = now.Add(max(t.interval, r.cfg.VersionInterval, 10*t.scanned))
	}
}

// paceView limits repeated source work without changing the View query or
// filtering rows out of aggregate inputs. Fast indexed windows keep the
// configured polling interval; expensive windows wait after finishing.
func (r *runner) paceView(t *state, finished time.Time, elapsed time.Duration) {
	duty := r.cfg.ViewRefreshDuty
	if duty <= 0 || duty >= 1 || elapsed <= 0 {
		return
	}
	limit := r.cfg.ViewRefreshMaxDelay
	if limit <= 0 {
		limit = 30 * time.Second
	}
	wait := time.Duration(min(float64(limit), float64(elapsed)*(1-duty)/duty))
	if next := finished.Add(wait); next.After(t.nextPoll) {
		t.nextPoll = next
	}
}

// gate returns the tokens of the change gate of the dialect, nil without
// one; it turns the gate off when the source cannot tell the changes.
func (r *runner) gate(ctx context.Context, due []*state) ([]GateToken, error) {
	g, ok := r.d.(ChangeGate)
	if !ok || r.gateOff || len(due) == 0 {
		return nil, nil
	}
	tables := make([]*Table, len(due))
	strategies := make([]Strategy, len(due))
	for i, t := range due {
		tables[i], strategies[i] = t.Table, t.Strategy
	}
	tokens, err := g.Changes(ctx, tables, strategies)
	if err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		r.gateOff = true
		log.Warn("watermark capture cannot tell the changed tables without asking each for its MAX; "+
			"it asks every table", zap.Error(err))
		return nil, nil
	}
	return tokens, nil
}

// openSinceOf returns OpenSince of a table, asked once a round by clock.
func (r *runner) openSinceOf(ctx context.Context, t *Table, s Strategy) (string, error) {
	clock := r.d.OpenClock(t, s)
	if clock == "" {
		return "", nil
	}
	if since, ok := r.opens[clock]; ok {
		return since, nil
	}
	since, err := r.d.OpenSince(ctx, t, s)
	if err != nil {
		return "", err
	}
	r.opens[clock] = since
	return since, nil
}

// window reads the rows whose watermark is above the last one and at most
// the largest one, and reports whether the largest one moved since the last
// window. A window that did not move is read again only within the safety
// lag, for the transactions that commit late.
func (r *runner) window(ctx context.Context, t *state, now time.Time, raw string) (bool, error) {
	tbl, s := t.Table, t.Strategy
	// a window of a hidden version the hand-over reads open above
	// (handoffDue.open)
	open := s.Type == MarkVersion && r.handoffWantsOpen(tbl.Source)
	if raw == "" {
		// An empty column settles as a window does: a row that fills it
		// moves its MAX.
		if low := r.marks[tbl.Source]; t.windowLow != low || t.windowHigh != "" || t.windowSince.IsZero() {
			t.windowLow, t.windowHigh, t.windowSince = low, "", now
		}
		t.windowRaw, t.held = "", false
		r.coverEmpty(tbl.Source)
		return false, nil
	}
	moved := raw != t.windowRaw
	if !moved && !open && r.settled(t, now) {
		// read again for the lag already, and nothing open held it back
		r.coverWindow(tbl.Source, t.windowHigh)
		return false, nil
	}
	high := r.boundOpen(ctx, tbl, s, raw)
	t.held = high != raw
	t.windowRaw = raw
	low := r.marks[tbl.Source]
	if low == t.windowLow && high == t.windowHigh {
		if !open && now.Sub(t.windowSince) > r.cfg.SafetyLag {
			r.coverWindow(tbl.Source, high)
			return false, nil
		}
	} else {
		t.windowLow, t.windowHigh, t.windowSince = low, high, now
	}
	// A number watermark, kept as the largest read, has no window above it
	// until a row passes it; the window above settles all the same.
	after, err := markAfter(s.Type, high, low)
	if err != nil || !after && !open {
		if err == nil {
			// the windows before read every row up to low
			r.coverWindow(tbl.Source, low)
		}
		return moved, err
	}
	if !after {
		// the window open above starts where the windows are
		high = low
	}
	col := markColumn(r.d, tbl, s)
	where := col + " <= " + r.d.MarkParam(tbl, s, 1)
	args := []string{high}
	if low != "" {
		where = col + " > " + r.d.MarkParam(tbl, s, 1) + " AND " + col + " <= " + r.d.MarkParam(tbl, s, 2)
		args = []string{low, high}
	}
	if open {
		where, args = "", nil
		if low != "" {
			where, args = col+" > "+r.d.MarkParam(tbl, s, 1), []string{low}
		}
	}
	seen := make(map[string]string)
	if len(t.seen) == 0 || s.Type == MarkVersion {
		// Nothing of the window is known, as after a start: it is read
		// whole. A hidden version is read without a lag: no row of its
		// window was read before, and the window is one scan of the table.
		if err := r.readWindow(ctx, t, where, args, nil, seen, nil); err != nil {
			return moved, err
		}
	} else {
		// The keys and watermarks of the window first, from the index of the
		// watermark column and without large values; then the rows from the
		// lowest watermark that changed, which are mostly the newest ones,
		// and none when the window holds nothing new: a window is read again
		// within the safety lag, and most of its rows are those read before.
		var (
			lowest string
			probed int
		)
		err := r.d.Read(ctx, tbl, tbl.Key, &s, where, args, func(cols []externalsource.Column, mark string) error {
			probed++
			key, _, err := keyOf(tbl, cols)
			if err != nil && !r.quarantinableNull(tbl, cols) {
				return err
			}
			// NULL identities must force a full payload read in this window.
			if last, ok := t.seen[key]; err == nil && ok && last == mark {
				if len(seen) < cacheMaxRows {
					seen[key] = mark
				}
				return nil
			}
			if before, err := markAfter(s.Type, lowest, mark); err != nil {
				return err
			} else if lowest == "" || before {
				lowest = mark
			}
			return nil
		})
		if err != nil {
			return moved, err
		}
		if lowest != "" {
			where = col + " >= " + r.d.MarkParam(tbl, s, 1) + " AND " + col + " <= " + r.d.MarkParam(tbl, s, 2)
			if err := r.readWindow(ctx, t, where, []string{lowest, high}, t.seen, seen, nil); err != nil {
				return moved, err
			}
		}
		if probed > cacheMaxRows {
			seen = nil
		}
	}
	if s.Type == MarkVersion {
		seen = nil
	}
	t.seen = seen
	mark, err := rewind(s.Type, high, r.cfg.SafetyLag, r.d.MarkDigits(tbl, s))
	if err != nil {
		return moved, err
	}
	r.marks[tbl.Source] = mark
	r.pending = append(r.pending, pendingMark{seq: r.seq, source: tbl.Source, mark: mark})
	r.coverWindow(tbl.Source, high)
	if open {
		r.coverOpen(tbl.Source)
	}
	return moved, nil
}

// boundOpen bounds the largest watermark of a table by the oldest
// transaction open on the source, whose rows commit later with earlier
// watermarks, unless it is open longer than --wm-open-txn-max-wait.
func (r *runner) boundOpen(ctx context.Context, tbl *Table, s Strategy, raw string) string {
	if !r.openSince || s.Type != MarkTime {
		return raw
	}
	since, err := r.openSinceOf(ctx, tbl, s)
	high, held := raw, ""
	if err == nil {
		high, held, err = bound(raw, since, r.cfg.OpenTxnMaxWait, r.d.MarkDigits(tbl, s))
	}
	if err != nil {
		r.openSince = false
		log.Warn("watermark capture cannot see the open transactions of the source; "+
			"a transaction that commits later than the safety lag after it wrote can be missed",
			zap.String("table", tbl.Source), zap.Error(err))
		return raw
	}
	if held != "" && time.Since(r.openWarned) > time.Minute {
		r.openWarned = time.Now()
		log.Warn("watermark capture leaves an open transaction to the safety lag: it is open longer than "+
			"--wm-open-txn-max-wait, and holding the windows back for it would stall the capture",
			zap.String("table", tbl.Source), zap.String("openSince", held))
	}
	return high
}

// openWindow reads the rows of a View whose watermark is above the last
// one, without asking for the largest watermark first: MAX of a View that
// joins, filters or aggregates reads all of it, while a range of the
// watermark column reaches the index of a base table. The largest watermark
// read, bounded by the open transactions and less the safety lag, is where
// the next window starts. As window does, it reads the keys and watermarks
// first once rows of the window are known, and the rows from the lowest
// one that changed. It reports whether the largest watermark moved.
func (r *runner) openWindow(ctx context.Context, t *state, now time.Time) (bool, error) {
	tbl, s := t.Table, t.Strategy
	low := r.marks[tbl.Source]
	col := markColumn(r.d, tbl, s)
	var (
		where string
		args  []string
		raw   string
	)
	if low != "" {
		where, args = col+" > "+r.d.MarkParam(tbl, s, 1), []string{low}
	}
	top := func(mark string) error {
		after, err := markAfter(s.Type, mark, raw)
		if after {
			raw = mark
		}
		return err
	}
	seen := make(map[string]string)
	if len(t.seen) == 0 {
		if err := r.readWindow(ctx, t, where, args, nil, seen, top); err != nil {
			return false, err
		}
	} else {
		var (
			lowest string
			probed int
		)
		err := r.d.Read(ctx, tbl, tbl.Key, &s, where, args, func(cols []externalsource.Column, mark string) error {
			probed++
			if err := top(mark); err != nil {
				return err
			}
			key, _, err := keyOf(tbl, cols)
			if err != nil && !r.quarantinableNull(tbl, cols) {
				return err
			}
			// NULL identities must force a full payload read in this window.
			if last, ok := t.seen[key]; err == nil && ok && last == mark {
				if len(seen) < cacheMaxRows {
					seen[key] = mark
				}
				return nil
			}
			if before, err := markAfter(s.Type, lowest, mark); err != nil {
				return err
			} else if lowest == "" || before {
				lowest = mark
			}
			return nil
		})
		if err != nil {
			return false, err
		}
		if lowest != "" {
			where = col + " >= " + r.d.MarkParam(tbl, s, 1)
			if err := r.readWindow(ctx, t, where, []string{lowest}, t.seen, seen, top); err != nil {
				return false, err
			}
		}
		if probed > cacheMaxRows {
			seen = nil
		}
	}
	t.seen = seen
	moved := raw != t.windowRaw
	t.windowRaw = raw
	if raw == "" {
		// nothing above the last watermark
		t.held = false
		return false, nil
	}
	high := r.boundOpen(ctx, tbl, s, raw)
	t.held = high != raw
	mark, err := rewind(s.Type, high, r.cfg.SafetyLag, r.d.MarkDigits(tbl, s))
	if err != nil {
		return moved, err
	}
	if after, err := markAfter(s.Type, mark, low); err != nil || !after {
		// an open transaction holds it back
		return moved, err
	}
	r.marks[tbl.Source] = mark
	r.pending = append(r.pending, pendingMark{seq: r.seq, source: tbl.Source, mark: mark})
	return moved, nil
}

// readWindow reads the rows of where and applies those whose watermark is
// not the one in last, keeping in seen the watermark of every row read and
// passing it to top, when set.
func (r *runner) readWindow(ctx context.Context, t *state, where string, args []string, last, seen map[string]string,
	top func(mark string) error,
) error {
	tbl := t.Table
	var batch []externalsource.RowChange
	batchBytes := 0
	err := r.d.Read(ctx, tbl, nil, &t.Strategy, where, args, func(cols []externalsource.Column, mark string) error {
		if top != nil {
			if err := top(mark); err != nil {
				return err
			}
		}
		if rejected, err := r.rejectNullKey(ctx, tbl, cols, nil); err != nil || rejected {
			return err
		}
		key, keyCols, err := keyOf(tbl, cols)
		if err != nil {
			return err
		}
		if len(seen) < cacheMaxRows {
			seen[key] = mark
		}
		if t.keys != nil {
			t.keys[key] = keyCols
		}
		if m, ok := last[key]; ok && m == mark {
			return nil
		}
		batch = append(batch, externalsource.RowChange{SourceTable: tbl.Source, Op: externalsource.OpInsert, After: cols})
		batchBytes += bindingRowBytes(cols)
		if len(batch) >= r.cfg.BatchRows || r.bindingDisk != nil && batchBytes >= bindingBatchBytes {
			err := r.apply(ctx, batch, nil)
			batch = nil
			batchBytes = 0
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	return r.apply(ctx, batch, nil)
}

// snapshotRange returns what the snapshot of a table reads: the rows from
// SnapshotFrom up to SnapshotTo of its watermark, of the table without its
// index hint, as a range of a year or more is no range the index serves
// best; the whole table without them.
func (r *runner) snapshotRange(t *state) (*Table, string, []string) {
	s := t.Strategy
	if !marked(s) || s.Type == MarkVersion || t.SnapshotFrom == "" && t.SnapshotTo == "" || r.viewMode() {
		return t.Table, "", nil
	}
	tbl := *t.Table
	tbl.MarkIndex = ""
	col := r.d.Quote(s.Column)
	var (
		conds []string
		args  []string
	)
	if t.SnapshotFrom != "" {
		conds = append(conds, col+" >= "+r.d.MarkParam(&tbl, s, len(args)+1))
		args = append(args, t.SnapshotFrom)
	}
	if t.SnapshotTo != "" {
		conds = append(conds, col+" <= "+r.d.MarkParam(&tbl, s, len(args)+1))
		args = append(args, t.SnapshotTo)
	}
	return &tbl, strings.Join(conds, " AND "), args
}

// startAtSnapshotEnd moves the watermarks the windows start from back to
// the end of the range of the snapshot of each table, less the safety lag,
// when it is earlier: the windows read the rows after it.
func (r *runner) startAtSnapshotEnd(marks map[string]string) error {
	for _, t := range r.tables {
		s, src := t.Strategy, t.Table.Source
		current, ok := marks[src]
		if !marked(s) || s.Type == MarkVersion || t.SnapshotTo == "" || !ok {
			continue
		}
		to, err := rewind(s.Type, t.SnapshotTo, r.cfg.SafetyLag, r.d.MarkDigits(t.Table, s))
		if err != nil {
			return err
		}
		if later, err := markAfter(s.Type, current, to); err != nil {
			return err
		} else if later {
			marks[src] = to
		}
		log.Info("watermark snapshot copies a range of watermarks; the windows read the rows after it",
			zap.String("table", src), zap.String("from", t.SnapshotFrom), zap.String("to", t.SnapshotTo),
			zap.String("windowsFrom", marks[src]))
	}
	return nil
}

// readWhole reads every row of a table. A snapshot, at progress, applies
// them all; otherwise only the rows that differ from the last read are
// applied, and the keys that vanished are deleted. It remembers the rows of
// a table of KindFull, and the keys of a Small table.
func (r *runner) readWhole(ctx context.Context, t *state, progress *snapshotProgress) (int64, error) {
	if r.bindingDisk != nil && progress == nil {
		return r.readDiskWhole(ctx, t)
	}
	tbl := t.Table
	if progress != nil && tbl.OrderedRowKey() {
		return r.readRowKeyOrdered(ctx, t, progress)
	}
	where, args := "", []string(nil)
	if progress != nil {
		tbl, where, args = r.snapshotRange(t)
		// a table keyed by row hash read unordered is read again whole,
		// whatever key a checkpoint of an ordered read names
		if len(progress.key) > 0 && !tbl.RowKey {
			after, afterArgs, err := r.snapshotAfter(tbl, tbl.Key, progress.key, len(args))
			if err != nil {
				return 0, err
			}
			if where != "" {
				where = "(" + where + ") AND (" + after + ")"
			} else {
				where = after
			}
			args = append(args, afterArgs...)
		}
	}
	full := t.Strategy.Kind == KindFull
	var targetKeys map[string][]externalsource.Column
	if progress == nil {
		var err error
		if targetKeys, err = r.targetKeys(ctx, t); err == errNotFlushed {
			return 0, nil
		} else if err != nil {
			return 0, err
		}
	}
	var (
		batch []externalsource.RowChange
		n     int64
		rows  = make(map[string]cached)
		keys  = make(map[string][]externalsource.Column)
		seen  *keyRepeats
	)
	validResults := true
	if progress != nil && tbl.VerifyKey && !tbl.RowKey {
		seen = newKeyRepeats()
	}
	read := r.d.Read
	if progress != nil {
		ordered, ok := r.d.(orderedDialect)
		if !ok {
			return 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("watermark snapshot dialect cannot read in primary-key order")
		}
		order := tbl.Key
		if tbl.RowKey {
			// no order: a snapshot of such a table restarts from its first row
			order = nil
		}
		read = func(ctx context.Context, table *Table, columns []string, mark *Strategy, where string, args []string,
			fn func([]externalsource.Column, string) error,
		) error {
			return ordered.ReadOrdered(ctx, table, columns, mark, where, args, order, fn)
		}
	}
	err := read(ctx, tbl, nil, nil, where, args, func(cols []externalsource.Column, _ string) error {
		n++
		if rejected, err := r.rejectNullKey(ctx, tbl, cols, progress); err != nil || rejected {
			validResults = false
			return err
		}
		var (
			key     string
			keyCols []externalsource.Column
			err     error
		)
		// The rows of a table without a key get theirs where they are
		// written (externalsource.RowKeyColumn); it is copied, not compared.
		if !tbl.RowKey {
			if key, keyCols, err = keyOf(tbl, cols); err != nil {
				if seen != nil {
					return errors.Annotate(err, "key the object by its row key ("+externalsource.RowKeyColumn+
						") and take a new snapshot")
				}
				return err
			}
			if seen != nil && seen.repeats(key) {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
					"%s: row %d of the snapshot holds the value of its key (%s) a row before it holds, and no "+
						"constraint makes that key unique: key the object by its row key (%s) and take a new snapshot",
					tbl.Source, n, strings.Join(tbl.Key, ", "), externalsource.RowKeyColumn))
			}
		}
		c := cached{hash: hashOf(cols)}
		if full {
			rows[key] = c
		}
		if t.Small {
			keys[key] = keyCols
		}
		if targetKeys != nil {
			if err := r.dropTargetKey(ctx, tbl, targetKeys, keyCols); err != nil {
				return err
			}
		}
		if old, ok := t.rows[key]; progress == nil && ok && old == c {
			return nil
		}
		batch = append(batch, externalsource.RowChange{SourceTable: tbl.Source, Op: externalsource.OpInsert, After: cols})
		if len(batch) >= r.cfg.BatchRows {
			var err error
			if progress != nil {
				err = r.snapshotApply(ctx, progress, batch, snapshotProgress{table: progress.table, key: snapshotKey(keyCols)})
			} else {
				err = r.apply(ctx, batch, nil)
			}
			batch = nil
			return err
		}
		return nil
	})
	if err != nil {
		return n, err
	}
	if progress == nil && validResults {
		gone, err := r.deletes(ctx, t, keys, targetKeys)
		if err != nil {
			return n, err
		}
		batch = append(batch, gone...)
	}
	if progress != nil && len(batch) > 0 {
		var keyCols []externalsource.Column
		if !tbl.RowKey {
			var err error
			if _, keyCols, err = keyOf(tbl, batch[len(batch)-1].After); err != nil {
				return n, err
			}
		}
		if err := r.snapshotApply(ctx, progress, batch, snapshotProgress{table: progress.table, key: snapshotKey(keyCols)}); err != nil {
			return n, err
		}
	} else if err := r.apply(ctx, batch, nil); err != nil {
		return n, err
	}
	completeImage := progress == nil || len(progress.key) == 0
	if !validResults {
		// Retained target identities must survive this incomplete read so a
		// later complete read can still delete them correctly.
		for key, row := range t.rows {
			if _, exists := rows[key]; !exists {
				rows[key] = row
			}
		}
		for key, cols := range t.keys {
			if _, exists := keys[key]; !exists {
				keys[key] = cols
			}
		}
	}
	if full && completeImage {
		t.rows = rows
	}
	if t.Small && completeImage {
		t.keys = keys
		t.keysWhole = t.keysWhole || validResults
	}
	return n, nil
}

// keyRepeatsWindow is how many of the last key values a snapshot keeps:
// read in the order of the key, the rows that hold one value come one after
// another, but a collation that ignores case or accents can put rows of
// equal values among them.
const keyRepeatsWindow = 1024

// keyRepeats remembers the last key values a snapshot read.
type keyRepeats struct {
	last []string
	set  map[string]bool
	next int
}

func newKeyRepeats() *keyRepeats {
	return &keyRepeats{set: make(map[string]bool, keyRepeatsWindow)}
}

// repeats reports whether key is one of the last values, and remembers it.
func (k *keyRepeats) repeats(key string) bool {
	if k.set[key] {
		return true
	}
	if len(k.last) < keyRepeatsWindow {
		k.last = append(k.last, key)
	} else {
		delete(k.set, k.last[k.next])
		k.last[k.next] = key
		k.next = (k.next + 1) % keyRepeatsWindow
	}
	k.set[key] = true
	return false
}

func snapshotKey(columns []externalsource.Column) []snapshotKeyValue {
	out := make([]snapshotKeyValue, len(columns))
	for i, column := range columns {
		value := column.Value
		if column.Raw {
			value = hex.EncodeToString([]byte(value))
		}
		out[i] = snapshotKeyValue{Value: value, Raw: column.Raw}
	}
	return out
}

func (r *runner) snapshotAfter(t *Table, columns []string, key []snapshotKeyValue, parameterOffset int) (string, []string, error) {
	if len(key) != len(columns) {
		return "", nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("watermark snapshot key width changed")
	}
	var terms, args []string
	for i := range columns {
		var conditions []string
		for j := 0; j < i; j++ {
			args = append(args, key[j].Value)
			conditions = append(conditions, r.d.Quote(columns[j])+" = "+r.d.KeyParam(t, columns[j], parameterOffset+len(args)))
		}
		args = append(args, key[i].Value)
		conditions = append(conditions, r.d.Quote(columns[i])+" > "+r.d.KeyParam(t, columns[i], parameterOffset+len(args)))
		terms = append(terms, "("+strings.Join(conditions, " AND ")+")")
	}
	return strings.Join(terms, " OR "), args, nil
}

// readKeys reads the keys of a Small table with a watermark, and deletes
// those that vanished: its changes are read by the windows.
func (r *runner) readKeys(ctx context.Context, t *state) error {
	if r.bindingDisk != nil {
		return r.sweepDiskDeletes(ctx, t)
	}
	tbl := t.Table
	targetKeys, err := r.targetKeys(ctx, t)
	if err == errNotFlushed {
		return nil
	}
	if err != nil {
		return err
	}
	var n int64
	keys := make(map[string][]externalsource.Column)
	valid := true
	err = r.d.Read(ctx, tbl, tbl.Key, nil, "", nil, func(cols []externalsource.Column, _ string) error {
		n++
		if r.quarantinableNull(tbl, cols) {
			valid = false
			return nil
		}
		key, keyCols, err := keyOf(tbl, cols)
		if err != nil {
			return err
		}
		keys[key] = keyCols
		if targetKeys != nil {
			return r.dropTargetKey(ctx, tbl, targetKeys, keyCols)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !valid {
		return r.recordNullKeys(ctx, tbl)
	}
	gone, err := r.deletes(ctx, t, keys, targetKeys)
	if err != nil {
		return err
	}
	if err := r.apply(ctx, gone, nil); err != nil {
		return err
	}
	t.keys, t.keysWhole = keys, true
	return nil
}

// targetKeys reads the keys of the target rows of a table whose keys are
// not known, after a restart; nil otherwise. They are read before the
// source, so that a target row without a source row was deleted in the
// source after the target had it.
func (r *runner) targetKeys(ctx context.Context, t *state) (map[string][]externalsource.Column, error) {
	if t.keysWhole || !t.Small || r.cfg.TargetKeys == nil {
		return nil, nil
	}
	// Every row handed to the sink must be in the target first: a row in
	// flight, inserted and then deleted in the source, would stay.
	deadline := time.Now().Add(flushWait)
	for r.durable.Persisted().CommitSeq < r.seq {
		if time.Now().After(deadline) {
			return nil, errNotFlushed
		}
		if err := externalsource.Wait(ctx, 100*time.Millisecond); err != nil {
			return nil, err
		}
	}
	return r.cfg.TargetKeys.Keys(ctx, t.Table.Source, t.Table.Key)
}

// flushWait bounds how long a comparison with the target keys waits for
// the sink; it is tried again at the next read otherwise.
var flushWait = 30 * time.Second

var errNotFlushed = errors.ErrExternalSourceFeed.GenWithStackByArgs("the sink did not write the rows handed to it in time")

// boundByOpen bounds high, a time watermark, below the start of the oldest
// open transaction, less a second for the clocks that keep whole seconds:
// the rows of an open transaction carry watermarks no earlier than its
// start, and a window must not pass them before they commit, however long
// that takes. A transaction open longer than maxWait before high, when
// maxWait is set, is left to the safety lag, and returned as held. high is
// empty when the window cannot start yet.
func boundByOpen(ctx context.Context, d Dialect, t *Table, s Strategy, high string, maxWait time.Duration,
) (string, string, error) {
	if s.Type != MarkTime || high == "" || d.OpenClock(t, s) == "" {
		return high, "", nil
	}
	since, err := d.OpenSince(ctx, t, s)
	if err != nil {
		return high, "", err
	}
	return bound(high, since, maxWait, d.MarkDigits(t, s))
}

// bound bounds high by since, the start of the oldest open transaction, as
// boundByOpen does.
func bound(high, since string, maxWait time.Duration, digits int) (string, string, error) {
	if since == "" || high == "" {
		return high, "", nil
	}
	open, err := parseMarkTime(since)
	if err != nil {
		return high, "", err
	}
	h, err := parseMarkTime(high)
	if err != nil {
		return high, "", err
	}
	if maxWait > 0 && h.Sub(open) > maxWait {
		return high, since, nil
	}
	if b := open.Add(-time.Second); b.Before(h) {
		return formatMarkTime(b, digits), "", nil
	}
	return high, "", nil
}

func (r *runner) dropTargetKey(ctx context.Context, tbl *Table, targetKeys map[string][]externalsource.Column,
	keyCols []externalsource.Column,
) error {
	canonical, err := r.cfg.TargetKeys.Canonical(ctx, tbl.Source, keyCols)
	if err != nil {
		return err
	}
	delete(targetKeys, canonical)
	return nil
}

// deletes are the deletes of the keys a read of all rows of a table, keys,
// lacks: the keys of the last read, or else the target keys that no source
// row matched. Those are compared by the canonical text of their target
// values, which a type the source and target drivers render apart could
// break for every key; each is asked for in the source again, compared
// there as a value of its column, and only those the source does not have
// are deleted.
func (r *runner) deletes(ctx context.Context, t *state, keys, targetKeys map[string][]externalsource.Column,
) ([]externalsource.RowChange, error) {
	gone := targetKeys
	if t.keysWhole {
		gone = make(map[string][]externalsource.Column)
		for key, cols := range t.keys {
			if _, ok := keys[key]; !ok {
				gone[key] = cols
			}
		}
	}
	if len(gone) == 0 {
		return nil, nil
	}
	if !t.keysWhole {
		var err error
		if gone, err = r.confirmGone(ctx, t.Table, gone); err != nil {
			return nil, err
		}
	}
	out := make([]externalsource.RowChange, 0, len(gone))
	for key, cols := range gone {
		delete(t.rows, key)
		delete(t.seen, key)
		out = append(out, externalsource.RowChange{SourceTable: t.Table.Source, Op: externalsource.OpDelete, Before: cols})
	}
	if len(out) > 0 {
		log.Info("watermark capture deletes the rows that vanished from the source",
			zap.String("table", t.Table.Source), zap.Int("rows", len(out)), zap.Bool("fromTargetKeys", !t.keysWhole))
	}
	return out, nil
}

// confirmBatch keys are asked for in the source at once; a batch that finds
// a row is asked for key by key.
const confirmBatch = 100

// confirmGone returns the keys of gone that the source has no row of.
func (r *runner) confirmGone(ctx context.Context, tbl *Table, gone map[string][]externalsource.Column,
) (map[string][]externalsource.Column, error) {
	keys := make([]string, 0, len(gone))
	for key := range gone {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	confirmed := make(map[string][]externalsource.Column, len(gone))
	kept := 0
	for from := 0; from < len(keys); from += confirmBatch {
		batch := keys[from:min(from+confirmBatch, len(keys))]
		found, err := r.countKeys(ctx, tbl, gone, batch)
		if err != nil {
			return nil, err
		}
		if found == 0 {
			for _, key := range batch {
				confirmed[key] = gone[key]
			}
			continue
		}
		for _, key := range batch {
			if found, err = r.countKeys(ctx, tbl, gone, []string{key}); err != nil {
				return nil, err
			}
			if found == 0 {
				confirmed[key] = gone[key]
			} else {
				kept++
			}
		}
	}
	if kept > 0 {
		log.Warn("watermark capture keeps target rows whose keys the source has, though their keys did not compare alike; "+
			"compare the table with sync-cmp, and repair it with --fix",
			zap.String("table", tbl.Source), zap.Int("rows", kept))
	}
	return confirmed, nil
}

// countKeys counts the source rows of the keys of gone.
func (r *runner) countKeys(ctx context.Context, tbl *Table, gone map[string][]externalsource.Column, keys []string) (int64, error) {
	where, args := r.keysWhere(tbl, gone, keys)
	return r.d.CountWhere(ctx, tbl, where, args)
}

// readRows reads the rows of the keys of cols, whole, confirmBatch keys a
// query, and returns them as inserts.
func (r *runner) readRows(ctx context.Context, tbl *Table, cols map[string][]externalsource.Column) ([]externalsource.RowChange, error) {
	keys := make([]string, 0, len(cols))
	for key := range cols {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	// by key, not by the index of the watermark column
	keyTable := *tbl
	keyTable.MarkIndex = ""
	var rows []externalsource.RowChange
	for from := 0; from < len(keys); from += confirmBatch {
		where, args := r.keysWhere(tbl, cols, keys[from:min(from+confirmBatch, len(keys))])
		err := r.d.Read(ctx, &keyTable, nil, nil, where, args, func(row []externalsource.Column, _ string) error {
			rows = append(rows, externalsource.RowChange{SourceTable: tbl.Source, Op: externalsource.OpInsert, After: row})
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return rows, nil
}

// keysWhere selects the rows of keys, by the key columns in cols.
func (r *runner) keysWhere(tbl *Table, cols map[string][]externalsource.Column, keys []string) (string, []string) {
	terms := make([]string, 0, len(keys))
	var args []string
	for _, key := range keys {
		conds := make([]string, 0, len(cols[key]))
		for _, c := range cols[key] {
			name := c.Name
			if col := tbl.Column(name); col != nil {
				name = col.Name
			}
			value := c.Value
			if c.Raw {
				value = hex.EncodeToString([]byte(c.Value))
			}
			args = append(args, value)
			conds = append(conds, r.d.Quote(name)+" = "+r.d.KeyParam(tbl, name, len(args)))
		}
		terms = append(terms, "("+strings.Join(conds, " AND ")+")")
	}
	return strings.Join(terms, " OR "), args
}

// apply applies rows as one transaction, at position for a snapshot;
// nothing when there are none.
func (r *runner) apply(ctx context.Context, rows []externalsource.RowChange, position *externalsource.Position) error {
	if len(rows) == 0 {
		return nil
	}
	if err := r.waitBindingWrites(ctx, position != nil); err != nil {
		return err
	}
	r.seq++
	txn := &externalsource.Txn{CommitSeq: r.seq, Position: r.position(), Rows: rows}
	if position != nil {
		txn.Position, txn.Snapshot = *position, true
	} else if r.viewMode() {
		var bindings bindingDelta
		if r.bindingDisk != nil {
			var err error
			txn.Rows, bindings, err = r.diskViewChanges(rows)
			if err != nil {
				return err
			}
		} else {
			txn.Rows, bindings = r.viewChanges(rows)
		}
		txn.SourceCommitID = viewCommitID(r.seq)
		if err := r.journal(ctx, r.seq, bindings); err != nil {
			return err
		}
	}
	if _, err := r.sink.Apply(ctx, txn); err != nil {
		return err
	}
	r.trackBindingWrite(txn.Rows)
	if position != nil {
		return r.cfg.SnapshotPacer.AfterBatch(ctx)
	}
	return nil
}

// markText is the text of the watermark a driver read as the last select
// item, if any.
func markText(v []any) string {
	if len(v) == 0 {
		return ""
	}
	switch m := v[0].(type) {
	case []byte:
		return strings.TrimSpace(string(m))
	case string:
		return strings.TrimSpace(m)
	case nil:
		return ""
	default:
		return fmt.Sprint(m)
	}
}

// wanted reports whether a read of columns, nil for all, reads name.
func wanted(columns []string, name string) bool {
	if columns == nil {
		return true
	}
	for _, c := range columns {
		if strings.EqualFold(c, name) {
			return true
		}
	}
	return false
}

// maxBatch tables are asked for their MAX in one statement.
const maxBatch = 64

// unionMax asks for the MAX of tables in statements of maxBatch branches,
// each "SELECT <n>, <MAX text> FROM <table>"; query returns the rows of a
// statement as index and text.
func unionMax(n int, branch func(i int) string, query func(sql string) (map[int]string, error)) ([]string, error) {
	out := make([]string, n)
	for from := 0; from < n; from += maxBatch {
		parts := make([]string, 0, maxBatch)
		for i := from; i < min(from+maxBatch, n); i++ {
			parts = append(parts, branch(i))
		}
		rows, err := query(strings.Join(parts, " UNION ALL "))
		if err != nil {
			return nil, err
		}
		for i, v := range rows {
			if i >= 0 && i < n {
				out[i] = strings.TrimSpace(v)
			}
		}
	}
	return out, nil
}

// queryIndexed reads rows of an index and a nullable text from db.
func queryIndexed(ctx context.Context, db interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, query string, args ...any,
) (map[int]string, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int]string)
	for rows.Next() {
		var (
			i int
			v sql.NullString
		)
		if err := rows.Scan(&i, &v); err != nil {
			return nil, err
		}
		out[i] = v.String
	}
	return out, rows.Err()
}

// hashOf hashes the values of a row.
func hashOf(cols []externalsource.Column) uint64 {
	h := fnv.New64a()
	for _, c := range cols {
		h.Write([]byte(c.Name))
		if c.Null {
			h.Write([]byte{0})
			continue
		}
		h.Write([]byte{1})
		h.Write([]byte(strconv.Itoa(len(c.Value))))
		h.Write([]byte{':'})
		h.Write([]byte(c.Value))
	}
	return h.Sum64()
}

// keyOf returns the key of a row and its key columns, which it marks Key.
func keyOf(t *Table, cols []externalsource.Column) (string, []externalsource.Column, error) {
	if t.RowKey {
		return "", nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("%s has no key of its rows: it is only read whole", t.Source))
	}
	var b strings.Builder
	key := make([]externalsource.Column, 0, len(t.Key))
	for _, k := range t.Key {
		found := false
		for i := range cols {
			if c := &cols[i]; strings.EqualFold(c.Name, k) {
				if c.Null {
					return "", nil, errors.ErrExternalSourceFeed.GenWithStackByArgs(
						fmt.Sprintf("%s: key column %s is NULL", t.Source, k))
				}
				// Length prefixes keep ("a","bc") apart from ("ab","c").
				b.WriteString(strconv.Itoa(len(c.Value)))
				b.WriteByte(':')
				b.WriteString(c.Value)
				c.Key = true
				key = append(key, *c)
				found = true
				break
			}
		}
		if !found {
			return "", nil, errors.ErrExternalSourceFeed.GenWithStackByArgs(
				fmt.Sprintf("%s: the row lacks key column %s", t.Source, k))
		}
	}
	return b.String(), key, nil
}

// saveMarks saves the watermarks that the durable checkpoint covers.
func (r *runner) saveMarks(ctx context.Context) error {
	persisted := r.durable.Persisted()
	if persisted.Position.File != streamFile {
		return nil
	}
	next := maps.Clone(r.saved)
	i := 0
	for ; i < len(r.pending) && r.pending[i].seq <= persisted.CommitSeq; i++ {
		next[r.pending[i].source] = r.pending[i].mark
	}
	r.pending = r.pending[i:]
	if maps.Equal(next, r.saved) {
		return nil
	}
	if err := r.cfg.Marks.Save(ctx, next, false); err != nil {
		return err
	}
	r.saved = next
	return nil
}
