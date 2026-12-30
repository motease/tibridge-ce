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

// Package mssqlcdc captures the changes of SQL Server tables with Change
// Data Capture (CDC), and copies the tables first.
//
// CDC harvests the transaction log into a change table per captured table;
// the SQL Server Agent runs the capture job. Every change carries a full row
// image and the commit LSN of its transaction, so changes of all captured
// tables merge into transactions in commit order. The source polls
// sys.fn_cdc_get_max_lsn(), the newest LSN the capture job has harvested,
// reads the changes of a window of commits from every change table, merges
// them by commit LSN, and applies them as transactions. The checkpoint is
// the commit LSN of the last applied transaction.
//
// The initial snapshot takes the max LSN as its position, then copies the
// tables in chunks of their key without any lock, and streams the changes
// after that position afterwards: every transaction that committed before a
// chunk was read is streamed again, and every row is written in safe mode,
// so the target converges; see snapshot.
//
// CDC does not follow DDL: a capture instance keeps the columns of its
// table as they were when it was enabled. The source stops at DDL of a
// captured table recorded in cdc.ddl_history, except ADD COLUMN, which it
// follows with a new capture instance (Config.AddColumns, see followAdd) or
// whose new column it leaves out.
package mssqlcdc

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

func errPositionLost(msg string) error { return errors.ErrExternalSourceFeed.GenWithStackByArgs(msg) }
func errSchema(msg string) error       { return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(msg) }

// targetError marks an error of the sink, so that ClassifyError leaves it as
// it is.
type targetError struct{ error }

func (e targetError) Unwrap() error { return e.error }

// flow hands transactions to the sink and bounds the memory of those it
// has not flushed yet: the applier bounds their number, which does not bound
// the memory of snapshot chunks and parts of large transactions.
type flow struct {
	sink externalsource.TxnSink
	// budget is the cost of the transactions held in memory at most; the
	// cost of a transaction is the length of its values plus rowCost for
	// every row.
	budget int
	held   []heldTxn
	cost   int
}

type heldTxn struct {
	seq  uint64
	cost int
}

const (
	flowBudget = 256 << 20
	rowCost    = 256
)

// apply hands a transaction whose values are size bytes long to the sink,
// after waiting until the sink has flushed enough of the earlier ones. A
// transaction without rows, a heartbeat, costs nothing and never waits: a
// sink may flush what it holds only when the next transaction comes.
func (f *flow) apply(ctx context.Context, txn *externalsource.Txn, size int) error {
	cost := size + rowCost*len(txn.Rows)
	for cost > 0 && f.cost > 0 && f.cost+cost > f.budget {
		flushed := f.sink.Watermark().CommitSeq
		n := 0
		for n < len(f.held) && f.held[n].seq <= flushed {
			f.cost -= f.held[n].cost
			n++
		}
		f.held = f.held[n:]
		if n > 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(5 * time.Millisecond):
		}
	}
	if _, err := f.sink.Apply(ctx, txn); err != nil {
		return targetError{err}
	}
	if cost > 0 {
		f.held = append(f.held, heldTxn{seq: txn.CommitSeq, cost: cost})
		f.cost += cost
	}
	return nil
}

// behind reports whether the sink has not flushed the last transaction with
// rows it was handed: it may hold it until the next transaction comes, as
// the View applier holds a group of them.
func (f *flow) behind() bool {
	return len(f.held) > 0 && f.held[len(f.held)-1].seq > f.sink.Watermark().CommitSeq
}

// persister is a sink that tells the checkpoint its store holds, as the
// Applier does.
type persister interface {
	Persisted() externalsource.Checkpoint
}

// persisted waits until the checkpoint store holds the transactions up to
// seq, so that a restart resumes after them; a sink that does not tell is
// waited for until it flushed them.
func (f *flow) persisted(ctx context.Context, seq uint64) error {
	durable, ok := f.sink.(persister)
	for {
		ckpt := f.sink.Watermark()
		if ok {
			ckpt = durable.Persisted()
		}
		if ckpt.CommitSeq >= seq {
			return nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// ClassifyError turns SQL Server errors of the source that a restart cannot
// fix into fatal errors; everything else, such as a lost connection, stays
// retryable.
func ClassifyError(err error) error {
	if err == nil {
		return nil
	}
	var te targetError
	if errors.As(err, &te) {
		return te.error
	}
	var serverErr mssql.Error
	if !errors.As(err, &serverErr) {
		return err
	}
	msg := serverErr.Message
	switch serverErr.Number {
	case 916, 4060, 4064, 18452, 18456, 18461:
		// cannot open the database, login failed
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
			"the SQL Server capture user cannot connect: "+msg)
	case 229, 230, 262, 297, 300, 15517, 15247:
		// permission denied
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
			"the SQL Server capture user cannot run the capture: "+msg)
	case 207:
		// An invalid column means a captured object changed.
		return errSchema("a captured object changed: " + msg)
	case 208:
		if strings.Contains(strings.ToLower(msg), "fn_cdc_get_all_changes_") {
			return errSchema("a capture instance no longer exists: " + msg)
		}
		return errors.WrapError(errors.ErrExternalSourceObjectMissing, err,
			"a captured SQL Server table or View does not exist: "+msg)
	case 4413:
		return errors.WrapError(errors.ErrExternalSourceObjectMissing, err,
			"a captured SQL Server table or View does not exist: "+msg)
	case 313:
		// fn_cdc_get_all_changes raises this when the LSN range is outside
		// the validity range of the capture instance.
		return errPositionLost("the server cannot read changes from the checkpoint: " + msg +
			"; if CDC cleanup passed the checkpoint, delete the checkpoint to take a new snapshot")
	case 22832, 22836, 22837, 22851, 22984, 22985, 22988:
		// CDC procedures: cannot enable, wrong state or edition
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
			"Change Data Capture cannot be set up: "+msg)
	}
	return err
}

// Config configures a SQL Server source.
type Config struct {
	LiveJoin    *externalsource.TableJoin
	joined      map[*Table]LSN
	joinPublish bool
	// DB queries the source database. Reading a window opens a result set
	// per captured table at once: the pool must allow that many connections
	// (Open sets it up).
	DB *sql.DB
	// DatabaseID identifies the database, Identity.
	DatabaseID string
	// Tables are the captured tables, as DescribeTables describes them and
	// EnsureCapture bound them to capture instances.
	Tables []*Table
	// Snapshot are the objects the initial snapshot copies, such as the
	// Views of a View applier as DescribeViews describes them; empty copies
	// Tables.
	Snapshot []*Table
	// Views maps the Views of a View applier, SCHEMA.VIEW as the server
	// stores the names, to the definitions their target rows follow
	// (ViewDefinition): the snapshot copies a View only while it has that
	// definition, and streaming stops at DDL after which it has another one.
	Views map[string]string
	// RowKeyTables are the tables, SCHEMA.TABLE, whose targets are keyed by
	// externalsource.RowKeyColumn: the snapshot copies them in a snapshot
	// at a gate kept in Gates, and the stream skips their changes up to it
	// (beginGated).
	RowKeyTables map[string]bool
	Gates        externalsource.RowKeyGates
	gates        *gates
	// RecoverAdditiveDDL asks the supervisor to start a new snapshot even
	// for ADD COLUMN, whose values the current capture instance omits.
	RecoverAdditiveDDL bool
	// IgnoreAddedColumns keeps replicating a table after ADD COLUMN without
	// the added columns, as schema_drift ignore-additive drops source
	// columns the target lacks; otherwise ADD COLUMN stops the source.
	IgnoreAddedColumns bool
	// AddColumns, when set, follows ADD COLUMN instead: the source moves the
	// table to a capture instance that captures the added columns, and at
	// the switch AddColumns adds them to the target table and returns the
	// names of those the target replicates, whose values are read again for
	// the rows that changed after the ADD; see followAdd.
	AddColumns func(ctx context.Context, t *Table, added []AddedColumn) ([]string, error)
	// CaptureOwner names the capture instances enabled to follow ADD COLUMN,
	// as namedCaptureInstance names them.
	CaptureOwner string
	// RetireOwned lets the source disable the capture instances named for
	// CaptureOwner that a newer one replaced, once no restart reads them;
	// otherwise it releases them (Captures).
	RetireOwned bool
	// Captures, when set, is told the capture instances the tables need, those
	// they released and the slots they wait for, at the start and whenever
	// they change: a scheduler that knows every reader of the database may
	// disable the released instances no reader needs, which frees the slot a
	// waiting table takes.
	Captures func(ctx context.Context, uses []CaptureUse) error
	// Location is the time zone of the target sessions, which
	// datetimeoffset values are converted to.
	Location *time.Location
	// PollInterval is how often the source asks for newly harvested changes.
	PollInterval time.Duration
	// MaxWindowTxns bounds the transactions read in one window.
	MaxWindowTxns int
	// SnapshotChunkRows is the number of rows of one snapshot transaction.
	SnapshotChunkRows int
	// MaxTxnRows bounds the rows of a transaction held in memory; a larger
	// transaction is applied in parts.
	MaxTxnRows int
	// WholeTxnRows/Bytes are hard limits for durable whole-transaction consumers.
	// Unlike MaxTxnRows they fail before publishing any part of the transaction.
	WholeTxnRows  int
	WholeTxnBytes int
	// CompleteTxnBytes disables transaction splitting and bounds a complete
	// transaction before a shared producer publishes it. Zero keeps legacy behavior.
	CompleteTxnBytes int
	// Stream replaces only the incremental reader after the normal snapshot.
	Stream func(context.Context, externalsource.Checkpoint, externalsource.TxnSink) error
	// Progress is how often the snapshot logs how far it got; 0 disables it.
	Progress time.Duration
	// SnapshotPacer spaces batches and objects in the serial snapshot queue.
	SnapshotPacer externalsource.SnapshotPacer
	// SnapshotParallel, when it has more than one worker, reads the initial
	// snapshot in slices, in parallel (parallelSnapshot).
	SnapshotParallel externalsource.SnapshotParallel
	// SliceColumns names, by SCHEMA.NAME in upper case, the columns a
	// parallel snapshot tries first to slice a View by.
	SliceColumns map[string][]string
	// Heartbeat, when set, hands an empty transaction to the sink after this
	// long without one while no changes come, as a View sink needs to read
	// again the Views that read the clock.
	Heartbeat time.Duration

	// retiring are the old capture instances of finished switches, until the
	// checkpoint passed the switch.
	retiring []retirement
	// released are the capture instances the tables no longer need.
	released []releasedInstance
	// lastWaitRetry is when the tables waiting for a free slot tried last.
	lastWaitRetry time.Time
	// flow hands the streamed transactions to the sink.
	flow *flow
}

// heartbeatInterval is how often, at most, the checkpoint moves over commits
// that changed no captured table.
const heartbeatInterval = time.Second

// A sink may defer acknowledgement until the window's final heartbeat (for
// example after filtering remote origin transactions). Bound a whole-transaction
// window by the flow budget so it can reach that heartbeat without waiting for
// an acknowledgement it cannot produce yet. One oversized transaction is still
// admitted alone, matching flow.apply's existing behavior.
func boundedWholeTxnWindow(requested, wholeBytes int) int {
	if wholeBytes <= 0 {
		return requested
	}
	return min(requested, max(1, flowBudget/wholeBytes))
}

// Run copies the tables when start is a snapshot position, then streams the
// changes until ctx is done or an error occurs.
func Run(ctx context.Context, cfg Config, start externalsource.Checkpoint, sink externalsource.TxnSink) (err error) {
	defer func() { err = ClassifyError(err) }()
	if cfg.MaxTxnRows > 0 && (cfg.WholeTxnRows > 0 || cfg.WholeTxnBytes > 0) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("whole-transaction budgets cannot be combined with transaction splitting")
	}
	if cfg.SnapshotChunkRows <= 0 {
		cfg.SnapshotChunkRows = 1000
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.MaxWindowTxns <= 0 {
		cfg.MaxWindowTxns = 4096
	}
	cfg.MaxWindowTxns = boundedWholeTxnWindow(cfg.MaxWindowTxns, cfg.WholeTxnBytes)
	if cfg.Location == nil {
		cfg.Location = time.UTC
	}
	pos, err := decodePosition(start.Position)
	if err != nil {
		return err
	}
	if pos.database != cfg.DatabaseID {
		return errPositionLost(fmt.Sprintf("the checkpoint belongs to the database with recovery fork %s, but the source is %s: "+
			"the database was restored or is another one, whose LSNs order other changes; "+
			"delete the checkpoint to take a new snapshot", pos.database, cfg.DatabaseID))
	}
	if cfg.AddColumns != nil || cfg.IgnoreAddedColumns || pos.switching {
		if err := resumeSwitches(ctx, &cfg, pos.lsn, pos.switching); err != nil {
			return err
		}
	}
	if cfg.LiveJoin.Worker() && len(cfg.RowKeyTables) > 0 {
		cfg.LiveJoin = nil
	}
	if err := cfg.restoreJoined(pos.lsn); err != nil {
		return err
	}
	if len(cfg.joined) == 0 {
		if err := checkValidity(ctx, cfg.DB, cfg.Tables, pos.lsn); err != nil {
			return err
		}
	} else {
		for _, t := range cfg.Tables {
			if err := checkValidity(ctx, cfg.DB, []*Table{t}, cfg.joinFrom(t, pos.lsn)); err != nil {
				return err
			}
		}
	}
	if err := cfg.loadGates(ctx); err != nil {
		return err
	}
	if err := publishCaptures(ctx, &cfg); err != nil {
		return err
	}
	seq := start.CommitSeq
	f := &flow{sink: sink, budget: flowBudget}
	cfg.flow = f
	if pos.switching {
		if cfg.AddColumns == nil {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"the checkpoint is in the middle of following ADD COLUMN with a new capture instance; " +
					"start the applier with --mssql-added-columns=follow to complete it")
		}
		if seq, err = switchTables(ctx, &cfg, pos.lsn, seq, f, true); err != nil {
			return err
		}
	}
	if pos.snapshot != nil {
		if fp := Fingerprint(cfg.snapshotTables()); fp != pos.snapshot.tables {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"the mapped tables changed during the initial snapshot; restore the mapping, " +
					"or empty the target tables and delete the checkpoint to start over")
		}
		// A snapshot resumes as it started: a serial one past its first
		// table or row has no slices in its checkpoint.
		serialStarted := pos.snapshot.slices == "" && (pos.snapshot.table > 0 || pos.snapshot.key != "")
		if pos.snapshot.slices != "" || cfg.SnapshotParallel.Workers > 1 && !serialStarted {
			seq, err = parallelSnapshot(ctx, &cfg, pos, seq, f)
		} else {
			seq, err = snapshot(ctx, &cfg, pos, seq, f)
		}
		if err != nil {
			return err
		}
		seq++
		// Streaming continues from the position taken before the copy.
		if err := f.apply(ctx, &externalsource.Txn{CommitSeq: seq, Position: StreamPosition(pos.database, pos.lsn)}, 0); err != nil {
			return err
		}
	}
	if cfg.Stream != nil {
		return cfg.Stream(ctx, externalsource.Checkpoint{Position: StreamPosition(cfg.DatabaseID, pos.lsn), CommitSeq: seq}, sink)
	}
	return stream(ctx, &cfg, pos.lsn, seq, f)
}

// snapshotTables are the objects the initial snapshot copies.
func (cfg *Config) snapshotTables() []*Table {
	if len(cfg.Snapshot) > 0 {
		return cfg.Snapshot
	}
	return cfg.Tables
}

func txnSize(txn *externalsource.Txn) int {
	n := 0
	for _, r := range txn.Rows {
		n += valuesSize(r.Before) + valuesSize(r.After)
	}
	return n
}

func valuesSize(cols []externalsource.Column) int {
	n := 0
	for i := range cols {
		n += len(cols[i].Value)
	}
	return n
}

// Open opens a connection pool to the database. Reading a window of changes
// holds a result set per captured table at once, each on its own connection:
// SizePool bounds the pool once the tables are known.
func Open(address, user, password, database, tlsMode, tlsCA string) (*sql.DB, error) {
	if _, _, err := net.SplitHostPort(address); err != nil {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--mssql-address must be host:port")
	}
	q := url.Values{}
	q.Set("database", database)
	q.Set("app name", "ticdc-mssql-applier")
	q.Set("dial timeout", "10")
	switch tlsMode {
	case "":
		q.Set("encrypt", "disable")
	case "verify":
		q.Set("encrypt", "true")
	case "skip-verify":
		q.Set("encrypt", "true")
		q.Set("trustservercertificate", "true")
	default:
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--mssql-tls must be empty, verify or skip-verify")
	}
	if tlsCA != "" {
		if tlsMode == "" {
			q.Set("encrypt", "true")
		}
		q.Set("certificate", tlsCA)
	}
	u := &url.URL{
		Scheme:   "sqlserver",
		User:     url.UserPassword(user, password),
		Host:     address,
		RawQuery: q.Encode(),
	}
	db, err := sql.Open("sqlserver", u.String())
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, externalsource.RedactError(err), "invalid SQL Server connection settings")
	}
	SizePool(db, 0)
	db.SetConnMaxLifetime(time.Hour)
	return db, nil
}

// SizePool sizes the pool for reading the windows of tables captured tables
// at once.
func SizePool(db *sql.DB, tables int) {
	conns := tables + 8
	db.SetMaxOpenConns(conns)
	db.SetMaxIdleConns(conns)
}
