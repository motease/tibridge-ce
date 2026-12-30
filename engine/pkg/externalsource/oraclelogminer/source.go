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

// Package oraclelogminer captures Oracle changes with LogMiner, without
// GoldenGate, and hands committed transactions to the externalsource applier.
//
// Each mining window [lo, hi] adds the redo logs that cover it, starts
// LogMiner with the online dictionary, and reads the rows of the tracked
// tables together with every commit and rollback. Transactions are assembled
// in memory and emitted at commit in commit order. The checkpoint position is
// the restart SCN: the first change of the oldest transaction still open, so
// a restart sees every open transaction from its beginning, and transactions
// committed before the checkpoint are skipped by their commit sequence.
package oraclelogminer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"maps"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"github.com/sijms/go-ora/v2/network"
	"go.uber.org/zap"
)

// Config configures a LogMiner source.
type Config struct {
	LiveJoin *externalsource.TableJoin
	// RowLocators retains optional physical evidence for bounded View reads.
	RowLocators bool
	// Fusion enables the fixed SCN snapshot and durable log buffer protocol.
	// Its lifecycle is recorded by the app before any target write.
	Fusion   bool
	FusionID string
	// BaseTablesOnly identifies a direct ordinary-table consumer. Such a
	// consumer needs row changes and safe checkpoints, not each empty commit.
	BaseTablesOnly bool
	// Repaired is a durable, completed fingerprint handoff. Only a new
	// generation directory at this exact boundary may seed its fusion buffer.
	Repaired *externalsource.Checkpoint
	// OriginTable is a local OWNER.TABLE ledger captured with the business
	// tables but never snapshotted. A valid ledger insert filters its whole
	// committed transaction, including rows preceding the marker.
	OriginTable string
	// OriginSite restricts incoming markers to the configured peer.
	OriginSite string
	// OriginSites permits multiple original physical source hashes in the
	// common relay protocol. It is mutually exclusive with OriginSite.
	OriginSites []string
	// OriginBinding binds a persistent journal to the complete pipeline config.
	// It is required when OriginTable and TxnStateDir are set together.
	OriginBinding string
	// Dameng uses a numeric flashback SCN literal; its SQL parser rejects a bind here.
	Dameng bool
	// DB connects to the CDB root, or to a non-CDB database, as a user with
	// LOGMINING, EXECUTE on DBMS_LOGMNR and SELECT on the redo log views.
	DB *sql.DB
	// PDB is the pluggable database to capture; empty for a non-CDB.
	PDB string
	// Tables are the captured tables as OWNER.TABLE.
	Tables []string
	// StartSCN is where capture starts without a checkpoint; 0 means the
	// current SCN.
	StartSCN uint64
	// AfterSCN requires complete transactions across an externally loaded baseline.
	AfterSCN bool
	// ReplaySCN is the primary-proven rewind for a shared ADG baseline StartSCN.
	// Ordinary captures leave it zero; the shared adapter validates/persists it.
	ReplaySCN uint64
	// Replay suppresses commits covered by an external exact baseline without
	// fabricating a durable sink checkpoint. Only the shared ADG adapter sets it.
	Replay *ReplayBoundary
	// Lag keeps windows away from redo the log writer may not have written.
	Lag          time.Duration
	PollInterval time.Duration
	// Duty bounds the share of time mining keeps the source busy while the
	// capture is caught up: a window that mined for t is followed by the
	// next one t*(1-Duty)/Duty later at the earliest, and MaxDelay at the
	// latest. Each window reads its redo log from the start, so its cost
	// grows with the log, not with the SCNs it mines. 0 or 1 mines every
	// PollInterval.
	Duty            float64
	MaxDelay        time.Duration
	RuntimePolicies *externalsource.RuntimePolicies
	// MaxWindow bounds ordinary mining windows. Low-cost sparse windows can trigger
	// larger sparse probes, with separate SCN and returned-record bounds.
	MaxWindow uint64
	// WindowStateKey identifies a source/task; empty keeps scheduling state in memory.
	WindowStateKey string
	// WindowStateDir overrides the default per-user capture scheduling state directory.
	WindowStateDir string
	// TailInterval spaces the windows of a capture that caught up: every
	// window parses the current redo log from its start, which a window a
	// second parsed again and again.
	TailInterval time.Duration
	// MaxTxnRows bounds the tracked rows buffered for one transaction.
	MaxTxnRows int
	// Snapshot lists the objects the initial snapshot copies and their stable
	// order; empty copies Tables in ROWID order.
	Snapshot []SnapshotTable
	// Views, as OWNER.VIEW, are not mined, but DDL that replaces, drops or
	// renames one of them stops the capture: rows built with the old
	// definition are no longer right.
	Views []string
	// IgnoreTableDDL proves that a table DDL leaves the consumer results unchanged.
	// LogMiner still uses its online dictionary to decode subsequent row changes.
	IgnoreTableDDL func(table, ddl string) (bool, error)
	// The row images of tables with LOB columns (CLOB, NCLOB, BLOB) leave the
	// LOB columns out: the redo does not hold their values.
	//
	// IgnoreLOB lists tracked tables, as OWNER.TABLE, whose LOB columns the
	// consumer does not read: their LOB changes are skipped.
	IgnoreLOB []string
	// IgnoreNumbers lists tracked tables, as OWNER.TABLE, whose rows the
	// consumer does not read: the numbers the redo rounds in them
	// (describeNumberTables) are passed on as they come.
	IgnoreNumbers []string
	// SkipUndecoded passes a change of a tracked table that LogMiner cannot
	// decode (UNSUPPORTED) on as Txn.Undecoded of its transaction instead of
	// failing, for a consumer that reads the table again, as a View that
	// catches up: a window that starts within a change spread over several
	// redo records can leave it undecoded although the whole log decodes it.
	SkipUndecoded bool
	// StandbyStall, when set, tells how long the capture of a physical
	// standby has found no new archive to mine, for a consumer that repairs
	// its targets meanwhile.
	StandbyStall *StandbyStall
	// ReadLOB reads the rows that a transaction touched in the other tables
	// with LOB columns again, as of its commit SCN, and passes on inserts,
	// written as replaces, of the rows found and deletes of the rows gone,
	// instead of the changes in the redo. Those tables need a primary key,
	// or a unique key over NOT NULL columns. Without ReadLOB, a change of
	// their LOB columns is passed on as an update of the row that names them
	// (RowChange.LOBs), for a consumer that reads the rows itself.
	ReadLOB bool
	// IgnoreColumns lists, by OWNER.TABLE, the columns in upper case that
	// ReadLOB does not read.
	IgnoreColumns map[string][]string
	// LOBMaxBytes bounds a LOB value, which stops the capture when it is
	// larger; 0 is DefaultLOBMaxBytes.
	LOBMaxBytes int64
	// LOBTxnMaxBytes bounds the values ReadLOB reads for one transaction;
	// 0 is DefaultLOBTxnMaxBytes.
	LOBTxnMaxBytes int64
	// LogMiner decodes the LOB changes of a transaction only from its start.
	// A transaction whose LOB changes a window cannot decode is mined again
	// from its start when it commits; LOBLookback bounds how long the
	// checkpoint keeps the start of an open transaction for that after a
	// restart. 0 is DefaultLOBLookback.
	LOBLookback time.Duration
	// Progress is how often the snapshot logs how far it got; 0 disables it.
	Progress time.Duration
	// SnapshotPacer spaces batches and objects in the serial snapshot queue.
	SnapshotPacer externalsource.SnapshotPacer
	// SnapshotStallLimit is how long a snapshot read may make no progress at
	// the source before it is canceled (watchSnapshot); 0 disables the watch.
	SnapshotStallLimit time.Duration
	// SnapshotParallel, when it has more than one worker, reads the initial
	// snapshot of Oracle in slices, in parallel (copyParallel).
	SnapshotParallel externalsource.SnapshotParallel
	// SnapshotShards verifies fixed SCN snapshot slices after target acknowledgements.
	SnapshotShards SnapshotShardFactory
	// Stream, when set, tails a capture that caught up with one continuous
	// LogMiner session (CONTINUOUS_MINE, Oracle 10g to 18c with one redo
	// thread), which reads each redo record once, instead of a window every
	// poll, which reads the current redo log from its start. Windows catch
	// up when it falls behind (tail).
	Stream *Stream
	// SnapshotDB runs the snapshot queries when set, for example with a
	// longer read timeout than DB.
	SnapshotDB *sql.DB
	// LOBDB runs the snapshot queries of the tables and Views with LOB
	// columns when set, with fewer rows per round trip (LOBFetchRows): their
	// LOB values come with the rows.
	LOBDB *sql.DB
	// NoDictionary mines without the LogMiner dictionary and decodes the
	// changes with the definitions of the tracked tables (nodict.go): the way
	// LogMiner runs on a database open read only, as an Active Data Guard
	// standby is. Mining is by windows only.
	NoDictionary bool
	// Flashback tells whether rows are read again as of their commit SCN;
	// empty is FlashbackAuto. The snapshot follows its checkpoint
	// (PrepareSnapshot).
	Flashback Flashback
	// Resnapshot, when set, copies objects again where the stream passes its
	// SCN, unless the checkpoint is past it already.
	Resnapshot *Resnapshot
	// Datafile reads the initial snapshot from datafile copies
	// (--snapshot=datafile) instead of with queries.
	Datafile *DatafileSnapshot
	// TxnStateDir, when set, durably keeps the open transactions and the
	// collection position (minedSCN) so a restart resumes from a recent SCN
	// instead of the oldest open transaction. It must be a persistent,
	// source-specific directory; empty disables the journal and restarts mine
	// from the restart position as before.
	TxnStateDir string
	// ImportedCheckpoint authorizes a new independent fusion buffer only at
	// this exact copied target baseline. Later checkpoints still require their
	// own buffer; a lost live buffer must not silently skip captured changes.
	ImportedCheckpoint *externalsource.Checkpoint
	SnapshotOnly       bool
}

// ReplayBoundary separates initial transaction reconstruction from an exact
// externally copied baseline. WindowDurable runs only after journal persistence.
type ReplayBoundary struct {
	From, Through   uint64
	ValidateSession func(context.Context, *sql.Conn) error
	WindowDurable   func(context.Context, uint64) error
}

// SnapshotTable is one object copied by the initial snapshot. A view has no
// ROWID, so OrderBy must name columns that order its rows uniquely.
type SnapshotTable struct {
	Name    string
	OrderBy []string
	// Unordered copies the object in one pass without ordering it: rows alike
	// are written alike wherever they come (a View without a key of its rows,
	// keyed by their hashes), and ordering a View computes all its rows before
	// the first comes. A copy that stops reads the object again whole. OrderBy
	// then only names the columns a parallel snapshot may slice by.
	Unordered bool
	// SliceColumns are the columns a parallel snapshot tries to slice the
	// object by before the others (oracleslice.Request.Candidates).
	SliceColumns []string
	// Query, when set, is read in place of the object: a query that gives
	// the columns of the object, then Extra, which its rows carry after
	// them, as a View without a key of its rows names the slices of base
	// columns it does not show (localview.View.PrivateSlices). A snapshot
	// that cannot read it reads the object.
	Query string
	Extra []SnapshotColumn
	// ClockSCN requires Query and replaces its admitted SYSDATE expressions
	// with the read SCN's date. Such a query must never fall back to the View.
	ClockSCN bool
	// SnapshotClockQuery is a compiler-proven query template. Object snapshots
	// replace its ClockMarker with one source DATE and persist that query with
	// the slice plan. It cannot be used by the legacy slice-only checkpoint.
	SnapshotClockQuery string
	ClockMarker        string
	queryRequired      bool
	// NoSlicesReason keeps a view with an unfreezable clock in one query.
	NoSlicesReason                            string
	BoundColumn, BoundExpression, BoundMarker string
}

// SnapshotColumn is a column of SnapshotTable.Query besides those of the
// object, of an Oracle type as ALL_TAB_COLS spells it.
type SnapshotColumn struct {
	Name, DataType string
}

func errUnsupported(msg string) error { return errors.ErrExternalSourceFeed.GenWithStackByArgs(msg) }
func errSchema(msg string) error      { return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(msg) }

// ClassifyError turns Oracle errors that a restart cannot fix into fatal errors;
// everything else, such as a lost connection, stays retryable.
func ClassifyError(err error) error {
	var oe *network.OracleError
	if err == nil || !errors.As(err, &oe) {
		return err
	}
	switch oe.ErrCode {
	case 904, 1017, 1031, 1045, 1435, 6550, 28000:
		// invalid identifier, bad credentials,
		// missing privileges (including EXECUTE on DBMS_LOGMNR)
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
			"the LogMiner capture user cannot run the capture queries")
	case 942:
		return errors.WrapError(errors.ErrExternalSourceObjectMissing, err,
			"a captured Oracle table or View does not exist")
	case 1466, 1555, 8181:
		// Preserve the repair marker across worker/CLI boundaries, where the
		// supervisor no longer has the typed disposition. Retrying this SCN
		// cannot restore the historical image.
		var snapshot *SnapshotTooOld
		if errors.As(err, &snapshot) {
			return err
		}
		return &SnapshotTooOld{err: externalsource.RecoveryRequired(errors.WrapError(errors.ErrExternalSourceFeed, err,
			"the snapshot SCN is no longer readable; preserve the checkpoint and buffered transactions, "+
				"restore historical reads or use an explicit recovery workflow"))}
	case 308, 1284, 27037:
		// A selected archive or online redo file no longer exists on the
		// database server. Retrying cannot fill that hole and must not move
		// the checkpoint past it.
		return &RedoUnavailable{err: errors.WrapError(errors.ErrExternalSourceFeed, err,
			"a redo log required by the checkpoint cannot be opened; restore it before resuming the capture")}
	}
	return err
}

// SplitTable splits OWNER.TABLE or CATALOG.OWNER.TABLE into owner and table.
func SplitTable(source string) (string, string, error) {
	parts := strings.Split(strings.ToUpper(strings.TrimSpace(source)), ".")
	if len(parts) < 2 || len(parts) > 3 || parts[len(parts)-2] == "" || parts[len(parts)-1] == "" {
		return "", "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("LogMiner source table %q must be OWNER.TABLE or PDB.OWNER.TABLE", source))
	}
	return parts[len(parts)-2], parts[len(parts)-1], nil
}

// Run mines from the checkpoint of sink and applies every later committed
// transaction until ctx is done or an error occurs. Errors of the source
// connection are returned as they are, so the caller restarts from the
// checkpoint.
func Run(ctx context.Context, cfg Config, start externalsource.Checkpoint, sink externalsource.TxnSink) (err error) {
	defer func() { err = ClassifyError(err) }()
	if err := cfg.validateOrigin(); err != nil {
		return err
	}
	if cfg.OriginTable != "" {
		if cfg.TxnStateDir != "" && cfg.OriginBinding == "" {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("origin capture journal requires a configuration binding")
		}
		if _, err := oraclebidir.Table(cfg.OriginTable); err != nil {
			return err
		}
		for _, t := range cfg.Snapshot {
			if strings.EqualFold(t.Name, cfg.OriginTable) {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("origin ledger must not be snapshotted")
			}
		}
		cfg.Tables = append(append([]string(nil), cfg.Tables...), cfg.OriginTable)
	}
	if cfg.Fusion {
		return runFusion(ctx, cfg, start, sink)
	}
	return run(ctx, cfg, start, sink)
}

func run(ctx context.Context, cfg Config, start externalsource.Checkpoint, sink externalsource.TxnSink) (err error) {
	defer func() { err = ClassifyError(err) }()
	// Refuse an unknown replay boundary before copying rows, writing a
	// snapshot completion checkpoint, or opening a mining session.
	if err := ValidateCheckpointPosition(start.Position); err != nil {
		return err
	}
	if cfg.Replay != nil && (!cfg.NoDictionary || cfg.Flashback != FlashbackOn || cfg.Replay.From == 0 || cfg.Replay.From > cfg.Replay.Through ||
		cfg.StartSCN != cfg.Replay.From || cfg.Stream != nil || len(cfg.Snapshot) != 0 || cfg.Resnapshot != nil ||
		cfg.TxnStateDir == "" || cfg.Replay.ValidateSession == nil || cfg.Replay.WindowDurable == nil ||
		!start.Position.IsZero() && start.Position.File != positionFile) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid external replay boundary")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.MaxWindow == 0 {
		cfg.MaxWindow = 200000
	}
	if cfg.LOBMaxBytes <= 0 {
		cfg.LOBMaxBytes = DefaultLOBMaxBytes
	}
	if cfg.LOBTxnMaxBytes <= 0 {
		cfg.LOBTxnMaxBytes = DefaultLOBTxnMaxBytes
	}
	if cfg.LOBLookback <= 0 {
		cfg.LOBLookback = DefaultLOBLookback
	}
	conn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	m := &miner{conn: conn, cfg: cfg, asOf: &asOf{mode: cfg.Flashback}}
	// The durable checkpoint is behind the flushed watermark by up to the
	// checkpoint interval; the committed outbox is reclaimed below it only.
	m.durableAck = func() uint64 {
		if s, ok := sink.(interface {
			Persisted() externalsource.Checkpoint
		}); ok {
			return s.Persisted().CommitSeq
		}
		return 0
	}
	if cfg.TxnStateDir != "" {
		if m.journal, err = openJournal(cfg.TxnStateDir); err != nil {
			return err
		}
		defer m.journal.close()
		if err := m.journal.bindOrigin(cfg.OriginBinding); err != nil {
			return err
		}
	}
	if err := m.prepare(ctx); err != nil {
		return err
	}
	defer func() {
		if m.rowIDConn != nil {
			m.rowIDConn.Close()
		}
		if m.dictConn != nil {
			m.dictConn.Close()
		}
	}()
	if cfg.Replay != nil {
		if err := cfg.Replay.ValidateSession(ctx, m.conn); err != nil {
			return err
		}
	}
	identity := cfg.WindowStateKey
	if identity != "" {
		identity = fmt.Sprintf("%s/%d", identity, m.resetlogs)
	}
	windowsState, err := openWindowController(cfg.WindowStateDir, identity, cfg.MaxWindow)
	if err != nil {
		return err
	}
	defer windowsState.close()
	log.Info("oracle capture restores adaptive window",
		zap.Uint64("windowSCNs", windowsState.Span), zap.Uint64("maximumSCNs", windowsState.maximum),
		zap.Uint64("sparseWindowSCNs", windowsState.SparseSpan), zap.Uint64("observedThroughSCN", windowsState.EmptyThrough),
		zap.Uint64("failedStartSCN", windowsState.FailedFrom), zap.Uint64("failedEndSCN", windowsState.FailedThrough))
	lobs, reader, err := m.prepareLOBs(ctx)
	if err != nil {
		return err
	}
	if reader != nil {
		defer reader.conn.Close()
	}
	var lo uint64
	snapshotDB := cfg.SnapshotDB
	if snapshotDB == nil {
		snapshotDB = cfg.DB
	}
	snapshotSCN, restart, inSnapshot, err := parseSnapshotPosition(start.Position)
	switch {
	case err != nil:
		return err
	case inSnapshot:
		m.snapshotFile, m.snapshotSeq = start.Position.File, start.CommitSeq
		switch {
		case DatafileSnapshotPosition(start.Position) && cfg.Datafile == nil:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"checkpoint %s is inside a datafile snapshot: resume it with --snapshot=datafile and its copies", start.Position))
		case DatafileSnapshotPosition(start.Position):
			if err := m.snapshotDatafile(ctx, snapshotDB, snapshotSCN, restart, sink); err != nil {
				return err
			}
		default:
			asIs := CurrentSnapshot(start.Position)
			if err := m.checkSnapshotProjection(lobs); err != nil {
				return err
			}
			var h *hybrid
			if m.hybridEligible(asIs) {
				// the stream starts now, and the objects stream as they are
				// copied (hybrid.go)
				if h, err = m.startHybrid(ctx, snapshotDB, snapshotSCN, sink, start.CommitSeq); err != nil {
					return err
				}
			}
			if h != nil {
				defer h.stop()
				sink = h
				break
			}
			if err := m.snapshot(ctx, snapshotDB, snapshotSCN, asIs, sink); err != nil {
				return err
			}
			seq, err := CommitSeq(snapshotSCN, heartbeatOrder)
			if err != nil {
				return errUnsupported(err.Error())
			}
			// Streaming continues where the snapshot left off; commits at or
			// before the snapshot SCN sort below this checkpoint and are skipped.
			if _, err := sink.Apply(ctx, &externalsource.Txn{CommitSeq: seq, Position: restartPosition(restart)}); err != nil {
				return err
			}
		}
		lo = restart
	case !start.Position.IsZero():
		if start.Position.File != positionFile {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("checkpoint position %s was not written by the LogMiner source", start.Position))
		}
		lo = start.Position.Offset
	case cfg.StartSCN > 0:
		lo = cfg.StartSCN
	default:
		waiting := false
		for lo == 0 {
			if lo, err = m.currentSCN(ctx); err != nil {
				return err
			}
			if lo == 0 {
				if !waiting {
					log.Warn("oracle logminer waiting for every enabled redo thread before choosing a start SCN",
						zap.Int("redoThreads", m.threads))
					waiting = true
				}
				if err := sleep(ctx, cfg.PollInterval); err != nil {
					return nil
				}
			}
		}
	}
	// A restart reads every change from lo, where the first change of a
	// transaction open across the checkpoint can be: the session starts at
	// the start of its redo log (sessionStart).
	if cfg.SnapshotOnly {
		want := start.CommitSeq
		if inSnapshot {
			want, err = CommitSeq(snapshotSCN, heartbeatOrder)
			if err != nil {
				return err
			}
		}
		durable, ok := sink.(interface {
			Persisted() externalsource.Checkpoint
		})
		if !ok || start.Position.IsZero() || CurrentSnapshot(start.Position) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("snapshot only LogMiner requires a fixed SCN and a durable target checkpoint")
		}
		for durable.Persisted().CommitSeq < want {
			if err := externalsource.Wait(ctx, 100*time.Millisecond); err != nil {
				return err
			}
		}
		return nil
	}
	restartSCN := lo
	catalog := ""
	if cfg.PDB != "" {
		catalog = strings.ToUpper(cfg.PDB) + "."
	}
	resnap := cfg.Resnapshot
	recoverLive := cfg.SkipUndecoded && !cfg.Fusion && cfg.Replay == nil && cfg.Resnapshot == nil
	if resnap != nil && (inSnapshot || ResnapshotDone(start.CommitSeq, resnap.SCN)) {
		resnap = nil
	}
	requireStart := cfg.Fusion || cfg.AfterSCN
	newAsm := func(covered uint64) *assembler {
		a := newAssembler(cfg.Tables, cfg.Views, catalog, cfg.MaxTxnRows)
		a.rowLocators = cfg.RowLocators
		a.lobs, a.covered, a.resnap, a.nodict = lobs, covered, newResnapshotCover(resnap), m.nodict
		a.skipUndecoded = cfg.SkipUndecoded
		a.runtimePolicies = cfg.RuntimePolicies
		if cfg.OriginTable != "" {
			a.originTable = catalog + cfg.OriginTable
			a.originSite = cfg.OriginSite
			a.originSites = append([]string(nil), cfg.OriginSites...)
		}
		if cfg.IgnoreTableDDL != nil {
			a.ignoreTableDDL = func(table, ddl string) (bool, error) {
				ignore, err := cfg.IgnoreTableDDL(table, ddl)
				if err != nil || !ignore {
					return ignore, err
				}
				// The consumer keeps its results, but the decoder must learn
				// about newly added LOB columns before reading subsequent redo.
				if err := m.refreshLOBColumns(ctx, a, table); err != nil {
					return false, err
				}
				return true, nil
			}
		}
		if len(lobs) != 0 || requireStart {
			a.trackStarts(cfg.LOBLookback)
		} else if recoverLive {
			a.trackRecoveryStarts()
		}
		if requireStart {
			a.completeTransactions = true
			a.completeTransaction = func(r minedRow) error { return m.completeTransaction(ctx, a, r) }
		}
		return a
	}
	var covered uint64
	switch {
	case inSnapshot:
		// Mining restarts below the snapshot (PrepareSnapshot).
		covered, _ = CommitSeq(snapshotSCN, heartbeatOrder)
	case !start.Position.IsZero():
		covered = start.CommitSeq
	}
	var replayFloor uint64
	if cfg.Replay != nil {
		replayFloor, err = CommitSeq(cfg.Replay.Through, heartbeatOrder)
		if err != nil {
			return errUnsupported(err.Error())
		}
		covered = max(covered, replayFloor)
	}
	// A snapshot copies everything again, and a fresh start has no checkpoint
	// to resume from, so any journal state of a previous run is discarded.
	if m.journal != nil && (inSnapshot || start.Position.IsZero()) {
		if err := m.journal.clear(); err != nil {
			return err
		}
	}
	if inSnapshot || !start.Position.IsZero() {
		lo = m.sessionStart(ctx, lo)
	}
	// A journal lets a restart resume from the log boundary of the downstream
	// ack instead of the oldest open transaction: the open transactions and
	// their rows before the boundary are restored, and the rows at or after it
	// are mined again.
	var (
		journalOpen   map[string]*openTxn
		journalStarts map[string]txnStart
		journalLocks  map[string][]lobRowID
	)
	if m.journal != nil && !inSnapshot && !start.Position.IsZero() {
		open, starts, locks, minedSCN, ok, err := m.journal.load(ctx)
		if err != nil {
			return err
		}
		if ok {
			for _, pending := range open {
				if len(pending.ddl) != 0 || len(pending.ddlCatalogRows) != 0 {
					for _, entry := range open {
						entry.rows.close()
					}
					return errUnsupported("Oracle DDL journal requires ordered schema recovery before public replay")
				}
			}
			// Replay the committed transactions the downstream has not durably
			// acknowledged yet, in commit order; the applier skips the ones
			// the checkpoint already covers.
			var repair func(*externalsource.Txn, undecodedTxn) error
			// Reconstructing the original redo does not skip a change or
			// replace a View baseline. It remains available with self heal off.
			if !cfg.Fusion && cfg.Replay == nil && resnap == nil {
				repair = m.journalRedecoder(ctx, sink, lo, newAsm, reader)
			}
			if err := m.replayCommitted(ctx, sink, covered, repair); err != nil {
				return err
			}
			// Everything at or below minedSCN is now in the target (the
			// durable checkpoint or the replayed outbox): mining again covers
			// only later commits, and resumes from the open transactions'
			// starts rather than the ack.
			journalCovered, _ := CommitSeq(minedSCN, maxOrdinal)
			// The durable sink can already cover more than this journal:
			// fusion starts with its full snapshot boundary, and a crash can
			// leave buffered commits ahead of the last saved mining window.
			// Neither case requires reconstructing those covered commits.
			covered = max(covered, journalCovered, replayFloor)
			r := resumeSCN(open, minedSCN)
			boundary := m.sessionStart(ctx, r)
			for _, t := range open {
				if err := t.truncate(boundary); err != nil {
					return err
				}
			}
			journalOpen, journalStarts, journalLocks = open, starts, locks
			lo = boundary
		}
	}
	asm := newAsm(covered)
	defer func() { asm.close() }()
	if journalOpen != nil {
		asm.open = journalOpen
		asm.starts = journalStarts
		asm.locks = journalLocks
		for _, s := range journalStarts {
			if s.at.After(asm.lastStart) {
				asm.lastStart = s.at
			}
		}
	}
	if reader != nil {
		reader.catalog = catalog
	}
	if len(lobs) != 0 || requireStart || recoverLive {
		if m.query, m.args, err = contentsQuery(cfg.PDB, cfg.Tables, cfg.Views, true, "", m.objects()); err != nil {
			return err
		}
		m.queryStarts = true
	}
	if requireStart {
		m.query = fusionQuery(m.query)
	}
	if cfg.NoDictionary || cfg.Fusion && cfg.LiveJoin.Worker() || cfg.Replay != nil || cfg.Resnapshot != nil || cfg.LiveJoin.Worker() && len(lobs) > 0 {
		cfg.LiveJoin = nil
	}
	m.cfg.LiveJoin = cfg.LiveJoin
	// Keep a stable reader for live recovery as well as normal commits. Its
	// first session, if needed, is prepared off the mining loop.
	if cfg.LiveJoin != nil && !cfg.LiveJoin.Worker() {
		if reader == nil {
			reader = &lobReader{catalog: catalog, tables: map[string]*lobTable{}, maxTxn: cfg.LOBTxnMaxBytes, asOf: m.asOf, fusion: cfg.Fusion}
		} else {
			// prepareLOBs may share this map with the assembler's LOB metadata.
			reader.tables = maps.Clone(reader.tables)
		}
	}
	live, stopJoin, err := m.watchJoin(ctx, &cfg, asm, reader, sink.Watermark().CommitSeq)
	if err != nil {
		return err
	}
	defer stopJoin()
	clock := &scnClock{lag: cfg.Lag}
	var (
		windows, transactions int
		lastHeartbeat         time.Time
		waitingForThreads     bool
		emitted               int
		// applied is the time a window spent handing transactions on,
		// which mining does not cost the source.
		applied time.Duration
	)
	// copyAgain copies the objects of the resnapshot before the first
	// transaction or heartbeat after its SCN.
	copyAgain := func(seq uint64) error {
		if resnap == nil || ResnapshotCovers(seq, resnap.SCN) {
			return nil
		}
		r := resnap
		resnap = nil
		// A restart inside the copies mines from where the checkpoint before
		// them does, and skips their batches it has.
		pos := sink.Watermark().Position
		if pos.File != positionFile {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
				fmt.Sprintf("a resnapshot at SCN %d needs a stream checkpoint, not %s", r.SCN, pos))
		}
		names := make([]string, len(r.Objects))
		for i, o := range r.Objects {
			names[i] = o.Name
		}
		log.Info("oracle logminer copies objects again inside the stream", zap.Uint64("scn", r.SCN),
			zap.Strings("objects", names), zap.Bool("asIs", r.AsIs))
		if err := m.copyObjects(ctx, snapshotDB, r.Objects, r.SCN, r.AsIs, true, resnapshotBase, pos, sink); err != nil {
			var oe *network.OracleError
			if errors.As(err, &oe) && (oe.ErrCode == 1555 || oe.ErrCode == 8181 || oe.ErrCode == 1466) {
				// The stream took too long to reach the SCN: the recovery
				// takes the copies again at a later one.
				return &SchemaChangeError{Objects: names, SCN: r.SCN, err: errSchema(fmt.Sprintf(
					"the objects copied again cannot be read as of SCN %d any more: %v", r.SCN, err))}
			}
			return err
		}
		log.Info("oracle logminer copied objects again inside the stream", zap.Uint64("scn", r.SCN), zap.Strings("objects", names))
		return nil
	}
	var repairLive func(*externalsource.Txn, undecodedTxn) (bool, error)
	if recoverLive {
		repairLive = m.liveRedecoder(ctx, sink, newAsm, reader)
	}
	apply := func(txns []*externalsource.Txn) error {
		start := time.Now()
		defer func() { applied += time.Since(start) }()
		for _, txn := range txns {
			if err := copyAgain(txn.CommitSeq); err != nil {
				return err
			}
			emitted++
			// A committed transaction (not a heartbeat) advances the commit
			// watermark the positions report.
			if txn.SourceCommitID != "" {
				m.lastCommitSCN = txn.CommitSeq >> ordinalBits
			}
			// A transaction the checkpoint covers is skipped: its rows
			// need not, and may no longer, be mined or read again.
			covered := txn.CommitSeq <= sink.Watermark().CommitSeq
			if again, ok := asm.takeRedecode(txn.CommitSeq); ok && !covered {
				if err := m.redecode(ctx, asm, again, txn); err != nil {
					return err
				}
			}
			again := asm.undecodedTxns[txn.CommitSeq]
			delete(asm.undecodedTxns, txn.CommitSeq)
			recovered := false
			if repairLive != nil && !covered {
				var err error
				recovered, err = repairLive(txn, again)
				if err != nil {
					return err
				}
			}
			if reader != nil && !covered && !recovered {
				if err := reader.complete(ctx, txn); err != nil {
					return err
				}
			}
			if err := live.beforeApply(txn); err != nil {
				return err
			}
			accepted, err := sink.Apply(ctx, txn)
			if err != nil {
				return err
			}
			// A committed transaction the downstream has not durably
			// acknowledged is kept so a restart replays it from the journal,
			// which can no longer mine it from its first change.
			if accepted && txn.SourceCommitID != "" && (!cfg.Fusion || txn.CommitSeq > m.durableAck()) {
				m.committed = append(m.committed, txn)
				if m.journal != nil && len(txn.Undecoded) != 0 && again.xid != "" {
					if m.committedRecovery == nil {
						m.committedRecovery = make(map[uint64]undecodedTxn)
					}
					m.committedRecovery[txn.CommitSeq] = again
				}
			}
		}
		return nil
	}
	beat := func(hi uint64) error {
		hb, err := asm.heartbeat(hi)
		if err != nil {
			return err
		}
		if err := copyAgain(hb.CommitSeq); err != nil {
			return err
		}
		if _, err := sink.Apply(ctx, hb); err != nil {
			return err
		}
		lastHeartbeat = time.Now()
		return nil
	}
	defer func() {
		log.Info("oracle logminer capture stopped",
			zap.Uint64("nextSCN", lo), zap.Int("windows", windows), zap.Int("transactions", transactions),
			zap.Int("openTransactions", len(asm.open)))
	}()
	// lastWindow is when the last window started (Config.TailInterval).
	var lastWindow time.Time
	var safeWait time.Time
	log.Info("oracle logminer capture started", zap.Uint64("startSCN", lo), zap.Uint64("restartSCN", restartSCN), zap.String("pdb", cfg.PDB),
		zap.Strings("tables", cfg.Tables), zap.Duration("lag", cfg.Lag), zap.Int("redoThreads", m.threads))
	if m.standby {
		cfg.StandbyStall.Start(time.Now())
		defer cfg.StandbyStall.Stop()
	}
	if err := m.waitForStandbyStart(ctx, lo); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	for {
		if err := live.tick(m, lo); err != nil {
			return err
		}
		cur, err := m.currentSCN(ctx)
		if err != nil {
			return err
		}
		if cur == 0 {
			// A closed or starting RAC thread can still write redo below the
			// other instance's SCN when it reopens. Discard observations made
			// before it was ready, including those inside the lag interval.
			if !waitingForThreads {
				log.Warn("oracle logminer paused because an enabled redo thread is unavailable",
					zap.Uint64("nextSCN", lo), zap.Int("redoThreads", m.threads))
				waitingForThreads = true
			}
			clock.samples = nil
			if err := sleep(ctx, cfg.PollInterval); err != nil {
				return nil
			}
			continue
		}
		if waitingForThreads {
			log.Info("oracle logminer resumed after all enabled redo threads became available",
				zap.Uint64("nextSCN", lo), zap.Uint64("currentSCN", cur))
			waitingForThreads = false
		}
		if cur < lo && (windows > 0 || !start.Position.IsZero()) {
			return errPositionLost(fmt.Sprintf(
				"the lowest current SCN %d is behind the already mined SCN %d; check the RAC checkpoint and resnapshot any missing rows",
				cur, lo))
		}
		now := time.Now()
		// Redo written after the query can still carry the SCN it returned;
		// every lower SCN was written before, on every instance.
		if cfg.RuntimePolicies != nil {
			clock.lag = time.Duration(cfg.RuntimePolicies.Current().Policy.LogMinerLagMS) * time.Millisecond
		}
		clock.observe(now, cur-1)
		safe := min(clock.safe(now), cur-1)
		m.reportWatermarks(ctx, sink, safe)
		if safe < lo {
			if windows == 0 && safeWait.IsZero() {
				safeWait = now
				log.Info("oracle logminer waiting for first safe SCN", zap.Uint64("nextSCN", lo), zap.Uint64("safeSCN", safe))
			}
			if err := sleep(ctx, cfg.PollInterval); err != nil {
				return nil
			}
			continue
		}
		if !safeWait.IsZero() {
			log.Info("oracle logminer first safe SCN available", zap.Uint64("safeSCN", safe), zap.Duration("waitForSafeSCN", now.Sub(safeWait)))
			safeWait = time.Time{}
		}
		hi, err := windowsState.end(lo, safe, m.durableAck()>>ordinalBits)
		if err != nil {
			return err
		}
		if hi == safe {
			if wait := cfg.tailPause(lastWindow, time.Now()); wait > 0 {
				if err := sleep(ctx, wait); err != nil {
					return nil
				}
				continue
			}
		}
		if cfg.Replay != nil {
			if err := cfg.Replay.ValidateSession(ctx, m.conn); err != nil {
				return err
			}
		}
		lastWindow = time.Now()
		if hi < safe {
			// behind: the window ends where archived logs end, so that the
			// next one does not parse their redo again from their start
			if logs, err := m.logs(ctx, m.conn, lo, hi); err == nil {
				hi = windowsState.alignEnd(logs, lo, hi)
			}
		}
		if err := m.refreshObjects(ctx); err != nil {
			return err
		}
		emitted, applied = 0, 0
		asm.fromSCN = lo
		minedAt := time.Now()
		var (
			online uint64
			held   []*externalsource.Txn
		)
		stats := &miningStats{}
		if hi-lo+1 > windowsState.maximum {
			stats.rowLimit = maxSparseWindowRows
		}
		err = m.mineWindow(ctx, m.conn, lo, hi, m.query, m.args, &online, stats, func(r minedRow) error {
			if live.observe(r) {
				return nil
			}
			return asm.addOrdered(r, func(txns []*externalsource.Txn) error {
				var now []*externalsource.Txn
				now, held = holdOnline(held, txns, online)
				return apply(now)
			})
		})
		if err == nil {
			// The online logs the window read were not written again
			// while it mined them.
			stats.stage = "applyHeld"
			err = apply(held)
		}
		mined := time.Since(minedAt) - applied
		if err == nil {
			// No row after the window shares an SCN with the commits held
			// at its end.
			stats.stage = "flushCommits"
			var txns []*externalsource.Txn
			if txns, err = asm.flush(); err == nil {
				err = apply(txns)
			}
		}
		if err == nil {
			stats.stage = "complete"
		}
		stats.log(lo, hi, err, zap.Uint64("safeSCN", safe), zap.Int("openTransactions", len(asm.open)))
		if cfg.RuntimePolicies.DebugEnabled("logminer") {
			details := map[string]any{"startSCN": lo, "endSCN": hi, "safeSCN": safe, "currentSCN": cur, "stage": stats.stage, "miningMS": mined.Milliseconds(), "applyMS": applied.Milliseconds(), "emittedTransactions": emitted, "nextPauseMS": cfg.pause(mined).Milliseconds()}
			if err != nil {
				details["error"] = externalsource.RedactError(err).Error()
			}
			cfg.RuntimePolicies.DebugLog("logminer", "mining window finished", details)
		}
		if err != nil {
			if (stats.readTimeout || stats.rowLimitHit) && ctx.Err() == nil {
				exhausted, stateErr := windowsState.timedOut(lo, hi, max(stats.lastSCN, m.durableAck()>>ordinalBits))
				if stateErr != nil {
					return stateErr
				}
				log.Warn("oracle capture reduces its window before checkpoint recovery",
					zap.Uint64("startSCN", lo), zap.Uint64("endSCN", hi),
					zap.Bool("sparseRowLimitHit", stats.rowLimitHit),
					zap.Uint64("nextWindowSCNs", windowsState.Span), zap.Bool("minimumExhausted", exhausted))
				return &windowReadFailure{err: err, exhausted: exhausted}
			}
			return err
		}
		windows++
		transactions += emitted
		// A heartbeat ends every window with commits, which lets a stage
		// that groups transactions flush them, and moves the checkpoint over
		// idle windows at most once a second, so a restart does not mine
		// them again and old archives can be purged.
		if emitted > 0 || time.Since(lastHeartbeat) >= time.Second {
			if err := beat(hi); err != nil {
				return err
			}
		}
		// The journal keeps the open transactions and the collection position
		// of this window, so a restart resumes from hi instead of the oldest
		// open transaction.
		if m.journal != nil {
			if err := m.saveJournal(asm, hi); err != nil {
				return err
			}
		}
		if cfg.Replay != nil {
			if err := cfg.Replay.WindowDurable(ctx, hi); err != nil {
				return err
			}
		}
		// Include the heartbeat's consumer flush and journal persistence: a
		// fast source must not grow windows while the downstream is slow.
		cost := windowCost{rows: stats.rows, transactions: uint64(emitted), elapsed: time.Since(lastWindow)}
		// Count retained records as a conservative pressure signal without
		// walking unbounded transaction payloads or reading spilled row data.
		cost.retained = uint64(len(asm.open)) + uint64(len(asm.starts))
		for _, txn := range asm.open {
			cost.retained += uint64(txn.rows.len())
			if cost.retained >= maxSparseWindowRows/2 {
				break
			}
		}
		if err := windowsState.completed(lo, hi, cost); err != nil {
			return err
		}
		lo = hi + 1
		if hi == safe && !cfg.LiveJoin.Worker() && !cfg.LiveJoin.Pending() && m.streams(time.Now()) {
			end, err := m.tail(ctx, lo, asm, clock, apply, beat, func(readSCN uint64) {
				m.reportWatermarks(ctx, sink, readSCN)
			})
			if err != nil || ctx.Err() != nil {
				return err
			}
			if end.fresh {
				seq, err := CommitSeq(end.covered, heartbeatOrder)
				if err != nil {
					return errUnsupported(err.Error())
				}
				// Rebuild the in-memory assembler from the last heartbeat.
				// Keep the last complete journal window and its unacknowledged
				// outbox until the next window atomically replaces the mining
				// state. A crash before then can safely replay that older window.
				asm.close()
				nextAsm := newAsm(seq)
				*asm = *nextAsm
				lo = m.sessionStart(ctx, end.lo)
				continue
			}
		}
		if hi == safe {
			if err := externalsource.WaitPolicy(ctx, func() time.Duration { return cfg.pause(mined) }); err != nil {
				return nil
			}
		}
	}
}

// tailPause preserves the mining interval while letting the loop observe SCNs
// every poll. Sleeping until the next window would leave the safety clock
// with an old sample: the SCN observed on waking is not safe until Lag passes.
func (cfg *Config) tailPause(lastWindow, now time.Time) time.Duration {
	if cfg.TailInterval <= 0 || lastWindow.IsZero() {
		return 0
	}
	return max(0, min(cfg.TailInterval-now.Sub(lastWindow), cfg.PollInterval))
}

// pause is how long a capture that is caught up waits after a window that
// mined for mined (see Config.Duty).
func (cfg *Config) pause(mined time.Duration) time.Duration {
	wait := cfg.PollInterval
	duty, maxDelay := cfg.Duty, cfg.MaxDelay
	if cfg.RuntimePolicies != nil {
		p := cfg.RuntimePolicies.Current().Policy
		duty, maxDelay = p.LogMinerDuty, time.Duration(p.LogMinerMaxDelayMS)*time.Millisecond
	}
	if duty > 0 && duty < 1 {
		paced := time.Duration(float64(mined) * (1 - duty) / duty)
		if maxDelay > 0 {
			paced = min(paced, maxDelay)
		}
		wait = max(wait, paced)
	}
	return wait
}

func (m *miner) replayCommitted(ctx context.Context, sink externalsource.TxnSink, covered uint64, repair func(*externalsource.Txn, undecodedTxn) error) error {
	started, reported := time.Now(), time.Now()
	count := 0
	err := m.journal.replay(ctx, covered, func(txn *externalsource.Txn, again undecodedTxn) error {
		if repair != nil {
			if err := repair(txn, again); err != nil {
				return err
			}
		}
		if len(txn.Undecoded) != 0 && txn.CommitSeq > sink.Watermark().CommitSeq &&
			!allowsUndecoded(m.cfg.SkipUndecoded, m.cfg.RuntimePolicies) {
			return externalsource.RecoveryRequired(errUndecodable(fmt.Sprintf(
				"journal transaction at SCN %d remains undecoded and View catch up is disabled; checkpoint and journal retained",
				txn.CommitSeq>>ordinalBits)))
		}
		if _, err := sink.Apply(ctx, txn); err != nil {
			return err
		}
		count++
		if time.Since(reported) >= 30*time.Second {
			log.Info("oracle logminer journal replay progress", zap.Int("transactions", count),
				zap.Duration("elapsed", time.Since(started)), zap.Uint64("commitSeq", txn.CommitSeq))
			reported = time.Now()
		}
		// Delivery, including an already accepted replay, is not a durable
		// acknowledgement. The image remains in the journal, not in another
		// in-memory copy; saveJournal reclaims only what durableAck covers.
		return nil
	})
	if err == nil && count > 0 {
		log.Info("oracle logminer replayed committed journal transactions", zap.Int("transactions", count),
			zap.Duration("elapsed", time.Since(started)))
	}
	return err
}

// saveJournal persists the open transactions, their collection position, and
// the committed transactions the downstream has not durably acknowledged yet,
// reclaiming the committed ones it has.
func (m *miner) saveJournal(asm *assembler, minedSCN uint64) error {
	if len(asm.committedDDL) != 0 {
		return errUnsupported("Oracle committed DDL requires a durable schema outbox before advancing the journal")
	}
	ack := m.durableAck()
	if err := m.journal.save(asm.open, asm.starts, asm.locks, m.committed, minedSCN, ack, m.committedRecovery); err != nil {
		return err
	}
	// All unacknowledged images now live in the journal. Do not retain or
	// reserialize them during every subsequent mining window.
	m.committed = nil
	m.committedRecovery = nil
	m.lastMinedSCN = minedSCN
	return nil
}

// miner owns one LogMiner session.
type miner struct {
	conn  *sql.Conn
	cfg   Config
	query string
	args  []any
	// committedRecovery is saved atomically with the pending outbox images,
	// then released. Older journals simply have no optional recovery hint.
	committedRecovery map[uint64]undecodedTxn
	// snapshotFile is the checkpoint position file of snapshot batches.
	snapshotFile string
	// snapshotSeq is the CommitSeq of the checkpoint the snapshot resumes
	// from.
	snapshotSeq uint64
	// asOf tells whether rows are read again as of their commit SCN.
	asOf *asOf
	// resetlogs is the SCN the incarnation of the database started at.
	resetlogs uint64
	// threads counts the enabled redo threads at the start, one per
	// instance of a RAC database.
	threads int
	// onlineLogNextChange says V$LOG has NEXT_CHANGE#. Oracle 10g does not;
	// its ended online logs get their boundary from the current incarnation's
	// V$LOG_HISTORY or V$ARCHIVED_LOG record instead.
	onlineLogNextChange bool
	// noStream says the database has no continuous sessions; streamAfter
	// is when windows that took over from one hand back (Config.Stream).
	noStream    bool
	streamAfter time.Time
	// rowIDConn reads by ROWID the rows of the transactions that a session
	// mined from their start, in the container of the tables.
	rowIDConn *sql.Conn
	// nodict holds the definitions of the tracked tables when mining without
	// a dictionary, read through dictConn; standby says the database is a
	// physical standby, whose redo is mined from its archived logs.
	nodict   *nodictDict
	dictConn *sql.Conn
	standby  bool
	// journal, when set, keeps the open transactions and collection position
	// across restarts.
	journal *journal
	// committed holds this window's new transactions until saveJournal
	// persists them. Older unacknowledged images stay only in the journal.
	committed []*externalsource.Txn
	// durableAck returns the durable checkpoint the downstream holds, which
	// the committed outbox is reclaimed below.
	durableAck func() uint64
	// lastMinedSCN and lastCommitSCN are the collection position the journal
	// last persisted and the SCN of the last committed transaction emitted;
	// lastReport is when the positions were last logged (reportWatermarks).
	lastMinedSCN  uint64
	lastCommitSCN uint64
	lastReport    time.Time
	// queryStarts says query selects the start of every transaction.
	queryStarts bool
	// dumpLimitWarned limits the warning that a mining session cannot
	// limit its trace file to one.
	dumpLimitWarned bool
}

// sessionDumpLimit is the largest trace file of a mining session. LogMiner
// writes a dump of about 2 KB into it for each change it decodes with a
// dictionary that no longer fits the change, such as the rows an ALTER
// TABLE ... ADD ... DEFAULT filled before a later DROP COLUMN: mining that
// redo can write gigabytes into the trace directory of the database.
const sessionDumpLimit = "32M"

// limitDumps limits the trace file of a mining session to sessionDumpLimit
// where the database leaves it unlimited, as it does by default; a smaller
// limit set on the database stays.
func (m *miner) limitDumps(ctx context.Context, conn *sql.Conn) {
	if m.cfg.Dameng {
		return
	}
	var value string
	err := conn.QueryRowContext(ctx, "SELECT VALUE FROM V$PARAMETER WHERE NAME = 'max_dump_file_size'").Scan(&value)
	if err == nil && !strings.EqualFold(strings.TrimSpace(value), "unlimited") {
		return
	}
	if err == nil {
		_, err = conn.ExecContext(ctx, "ALTER SESSION SET MAX_DUMP_FILE_SIZE = '"+sessionDumpLimit+"'")
	}
	if err != nil && !m.dumpLimitWarned && ctx.Err() == nil {
		m.dumpLimitWarned = true
		log.Warn("oracle logminer cannot limit the trace files of its sessions; decoding changes that no longer "+
			"fit the dictionary can write large trace files on the database", zap.Error(err))
	}
}

// SetSessionFormats fixes the text formats of dates, timestamps and numbers
// in SQL_REDO and in snapshot queries.
func SetSessionFormats(ctx context.Context, conn *sql.Conn) error {
	for _, stmt := range []string{
		"ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'",
		"ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9'",
		"ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM'",
		"ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'",
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

func (m *miner) prepare(ctx context.Context) error {
	if err := SetSessionFormats(ctx, m.conn); err != nil {
		return err
	}
	m.limitDumps(ctx, m.conn)
	if err := m.conn.QueryRowContext(ctx, "SELECT RESETLOGS_CHANGE# FROM V$DATABASE").Scan(&m.resetlogs); err != nil {
		return err
	}
	if err := m.conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM V$THREAD WHERE ENABLED <> 'DISABLED'").Scan(&m.threads); err != nil {
		return err
	}
	var err error
	if m.onlineLogNextChange, err = hasOnlineLogNextChange(ctx, m.conn); err != nil {
		return err
	}
	if len(m.cfg.Tables) == 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("LogMiner needs at least one table")
	}
	if err := m.prepareNoDictionary(ctx); err != nil {
		return err
	}
	query, args, err := contentsQuery(m.cfg.PDB, m.cfg.Tables, m.cfg.Views, false, "", m.objects())
	if err != nil {
		return err
	}
	m.query, m.args = query, args
	return nil
}

func hasOnlineLogNextChange(ctx context.Context, conn *sql.Conn) (bool, error) {
	var columns int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_TAB_COLUMNS
 WHERE OWNER = 'SYS' AND TABLE_NAME = 'V_$LOG' AND COLUMN_NAME = 'NEXT_CHANGE#'`).Scan(&columns); err != nil {
		return false, err
	}
	return columns != 0, nil
}

// redecode mines a committed transaction again, from its start to its commit,
// in a LogMiner session of its own, and replaces its rows: the window that
// read its commit could not decode its LOB changes.
func (m *miner) redecode(ctx context.Context, asm *assembler, again redecodeTxn, txn *externalsource.Txn) error {
	commit := txn.CommitSeq >> ordinalBits
	if !again.redecode() {
		return m.readRowIDs(ctx, asm, again, txn)
	}
	if again.start == 0 {
		return errUndecodable(fmt.Sprintf("LogMiner cannot decode the LOB changes of transaction %s, committed at SCN %d: "+
			"it started before the capture mined and the checkpoint kept (--logminer-lob-lookback); "+
			"delete the checkpoint to take a new snapshot", again.xid, commit))
	}
	// Mining from the start of the transaction can take long before a first
	// row, like a snapshot query.
	db := m.cfg.SnapshotDB
	if db == nil {
		db = m.cfg.DB
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := SetSessionFormats(ctx, conn); err != nil {
		return err
	}
	m.limitDumps(ctx, conn)
	query, args, err := contentsQuery(m.cfg.PDB, m.cfg.Tables, m.cfg.Views, false, again.xid, m.objects())
	if err != nil {
		return err
	}
	if m.cfg.Fusion {
		query = fusionQuery(query)
	}
	sub := newAssembler(m.cfg.Tables, m.cfg.Views, asm.catalog, asm.maxRows)
	sub.rowLocators = asm.rowLocators
	sub.skipUndecoded = asm.skipUndecoded
	sub.runtimePolicies = asm.runtimePolicies
	sub.originTable, sub.originSite = asm.originTable, asm.originSite
	sub.originSites = append([]string(nil), asm.originSites...)
	sub.lobs, sub.strict, sub.nodict = asm.lobs, true, asm.nodict
	sub.ignoreTableDDL = asm.ignoreTableDDL
	var found []*externalsource.Txn
	err = m.mine(ctx, conn, again.start, commit, query, args, nil, func(r minedRow) error {
		txns, err := sub.add(r)
		found = append(found, txns...)
		return err
	})
	if err == nil {
		var txns []*externalsource.Txn
		txns, err = sub.flush()
		found = append(found, txns...)
	}
	if err != nil {
		return err
	}
	if len(found) != 1 {
		return errUndecodable(fmt.Sprintf("mining transaction %s again from SCN %d to its commit at SCN %d found %d commits",
			again.xid, again.start, commit, len(found)))
	}
	rows := found[0].Rows
	if len(sub.byRowID) != 0 {
		// The session mined in the CDB root; the rows are in the PDB.
		if m.cfg.PDB != "" {
			if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+quoteOracle(strings.ToUpper(m.cfg.PDB))); err != nil {
				return err
			}
		}
		named, err := readByRowID(ctx, conn, asm.lobs, asm.catalog, commit, m.asOf, sub.byRowID)
		if err != nil {
			return err
		}
		rows = append(rows, named...)
	}
	log.Info("oracle logminer mined a transaction again from its start to decode its LOB changes",
		zap.String("xid", again.xid), zap.Uint64("startSCN", again.start), zap.Uint64("commitSCN", commit),
		zap.Int("rows", len(found[0].Rows)), zap.Int("rowsByRowID", len(sub.byRowID)))
	txn.Rows, txn.Undecoded = rows, found[0].Undecoded
	return nil
}

// readRowIDs adds to a transaction that a session mined from its start the
// rows of its LOB changes that LogMiner could not decode, read by ROWID as of
// its commit, as mining it again would.
func (m *miner) readRowIDs(ctx context.Context, asm *assembler, again redecodeTxn, txn *externalsource.Txn) error {
	if m.rowIDConn == nil {
		db := m.cfg.SnapshotDB
		if db == nil {
			db = m.cfg.DB
		}
		conn, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		if err := SetSessionFormats(ctx, conn); err == nil && m.cfg.PDB != "" {
			_, err = conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+quoteOracle(strings.ToUpper(m.cfg.PDB)))
		}
		if err != nil {
			conn.Close()
			return err
		}
		m.rowIDConn = conn
	}
	rows, err := readByRowID(ctx, m.rowIDConn, asm.lobs, asm.catalog, txn.CommitSeq>>ordinalBits, m.asOf, again.rowIDs)
	if err != nil {
		m.rowIDConn.Close()
		m.rowIDConn = nil
		return err
	}
	txn.Rows = append(txn.Rows, rows...)
	return nil
}

// refreshLOBColumns updates only the decoder metadata of a table whose DDL
// the View consumer proved harmless. New LOB columns cannot be read by that
// consumer; a table newly containing LOBs therefore skips its LOB operations.
func (m *miner) refreshLOBColumns(ctx context.Context, asm *assembler, table string) error {
	owner, name, err := SplitTable(table)
	if err != nil {
		return err
	}
	conn, err := m.cfg.DB.Conn(ctx)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "refresh LogMiner column metadata")
	}
	defer conn.Close()
	if m.cfg.PDB != "" {
		if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+quoteOracle(strings.ToUpper(m.cfg.PDB))); err != nil {
			return ClassifyError(err)
		}
	}
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME FROM ALL_TAB_COLUMNS
 WHERE OWNER = :1 AND TABLE_NAME = :2 AND DATA_TYPE IN ('CLOB', 'NCLOB', 'BLOB', 'XMLTYPE') ORDER BY COLUMN_ID`, owner, name)
	if err != nil {
		return ClassifyError(err)
	}
	defer rows.Close()
	columns := map[string]bool{}
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			return ClassifyError(err)
		}
		columns[column] = true
	}
	if err := rows.Err(); err != nil {
		return ClassifyError(err)
	}
	if len(columns) == 0 {
		return nil
	}
	if asm.lobs == nil {
		asm.lobs = map[string]*lobTable{}
	}
	if existing := asm.lobs[table]; existing != nil {
		existing.lobs = columns
	} else {
		asm.lobs[table] = &lobTable{name: table, mode: lobSkip, lobs: columns}
	}
	return nil
}

// prepareLOBs finds the tracked tables with LOB columns, and returns the reader
// of the rows of those read at commit, with a session of its own, when there
// are any. On a server whose LogMiner loses the fractional seconds of
// TIMESTAMP values, the reader also reads the tables with such columns, and
// those whose long numbers the redo rounds, which the assembler handles as
// any other.
func (m *miner) prepareLOBs(ctx context.Context) (map[string]*lobTable, *lobReader, error) {
	conn, err := m.cfg.DB.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	keep := false
	defer func() {
		if !keep {
			conn.Close()
		}
	}()
	if err := SetSessionFormats(ctx, conn); err != nil {
		return nil, nil, err
	}
	if m.cfg.PDB != "" {
		if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+quoteOracle(strings.ToUpper(m.cfg.PDB))); err != nil {
			return nil, nil, err
		}
	}
	lobs, err := describeLOBTables(ctx, conn, &m.cfg)
	if err != nil {
		return nil, nil, err
	}
	var read []string
	for _, lt := range lobs {
		if lt.mode == lobRead {
			read = append(read, lt.name)
		}
	}
	if len(lobs) != 0 {
		log.Info("oracle logminer captures tables with LOB columns",
			zap.Int("tables", len(lobs)), zap.Strings("readAtCommit", read))
	}
	tables, readers := lobs, len(read)
	major, err := ServerMajor(ctx, conn)
	if err != nil {
		return nil, nil, err
	}
	if major > 0 && major < 11 {
		fractions, err := describeFractionTables(ctx, conn, &m.cfg, lobs)
		if err != nil {
			return nil, nil, err
		}
		if len(fractions) != 0 {
			tables = make(map[string]*lobTable, len(lobs)+len(fractions))
			maps.Copy(tables, lobs)
			maps.Copy(tables, fractions)
			readers += len(fractions)
		}
	}
	if major > 0 && major < 12 {
		numbers, err := describeNumberTables(ctx, conn, &m.cfg, tables)
		if err != nil {
			return nil, nil, err
		}
		if len(numbers) != 0 {
			tables = maps.Clone(tables)
			if tables == nil {
				tables = make(map[string]*lobTable, len(numbers))
			}
			maps.Copy(tables, numbers)
			readers += len(numbers)
		}
	}
	if readers == 0 {
		return lobs, nil, nil
	}
	keep = true
	return lobs, &lobReader{conn: conn, tables: tables, maxTxn: m.cfg.LOBTxnMaxBytes, asOf: m.asOf, fusion: m.cfg.Fusion}, nil
}

// contentsQuery selects the tracked rows of one PDB and every commit and
// rollback, and every start with starts. Commits and rollbacks are read from
// every container: XIDs are unique in the CDB, and only transactions with
// tracked rows are buffered. A non-empty xid, in hex, selects the rows of that
// transaction alone. Oracle binds placeholders in the order they appear in
// the text, so the arguments are appended in that order.
//
// Without a dictionary (objects not nil) LogMiner names the table of a change
// only by its object: the changes are selected by the objects of the tracked
// tables and their partitions, and their DDL, which LogMiner names, by the
// table.
func contentsQuery(pdb string, tables, views []string, starts bool, xid string, objects []uint64) (string, []any, error) {
	var (
		args  []any
		where strings.Builder
		terms int
		ends  = fmt.Sprintf("%d, %d", opCommit, opRollback)
		scope string
	)
	if starts {
		ends = fmt.Sprintf("%d, %d, %d", opStart, opCommit, opRollback)
	}
	if xid != "" {
		args = append(args, xid)
		scope = "XID = HEXTORAW(:1) AND "
	}
	if pdb != "" {
		args = append(args, strings.ToUpper(pdb))
		fmt.Fprintf(&where, "SRC_CON_NAME = :%d AND ", len(args))
	}
	fmt.Fprintf(&where, "OPERATION_CODE IN (%d, %d, %d, %d, %d, %d, %d, %d, %d, %d", opInsert, opDelete, opUpdate, opDDL,
		opLobLocator, opLobWrite, opLobTrim, opLobEraseDoc, opLobErase, opUnsupported)
	fmt.Fprintf(&where, ", %d, %d, %d", opXMLBegin, opXMLWrite, opXMLEnd)
	if objects != nil {
		// The rows a transaction locked tell the rows of its LOB locators.
		fmt.Fprintf(&where, ", %d, %d", opInternal, opSelectUpdate)
	}
	where.WriteString(") AND (")
	or := func() {
		if terms > 0 {
			where.WriteString(" OR ")
		}
		terms++
	}
	for _, t := range tables {
		owner, table, err := SplitTable(t)
		if err != nil {
			return "", nil, err
		}
		or()
		args = append(args, owner, table)
		if objects != nil {
			fmt.Fprintf(&where, "(OPERATION_CODE = %d AND SEG_OWNER = :%d AND TABLE_NAME = :%d)", opDDL, len(args)-1, len(args))
		} else {
			fmt.Fprintf(&where, "(SEG_OWNER = :%d AND TABLE_NAME = :%d)", len(args)-1, len(args))
		}
	}
	// An IN list holds 1000 expressions at most.
	for start := 0; start < len(objects); start += 1000 {
		ids := make([]string, 0, 1000)
		for _, obj := range objects[start:min(start+1000, len(objects))] {
			ids = append(ids, strconv.FormatUint(obj, 10))
		}
		or()
		fmt.Fprintf(&where, "DATA_OBJ# IN (%s)", strings.Join(ids, ", "))
	}
	// A change LogMiner cannot decode without a dictionary, as a LOB change
	// of a transaction the session did not mine from its start, names its
	// object only in TABLE_NAME.
	for start := 0; start < len(objects); start += 1000 {
		names := make([]string, 0, 1000)
		for _, obj := range objects[start:min(start+1000, len(objects))] {
			names = append(names, "'"+noDictObjectName(obj)+"'")
		}
		or()
		fmt.Fprintf(&where, "(OPERATION_CODE = %d AND DATA_OBJ# = 0 AND TABLE_NAME IN (%s))", opUnsupported, strings.Join(names, ", "))
	}
	if objects != nil {
		// XML continuations may omit the object. Keep their transaction and
		// document boundaries; the assembler resolves only proven identities.
		or()
		fmt.Fprintf(&where, "(OPERATION_CODE IN (%d, %d, %d) AND DATA_OBJ# = 0)", opXMLBegin, opXMLWrite, opXMLEnd)
	}
	// LogMiner leaves TABLE_NAME empty for View DDL, so every DDL of the
	// owners of the Views is read and matched by its text.
	owners := map[string]bool{}
	for _, v := range views {
		owner, _, err := SplitTable(v)
		if err != nil {
			return "", nil, err
		}
		if owners[owner] {
			continue
		}
		owners[owner] = true
		or()
		args = append(args, owner)
		fmt.Fprintf(&where, "(OPERATION_CODE = %d AND SEG_OWNER = :%d)", opDDL, len(args))
	}
	where.WriteString(")")
	// A LOB write carries the data it writes, which is read from the row
	// instead: its text is not fetched, and its continuations stand alone.
	if objects != nil {
		// Suppress BEGIN as well as WRITE before fetching rows from Oracle.
		return fmt.Sprintf(`SELECT SCN, THREAD#, OPERATION_CODE, RAWTOHEX(XID), NVL(SEG_OWNER, ' '), NVL(TABLE_NAME, ' '),
       DECODE(OPERATION_CODE, %d, 0, %d, 0, %d, 0, CSF), DECODE(OPERATION_CODE, %d, ' ', %d, ' ', %d, ' ', NVL(SQL_REDO, ' ')),
       TO_CHAR(TIMESTAMP, 'YYYY-MM-DD HH24:MI:SS'), ROLLBACK, NVL(ROW_ID, ' '),
       CASE WHEN STATUS = 2 AND INFO = 'Dictionary Mismatch' THEN 1 ELSE 0 END, NVL(DATA_OBJ#, 0), NVL(DATA_OBJV#, 0), NVL(DATA_OBJD#, 0)
  FROM V$LOGMNR_CONTENTS
 WHERE %s(OPERATION_CODE IN (%s) OR (%s))`, opLobWrite, opXMLWrite, opXMLBegin, opLobWrite, opXMLWrite, opXMLBegin, scope, ends, where.String()), args, nil
	}
	return fmt.Sprintf(`SELECT SCN, THREAD#, OPERATION_CODE, RAWTOHEX(XID), NVL(SEG_OWNER, ' '), NVL(TABLE_NAME, ' '),
       DECODE(OPERATION_CODE, %d, 0, %d, 0, CSF), DECODE(OPERATION_CODE, %d, ' ', %d, ' ', NVL(SQL_REDO, ' ')),
       TO_CHAR(TIMESTAMP, 'YYYY-MM-DD HH24:MI:SS'), ROLLBACK, NVL(ROW_ID, ' '),
       CASE WHEN STATUS = 2 AND INFO = 'Dictionary Mismatch' THEN 1 ELSE 0 END, NVL(DATA_OBJ#, 0), NVL(DATA_OBJV#, 0), NVL(DATA_OBJD#, 0)
  FROM V$LOGMNR_CONTENTS
 WHERE %s(OPERATION_CODE IN (%s) OR (%s))`, opLobWrite, opXMLWrite, opLobWrite, opXMLWrite, scope, ends, where.String()), args, nil
}

// currentSCN returns the lowest current SCN only when every enabled redo
// thread has an open instance. MIN ignores NULL and absent GV$DATABASE rows;
// either would otherwise let a surviving RAC instance move the checkpoint
// past redo that a recovering instance has not written yet. Zero means wait.
func (m *miner) currentSCN(ctx context.Context) (uint64, error) {
	if m.standby {
		return m.standbySCN(ctx)
	}
	var instances, open int
	var scn sql.NullInt64
	if err := m.conn.QueryRowContext(ctx,
		"SELECT COUNT(*), COUNT(CURRENT_SCN), MIN(CURRENT_SCN) FROM GV$DATABASE").
		Scan(&instances, &open, &scn); err != nil {
		return 0, err
	}
	if instances != m.threads || open != m.threads || !scn.Valid {
		return 0, nil
	}
	return uint64(scn.Int64), nil
}

// sessionStart is where a LogMiner session that must read every change from
// restart on starts: at the first SCN of the redo log that holds restart, the
// earliest of every thread, or at restart when no log is found. A session
// that starts at the SCN of a change can miss the redo records before it that
// the change spans, as of a row migrated or chained, and LogMiner reports the
// change UNSUPPORTED: a capture restarted there failed on it at every start.
// The changes before restart belong to transactions the checkpoint covers,
// which are skipped, or to tables not captured.
func (m *miner) sessionStart(ctx context.Context, restart uint64) uint64 {
	return m.redoBoundary(ctx, m.conn, restart)
}

func (m *miner) redoBoundary(ctx context.Context, conn *sql.Conn, restart uint64) uint64 {
	var first sql.NullInt64
	// The logs of the restart that are still there, of every thread, but
	// the current log of a closed thread, and no log that began more than
	// an hour before the latest of them: the current log of a thread that
	// is open but idle can have begun days ago, with the archives of the
	// other threads since gone.
	err := conn.QueryRowContext(ctx, `WITH LOGS AS (
SELECT FIRST_CHANGE#, FIRST_TIME FROM V$ARCHIVED_LOG
 WHERE STANDBY_DEST = 'NO' AND DELETED = 'NO' AND STATUS = 'A'
   AND RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE)
   AND FIRST_CHANGE# <= :1 AND NEXT_CHANGE# > :2
UNION ALL
SELECT L.FIRST_CHANGE#, L.FIRST_TIME FROM V$LOG L JOIN V$THREAD T ON T.THREAD# = L.THREAD#
 WHERE L.STATUS = 'CURRENT' AND T.STATUS = 'OPEN' AND L.FIRST_CHANGE# <= :3)
SELECT MIN(FIRST_CHANGE#) FROM LOGS WHERE FIRST_TIME >= (SELECT MAX(FIRST_TIME) FROM LOGS) - 1/24`,
		restart, restart, restart).Scan(&first)
	if err != nil {
		log.Warn("oracle logminer cannot find the redo log of its restart SCN, it mines from the restart SCN",
			zap.Uint64("restartSCN", restart), zap.Error(err))
		return restart
	}
	if !first.Valid || first.Int64 <= 0 || uint64(first.Int64) >= restart {
		return restart
	}
	return uint64(first.Int64)
}

// logs lists the redo logs of every thread for the window [lo, hi].
func (m *miner) logs(ctx context.Context, conn *sql.Conn, lo, hi uint64) ([]logFile, error) {
	// V$THREAD and V$LOG are read separately. A log switch between the
	// queries can make the current sequence newer than the thread snapshot.
	// Read the entire catalog again before mining anything; never invent an
	// ended log's boundary or advance the checkpoint past an unknown one.
	for attempt := 0; ; attempt++ {
		logs, err := m.logsOnce(ctx, conn, lo, hi)
		var pending *pendingLogBoundary
		if !errors.As(err, &pending) || attempt == 4 {
			return logs, err
		}
		if err := sleep(ctx, 100*time.Millisecond); err != nil {
			return nil, err
		}
	}
}

type pendingLogBoundary struct{ err error }

func (e *pendingLogBoundary) Error() string { return e.err.Error() }
func (e *pendingLogBoundary) Unwrap() error { return e.err }
func (e *pendingLogBoundary) Cause() error  { return e.err }

func (m *miner) logsOnce(ctx context.Context, conn *sql.Conn, lo, hi uint64) ([]logFile, error) {
	var (
		threads          []redoThread
		archived, online []logFile
		bounds           = make(map[uint64]seqBounds)
	)
	err := eachRow(ctx, conn, `SELECT THREAD#, STATUS, SEQUENCE# FROM V$THREAD`, nil,
		func(rows *sql.Rows) error {
			var (
				t      redoThread
				status string
			)
			if err := rows.Scan(&t.Thread, &status, &t.Sequence); err != nil {
				return err
			}
			t.Open = status == "OPEN"
			threads = append(threads, t)
			return nil
		})
	if err != nil {
		return nil, err
	}
	// The sequences of every thread around the window, whether their logs
	// are still there or not: they tell a thread that was closed.
	err = eachRow(ctx, conn, `SELECT THREAD#, NVL(MAX(CASE WHEN NEXT_CHANGE# <= :1 THEN SEQUENCE# END), 0),
       NVL(MIN(CASE WHEN FIRST_CHANGE# > :2 THEN SEQUENCE# END), 0)
  FROM V$ARCHIVED_LOG
 WHERE STANDBY_DEST = 'NO' AND RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE)
 GROUP BY THREAD#`, []any{lo, hi},
		func(rows *sql.Rows) error {
			var (
				thread uint64
				b      seqBounds
			)
			if err := rows.Scan(&thread, &b.before, &b.after); err != nil {
				return err
			}
			bounds[thread] = b
			return nil
		})
	if err != nil {
		return nil, err
	}
	err = eachRow(ctx, conn, `SELECT THREAD#, SEQUENCE#, FIRST_CHANGE#, NEXT_CHANGE#, NAME FROM V$ARCHIVED_LOG
 WHERE STATUS = 'A' AND DELETED = 'NO' AND NAME IS NOT NULL AND STANDBY_DEST = 'NO'
   AND RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE)
   AND NEXT_CHANGE# > :1 AND FIRST_CHANGE# <= :2 ORDER BY THREAD#, SEQUENCE#, DEST_ID`, []any{lo, hi},
		func(rows *sql.Rows) error {
			l := logFile{Archived: true}
			if err := rows.Scan(&l.Thread, &l.Sequence, &l.First, &l.Next, &l.Name); err != nil {
				return err
			}
			archived = append(archived, l)
			return nil
		})
	if err != nil {
		return nil, err
	}
	// Every online log that was written to, whether it overlaps the window
	// or not: they tell a thread whose redo ended or starts later. A physical
	// standby has none of the primary's: its redo is mined once archived.
	if m.standby {
		threads = standbyThreads(threads)
	} else if m.onlineLogNextChange {
		err = eachRow(ctx, conn, `SELECT l.THREAD#, l.SEQUENCE#, l.FIRST_CHANGE#, l.NEXT_CHANGE#, MIN(f.MEMBER)
  FROM V$LOG l JOIN V$LOGFILE f ON f.GROUP# = l.GROUP#
 WHERE l.STATUS <> 'UNUSED' AND (f.STATUS IS NULL OR f.STATUS <> 'INVALID')
 GROUP BY l.THREAD#, l.SEQUENCE#, l.FIRST_CHANGE#, l.NEXT_CHANGE#`, nil,
			func(rows *sql.Rows) error {
				var l logFile
				if err := rows.Scan(&l.Thread, &l.Sequence, &l.First, &l.Next, &l.Name); err != nil {
					return err
				}
				online = append(online, l)
				return nil
			})
	} else {
		err = m.logsWithoutOnlineNextChange(ctx, conn, threads, &online)
	}
	if err != nil {
		return nil, err
	}
	return selectLogs(threads, bounds, archived, online, lo, hi, m.resetlogs)
}

// logsWithoutOnlineNextChange lists online logs on Oracle 10g, whose V$LOG
// has no NEXT_CHANGE#. An ended log gets its exact boundary from the same
// incarnation and sequence in log history or the archive catalog. Only the
// current sequence of an open thread has an open-ended boundary.
func (m *miner) logsWithoutOnlineNextChange(ctx context.Context, conn *sql.Conn, threads []redoThread,
	online *[]logFile,
) error {
	byThread := make(map[uint64]redoThread, len(threads))
	for _, t := range threads {
		byThread[t.Thread] = t
	}
	return eachRow(ctx, conn, `SELECT l.THREAD#, l.SEQUENCE#, l.FIRST_CHANGE#, l.STATUS,
       NVL(MAX(h.NEXT_CHANGE#), MAX(a.NEXT_CHANGE#)), MIN(f.MEMBER)
  FROM V$LOG l
  JOIN V$LOGFILE f ON f.GROUP# = l.GROUP#
  LEFT JOIN V$LOG_HISTORY h ON h.THREAD# = l.THREAD# AND h.SEQUENCE# = l.SEQUENCE#
   AND h.RESETLOGS_CHANGE# = :1
  LEFT JOIN V$ARCHIVED_LOG a ON a.THREAD# = l.THREAD# AND a.SEQUENCE# = l.SEQUENCE#
   AND a.STANDBY_DEST = 'NO'
   AND a.RESETLOGS_CHANGE# = :2
 WHERE l.STATUS <> 'UNUSED' AND (f.STATUS IS NULL OR f.STATUS <> 'INVALID')
 GROUP BY l.THREAD#, l.SEQUENCE#, l.FIRST_CHANGE#, l.STATUS`, []any{m.resetlogs, m.resetlogs},
		func(rows *sql.Rows) error {
			var (
				l      logFile
				status string
				next   sql.NullInt64
			)
			if err := rows.Scan(&l.Thread, &l.Sequence, &l.First, &status, &next, &l.Name); err != nil {
				return err
			}
			t := byThread[l.Thread]
			if status == "CURRENT" && t.Open && t.Sequence == l.Sequence {
				l.Next = ^uint64(0)
			} else if next.Valid && next.Int64 >= 0 {
				l.Next = uint64(next.Int64)
			} else {
				return &pendingLogBoundary{err: errors.ErrExternalSourceCapture.FastGenByArgs(fmt.Sprintf(
					"online redo log sequence %d of thread %d has no trustworthy end SCN yet (status %s)",
					l.Sequence, l.Thread, status))}
			}
			*online = append(*online, l)
			return nil
		})
}

// eachRow runs a query on conn and passes each row to scan.
func eachRow(ctx context.Context, conn *sql.Conn, query string, args []any, scan func(*sql.Rows) error) error {
	rows, err := conn.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

const (
	logMinerAddFileOption = "SYS.DBMS_LOGMNR.ADDFILE"
	logMinerNewOption     = "SYS.DBMS_LOGMNR.NEW"
	addLogFilePLSQL       = "BEGIN SYS.DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :1, OPTIONS => %s); END;"
	startLogMinerPLSQL    = `BEGIN SYS.DBMS_LOGMNR.START_LOGMNR(STARTSCN => :1, ENDSCN => :2,
  OPTIONS => SYS.DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG + SYS.DBMS_LOGMNR.NO_ROWID_IN_STMT); END;`
	// startNoDictLogMinerPLSQL mines without a dictionary (nodict.go).
	startNoDictLogMinerPLSQL = `BEGIN SYS.DBMS_LOGMNR.START_LOGMNR(STARTSCN => :1, ENDSCN => :2,
  OPTIONS => SYS.DBMS_LOGMNR.NO_ROWID_IN_STMT); END;`
	endLogMinerPLSQL = "BEGIN SYS.DBMS_LOGMNR.END_LOGMNR; END;"
)

// errLogOverwritten tells that an online redo log was written again while a
// session mined it. LogMiner then reads the later sequence the log holds, and
// leaves out, without an error, the rest of the one it was given: the rows of
// the session can lack changes and commits. A restart mines that redo again,
// from its archived copy by then. It is a *LogOverwritten, not a plain
// ErrExternalSourceFeed, so the supervisor treats it as a clean restart rather
// than a repairable feed failure.
var errLogOverwritten = &LogOverwritten{err: errors.New("an online redo log was written again while LogMiner mined it")}

// mine runs LogMiner on conn over [lo, hi] and passes the rows query selects
// in redo order. When online is not nil, it is set before the first row to
// the first SCN of the online logs the session reads, zero when it reads
// archived logs only. Once the rows are read, mine fails with
// errLogOverwritten when an online log was written again meanwhile: the rows
// of SCNs from online on can be incomplete.
func (m *miner) mine(ctx context.Context, conn *sql.Conn, lo, hi uint64, query string, args []any, online *uint64,
	fn func(minedRow) error,
) error {
	return m.mineWindow(ctx, conn, lo, hi, query, args, online, &miningStats{}, fn)
}

type miningStats struct {
	stage                                    string
	files                                    []string
	rows, lastSCN                            uint64
	elapsed, setup, query, firstRow, consume time.Duration
	readTimeout                              bool
	rowLimit                                 uint64
	rowLimitHit                              bool
}

// This application signature identifies the exact query text, not Oracle's
// SQL_ID. Bind values are deliberately excluded from both the signature and log.
func contentsQuerySignature(query string) string {
	sum := sha256.Sum256([]byte(query))
	return fmt.Sprintf("%x", sum[:8])
}

func (s *miningStats) failedRead(ctx context.Context, err error) error {
	var timeout net.Error
	s.readTimeout = ctx.Err() == nil && errors.As(err, &timeout) && timeout.Timeout()
	return err
}

func (s *miningStats) log(lo, hi uint64, err error, more ...zap.Field) {
	fields := []zap.Field{
		zap.Uint64("startSCN", lo), zap.Uint64("endSCN", hi), zap.Uint64("windowSCNs", hi-lo+1),
		zap.String("phase", s.stage), zap.Int("logFiles", len(s.files)), zap.Strings("files", s.files[:min(8, len(s.files))]),
		zap.Uint64("rows", s.rows), zap.Uint64("lastReturnedSCN", s.lastSCN), zap.Duration("elapsed", s.elapsed),
		zap.Uint64("sparseRowLimit", s.rowLimit), zap.Bool("sparseRowLimitHit", s.rowLimitHit),
		zap.Duration("setupTime", s.setup), zap.Duration("queryTime", s.query), zap.Duration("firstRowTime", s.firstRow),
		zap.Duration("readTime", s.elapsed-s.consume), zap.Duration("consumeTime", s.consume),
	}
	fields = append(fields, more...)
	if err != nil {
		log.Warn("oracle capture window failed", append(fields, zap.Error(err))...)
	} else {
		log.Info("oracle capture window completed", fields...)
	}
}

func (m *miner) mineWindow(ctx context.Context, conn *sql.Conn, lo, hi uint64, query string, args []any, online *uint64,
	stats *miningStats, fn func(minedRow) error,
) error {
	begun := time.Now()
	var rows *sql.Rows
	started := false
	defer func() {
		stats.elapsed = time.Since(begun)
		// A timed out protocol stream is not reusable. Do not wait for another
		// network deadline while trying to end the failed mining session.
		if stats.readTimeout {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		if rows != nil {
			_ = rows.Close()
		}
		if started && !stats.readTimeout {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if _, err := conn.ExecContext(cleanup, endLogMinerPLSQL); err != nil {
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			}
		}
	}()
	stats.stage = "listLogs"
	logs, err := m.logs(ctx, conn, lo, hi)
	if err != nil {
		return err
	}
	if online != nil {
		*online = onlineFrom(logs)
	}
	for i, l := range logs {
		stats.files = append(stats.files, l.Name)
		option := logMinerAddFileOption
		if i == 0 {
			option = logMinerNewOption
		}
		stats.stage = "addLog"
		if _, err := conn.ExecContext(ctx, fmt.Sprintf(addLogFilePLSQL, option), l.Name); err != nil {
			return stats.failedRead(ctx, err)
		}
	}
	start := startLogMinerPLSQL
	if m.cfg.NoDictionary {
		start = startNoDictLogMinerPLSQL
	}
	stats.stage = "start"
	if _, err := conn.ExecContext(ctx, start, lo, hi); err != nil {
		return stats.failedRead(ctx, err)
	}
	started = true
	stats.setup = time.Since(begun)
	log.Info("oracle logminer executes contents query", zap.Uint64("startSCN", lo), zap.Uint64("endSCN", hi),
		zap.String("querySignature", contentsQuerySignature(query)))
	stats.stage = "query"
	queryAt := time.Now()
	rows, err = conn.QueryContext(ctx, query, args...)
	stats.query = time.Since(queryAt)
	if err != nil {
		return stats.failedRead(ctx, err)
	}
	stats.stage = "fetch"
	for rows.Next() {
		if stats.rows == 0 {
			stats.firstRow = time.Since(queryAt)
		}
		r, err := scanRow(rows)
		if err != nil {
			stats.stage = "scan"
			return err
		}
		stats.rows++
		stats.lastSCN = r.SCN
		if stats.rowLimit != 0 && stats.rows > stats.rowLimit {
			stats.rowLimitHit = true
			// Do not flush the partial window or issue its heartbeat. The
			// caller persists a smaller window and replays from durable state,
			// preserving open transactions and same-SCN commit ordinals.
			return errors.ErrExternalSourceFeed.GenWithStackByArgs(fmt.Sprintf(
				"sparse capture window exceeds %d returned records; retry with a smaller window", stats.rowLimit))
		}
		stats.stage = "consume"
		consumeAt := time.Now()
		err = fn(r)
		stats.consume += time.Since(consumeAt)
		if err != nil {
			return err
		}
		stats.stage = "fetch"
	}
	if err := rows.Err(); err != nil {
		return stats.failedRead(ctx, err)
	}
	stats.stage = "verifyOnline"
	if err := checkOnline(ctx, conn, logs); err != nil {
		return err
	}
	stats.stage = "complete"
	return nil
}

// onlineFrom returns the first SCN of the online logs among logs, zero when
// they are all archived.
func onlineFrom(logs []logFile) uint64 {
	var from uint64
	for _, l := range logs {
		if !l.Archived && (from == 0 || l.First < from) {
			from = l.First
		}
	}
	return from
}

// checkOnline fails with errLogOverwritten when an online log of logs holds
// another sequence now. A log is written again from its start when the
// database switches to it, which changes its sequence: one that kept its
// sequence was not written again while the session mined it.
func checkOnline(ctx context.Context, conn *sql.Conn, logs []logFile) error {
	for _, l := range logs {
		if l.Archived {
			continue
		}
		var seq uint64
		err := conn.QueryRowContext(ctx, `SELECT l.SEQUENCE# FROM V$LOG l JOIN V$LOGFILE f ON f.GROUP# = l.GROUP#
 WHERE l.THREAD# = :1 AND f.MEMBER = :2`, l.Thread, l.Name).Scan(&seq)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if seq != l.Sequence {
			return fmt.Errorf("%w: %s held sequence %d of thread %d, it holds %d now", errLogOverwritten, l.Name, l.Sequence, l.Thread, seq)
		}
	}
	return nil
}

// holdOnline splits the transactions a window completed into those it applies
// now and those it holds until the end of the window: every one from the
// first that commits in an online log on, which can turn out to be
// incomplete (mine). held are the transactions held already.
func holdOnline(held, txns []*externalsource.Txn, online uint64) (now, stillHeld []*externalsource.Txn) {
	i := 0
	for len(held) == 0 && i < len(txns) && (online == 0 || txns[i].CommitSeq>>ordinalBits < online) {
		i++
	}
	return txns[:i], append(held, txns[i:]...)
}

// scanRow reads a row of the contents query.
func scanRow(rows *sql.Rows) (minedRow, error) {
	var (
		r                       minedRow
		csf, rollback, mismatch int
	)
	if err := rows.Scan(&r.SCN, &r.Thread, &r.Op, &r.XID, &r.Owner, &r.Table, &csf, &r.Redo, &r.Timestamp,
		&rollback, &r.RowID, &mismatch, &r.DataObj, &r.DataObjV, &r.DataObjD); err != nil {
		return r, err
	}
	r.CSF = csf == 1
	r.Rollback = rollback == 1
	r.Mismatch = mismatch == 1
	return r, nil
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// CaptureFailure reports whether err is a failure of the capture at the
// source, as of Oracle or of LogMiner decoding the redo, rather than of the
// target: skipping the capture ahead can get past it.
func CaptureFailure(err error) bool {
	var timeout *windowReadFailure
	if errors.As(err, &timeout) {
		return false
	}
	var snapshot *snapshotReadFailure
	if errors.As(err, &snapshot) {
		return false
	}
	var oe *network.OracleError
	if errors.As(err, &oe) {
		// a lost connection, or an instance that is down, says nothing of
		// the change the capture is at; neither do a lack of temp space or
		// memory, a missing privilege or a canceled call
		switch oe.ErrCode {
		case 1033, 1034, 1089, 1090, 1092, 3113, 3114, 3135, 12170, 12500, 12505, 12514, 12516, 12518, 12519,
			12520, 12528, 12537, 12541, 12543, 12545, 12547, 12560, 12571, 25408,
			1013, 1031, 1652, 4030, 4031:
			return false
		}
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "LogMiner") || strings.Contains(msg, "redo log")
}
