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

// Package mysqlbinlog captures the changes of MySQL tables from the binlog,
// as a replica does, and copies the tables first.
//
// The binlog is read with the replication protocol of go-mysql. With
// binlog_format=ROW, binlog_row_image=FULL and binlog_row_metadata=FULL, every
// row event carries whole row images and its table map the column names, so a
// row is always read with the definition its table had when it was written:
// no schema history is needed across DDL. Transactions are applied in commit
// order and the checkpoint is the binlog position after the last applied one.
//
// The initial snapshot takes a binlog position while the captured tables are
// read locked for a moment, so that no transaction of theirs is committing,
// then copies the tables in chunks of their key without any lock, and streams
// from that position afterwards; see snapshot.
package mysqlbinlog

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	dmysql "github.com/go-sql-driver/mysql"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

func errPositionLost(msg string) error {
	return externalsource.RecoveryRequired(errors.ErrExternalSourceFeed.GenWithStackByArgs(msg))
}
func errUnsupported(msg string) error { return errors.ErrExternalSourceFeed.GenWithStackByArgs(msg) }
func errSchema(msg string) error      { return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(msg) }

// targetError marks an error of the sink, which reports target errors in the
// MySQL protocol too: ClassifyError leaves it as it is.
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

// ClassifyError turns MySQL errors of the source that a restart cannot fix
// into fatal errors; everything else, such as a lost connection, stays
// retryable.
func ClassifyError(err error) error {
	if err == nil {
		return nil
	}
	var te targetError
	if errors.As(err, &te) {
		return te.error
	}
	var (
		code uint16
		msg  string
	)
	var driverErr *dmysql.MySQLError
	var replErr *gomysql.MyError
	switch {
	case errors.As(err, &driverErr):
		code, msg = driverErr.Number, driverErr.Message
	case errors.As(err, &replErr):
		code, msg = replErr.Code, replErr.Message
	default:
		return err
	}
	switch code {
	case 1044, 1045, 1049, 1142, 1143, 1227, 1370, 3118:
		// access denied, unknown database or table, missing privilege,
		// locked account
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
			"the MySQL capture user cannot run the capture: "+msg)
	case 1146:
		return errors.WrapError(errors.ErrExternalSourceObjectMissing, err,
			"a captured MySQL table or View does not exist: "+msg)
	case 1356:
		// a View reads a table or column that no longer exists
		return errors.WrapError(errors.ErrExternalSourceSchemaDrift, err, "a captured View is invalid: "+msg)
	case 1236:
		// the binlog cannot be sent from the requested position
		return externalsource.RecoveryRequired(errors.WrapError(errors.ErrExternalSourceFeed, err,
			"the server cannot send the binlog from the checkpoint: "+msg+"; checkpoint retained; restore continuous source logs or perform an explicit reconciled rebuild"))
	}
	return err
}

// DDLPlan durably publishes one ordered schema barrier and returns the exact
// native definitions used by following row events. The planner must use its
// persisted catalog at this log position, never the latest source catalog.
type DDLPlan func(*externalsource.Txn) ([]*Table, error)

// Config configures a MySQL source.
type Config struct {
	LiveJoin        *externalsource.TableJoin
	OceanBaseBinlog *sql.DB
	// ConsistentSnapshot coordinates all mapped InnoDB tables and captures
	// complete binlog transactions concurrently into a bounded disk spool.
	ConsistentSnapshot  bool
	SealPosition        BinlogSealer
	PrepareSnapshotSeal BinlogProofPreparer
	ProofTimeout        time.Duration
	ProofAnchor         externalsource.Position
	startSeal           string
	readOnlyPoint       *ReadOnlyCheckpoint // Complete GTID coverage verified on the actual dump.
	readOnlyRuntime     *readOnlyRuntime    // Shared by capture, snapshot windows and actual owner delivery.
	// Optional time-only owner delivery; never invoked by the initial capture/spool.
	readOnlyIdle         *readOnlyIdleSpec
	readOnlyFrontier     func(externalsource.Position, *replication.PreviousGTIDsEvent) error // After every fully spooled physical event.
	freezeClock          bool                                                                 // Owned by native clock windows/copy; not a CLI admission flag.
	snapshotClock        *ReadClock
	PrepareClockSnapshot ClockSnapshotFactory
	SnapshotStartTimeout time.Duration
	// SnapshotWorkers bounds concurrent initial table/View readers; zero uses one.
	SnapshotWorkers      int
	SnapshotSlices       int
	SnapshotSliceMinRows int64
	SnapshotPlanTimeout  time.Duration
	PlanViewSnapshot     SnapshotViewPlanner
	// ResumeSnapshot reconciles all targets against this new read view. It
	// runs with concurrent capture but no target row publication; only a
	// successful durable repair permits the streaming boundary to be saved.
	ResumeSnapshot func(context.Context, *sql.Conn, externalsource.Position) error
	PlanDDL        func(database, statement string, sqlMode uint64) (DDLPlan, error)

	// CompleteTxnBytes disables partial publication and bounds whole shared transactions; zero keeps legacy splitting.
	CompleteTxnBytes    int
	FailoverServers     map[string]bool
	failoverSeed        gomysql.GTIDSet
	retentionCheckpoint func() externalsource.Checkpoint
	// SpillLargeTransactions keeps ordinary consistent capture commit-aligned
	// when an open transaction exceeds its in-memory row or byte budget.
	SpillLargeTransactions bool
	// completeGTIDs emits every complete transaction, including uncaptured
	// tables, for the internal read-only watermark protocol. Not a CLI mode.
	completeGTIDs bool
	gtidSeed      gomysql.GTIDSet // Only runReadOnlyGTIDStream owns this ephemeral start.
	gtidReady     func()          // Internal owner readiness after the accepted format event.
	// Stream replaces only incremental capture after the ordinary private snapshot.
	Stream func(context.Context, externalsource.Checkpoint, externalsource.TxnSink) error
	// DB queries the source, for the snapshot and the checks.
	DB *sql.DB
	// Syncer configures the binlog connection. Its ServerID must differ from
	// the server_id of the server and of its replicas.
	Syncer replication.BinlogSyncerConfig
	// ServerUUID is the server_uuid of the server, which the checkpoint must
	// belong to.
	ServerUUID string
	// Tables are the captured tables, as DescribeTables describes them.
	Tables []*Table
	// Snapshot are the objects the initial snapshot copies, such as the
	// Views of a View applier as DescribeViews describes them; empty copies
	// Tables.
	Snapshot []*Table
	// Views maps copied Views and their protected nested dependencies, DATABASE.VIEW as the server
	// stores the names, to the definitions their target rows follow
	// (ViewDefinition): the snapshot copies a View only while it has that
	// definition, and streaming stops at DDL after which it has another one.
	Views map[string]string
	// VerifyView checks a View, DATABASE.VIEW, whose definition the mapping
	// supplies (IsSuppliedView) after a DDL that names it: the capture user
	// cannot read whether the DDL replaced it. Without it the DDL stops the
	// capture.
	VerifyView func(ctx context.Context, view string) error
	// PollViewDefinitions checks the current View SQL periodically, including
	// when no base table changes arrive. It is used by schema recovery.
	PollViewDefinitions bool
	// FoldCase compares table names case-insensitively, when
	// lower_case_table_names is not 0.
	FoldCase bool
	// Charsets maps collation ids to their character sets, and Collations
	// collation names.
	Charsets   map[uint64]string
	Collations map[string]string
	// History records the tracked definitions of the tables of a server
	// whose binlog does not carry column names (Server.Tracked); nil for
	// one that writes binlog_row_metadata=FULL.
	History SchemaHistory
	// Location is the time zone TIMESTAMP values are written in, that of
	// the target sessions.
	Location *time.Location
	// StreamLocation is the time zone of the TIMESTAMP values of streamed
	// rows; nil is Location. A View applier writes the rows it reads from
	// its Views, not the streamed ones, which it binds in queries of
	// sessions in UTC.
	StreamLocation *time.Location
	// SnapshotChunkRows is the number of rows of one snapshot transaction.
	SnapshotChunkRows int
	// ConsistentSnapshotDir selects a fully materialized, immutable snapshot
	// for strict bidirectional inserts, rather than the convergent copy path.
	ConsistentSnapshotDir, ConsistentSnapshotBinding string
	// MaxTxnRows bounds the rows of a transaction held in memory; a larger
	// transaction is applied in parts.
	MaxTxnRows int
	// OriginTable and OriginSite enable whole-transaction echo suppression.
	// OriginTable is captured along with the business tables but never copied
	// by the snapshot. OriginSite is the only peer allowed to write its ledger.
	// A transaction containing its marker is acknowledged without replaying any
	// of its rows. Oversized transactions stop before any partial delivery.
	OriginTable, OriginSite string
	// OriginSites is the authorized multi-source site set for common-file
	// replication. Mutually exclusive with legacy OriginSite.
	OriginSites []string
	// Progress is how often the snapshot logs how far it got; 0 disables it.
	Progress time.Duration
	// SnapshotPacer spaces batches and objects in the serial snapshot queue.
	SnapshotPacer externalsource.SnapshotPacer
	// Heartbeat, when set, hands an empty transaction to the sink at least
	// this often, as a View sink needs to read again the Views that read the
	// clock while no changes come.
	Heartbeat time.Duration
	// RowKeyTables are the tables, DATABASE.TABLE, whose targets are keyed
	// by externalsource.RowKeyColumn: the snapshot copies them as of a
	// binlog position, their gate, kept in Gates, and the stream skips
	// their changes up to it (copyGated).
	RowKeyTables map[string]bool
	Gates        externalsource.RowKeyGates
	// LockWait bounds the wait for the read lock of such a copy.
	LockWait time.Duration
	gates    map[string]gate
}

// eventCache bounds the binlog events read ahead of the applier.
const eventCache = 1024

// heartbeatInterval is how often, at most, the checkpoint moves over
// transactions of other tables.
const heartbeatInterval = time.Second

// flushDelay is how long the sink holds the transactions it has not applied,
// as a View sink holds a group of them, before a tick lets it apply them:
// counted from the first it holds, however many more come.
const flushDelay = 200 * time.Millisecond

// Run copies the tables when start is a snapshot position, then streams the
// binlog until ctx is done or an error occurs.
func Run(ctx context.Context, cfg Config, start externalsource.Checkpoint, sink externalsource.TxnSink) (err error) {
	defer func() { err = ClassifyError(err) }()
	if cfg.gtidSeed != nil || cfg.readOnlyPoint != nil {
		return errUnsupported("ephemeral GTID capture cannot use file-position Run checkpoints")
	}
	if cfg.PrepareClockSnapshot != nil && (!cfg.ConsistentSnapshot || cfg.SealPosition == nil || len(cfg.Views) == 0) {
		return errUnsupported("clock snapshot requires consistent native Views and Binlog content verification")
	}
	if cfg.SnapshotWorkers == 0 {
		cfg.SnapshotWorkers = 1
	}
	if cfg.SnapshotWorkers < 1 || cfg.SnapshotWorkers > 8 || cfg.SnapshotWorkers > 1 && !cfg.ConsistentSnapshot {
		return errUnsupported("MySQL snapshot workers must be 1 to 8; parallel readers require consistent snapshot mode")
	}
	if cfg.SnapshotSlices == 0 {
		cfg.SnapshotSlices = 1
	}
	if cfg.SnapshotSlices < 1 || cfg.SnapshotSlices > 128 || cfg.SnapshotSlices > 1 && cfg.SnapshotWorkers < 2 || cfg.SnapshotSliceMinRows < 0 || cfg.SnapshotPlanTimeout < 0 {
		return errUnsupported("MySQL snapshot slices require 1 to 128 ranges, multiple workers and nonnegative planning budgets")
	}
	if err := cfg.validateOrigin(); err != nil {
		return err
	}
	if cfg.SnapshotChunkRows <= 0 {
		cfg.SnapshotChunkRows = 1000
	}
	if cfg.Location == nil {
		cfg.Location = time.UTC
	}
	if cfg.StreamLocation == nil {
		cfg.StreamLocation = cfg.Location
	}
	pos, err := decodePosition(start.Position)
	if err != nil {
		return err
	}
	if len(cfg.FailoverServers) > 0 {
		if err := validateFailoverServers(cfg.FailoverServers, pos.server, cfg.ServerUUID); err != nil {
			return err
		}
		if cfg.DB == nil || !cfg.ConsistentSnapshot || cfg.Stream != nil || cfg.History != nil ||
			cfg.OceanBaseBinlog != nil || cfg.OriginTable != "" || len(cfg.Views) != 0 || len(cfg.RowKeyTables) != 0 {
			return errUnsupported("MySQL GTID failover requires a standalone consistent snapshot of keyed base tables")
		}
		if pos.snapshot == nil {
			seed, err := parseFailoverCoverage(start.GTIDCoverage)
			if err != nil {
				return err
			}
			if err := prepareFailoverResume(ctx, cfg.DB, seed); err != nil {
				return err
			}
			cfg.failoverSeed = seed
			cfg.CompleteTxnBytes = 64 << 20
			return stream(ctx, &cfg, "", 4, start.CommitSeq, &flow{sink: sink, budget: flowBudget})
		}
	} else if pos.gtid {
		return errPositionLost("MySQL checkpoint requires the configured GTID failover topology")
	}
	if cfg.completeGTIDs && (pos.snapshot != nil || cfg.ConsistentSnapshot || cfg.Stream != nil || cfg.History != nil || cfg.CompleteTxnBytes <= 0) {
		return errUnsupported("complete GTID coverage requires standalone bounded streaming, without a snapshot or replacement stream")
	}
	if err := checkCheckpointServer(pos.server, cfg.ServerUUID); err != nil {
		return err
	}
	if cfg.SealPosition == nil && pos.seal != "" {
		return errPositionLost("sealed MySQL checkpoint requires Binlog continuity verification")
	}
	if cfg.SealPosition != nil && pos.snapshot == nil && pos.seal == "" {
		return errPositionLost("MySQL streaming checkpoint has no Binlog content proof")
	}
	if cfg.SealPosition != nil && !cfg.ConsistentSnapshot {
		return errUnsupported("Binlog content verification requires consistent snapshot mode")
	}
	cfg.startSeal = pos.seal
	if pos.consistent && !cfg.ConsistentSnapshot {
		return errUnsupported("an interrupted consistent snapshot requires --mysql-consistent-snapshot; it cannot use legacy resume")
	}
	if cfg.ConsistentSnapshot {
		if cfg.Stream != nil || cfg.History != nil && (len(cfg.Snapshot) != 0 || len(cfg.Views) != 0 || cfg.OriginTable != "") {
			return errUnsupported("consistent MySQL snapshots require standalone capture; tracked definitions support only base tables")
		}
		cfg.CompleteTxnBytes = 64 << 20
		if pos.snapshot != nil {
			return runConsistentSnapshot(ctx, cfg, start, pos, sink)
		}
	}
	if cfg.Stream == nil {
		if cfg.OceanBaseBinlog != nil {
			err = checkOceanBaseBinlogFile(ctx, cfg.OceanBaseBinlog, cfg.ServerUUID, pos.file, pos.pos)
		} else {
			err = checkBinlogFile(ctx, cfg.DB, pos.file, pos.pos)
		}
		if err != nil {
			return err
		}
	}
	seq := start.CommitSeq
	f := &flow{sink: sink, budget: flowBudget}
	if err := cfg.loadGates(ctx); err != nil {
		return err
	}
	if pos.snapshot != nil {
		if fp := Fingerprint(cfg.snapshotTables()); fp != pos.snapshot.tables {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"the mapped tables changed during the initial snapshot; restore the mapping, " +
					"or empty the target tables and delete the checkpoint to start over")
		}
		if cfg.ConsistentSnapshotDir != "" {
			seq, err = replayConsistentSnapshot(ctx, &cfg, pos, seq, f)
		} else {
			seq, err = snapshot(ctx, &cfg, pos, seq, f)
		}
		if err != nil {
			return err
		}
		seq++
		// Streaming continues from the position taken before the copy.
		if err := f.apply(ctx, &externalsource.Txn{CommitSeq: seq, Position: StreamPosition(pos.server, pos.file, pos.pos)}, 0); err != nil {
			return err
		}
	}
	if cfg.Stream != nil {
		return cfg.Stream(ctx, externalsource.Checkpoint{Position: StreamPosition(pos.server, pos.file, pos.pos), CommitSeq: seq}, sink)
	}
	return stream(ctx, &cfg, pos.file, pos.pos, seq, f)
}

func stream(ctx context.Context, cfg *Config, file string, pos uint64, seq uint64, f *flow) error {
	if runtime, ok := f.sink.(persistedSnapshotSink); ok {
		cfg.retentionCheckpoint = runtime.Persisted
	}
	var retention binlogRetentionWarning
	var coverage gomysql.GTIDSet
	if cfg.failoverSeed != nil {
		coverage = cfg.failoverSeed.Clone()
		cfg.completeGTIDs = true
		cfg.startSeal = ""
	}
	// Capture only the synchronous recovery owner, before the runtime wrapper.
	// Initial snapshot frontier/queue sinks must never invoke target idle work.
	var idle *readOnlyIdleState
	if sink, ok := f.sink.(*readOnlyResumeSink); ok && cfg.readOnlyPoint != nil {
		idle = sink.idle
	}
	runtime := prepareReadOnlyRuntime(cfg, f)
	if runtime != nil {
		if _, err := runtime.check(ctx, true); err != nil {
			return err
		}
	}
	sc := cfg.Syncer
	sc.TimestampStringLocation = cfg.StreamLocation
	sc.ParseTime, sc.UseDecimal = false, false
	// A failed connection restarts the pipeline from the checkpoint.
	sc.DisableRetrySync = true
	sc.VerifyChecksum = true
	sc.EventCacheCount = eventCache
	if sc.Logger == nil {
		sc.Logger = slog.New(slog.DiscardHandler)
	}
	// go-mysql counts the time an event waits for the applier against the
	// read of the next one, so a slow target would fail the connection.
	// The loop below fails it when no event, heartbeats included, comes in
	// three heartbeat periods of waiting.
	silence := 3 * sc.HeartbeatPeriod
	if silence <= 0 {
		silence = 30 * time.Second
	}
	sc.ReadTimeout = 0
	// The dump command has a 32-bit start field. A sealed resume always
	// starts at byte 4, even when the checkpoint is beyond 4 GiB.
	var startOffset uint32 = 4
	if cfg.startSeal != "" {
		sc.RawModeEnabled = true
	} else if pos > math.MaxUint32 {
		return errPositionLost("Binlog offsets beyond 4 GiB require a sealed checkpoint")
	} else {
		startOffset = uint32(pos)
	}
	var verify func(*client.Conn) error
	seed := cfg.gtidSeed
	if cfg.readOnlyPoint != nil {
		verify = func(c *client.Conn) error { return verifyReadOnlyPurged(c, *cfg.readOnlyPoint) }
	} else if coverage != nil {
		seed = coverage.Clone()
		verify = func(c *client.Conn) error { return verifyFailoverDump(c, seed) }
	}
	var streamer BinlogEventReader
	var closeStream func()
	var err error
	if cfg.OceanBaseBinlog != nil {
		streamer, closeStream, err = OpenOceanBaseBinlog(ctx, sc, cfg.ServerUUID, file, startOffset)
	} else {
		streamer, closeStream, err = openBinlogCaptureChecked(ctx, sc, cfg.ServerUUID, file, startOffset, seed, verify)
	}
	if err != nil {
		return err
	}
	defer closeStream()
	if cfg.OceanBaseBinlog != nil {
		log.Info("OceanBase Binlog dump requested", zap.String("binlogInstance", cfg.ServerUUID),
			zap.String("binlogFile", file), zap.Uint32("binlogOffset", startOffset))
	}
	var prefix *binlogPrefix
	var verifiedParser *replication.BinlogParser
	if cfg.startSeal != "" {
		var proofCtx context.Context
		var cancel context.CancelFunc
		proofStream := streamer
		if cfg.readOnlyPoint != nil {
			proofCtx, cancel = context.WithTimeout(ctx, proofTimeout(cfg.ProofTimeout))
		} else {
			proofCtx, proofStream, cancel = withBinlogProofProgress(ctx, streamer, cfg.ProofTimeout)
		}
		stop := context.AfterFunc(proofCtx, closeStream)
		if cfg.readOnlyPoint != nil {
			var coverage gomysql.GTIDSet
			prefix, coverage, err = readReadOnlyPrefix(proofCtx, streamer, cfg.ServerUUID, file, pos)
			if err == nil {
				if updateErr := coverage.Update(cfg.readOnlyPoint.PurgedGTIDs); updateErr != nil {
					err = errors.WrapError(errors.ErrExternalSourceFeed, updateErr, "restore frozen purged GTIDs")
				}
			}
			if err == nil && coverage.String() != cfg.readOnlyPoint.GTIDs {
				err = errPositionLost("checkpoint GTID coverage differs from its Binlog content boundary")
			}
		} else {
			prefix, err = readBinlogPrefix(proofCtx, proofStream, cfg.ServerUUID, file, pos)
		}
		stop()
		if cause := context.Cause(proofCtx); cause != nil && (err == nil || errors.Is(err, context.Canceled)) {
			err = cause
		}
		cancel()
		if err != nil {
			return err
		}
		if prefix.sum() != cfg.startSeal {
			return errPositionLost("Binlog content differs from checkpoint before capture; checkpoint retained")
		}
	}

	names := make([]string, len(cfg.Tables))
	for i, t := range cfg.Tables {
		names[i] = t.String()
	}
	startPosition := fmt.Sprintf("%s:%d", file, pos)
	if seed != nil {
		startPosition = "GTID auto position"
	}
	log.Info("mysql binlog streaming started", zap.String("position", startPosition),
		zap.Uint32("serverID", sc.ServerID), zap.Strings("tables", names))
	if cfg.History != nil {
		tables, err := trackedTables(ctx, cfg, file, pos)
		if err != nil {
			return err
		}
		cfg.Tables = tables
	}
	asm := newAssembler(cfg, file, pos, seq)
	if len(cfg.FailoverServers) > 0 || cfg.LiveJoin.Worker() && len(cfg.RowKeyTables) > 0 {
		cfg.LiveJoin = nil
	}
	stopJoins, err := asm.watchJoin(ctx, cfg)
	if err != nil {
		return err
	}
	defer stopJoins()
	defer func() {
		if asm.group != nil {
			asm.group.closeSpill()
		}
	}()
	if prefix != nil {
		asm.prefix, asm.endSeal, asm.reportedSeal = prefix, cfg.startSeal, cfg.startSeal
		if err := asm.setFormat(prefix.formatRaw); err != nil {
			return err
		}
		// The accepted prefix was read as bytes only; decode new transactions
		// on this same connection after verification, with the accepted format.
		verifiedParser = replication.NewBinlogParser()
		verifiedParser.SetFlavor("mysql")
		verifiedParser.SetTimestampStringLocation(cfg.StreamLocation)
		verifiedParser.SetVerifyChecksum(true)
		if _, err := verifiedParser.Parse(prefix.formatRaw); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "decode verified Binlog format")
		}

	}
	rotation, err := newReadOnlyRotation(cfg)
	if err != nil {
		return err
	}
	var (
		transactions  int
		lastHeartbeat = time.Now()
		lastViewCheck = time.Now()
		// heldSince is when the sink began to hold transactions
		heldSince time.Time
	)
	defer func() {
		log.Info("mysql binlog streaming stopped", zap.String("position", fmt.Sprintf("%s:%d", asm.file, asm.end)),
			zap.Int("transactions", transactions))
	}()
	// beat hands the sink a transaction without rows: the checkpoint moves
	// over the transactions of other tables, and the sink applies those it
	// holds.
	beat := func() error {
		if coverage != nil {
			// Every completed GTID, even one with no mapped rows, carries
			// its own receipt. File introductions alone cannot advance it.
			return nil
		}
		if rotation != nil && rotation.awaitingPrevious {
			return nil // Neither pos=4 nor an unverified successor is deliverable.
		}
		// Auto-position's synthetic Rotate/FDE is not a completed transaction
		// boundary. Do not hand a made-up initial position to a downstream sink.
		if (cfg.gtidSeed != nil || cfg.readOnlyPoint != nil) && asm.seq == seq {
			return nil
		}
		hb := asm.heartbeat()
		if hb == nil && (f.behind() || cfg.Heartbeat > 0) {
			hb = asm.tick()
		}
		if hb == nil {
			return nil
		}
		return f.apply(ctx, hb, 0)
	}
	ready := cfg.gtidReady
	if ready != nil && cfg.readOnlyPoint != nil {
		ready() // The actual continuation connection has verified the full proof.
		ready = nil
	}
	remainingSilence := silence
	lastEvent := time.Now()
	var nextJoin time.Time
	for {
		if cfg.LiveJoin != nil && asm.group == nil && !time.Now().Before(nextJoin) {
			if err := asm.joinTick(cfg); err != nil {
				return err
			}
			nextJoin = time.Now().Add(150 * time.Millisecond)
		}
		retention.probe(ctx, cfg, time.Now())
		var runtimeDue time.Time
		if runtime != nil {
			var err error
			runtimeDue, err = runtime.check(ctx, false)
			if err != nil {
				return err
			}
		}
		// This loop is reached only after same-dump prefix verification, and
		// after the previous event's complete deliveries/frontier validation.
		var idleDue time.Time
		if idle != nil && (rotation == nil || !rotation.awaitingPrevious) && readOnlyIdleEligible(asm, f) {
			if err := idle.tick(ctx, runtime); err != nil {
				return targetError{err}
			}
			idleDue = idle.next
		}
		// Wait for the next event until the connection is silent too long,
		// or until a heartbeat is due: one that moves the checkpoint over
		// other transactions, or one that lets the sink flush what it holds.
		deadline, heartbeat, viewCheck := time.Now().Add(silence), false, false
		if runtime != nil {
			deadline = time.Now().Add(remainingSilence)
		}
		if f.behind() {
			// A sink that holds transactions applies them a flushDelay after
			// it took the first, even while more keep coming: a View sink
			// holds its group until a transaction without rows comes.
			if heldSince.IsZero() {
				heldSince = time.Now()
			}
			if due := heldSince.Add(flushDelay); due.Before(deadline) {
				deadline, heartbeat = due, true
			}
		} else {
			heldSince = time.Time{}
			if due := lastHeartbeat.Add(heartbeatInterval); asm.pending() && due.Before(deadline) {
				deadline, heartbeat = due, true
			}
			if due := lastHeartbeat.Add(cfg.Heartbeat); cfg.Heartbeat > 0 && due.Before(deadline) {
				deadline, heartbeat = due, true
			}
		}
		if heartbeat && !deadline.After(time.Now()) {
			// due already: the events that keep coming do not put it off
			if err := beat(); err != nil {
				return err
			}
			lastHeartbeat, heldSince = time.Now(), time.Time{}
			continue
		}
		if cfg.PollViewDefinitions && len(cfg.Views) > 0 {
			if due := lastViewCheck.Add(30 * time.Second); due.Before(deadline) {
				deadline, heartbeat, viewCheck = due, false, true
			}
		}
		runtimeCheck := false
		if !runtimeDue.IsZero() && runtimeDue.Before(deadline) {
			deadline, heartbeat, viewCheck, runtimeCheck = runtimeDue, false, false, true
		}
		idleCheck := false
		if !idleDue.IsZero() && idleDue.Before(deadline) {
			deadline, heartbeat, viewCheck, runtimeCheck, idleCheck = idleDue, false, false, false, true
		}
		joinCheck := false
		if cfg.LiveJoin != nil && asm.group == nil && nextJoin.Before(deadline) && nextJoin.Before(lastEvent.Add(silence)) {
			deadline = nextJoin
			joinCheck = true
		}
		wait, cancel := context.WithDeadline(ctx, deadline)
		var ev *replication.BinlogEvent
		if runtime != nil {
			ev, err = readOnlyRuntimeEvent(wait, streamer, &remainingSilence, silence)
		} else {
			ev, err = streamer.GetEvent(wait)
		}
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if !errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			if joinCheck {
				continue
			}
			if idleCheck {
				continue // Actual idle delivery and its runtime check happen above.
			}
			if runtimeCheck {
				continue // The next loop probes even when the source is idle.
			}
			if viewCheck {
				if err := checkViewDefinitions(ctx, cfg); err != nil {
					return err
				}
				lastViewCheck = time.Now()
				continue
			}
			if !heartbeat {
				return errors.WrapError(errors.ErrMySQLConnectionError,
					fmt.Errorf("%w for %s", externalsource.ErrRelayHeartbeatTimeout, silence))
			}
			if err := beat(); err != nil {
				return err
			}
			lastHeartbeat, heldSince = time.Now(), time.Time{}
			continue
		}
		lastEvent = time.Now()
		if cfg.PollViewDefinitions && time.Since(lastViewCheck) >= 30*time.Second {
			if err := checkViewDefinitions(ctx, cfg); err != nil {
				return err
			}
			lastViewCheck = time.Now()
		}
		if verifiedParser != nil {
			ev, err = verifiedParser.Parse(ev.RawData)
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceFeed, err, "decode verified Binlog continuation")
			}
		}
		if err := rotation.event(ctx, cfg, asm, ev); err != nil {
			return err
		}
		if coverage != nil {
			if err := validateFailoverEvent(asm, ev); err != nil {
				return err
			}
		}
		txns, err := asm.event(ev)
		if err != nil {
			return err
		}
		if cfg.LiveJoin.Worker() && len(txns) > 0 {
			if err := cfg.LiveJoin.Withdraw(); err != nil {
				return err
			}
			asm.lastWorkerWrite = gate{file: asm.file, pos: asm.end}
		}
		if err := rotation.observe(txns); err != nil {
			return err
		}
		if ready != nil && cfg.gtidSeed != nil && ev.Header.EventType == replication.FORMAT_DESCRIPTION_EVENT {
			ready()
			ready = nil
		}
		// A changed definition is recorded before the checkpoint can pass
		// its DDL, so that a restart after the DDL reads with it.
		if tables, end := asm.takeRetracked(); len(tables) > 0 {
			if err := cfg.History.Save(ctx, asm.file, end, tables); err != nil {
				return err
			}
			names := make([]string, len(tables))
			for i, t := range tables {
				names[i] = t.String()
			}
			log.Info("mysql binlog DDL changed the tracked definitions of captured tables",
				zap.Strings("tables", names), zap.String("position", fmt.Sprintf("%s:%d", asm.file, end)))
		}
		views, gtids := asm.takeViews()
		if len(views) > 0 && len(gtids) > 0 {
			// The definition is read once InnoDB committed the DDL.
			set, err := GTIDSet(gtids)
			if err != nil {
				return err
			}
			if err := WaitExecuted(ctx, cfg.DB, set); err != nil {
				return err
			}
		}
		for _, v := range views {
			// DDL that names a View may have replaced or dropped it.
			if err := CheckViewDefinition(ctx, cfg.DB, v.Schema, v.Name, cfg.Views[v.String()]); err != nil {
				return err
			}
			if IsSuppliedView(cfg.Views[v.String()]) {
				if cfg.VerifyView == nil {
					return errSchema(fmt.Sprintf("DDL named View %s, whose definition the capture user cannot read: "+
						"it may have been replaced", v))
				}
				if err := cfg.VerifyView(ctx, v.String()); err != nil {
					return err
				}
			}
			log.Info("mysql binlog DDL named a captured View, whose definition is unchanged", zap.Stringer("view", v),
				zap.String("position", fmt.Sprintf("%s:%d", asm.file, asm.end)))
		}
		for _, txn := range txns {
			if coverage != nil {
				if err := recordFailoverTransaction(coverage, txn); err != nil {
					return err
				}
			}
			if err := cfg.gate(txn); err != nil {
				return err
			}
			if err := f.apply(ctx, txn, txnSize(txn)); err != nil {
				return err
			}
			transactions++
			lastHeartbeat = time.Now()
		}
		if err := advanceReadOnlyFrontier(cfg, asm, ev); err != nil {
			return err
		}

	}
}

func checkViewDefinitions(ctx context.Context, cfg *Config) error {
	for _, v := range capturedViews(cfg) {
		definition, ok := cfg.Views[v.String()]
		if !ok {
			continue
		}
		if err := CheckViewDefinition(ctx, cfg.DB, v.Schema, v.Name, definition); err != nil {
			return err
		}
	}
	return nil
}

// trackedTables returns the tracked definitions of the captured tables at the
// binlog position file:pos.
func trackedTables(ctx context.Context, cfg *Config, file string, pos uint64) ([]*Table, error) {
	recorded, err := cfg.History.Load(ctx, file, pos)
	if err != nil {
		return nil, err
	}
	byName := make(map[string]*Table, len(recorded))
	for _, t := range recorded {
		byName[t.String()] = t
	}
	tables := make([]*Table, len(cfg.Tables))
	for i, t := range cfg.Tables {
		if tables[i] = byName[t.String()]; tables[i] == nil {
			return nil, errPositionLost(fmt.Sprintf("no definition of %s is recorded at or before %s:%d, from which "+
				"the capture reads the binlog of MySQL %s; delete the checkpoint and restart to take a new snapshot",
				t, file, pos, "5.7"))
		}
	}
	return tables, nil
}

// snapshotTables are the objects the initial snapshot copies.
func (cfg *Config) snapshotTables() []*Table {
	if len(cfg.Snapshot) > 0 {
		return cfg.Snapshot
	}
	if cfg.OriginTable != "" {
		var tables []*Table
		for _, t := range cfg.Tables {
			if t.source() != cfg.OriginTable {
				tables = append(tables, t)
			}
		}
		return tables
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

// Server describes a source server.
type Server struct {
	Version  string
	UUID     string
	GTIDMode string
	// FoldCase is set when lower_case_table_names is not 0.
	FoldCase bool
	// Charsets maps collation ids to their character sets, and Collations
	// collation names.
	Charsets   map[uint64]string
	Collations map[string]string
	// Tracked is set for MySQL 5.7, whose binlog carries no column names
	// (binlog_row_metadata): the capture tracks the definitions of its
	// tables through the DDL of the binlog.
	Tracked bool
}

// CheckServer checks that the server writes a binlog the capture can read:
// MySQL 8.0 or later with log_bin, binlog_format=ROW, binlog_row_image=FULL,
// binlog_row_metadata=FULL and no partial JSON updates, or MySQL 5.7 with
// log_bin, binlog_format=ROW and binlog_row_image=FULL, whose tables the
// capture tracks.
func CheckServer(ctx context.Context, db *sql.DB) (_ *Server, err error) {
	defer func() { err = ClassifyError(err) }()
	s := &Server{}
	var (
		logBin                             int
		format, image, metadata, valueOpts string
		lctn                               int
	)
	if err := db.QueryRowContext(ctx, "SELECT @@version, @@server_uuid, @@log_bin, @@binlog_format, @@binlog_row_image, "+
		"@@lower_case_table_names, @@gtid_mode").Scan(&s.Version, &s.UUID, &logBin, &format, &image, &lctn, &s.GTIDMode); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if strings.Contains(strings.ToLower(s.Version), "mariadb") {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("MariaDB " + s.Version + " is not supported; the source must be MySQL 5.7 or later")
	}
	err = db.QueryRowContext(ctx, "SELECT @@binlog_row_metadata, @@binlog_row_value_options").Scan(&metadata, &valueOpts)
	var driverErr *dmysql.MySQLError
	if errors.As(err, &driverErr) && driverErr.Number == 1193 {
		if !strings.HasPrefix(s.Version, "5.7.") {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"MySQL " + s.Version + " has no binlog_row_metadata; the source must be MySQL 5.7 or later")
		}
		// MySQL 5.7 has neither: its tables are tracked, and it writes no
		// partial JSON updates.
		s.Tracked, metadata, err = true, "FULL", nil
	}
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if err := validateBinlogSettings(logBin, format, image, metadata, valueOpts); err != nil {
		return nil, err
	}
	s.FoldCase = lctn != 0
	rows, err := db.QueryContext(ctx, "SELECT ID, COLLATION_NAME, CHARACTER_SET_NAME FROM information_schema.COLLATIONS")
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	s.Charsets, s.Collations = make(map[uint64]string), make(map[string]string)
	for rows.Next() {
		var id uint64
		var name, charset string
		if err := rows.Scan(&id, &name, &charset); err != nil {
			return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		s.Charsets[id], s.Collations[strings.ToLower(name)] = charset, charset
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return s, nil
}

// BinlogPosition returns the position the server writes its binlog at.
func BinlogPosition(ctx context.Context, conn *sql.Conn) (_ string, _ uint64, err error) {
	file, offset, _, err := binlogStatus(ctx, conn)
	return file, offset, err
}

// The file offset and executed GTIDs must come from the same status row;
// a separate GTID query can include a transaction beyond the file boundary.
func binlogStatus(ctx context.Context, conn *sql.Conn) (_ string, _ uint64, _ string, err error) {
	defer func() { err = ClassifyError(err) }()
	// SHOW MASTER STATUS was renamed in MySQL 8.2 and removed in 8.4.
	rows, err := conn.QueryContext(ctx, "SHOW BINARY LOG STATUS")
	var driverErr *dmysql.MySQLError
	if errors.As(err, &driverErr) && driverErr.Number == 1064 {
		rows, err = conn.QueryContext(ctx, "SHOW MASTER STATUS")
	}
	if err != nil {
		return "", 0, "", errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return "", 0, "", errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return "", 0, "", errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		return "", 0, "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the server writes no binlog")
	}
	var (
		file string
		pos  uint64
		rest = make([]sql.RawBytes, len(cols))
		dest = []any{&file, &pos}
	)
	for i := 2; i < len(cols); i++ {
		dest = append(dest, &rest[i])
	}
	if err := rows.Scan(dest...); err != nil {
		return "", 0, "", errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	for i := 2; i < len(cols); i++ {
		if strings.EqualFold(cols[i], "Executed_Gtid_Set") {
			return file, pos, coveragePrefix + string(rest[i]), nil
		}
	}
	return file, pos, "", nil
}

// SnapshotStart returns the binlog position a new snapshot of the tables
// streams from. With lock, it holds a read lock on the tables while it reads
// the position: the lock waits until no transaction that wrote them is still
// committing, so each of their transactions before the position is visible to
// the copy that reads the tables afterwards. Without it, one that commits at
// that moment may be neither copied nor streamed.
func SnapshotStart(ctx context.Context, db *sql.DB, tables []*Table, lock bool, lockWait time.Duration) (string, uint64, error) {
	file, pos, _, err := snapshotStart(ctx, db, tables, lock, lockWait, false)
	return file, pos, err
}

// SnapshotStartDescribed is SnapshotStart that also describes the tables
// where it reads the position, while they are locked: the definitions that a
// tracked capture decodes the binlog from the position with.
func SnapshotStartDescribed(ctx context.Context, db *sql.DB, tables []*Table, lock bool, lockWait time.Duration,
) (string, uint64, []*Table, error) {
	return snapshotStart(ctx, db, tables, lock, lockWait, true)
}

func snapshotStart(ctx context.Context, db *sql.DB, tables []*Table, lock bool, lockWait time.Duration, describe bool,
) (_ string, _ uint64, _ []*Table, err error) {
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = t.String()
	}
	position := func(conn *sql.Conn) (string, uint64, []*Table, error) {
		var described []*Table
		if describe {
			if described, err = DescribeTables(ctx, db, names); err != nil {
				return "", 0, nil, err
			}
		}
		file, pos, err := BinlogPosition(ctx, conn)
		return file, pos, described, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return "", 0, nil, errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	defer conn.Close()
	if !lock {
		return position(conn)
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET SESSION lock_wait_timeout = %d", max(1, int(lockWait.Seconds())))); err != nil {
		return "", 0, nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	locks := make([]string, len(tables))
	for i, t := range tables {
		locks[i] = t.quoted() + " READ"
	}
	start := time.Now()
	if _, err := conn.ExecContext(ctx, "LOCK TABLES "+strings.Join(locks, ", ")); err != nil {
		if errors.Is(ClassifyError(err), errors.ErrExternalSourceInvalidConfig) {
			return "", 0, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
				"LOCK TABLES failed; grant the capture user LOCK TABLES, or pass --mysql-snapshot-lock=none")
		}
		return "", 0, nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer func() {
		if _, uerr := conn.ExecContext(context.WithoutCancel(ctx), "UNLOCK TABLES"); uerr != nil {
			// Ending the session releases the locks.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		log.Info("mysql snapshot position taken under table read locks",
			zap.Int("tables", len(tables)), zap.Duration("locked", time.Since(start)))
	}()
	return position(conn)
}

// checkBinlogFile fails when the server no longer has a binlog file.
func checkBinlogFile(ctx context.Context, queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, file string, offset uint64) error {
	rows, err := queryer.QueryContext(ctx, "SHOW BINARY LOGS")
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if len(cols) < 2 {
		return errUnsupported("SHOW BINARY LOGS did not return file names and sizes")
	}
	rest := make([]sql.RawBytes, len(cols))
	dest := make([]any, len(cols))
	var name string
	dest[0] = &name
	for i := 1; i < len(cols); i++ {
		dest[i] = &rest[i]
	}
	found := false
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		if name == file {
			found = true
			size, err := strconv.ParseUint(string(rest[1]), 10, 64)
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceFeed, err, "invalid Binlog file size")
			}
			if offset > size {
				return errPositionLost(fmt.Sprintf("checkpoint offset %d is beyond binlog file %s size %d; checkpoint retained; restore continuous source logs or perform an explicit reconciled rebuild", offset, file, size))
			}
		}
	}
	if err := rows.Err(); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if !found {
		return errPositionLost(fmt.Sprintf("binlog file %s is no longer on the server: it expired "+
			"(binlog_expire_logs_seconds) or the binlog was reset; checkpoint retained; restore continuous source logs or perform an explicit reconciled rebuild", file))
	}
	return nil
}

func validateBinlogSettings(logBin int, format, image, metadata, valueOpts string) error {
	var problems []string
	if logBin != 1 {
		problems = append(problems, "log_bin must be ON")
	}
	if !strings.EqualFold(format, "ROW") {
		problems = append(problems, "binlog_format must be ROW, not "+format)
	}
	if !strings.EqualFold(image, "FULL") {
		problems = append(problems, "binlog_row_image must be FULL, not "+image)
	}
	if !strings.EqualFold(metadata, "FULL") {
		problems = append(problems, "binlog_row_metadata must be FULL, not "+metadata)
	}
	if valueOpts != "" {
		problems = append(problems, "binlog_row_value_options must be empty, not "+valueOpts)
	}
	if len(problems) > 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the MySQL binlog cannot be captured: " + strings.Join(problems, "; "))
	}
	return nil
}
