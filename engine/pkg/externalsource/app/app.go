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

// Package app runs an external source pipeline: a change source (the
// GoldenGate feed, LogMiner or the MySQL binlog), the applier and the TiCDC
// MySQL sink, under a supervisor that restarts the pipeline from its durable
// checkpoint.
// TenSafe modified this file for TiBridge Community Edition.

package app

import (
	"context"
	"database/sql"
	"flag"
	"net/http"
	"net/http/pprof"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/greenplum"
	"github.com/pingcap/ticdc/pkg/externalsource/mssqlcdc"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclefingerprint"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleogg"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"github.com/pingcap/ticdc/pkg/externalsource/tidbcdc"
	"github.com/pingcap/ticdc/pkg/externalsource/watermark"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	envSinkURI           = "ORACLE_APPLIER_SINK_URI"
	envTargetDSN         = "ORACLE_APPLIER_TARGET_DSN"
	envPostgresSinkURI   = "POSTGRES_APPLIER_SINK_URI"
	envPostgresTargetDSN = "POSTGRES_APPLIER_TARGET_DSN"
	envMySQLSinkURI      = "MYSQL_APPLIER_SINK_URI"
	envMySQLTargetDSN    = "MYSQL_APPLIER_TARGET_DSN"
	envMSSQLSinkURI      = "MSSQL_APPLIER_SINK_URI"
	envMSSQLTargetDSN    = "MSSQL_APPLIER_TARGET_DSN"
	envDamengSinkURI     = "DAMENG_APPLIER_SINK_URI"
	envDamengTargetDSN   = "DAMENG_APPLIER_TARGET_DSN"
	envWMSinkURI         = "WATERMARK_APPLIER_SINK_URI"
	envWMTargetDSN       = "WATERMARK_APPLIER_TARGET_DSN"

	// SourceOGG reads the FORMATXML feed of Oracle GoldenGate.
	SourceOGG = "ogg"
	// SourceLogMiner mines Oracle redo with LogMiner.
	SourceLogMiner = "logminer"
	// SourceFingerprint polls fixed Oracle snapshots using persistent row hashes.
	SourceFingerprint = "oracle-fingerprint"
	// SourcePostgres streams PostgreSQL changes with logical replication.
	SourcePostgres = "postgres"
	// SourceMySQL reads the MySQL binlog.
	SourceMySQL = "mysql"
	// SourceTiDB consumes native TiCDC storage with cross-table transactions.
	SourceTiDB = "tidb"
	// SourceMSSQL reads SQL Server change tables (Change Data Capture).
	SourceMSSQL = "mssql"
	// SourceDameng mines DM8 archived redo with DBMS_LOGMNR.
	SourceDameng = "dameng"
	// SourceGreenplum decodes the WAL of the Greenplum segments, or polls
	// the tables by an incremental column.
	SourceGreenplum = "greenplum"
	// SourceYashan streams YashanDB changes with the pure-Go YStream client.
	SourceYashan = "yashandb"
	// SourceCache reads the InterSystems Caché Journal through xDBC.
	SourceCache = "cache"
	// SourceWatermark copies the tables of a database and then polls them for
	// the rows whose watermark column grew, without a change log.
	SourceWatermark = "watermark"
)

// Options configures a pipeline.
type Options struct {
	// BaseTablesOnly restricts CE table commands to ordinary source objects.
	BaseTablesOnly          bool
	BaselineImportFile      string
	BaselineImport          *BaselineImport
	BaselineOutputFile      string
	BaselinePlans           map[string]string
	ImportedBaselineCurrent bool
	RowErrorDir             string
	RowErrors               *externalsource.RowErrors
	Source                  string
	PollInterval            time.Duration
	// ExchangeTypeResnapshot marks an explicitly restarted copy after checkpoint deletion.
	ExchangeTypeResnapshot bool

	// GoldenGate feed
	FeedDir    string
	FeedPrefix string

	// LogMiner
	Oracle            OracleOptions
	FingerprintState  string
	fingerprintRepair bool
	fingerprintHeal   *fingerprintHealState
	// Rejected repairs stay disabled until the policy changes or the process
	// restarts. Only the owner changes this after pipeline workers have joined.
	fingerprintHealRejected *uint64
	FingerprintOnce         bool
	// RecoverExpiredSnapshot permits an in-place, fixed-SCN
	// repair of an incomplete View snapshot. It does not enable drift scans.
	RecoverExpiredSnapshot      bool
	fingerprintSnapshotRecovery bool
	StartSCN                    uint64
	OracleAfterSCN              bool
	SnapshotMode                string
	oracleOriginBinding         string
	oracleUTCColumns            map[string]map[string]bool
	OracleBidirectional         OracleBidirectionalOptions
	// SnapshotOnly copies the selected objects once, waits for their final
	// checkpoint to become durable, and exits successfully without polling.
	SnapshotOnly   bool
	LogMinerLag    time.Duration
	LogMinerWindow uint64
	// LogMinerTailInterval spaces the windows of a capture that caught up
	// (--logminer-tail-interval).
	LogMinerTailInterval time.Duration
	// SelfHealInterval re-compares the target with the source this often and
	// re-copies the tables that drifted at an SCN in the stream
	// (--self-heal-interval); 0 disables. Auto repairs at a fixed SCN;
	// legacy requires --schema-recovery follow.
	SelfHealInterval        time.Duration
	SelfHealMode            string
	RuntimePolicyFile       string
	RuntimePolicyStatusFile string
	WriteCountersFile       string
	WriteCountersSince      string
	RuntimePolicies         *externalsource.RuntimePolicies
	selfHeal                *selfHeal
	healApplier             *atomic.Pointer[externalsource.Applier]
	LOBLookback             time.Duration
	// SnapshotLookback is how long before a new snapshot mining restarts.
	SnapshotLookback time.Duration
	// Datafile configures --snapshot=datafile.
	Datafile DatafileOptions
	// DatafileLoad holds the options of datafile-load.
	DatafileLoad DatafileLoadOptions
	// LogMinerDuty and LogMinerMaxDelay pace the mining windows by what they
	// cost the source (oraclelogminer.Config.Duty).
	LogMinerDuty     float64
	LogMinerMaxDelay time.Duration
	// LogMinerContinuous tails a caught-up capture with one continuous
	// LogMiner session (oraclelogminer.Config.Stream).
	LogMinerContinuous bool
	// LogMinerDictionary is the LogMiner dictionary: online, or none to
	// decode the changes with the definitions of the tables, as on a
	// database open read only (oraclelogminer.Config.NoDictionary).
	LogMinerDictionary string
	// OracleManagedDictionary pins the online dictionary to one ordinary-table generation.
	OracleManagedDictionary bool
	// LogMinerTxnStateDir durably keeps the open transactions and collection
	// position across a restart (--logminer-txn-state-dir), so a restart
	// resumes from a recent SCN instead of the oldest open transaction. Empty
	// disables it.
	LogMinerTxnStateDir    string
	LogMinerWindowStateDir string
	// LOB values of LogMiner, large objects of PostgreSQL
	LOBMaxBytes    int64
	LOBTxnMaxBytes int64

	// PostgreSQL logical replication
	Postgres PostgresOptions

	// MySQL binlog
	MySQL MySQLOptions
	TiDB  TiDBOptions

	// SQL Server Change Data Capture
	MSSQL MSSQLOptions

	// Dameng LogMiner
	Dameng DamengOptions

	// Greenplum segment WAL or incremental queries
	Greenplum GreenplumOptions
	// YashanDB YStream
	Yashan YashanOptions
	// InterSystems Caché Journal
	Cache CacheOptions
	// queries by watermark
	Watermark WatermarkOptions
	// Handoff hands the tables of a watermark applier over to the log-based
	// source of its database (handoff.go): --wm-handoff and the flags that
	// follow it.
	Handoff              string
	HandoffCheckInterval time.Duration
	HandoffFlags         string
	HandoffVerify        string
	HandoffVerifyDir     string
	// VerifyHandoff compares and repairs the targets of the tables before
	// the log-based capture takes them over; the command sets it.
	VerifyHandoff func(ctx context.Context, o *Options, v HandoffVerify) error
	// HandoffView, set by a View command, takes the options of the
	// log-based View pipeline that takes the Views of a watermark one over,
	// restores what the watermark capture changed of them, and returns a new
	// extension that runs it.
	HandoffView func(lo *Options) Extension
	// handoff wires the windows of a watermark applier to its hand-over, and
	// handoffPrepare makes runPipeline only prepare a new log-based capture.
	handoff        *handoff
	handoffPrepare *handoffPrepare
	// OracleFusionID is the durable generation of a fixed SCN fusion task.
	// Empty preserves the checkpoint protocol of existing captures.
	OracleFusionID string
	// OracleViewSCNClock is set by the View adapter after clock admission.
	// Generic schema/fingerprint repair cannot preserve this SQL time policy.
	OracleViewSCNClock bool
	// FingerprintViewReads is supplied by the View adapter to preserve its
	// compiled query and SCN clock semantics during content-key repair.
	FingerprintViewReads func(context.Context, *Options, *sql.DB, *sql.DB, *externalsource.MappingConfig, *externalsource.Router) (*oraclefingerprint.ContentReads, error)

	// handoffLogFlags tells that the command has the flags of the log-based
	// source of its database, which the log-based pipeline takes, as a View
	// command does, with --wm-handoff-flags over them.
	handoffLogFlags bool
	// builder is the builder of the pipeline, once made (RowHash).
	builder             *externalsource.Builder
	rowKeyIdentities    map[string]*targetRowKeyIdentities
	rowKeyRecovery      bool
	postgresTargetTypes *postgresNumericTargets

	ObjectFailurePolicy   string
	ObjectStateFile       string
	ObjectRetryFile       string
	ObjectWorkerParent    int
	detachedJoins         map[string]bool
	ObjectWorkerErrorFile string

	MappingFile        string
	CreateTargetTables bool
	// PrepareTargetTablesOnly creates missing target tables from the source
	// catalog and exits before opening or changing the capture checkpoint.
	PrepareTargetTablesOnly  bool
	ValidateTargetTablesOnly bool
	CheckDefaultsOnly        bool
	AllowDefaultLoss         bool
	SelfHealPreflight        bool
	SchemaRecovery           string
	SchemaRecoveryTarget     string
	// SchemaRecoveryFallback rebuilds the targets, as a schema change
	// does, when the capture keeps failing at one checkpoint for this long
	// with an error a new snapshot gets past; 0 disables it.
	SchemaRecoveryFallback time.Duration
	SinkURI                string
	TargetDSN              string
	BDRMode                bool

	ApplierName         string
	SourceID            string
	CheckpointSchema    string
	CheckpointTable     string
	CheckpointInterval  time.Duration
	ProgressInterval    time.Duration
	SnapshotBatchPause  time.Duration
	SnapshotObjectPause time.Duration

	// SnapshotConcurrency, SnapshotSlices and SnapshotSliceMinRows configure
	// the parallel Oracle snapshot (--snapshot-concurrency).
	SnapshotConcurrency  int
	SnapshotSlices       int
	SnapshotSliceMinRows int64
	// SnapshotSliceRows pages indexed source ranges of Oracle watermark and
	// LogMiner snapshots (--snapshot-slice-rows), including one-reader Views.
	SnapshotSliceRows int64

	ViewRefreshPause    time.Duration
	ViewRefreshDuty     float64
	ViewRefreshMaxDelay time.Duration
	// ViewRefreshBudget bounds one Oracle or PostgreSQL log View refresh, including all
	// candidate resolution and reads. Catch-up gets a separate budget.
	ViewRefreshBudget time.Duration
	// ViewCatchUpBudget bounds a whole-view catch-up separately. Zero inherits
	// ViewRefreshBudget so existing tasks retain their original deadline.
	ViewCatchUpBudget time.Duration
	// ViewInitializationBudget is independent of incremental/catch-up limits.
	// Zero uses 12h for cold target baselines and private membership rebuilds.
	ViewInitializationBudget time.Duration
	// ViewRefreshWorkers is how many View refreshes run at once, each on
	// its own source session (--view-refresh-workers); at most 1 refreshes
	// the Views one after another.
	ViewRefreshWorkers int
	// ViewCatchUpLag, ViewCatchUpRefresh and ViewCatchUpCooldown bring a
	// View refreshed as a whole that fell behind to the source as it is
	// now (--view-catchup-*); a zero lag never does.
	// ViewTargetLookups answers a lookup of a View by its target when the
	// View passes the columns the lookup compares (--view-target-lookups).
	ViewTargetLookups bool
	// ViewKeyedSlices bounds the slices the target gives a change of a
	// table the functions of a View read by a key the View passes; past it
	// the View is read whole (--view-keyed-slices).
	ViewKeyedSlices int
	// ViewKeyedTimeout bounds each read of a View on the source for the
	// slices of the rows an insert or an update of such a table may let
	// in, which its target does not hold; 0 reads the View whole instead
	// (--view-keyed-timeout).
	ViewKeyedTimeout time.Duration
	// ViewTargetState reads the rows the target of a View refreshed by
	// slice holds where a refresh needs them rather than holding them all
	// (--view-target-state).
	ViewTargetState     bool
	ViewCatchUpLag      time.Duration
	ViewCatchUpRefresh  time.Duration
	ViewCatchUpCooldown time.Duration
	// ViewCatchUpStandbyLag and ViewCatchUpStandbyCooldown bound the catch-ups
	// of a physical standby instead, whose capture mines archived logs only
	// and can wait long for the next archive while the source already applied
	// what it received (--view-catchup-standby-*).
	ViewCatchUpStandbyLag      time.Duration
	ViewCatchUpStandbyCooldown time.Duration
	// ViewStandbyStall is how long at least the capture of a physical standby
	// may find no new archive before every View catches up with the source,
	// as sync-cmp repairs, at most every ViewStandbyStallCooldown: the next
	// archive is late past one and a half times the usual interval between
	// archives, which ARCHIVE_LAG_TARGET sets (--view-standby-stall-*).
	ViewStandbyStall         time.Duration
	ViewStandbyStallCooldown time.Duration
	// ViewCatchUpWorkers is how many Views catch up at once while each is
	// far behind (--view-catchup-workers).
	ViewCatchUpWorkers int
	// ViewVerifyEvery is how often a View reading its target is sampled
	// against its source (--view-verify-every).
	ViewVerifyEvery time.Duration
	// ViewSkipStuck is after how many failed runs in a row without progress
	// a View pipeline skips its capture ahead (--view-skip-stuck).
	ViewSkipStuck int
	// ViewRefreshResume names the manual resume the process runs under
	// (--view-refresh-resume): a View refresh blocked by a budget failure
	// recorded under another name is tried once more.
	ViewRefreshResume string
	// ViewClockRefresh is how often a View that reads the clock, as
	// SYSDATE, is read again whole (--view-clock-refresh), or for Oracle
	// the slices of the rows its target tells the clock moves.
	ViewClockRefresh   time.Duration
	MaxInflightTxns    int
	MaxInflightBytes   int64
	TxnSplitRows       int
	TxnSplitBytes      int64
	MaxRowBytes        int64
	ErrorStuckDuration time.Duration
	PprofAddr          string

	// ViewClockFullRefresh is how often an Oracle View that reads the clock
	// is read again whole when its target does not tell the rows the clock
	// moves (--view-clock-full-refresh); ViewClockRefresh is then how often
	// the slices of those it tells are.
	ViewClockFullRefresh time.Duration

	// ViewLocalAggregates maintains the Oracle aggregate Views that qualify
	// from the change images, and ViewLocalVerifyEvery compares every so
	// many of those refreshes with the View.
	ViewLocalAggregates  bool
	ViewLocalVerifyEvery int
	// ViewWholeRefresh refreshes as a whole the Views whose query has no
	// exact refresh by key, up to ViewWholeMaxRows rows each.
	ViewWholeRefresh bool
	// OracleViewKeylessBase rereads keyed Views whose base rows have no stable key.
	OracleViewKeylessBase bool
	OracleViewRowID       bool
	ViewWholeMaxRows      int

	// the environment variables that default the sink URI and target DSN
	envSinkURI, envTargetDSN string
}

// RegisterFlags binds the options of the Oracle sources to command line
// flags.
func (o *Options) RegisterFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.Source, "source", SourceOGG, "change source: ogg (GoldenGate FORMATXML feed) or logminer (Oracle LogMiner)")
	fs.DurationVar(&o.PollInterval, "poll-interval", time.Second, "source poll interval")
	fs.StringVar(&o.FeedDir, "feed-dir", "", "ogg: GoldenGate FORMATXML feed directory written by an XML Pump")
	fs.StringVar(&o.FeedPrefix, "feed-prefix", "", "ogg: feed file prefix (the two-character EXTTRAIL/EXTFILE name)")
	o.Oracle.registerFlags(fs)
	fs.Uint64Var(&o.StartSCN, "start-scn", 0, "logminer with --snapshot=none: SCN to start from without a checkpoint; 0 is the current SCN")
	fs.BoolVar(&o.OracleAfterSCN, "oracle-after-scn", false, "with --snapshot=none and --start-scn: the existing baseline covers all commits through this SCN; require complete redo for later transactions")
	fs.StringVar(&o.SnapshotMode, "snapshot", SnapshotAuto,
		"logminer without a checkpoint: auto copies the tables as of the start SCN into empty targets, truncate empties the targets first, none only streams changes, "+
			"datafile reads the copy from datafile copies (RMAN BACKUP AS COPY) into empty targets (--datafile-*)")
	fs.BoolVar(&o.RecoverExpiredSnapshot, "recover-expired-snapshot", true,
		"logminer content-key Views: automatically reconcile an incomplete expired snapshot at a fresh fixed SCN "+
			"without clearing targets, then resume CDC; independent of periodic self heal")
	o.Datafile.registerFlags(fs)
	fs.DurationVar(&o.LogMinerLag, "logminer-lag", 5*time.Second, "logminer: only mine redo older than this, which the log writer has certainly flushed")
	fs.Uint64Var(&o.LogMinerWindow, "logminer-window", 200000,
		"logminer: maximum SCNs per ordinary window; bounded empty-window probes may exceed it")
	fs.DurationVar(&o.LogMinerTailInterval, "logminer-tail-interval", 30*time.Second,
		"logminer: once the capture caught up, how long at least between two windows, each of which parses the current "+
			"redo log from its start; 0 mines as soon as there is new redo")
	fs.DurationVar(&o.SelfHealInterval, "self-heal-interval", 0,
		"logminer: compare against the checkpoint SCN at this interval; auto repairs differences at a fixed newer SCN, legacy requires --schema-recovery follow; 0 disables")
	fs.Float64Var(&o.LogMinerDuty, "logminer-duty", 0.1,
		"logminer: the share of time mining may keep the source busy once the capture is caught up; a window that mined for t is followed by the next one t*(1-duty)/duty later at the earliest (each window reads the current redo log from its start, so it costs more as the log fills); 1 mines every --poll-interval")
	fs.DurationVar(&o.LogMinerMaxDelay, "logminer-max-delay", 5*time.Second,
		"logminer: the longest --logminer-duty waits between windows")
	fs.StringVar(&o.LogMinerDictionary, "logminer-dictionary", "online",
		"logminer: online reads the names and values of the changes from the dictionary of the database, which needs a writable database; none mines without it and decodes the changes with the definitions of the tables, which works on a database open read only, as an Active Data Guard standby (whose archived logs are mined; the capture user needs SELECT ANY DICTIONARY)")
	fs.BoolVar(&o.OracleManagedDictionary, "oracle-managed-dictionary", false,
		"bind independent Oracle ordinary tables on a writable primary PDB to an online dictionary in TiDB checkpoint state")
	fs.BoolVar(&o.LogMinerContinuous, "logminer-continuous", true,
		"logminer: once the capture caught up, tail the redo of Oracle 10g to 18c with one redo thread with a continuous LogMiner session, which reads each redo record once, instead of a window every poll; windows catch up when it falls behind")
	fs.Int64Var(&o.LOBMaxBytes, "lob-max-bytes", oraclelogminer.DefaultLOBMaxBytes,
		"logminer: largest CLOB, NCLOB, BLOB or LONG value; a larger one stops the applier instead of being truncated")
	fs.Int64Var(&o.LOBTxnMaxBytes, "lob-txn-max-bytes", oraclelogminer.DefaultLOBTxnMaxBytes,
		"logminer: largest values read again, as of its commit, for one transaction that changes tables with LOB columns; a larger transaction stops the applier")
	fs.DurationVar(&o.SnapshotLookback, "logminer-snapshot-lookback", oraclelogminer.DefaultSnapshotLookback,
		"logminer: how long before a new snapshot the redo is mined again after it, so that a transaction that spans the snapshot "+
			"is streamed from its first change, as one that a faster RAC instance commits while the snapshot is picked")
	fs.DurationVar(&o.LOBLookback, "logminer-lob-lookback", oraclelogminer.DefaultLOBLookback,
		"logminer: how long the checkpoint keeps the start of an open transaction when tables with LOB columns are captured: LogMiner decodes LOB changes only when it mines their transaction from its start")
	fs.StringVar(&o.LogMinerWindowStateDir, "logminer-window-state-dir", "", "logminer: persistent adaptive window state directory; defaults to logminer-windows beside --log-file, or the user cache directory without a log file; independent of the transaction journal")
	fs.StringVar(&o.LogMinerTxnStateDir, "logminer-txn-state-dir", "",
		"logminer: a persistent, source-specific directory that durably keeps the open transactions and collection position across a restart, so a restart resumes from a recent SCN instead of the oldest open transaction; empty disables it and restarts mine from the restart position")
	fs.BoolVar(&o.CreateTargetTables, "create-target-tables", false,
		"logminer: create missing target tables from the Oracle dictionary when a capture starts; existing tables are kept as they are")
	o.registerTargetFlags(fs, "oracle-applier", "oracle:ORCLPDB1", envSinkURI, envTargetDSN)
}

// RegisterPostgresFlags binds the options of the PostgreSQL source to
// command line flags.
func (o *Options) RegisterPostgresFlags(fs *flag.FlagSet) {
	o.Source = SourcePostgres
	o.Postgres.registerFlags(fs)
	fs.Int64Var(&o.LOBMaxBytes, "lob-max-bytes", postgreslogical.DefaultLOBMaxBytes,
		"largest large object; a larger one stops the applier instead of being truncated")
	fs.Int64Var(&o.LOBTxnMaxBytes, "lob-txn-max-bytes", postgreslogical.DefaultLOBTxnMaxBytes,
		"largest large objects read for one transaction, which the applier holds in memory; a larger transaction stops the applier")
	fs.StringVar(&o.SnapshotMode, "snapshot", SnapshotAuto,
		"without a checkpoint: auto copies the tables into empty targets, truncate empties the targets first, none only streams changes")
	fs.BoolVar(&o.CreateTargetTables, "create-target-tables", false,
		"create missing target tables from the PostgreSQL catalog when a capture starts; existing tables are kept as they are")
	o.registerTargetFlags(fs, "postgres-applier", "postgres:app", envPostgresSinkURI, envPostgresTargetDSN)
}

// RegisterMySQLFlags binds the options of the MySQL source to command line
// flags.
func (o *Options) RegisterMySQLFlags(fs *flag.FlagSet) {
	o.Source = SourceMySQL
	o.MySQL.registerFlags(fs)
	fs.StringVar(&o.SnapshotMode, "snapshot", SnapshotAuto,
		"without a checkpoint: auto copies the tables into empty targets, truncate empties the targets first, none only streams changes")
	fs.BoolVar(&o.CreateTargetTables, "create-target-tables", false,
		"create missing target tables from the MySQL tables; existing tables are kept as they are")
	o.registerTargetFlags(fs, "mysql-applier", "mysql:db1:3306", envMySQLSinkURI, envMySQLTargetDSN)
}

// RegisterMSSQLFlags binds the options of the SQL Server source to command
// line flags.
func (o *Options) RegisterMSSQLFlags(fs *flag.FlagSet) {
	o.Source = SourceMSSQL
	o.MSSQL.registerFlags(fs)
	fs.StringVar(&o.SnapshotMode, "snapshot", SnapshotAuto,
		"without a checkpoint: auto copies the tables into empty targets, truncate empties the targets first, none only streams changes")
	fs.BoolVar(&o.CreateTargetTables, "create-target-tables", false,
		"create missing target tables from the SQL Server catalog; existing tables are kept as they are")
	o.registerTargetFlags(fs, "mssql-applier", "mssql:db1", envMSSQLSinkURI, envMSSQLTargetDSN)
}

// RegisterDamengFlags binds the options of the Dameng source.
func (o *Options) RegisterDamengFlags(fs *flag.FlagSet) {
	o.Source = SourceDameng
	o.Dameng.registerFlags(fs)
	fs.Int64Var(&o.LOBMaxBytes, "lob-max-bytes", oraclelogminer.DefaultLOBMaxBytes,
		"maximum bytes in one CLOB, NCLOB or BLOB value")
	fs.Int64Var(&o.LOBTxnMaxBytes, "lob-txn-max-bytes", oraclelogminer.DefaultLOBTxnMaxBytes,
		"maximum total bytes of LOB values reconstructed in one transaction")
	fs.StringVar(&o.SnapshotMode, "snapshot", SnapshotAuto,
		"without a checkpoint: auto copies tables into empty targets, truncate empties targets first, none only streams changes")
	fs.BoolVar(&o.CreateTargetTables, "create-target-tables", false,
		"create missing target tables from the Dameng dictionary when a capture starts")
	o.registerTargetFlags(fs, "dameng-applier", "dameng:db1", envDamengSinkURI, envDamengTargetDSN)
}

// RegisterGreenplumFlags binds the options of the Greenplum source to command
// line flags.
func (o *Options) RegisterGreenplumFlags(fs *flag.FlagSet) {
	o.Source = SourceGreenplum
	o.Greenplum.registerFlags(fs)
	fs.StringVar(&o.SnapshotMode, "snapshot", SnapshotAuto,
		"without a checkpoint: auto copies the tables into empty targets, truncate empties the targets first, none only captures changes")
	fs.BoolVar(&o.CreateTargetTables, "create-target-tables", false,
		"create missing target tables from the Greenplum catalog when a capture starts; existing tables are kept as they are")
	o.registerTargetFlags(fs, "greenplum-applier", "greenplum:gpdb", envGreenplumSinkURI, envGreenplumTargetDSN)
}

// RegisterWatermarkFlags binds the options of the watermark source.
func (o *Options) RegisterWatermarkFlags(fs *flag.FlagSet) {
	o.Source = SourceWatermark
	o.Watermark.registerFlags(fs)
	fs.StringVar(&o.SnapshotMode, "snapshot", SnapshotAuto,
		"without a checkpoint: auto copies the tables into empty targets, truncate empties the targets first, none only polls changes")
	fs.BoolVar(&o.SnapshotOnly, "snapshot-only", false,
		"copy the selected objects once and exit after the final checkpoint is durable")
	fs.BoolVar(&o.CreateTargetTables, "create-target-tables", false,
		"create missing target tables from the source catalog when a capture starts, as the log-based source of the database does")
	fs.Int64Var(&o.LOBMaxBytes, "lob-max-bytes", oraclelogminer.DefaultLOBMaxBytes,
		"oracle and dameng: largest CLOB, NCLOB or BLOB value read; a larger one stops the applier")
	o.registerHandoffFlags(fs)
	o.registerTargetFlags(fs, "watermark-applier", "watermark:db1", envWMSinkURI, envWMTargetDSN)
}

// RegisterWatermarkPollFlags binds the polling options of the watermark
// source, for a View pipeline that may capture its base tables by their
// watermark columns with the connection options of its database.
func (o *Options) RegisterWatermarkPollFlags(fs *flag.FlagSet) {
	o.Watermark.registerPollFlags(fs)
	o.registerHandoffFlags(fs)
	// the command has the flags of the log-based source of its database
	o.handoffLogFlags = true
	fs.BoolVar(&o.Watermark.CacheAggregates, "wm-view-cache-aggregates", true,
		"a View that aggregates one base table is computed from the rows of the table the capture keeps, with no read "+
			"of the source; false reads the groups its changes reach from the View")
}

// registerTargetFlags binds the options of the mapping, the target and the
// applier, which every source shares.
func (o *Options) registerTargetFlags(fs *flag.FlagSet, applier, sourceID, envSink, envDSN string) {
	fs.StringVar(&o.RuntimePolicyFile, "runtime-policy-file", "", "versioned runtime scheduling policy JSON with task debug categories; applies without restarting the process")
	fs.StringVar(&o.RuntimePolicyStatusFile, "runtime-policy-status-file", "", "per process runtime policy acknowledgment JSON")
	fs.StringVar(&o.WriteCountersFile, "committed-write-counters-file", "", "publish counters committed with the target DML to this local JSON file")
	fs.StringVar(&o.WriteCountersSince, "committed-write-counters-since", "", "first task start as RFC3339; used when initializing committed write counters")
	fs.StringVar(&o.SelfHealMode, "self-heal-mode", "legacy", "automatic data repair: off disables drift repair and View catch-up; auto repairs by fixed SCN fingerprints only after the incremental checkpoint is durable; legacy preserves the previous recovery strategy")
	fs.BoolVar(&o.SelfHealPreflight, "self-heal-preflight", false, "check SCN repair source and target metadata without starting capture or modifying data")
	o.registerExchangeTypeFlags(fs)
	o.envSinkURI, o.envTargetDSN = envSink, envDSN
	fs.StringVar(&o.MappingFile, "mapping", "", "table mapping JSON file")
	fs.BoolVar(&o.ValidateTargetTablesOnly, "validate-target-tables-only", false, "compare existing target table definitions with the source mapping and exit")
	fs.BoolVar(&o.PrepareTargetTablesOnly, "prepare-target-tables-only", false,
		"create missing target tables from the source catalog and exit without starting or changing the capture")
	fs.StringVar(&o.ObjectFailurePolicy, "object-failure-policy", "stop", "stop (default) or isolate: Oracle LogMiner tables and Views keep healthy objects running when an object cannot initialize")
	fs.StringVar(&o.RowErrorDir, "row-error-dir", "", "durable rejected-row journal: isolate explicit NULL keys, keep healthy rows running; retain with the checkpoint")
	fs.StringVar(&o.ObjectStateFile, "object-state-file", "", "isolate: durable object status JSON file, required; keep it across restarts")
	fs.StringVar(&o.ObjectRetryFile, "object-retry-file", "", "isolate: atomic JSON retry requests, each with a unique id and source; retries replace only that failed object's target from a new consistent snapshot")
	fs.IntVar(&o.ObjectWorkerParent, "object-worker-parent", 0, "internal: stop an isolated object worker when its coordinator exits")
	fs.StringVar(&o.ObjectWorkerErrorFile, "object-worker-error-file", "", "internal: structured error report from an isolated worker")
	fs.StringVar(&o.SchemaRecovery, "schema-recovery", schemaRecoveryOff,
		"off stops at source schema changes; follow rebuilds target tables and takes a new snapshot of the current source tables or Views")
	fs.StringVar(&o.SchemaRecoveryTarget, "schema-recovery-target", schemaRecoveryTargetArchive,
		"with schema recovery follow: archive renames old target tables; overwrite drops them before rebuilding; "+
			"truncate empties target tables the applier does not create (without --create-target-tables) and keeps their structure")
	fs.DurationVar(&o.SchemaRecoveryFallback, "schema-recovery-fallback", 0,
		"with schema recovery follow: when the capture keeps failing at one checkpoint for this long with an error a new snapshot gets past "+
			"(a change the source cannot decode or that lacks its key, a lost redo log, an unreadable snapshot SCN, an unusable target table), "+
			"rebuild the target tables and take a new snapshot as a last resort, at most once a day; 0 disables it")
	fs.StringVar(&o.SinkURI, "sink-uri", "", "TiDB/MySQL sink URI, for example mysql://user:pass@tidb:4000/?time-zone=UTC; defaults to $"+envSink)
	fs.StringVar(&o.TargetDSN, "target-dsn", "", "go-sql-driver DSN for schema discovery and checkpoints; derived from the sink URI by default, or $"+envDSN)
	fs.BoolVar(&o.OracleBidirectional.Enabled, "oracle-bidirectional", false, "preserve Oracle transactions with an origin ledger and strict conflict detection")
	fs.StringVar(&o.OracleBidirectional.LocalSite, "oracle-local-site", "", "stable name of this Oracle source site")
	fs.StringVar(&o.OracleBidirectional.PeerSite, "oracle-peer-site", "", "stable name of the reverse Oracle source site")
	fs.StringVar(&o.OracleBidirectional.OriginTable, "oracle-origin-table", "", "local source origin ledger, uppercase OWNER.TABLE; never map or snapshot it")
	fs.StringVar(&o.OracleBidirectional.TargetOriginTable, "oracle-target-origin-table", "", "target origin ledger, uppercase OWNER.TABLE")
	fs.BoolVar(&o.OracleBidirectional.Enabled, "bidirectional", false, "atomic two-database replication with origin filtering for Oracle LogMiner, MySQL binlog and native TiDB")
	fs.StringVar(&o.OracleBidirectional.LocalSite, "local-site", "", "stable name of this source site")
	fs.StringVar(&o.OracleBidirectional.PeerSite, "peer-site", "", "stable name of the reverse source site")
	fs.StringVar(&o.OracleBidirectional.OriginTable, "origin-table", "", "local source origin ledger, uppercase SCHEMA.TABLE; never map or snapshot it")
	fs.StringVar(&o.OracleBidirectional.TargetOriginTable, "target-origin-table", "", "target origin ledger, uppercase SCHEMA.TABLE")
	fs.StringVar(&o.OracleBidirectional.PDURL, "bidirectional-tidb-pd-url", "", "PD http(s) API endpoint verifying the TiDB peer's stable cluster identity")
	fs.StringVar(&o.OracleBidirectional.TargetPDURL, "bidirectional-target-tidb-pd-url", "", "target TiDB PD endpoint; required for two distinct TiDB clusters, otherwise defaults to bidirectional-tidb-pd-url")
	fs.BoolVar(&o.BDRMode, "bdr-mode", false, "mark writes with tidb_cdc_write_source so a reverse TiDB changefeed ignores them")
	fs.StringVar(&o.ApplierName, "applier-name", applier, "unique applier name, the checkpoint key")
	fs.StringVar(&o.SourceID, "source-id", "", "source identity bound to the checkpoint, for example "+sourceID)
	fs.StringVar(&o.BaselineImportFile, "baseline-import-file", "", "validated baseline provenance for a new independent task")
	fs.StringVar(&o.BaselineOutputFile, "baseline-output", "", "write a completed consistent baseline certificate for another task")
	if fs.Lookup("snapshot-only") == nil {
		fs.BoolVar(&o.SnapshotOnly, "snapshot-only", false, "finish a fixed SCN Oracle snapshot without streaming changes")
	}
	fs.StringVar(&o.CheckpointSchema, "checkpoint-schema", "tidb_cdc", "target schema of the checkpoint table")
	fs.StringVar(&o.CheckpointTable, "checkpoint-table", "external_source_checkpoint", "checkpoint table name")
	fs.DurationVar(&o.CheckpointInterval, "checkpoint-interval", time.Second, "checkpoint persist interval")
	fs.DurationVar(&o.ProgressInterval, "progress-interval", 30*time.Second,
		"how often to log a summary of the snapshot and of the applied changes while there are any; 0 disables it")
	fs.DurationVar(&o.SnapshotBatchPause, "snapshot-batch-pause", 0,
		"pause after each initial snapshot batch to reduce sustained source load; 0 disables it")
	fs.DurationVar(&o.SnapshotObjectPause, "snapshot-object-pause", 0,
		"pause between tables or Views in the serial initial snapshot queue; 0 disables it")
	fs.IntVar(&o.SnapshotConcurrency, "snapshot-concurrency", 1,
		"Oracle (LogMiner and watermark) and SQL Server: how many sessions read the initial snapshot at once; above 1 each table or View "+
			"is read in slices of the values of a column whose range its query plan reads by an index of a base table (a table by its key), "+
			"and the slices of all objects in parallel, an object slow to plan or read holding one session; the watermark tables of every "+
			"database but PostgreSQL are read a table on each session; watermark View base bindings and initial hashes use this same "+
			"limit in their separate preparation phases, including PostgreSQL; 1 (or 0) reads the objects one after the other")
	fs.IntVar(&o.SnapshotSlices, "snapshot-slices", 0,
		"with --snapshot-concurrency above 1: how many slices a table or View is read in; 0 is twice --snapshot-concurrency")
	fs.Int64Var(&o.SnapshotSliceMinRows, "snapshot-slice-min-rows", 100000,
		"with --snapshot-concurrency above 1: a table or View is sliced only when the base table its slices are bounded by holds at "+
			"least this many rows, as its statistics count them; smaller ones are read whole, still in parallel with the others")
	fs.Int64Var(&o.SnapshotSliceRows, "snapshot-slice-rows", 1000,
		"Oracle LogMiner and watermark: bound each proven snapshot slice query by about this many indexed base rows; "+
			"equal values stay together, so result rows may exceed the limit; LogMiner replays an incomplete slice on restart; "+
			"0 reads each slice in one query; indexed View slices can use one LogMiner reader")
	fs.DurationVar(&o.ViewRefreshPause, "view-refresh-pause", 0,
		"View appliers: cooldown after each incremental View refresh before that queue worker takes more work; 0 disables it")
	fs.Float64Var(&o.ViewRefreshDuty, "view-refresh-duty", 0.1,
		"View appliers other than PostgreSQL, and watermark Views: the share of time the refreshes of one View may keep the source busy; a View whose refresh read the source for t is refreshed again t*(1-duty)/duty later at the earliest, its changes held until then; 1 refreshes every View with every group")
	fs.IntVar(&o.ViewRefreshWorkers, "view-refresh-workers", 4,
		"Oracle View applier: how many View refreshes run at once, each on its own source session; a View whose refresh reads "+
			"the source long holds back neither the other Views nor the capture, and the changes that come meanwhile are refreshed "+
			"together. Views whose local upkeep shares a copy of a table refresh one after another. Each View then reaches the "+
			"target at its own pace, not with the others at every group; 1 refreshes the Views one after another")
	fs.BoolVar(&o.ViewTargetLookups, "view-target-lookups", true,
		"Oracle View applier: a change of a table a View joins by a lookup finds the slices it reaches in the target of the View "+
			"rather than the source, when the View passes the columns the lookup compares as they are and its target holds the "+
			"rows of its last refresh; the source answers the others")
	fs.IntVar(&o.ViewKeyedSlices, "view-keyed-slices", 2000,
		"Oracle View applier, with --view-target-lookups: a change of a table the functions of a View read only by a key the View "+
			"passes as it is rereads the slices of the rows its target holds with the key, rather than the whole View, when the "+
			"target indexes the column of the key; past this many slices in one refresh, or when the target cannot tell, the View "+
			"is read whole, as without this; 0 always reads it whole")
	fs.DurationVar(&o.ViewKeyedTimeout, "view-keyed-timeout", 10*time.Minute,
		"Oracle View applier, with --view-keyed-slices: an insert or an update of a table the functions of a View read by a key the "+
			"View passes may let rows into the View its target does not hold; the applier reads the slices of the rows that hold "+
			"the key from the View on the source, as of the change, each read within this long, and rereads them with those its "+
			"target holds; past it, or past --view-keyed-slices, the View is read whole; 0 always reads it whole")
	fs.BoolVar(&o.ViewTargetState, "view-target-state", true,
		"Oracle and PostgreSQL View appliers: a View refreshed by slice reads the rows its target holds in the slices a refresh rereads from "+
			"the target, and all of them for a reread of the whole View, instead of holding the rows of every target in memory "+
			"from the start; PostgreSQL supports indexed compatible public slices and eligible whole content-key/business-key Views with disk-backed comparison state on PostgreSQL targets; both require identity column mapping, and unsupported plans keep the baseline")
	fs.DurationVar(&o.ViewRefreshBudget, "view-refresh-budget", 15*time.Minute,
		"Oracle and PostgreSQL log View appliers: incremental round deadline including candidate resolution and all reads; PostgreSQL also bounds enqueue waits and requires a new --view-refresh-resume after expiry; Oracle permits at most one measured cheaper catch-up; 0 uses 15m")
	fs.DurationVar(&o.ViewCatchUpBudget, "view-catch-up-budget", 0,
		"Oracle log View applier: separate whole-view catch-up deadline, at most 24h; 0 inherits --view-refresh-budget")
	fs.DurationVar(&o.ViewInitializationBudget, "view-initialization-budget", 12*time.Hour,
		"View initialization deadline: Oracle cold baseline and private membership reconstruction (completed pages survive restart); PostgreSQL catalog, target setup, baseline and capture preparation (excludes full snapshot copy); at most 24h; 0 uses 12h")
	fs.DurationVar(&o.ViewCatchUpLag, "view-catchup-lag", 30*time.Minute,
		"Oracle View applier, with --view-refresh-workers above 1: a View refreshed as a whole whose oldest held change is this "+
			"much older, in source time, than the newest change mined, while its last refresh read the source for "+
			"--view-catchup-refresh or longer, is read whole as the source is now and its target repaired to it, as sync-cmp "+
			"repairs: the changes it held up to then are dropped. One View at a time; 0 never does")
	fs.DurationVar(&o.ViewCatchUpRefresh, "view-catchup-refresh", 5*time.Minute,
		"Oracle View applier: how long the last refresh of a View read the source before it may catch up (--view-catchup-lag)")
	fs.DurationVar(&o.ViewCatchUpCooldown, "view-catchup-cooldown", time.Hour,
		"Oracle View applier: how long after a catch-up the View may catch up again (--view-catchup-lag)")
	fs.DurationVar(&o.ViewCatchUpStandbyLag, "view-catchup-standby-lag", 10*time.Minute,
		"Oracle View applier on a physical standby: how long the capture may lag behind, in source time, before a View that "+
			"holds no change catches up, while its capture waits for the next archive (--view-catchup-lag); 0 never does")
	fs.DurationVar(&o.ViewCatchUpStandbyCooldown, "view-catchup-standby-cooldown", 15*time.Minute,
		"Oracle View applier on a physical standby: how long after a catch-up the View may catch up again (--view-catchup-lag)")
	fs.DurationVar(&o.ViewStandbyStall, "view-standby-stall", 45*time.Minute,
		"Oracle View applier on a physical standby: once its next archive is late, when its capture found no new archive "+
			"to mine for one and a half times the usual interval between archives (the median of the last ones, which "+
			"ARCHIVE_LAG_TARGET sets on an idle primary) and at least this long, every View is read whole as the source is "+
			"now and its target repaired to it, as sync-cmp repairs, whatever the lag of the capture tells "+
			"(--view-catchup-lag); 0 never does")
	fs.DurationVar(&o.ViewStandbyStallCooldown, "view-standby-stall-cooldown", time.Hour,
		"Oracle View applier on a physical standby: how long after a catch-up a View may catch up again while its capture "+
			"finds no new archive (--view-standby-stall)")
	fs.DurationVar(&o.ViewVerifyEvery, "view-verify-every", 10*time.Minute,
		"Oracle View applier: how often each View that reads its target (--view-target-state) and is keyed by row hash "+
			"compares some slices of its target with the source as of what the target holds; a difference found twice "+
			"makes the View catch up; 0 never compares")
	fs.IntVar(&o.ViewSkipStuck, "view-skip-stuck", 3,
		"Oracle View applier: after how many failed runs in a row without progress the capture skips ahead to the source as "+
			"it is now, as a change it keeps failing at stops it, and every View catches up, which reads what was skipped; "+
			"0 never does")
	fs.StringVar(&o.ViewRefreshResume, "view-refresh-resume", "",
		"Oracle and PostgreSQL log View appliers: the ID of the manual resume of the task; a View refresh that exceeded its time or candidate "+
			"budget blocks every restart, and is tried once more when this ID differs from the one it failed under; "+
			"automatic restarts keep the same ID; empty never retries")
	fs.IntVar(&o.ViewCatchUpWorkers, "view-catchup-workers", 3,
		"Oracle View applier: up to how many Views catch up at once while each is four times --view-catchup-lag behind or more, "+
			"as the host of the source is idle: all of them below 50% CPU, two below 75%, one above, and two when the source "+
			"does not tell its load (V$SYSMETRIC); one at a time otherwise")
	fs.DurationVar(&o.ViewRefreshMaxDelay, "view-refresh-max-delay", 30*time.Second,
		"View appliers other than PostgreSQL, and watermark Views: the maximum extra cooldown after an expensive View read")
	fs.DurationVar(&o.ViewClockRefresh, "view-clock-refresh", time.Hour,
		"Oracle and SQL Server View appliers: how often a View refreshed as a whole or by slice that reads the clock (SYSDATE, SYSTIMESTAMP, CURRENT_DATE, GETDATE(), SYSDATETIME(), or a function that does) is read again whole, as its rows change with time alone; 0 refreshes it only when its base tables change. "+
			"An Oracle View refreshed by slice whose rows the clock moves only where a column it passes is NULL, as NVL(t.stop_date_time, SYSDATE) "+
			"beside TO_CHAR(t.stop_date_time, ...), rereads instead the slices of the rows its target holds with that column NULL (--view-target-state), "+
			"and is read whole every --view-clock-full-refresh only when the clock may move other rows")
	fs.DurationVar(&o.ViewClockFullRefresh, "view-clock-full-refresh", 6*time.Hour,
		"Oracle View applier: how often a View that reads the clock is read again whole when the clock may move rows its target does not tell, "+
			"as through a function it calls, in a filter, or without a column NULL in those rows (--view-clock-refresh); 0 reads none whole for the clock")
	fs.BoolVar(&o.ViewLocalAggregates, "view-local-aggregates", true,
		"Oracle, PostgreSQL, MySQL and SQL Server View appliers: maintain from the change images the Views of one table, joined by primary key to tables it keeps copies of, that are plain rows or GROUP BY with COUNT, SUM, AVG, MIN or MAX, and with --view-whole-refresh the Views of expressions over such aggregates, computed by group from them: a row is computed from its image and a group read when it first changes or loses its minimum or maximum, not for every change; false reads every changed row and group")
	fs.IntVar(&o.ViewLocalVerifyEvery, "view-local-verify-every", 64,
		"Oracle, PostgreSQL, MySQL and SQL Server View appliers: compare up to 4 groups of every so many local refreshes of a View (--view-local-aggregates) with the View at the same SCN, writing the View's rows and logging any difference; 0 disables the comparison")
	fs.BoolVar(&o.OracleViewKeylessBase, "oracle-view-keyless-base", true,
		"Oracle View applier: reread the complete View on changes of keyless base tables, preserving explicit result keys; requires view-whole-refresh and ALL COLUMN supplemental logging")
	fs.BoolVar(&o.OracleViewRowID, "oracle-view-rowid", true,
		"Oracle View applier: automatically select bounded ROWID reads when proven safe and cheaper than whole refresh; "+
			"unavailable modes keep their existing path; false disables this optimization")
	fs.BoolVar(&o.ViewWholeRefresh, "view-whole-refresh", true,
		"View appliers: allow result reconciliation, including content row keys; prefer proven local slices and reread the whole View only for dependencies without local proof. Use mapping refresh=slice to require local refresh capability. Oracle SQL clock dependencies retain periodic refreshes; fixed-SCN fusion rejects unsupported clock dependencies. False rejects plans that need result reconciliation")
	fs.IntVar(&o.ViewWholeMaxRows, "view-whole-max-rows", 2000000,
		"Oracle, MySQL, PostgreSQL, SQL Server and Dameng View appliers: the most rows of a View refreshed as a whole (--view-whole-refresh); a refresh of a larger one stops the applier")
	fs.IntVar(&o.MaxInflightTxns, "max-inflight-txns", 4096, "maximum source transactions written but not yet checkpointed")
	fs.Int64Var(&o.MaxInflightBytes, "max-inflight-bytes", 512<<20,
		"maximum bytes of changes handed to the target but not yet written, which bounds the memory of a snapshot or of big transactions; a larger transaction waits until nothing else is in flight; 0 disables the limit")
	fs.IntVar(&o.TxnSplitRows, "txn-split-rows", 1024,
		"write a source transaction that changes more rows of one table as several target transactions of this many rows; 0 keeps it whole")
	fs.Int64Var(&o.TxnSplitBytes, "txn-split-bytes", 64<<20,
		"also end such a target transaction once its rows hold this many bytes; 0 splits by rows only")
	fs.Int64Var(&o.MaxRowBytes, "max-row-bytes", 6<<20,
		"largest row written to the target, which TiDB bounds by its txn-entry-size-limit (6 MiB by default); a larger one stops the applier instead of failing on every retry; 0 disables the check")
	fs.DurationVar(&o.ErrorStuckDuration, "error-stuck-duration", 0,
		"exit when retryable errors continue without checkpoint progress for this long; 0 (default) retries forever")
	fs.StringVar(&o.PprofAddr, "pprof-addr", "",
		"serve Go runtime profiles (/debug/pprof/) on this address, for example 127.0.0.1:6060; empty disables it")
}

// servePprof serves the Go runtime profiles until the process exits.
func servePprof(addr string) {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	go func() {
		if err := http.ListenAndServe(addr, mux); err != nil {
			log.Warn("external source applier cannot serve runtime profiles", zap.String("addr", addr), zap.Error(err))
		}
	}()
}

// Extension changes what a LogMiner, PostgreSQL or MySQL pipeline captures,
// snapshots and applies, for example to maintain materialized Views.
type Extension interface {
	// Setup runs at the start of every pipeline, after the source and target
	// connections were opened and, for a new capture, the missing target
	// tables created, and before the snapshot is prepared.
	Setup(ctx context.Context, env *Env) (*Capture, error)
}

// StuckSkipper marks an Extension whose targets can take the capture
// skipping ahead past a change it keeps failing at (skipStuck): every View
// catches up afterwards, which reads what was skipped.
type StuckSkipper interface {
	SkipsStuck(o *Options) bool
}

// ViewDefinitions marks an Extension that takes the definitions a mapping
// supplies for Views (TableRule.Definition): the MySQL and SQL Server View
// appliers. A pipeline of another Extension refuses them.
type ViewDefinitions interface {
	TakesViewDefinitions()
}

// PostgresSetupGuard lets a View adapter bound and persist failures of startup
// preparation before any source catalog read or automatic target creation.
// The callback owns synchronous setup only, not the lifetime of the capture.
type PostgresSetupGuard interface {
	GuardPostgresSetup(context.Context, *Env, func(context.Context) error) error
}

// Env is what an Extension can use.
type Env struct {
	Options *Options
	// PreparingHandoff validates dependencies without starting a writer.
	PreparingHandoff bool
	// Oracle is the capture connection pool (CDB root or non-CDB) of the
	// LogMiner source.
	Oracle *sql.DB
	// Postgres configures the connections to the database of the PostgreSQL
	// source, in the session settings of the capture.
	Postgres *pgconn.Config
	// PostgresCheckpoint is the durable boundary before extension setup, so
	// a failed View task can refuse before issuing more source catalog reads.
	PostgresCheckpoint *externalsource.Checkpoint
	// MySQL is the source connection pool of a MySQL pipeline, whose
	// sessions are in UTC (mysqlbinlog.Open).
	MySQL *sql.DB
	// MySQLCheckpoint is the pre-setup durable capture checkpoint, if present.
	MySQLCheckpoint *externalsource.Checkpoint
	// MySQLViewDefinitions is the native dependency graph pinned throughout
	// consistent View preparation; nil retains the legacy identity format.
	MySQLViewDefinitions map[string]string
	MySQLSealPosition    mysqlbinlog.BinlogSealer
	// MSSQL is the source connection pool of a SQL Server pipeline
	// (mssqlcdc.Open).
	MSSQL *sql.DB
	// Dameng is the source connection pool of a DM8 LogMiner pipeline.
	Dameng *sql.DB
	// Yashan is the source connection pool of a YStream pipeline.
	Yashan *sql.DB
	Cache  *sql.DB
	// Location is the time zone of the target sessions of a MySQL pipeline,
	// in which TIMESTAMP values are written.
	Location *time.Location
	// NewCapture tells a View pipeline without a checkpoint,
	// which takes a new snapshot.
	NewCapture bool
	// Resnapshot, for a LogMiner pipeline, copies the objects that a schema
	// change affected again at an SCN inside the stream; the refreshes of
	// those Views up to it are left out.
	Resnapshot *oraclelogminer.Resnapshot
	Target     *sql.DB
	Mapping    *externalsource.MappingConfig
	Router     *externalsource.Router
}

// Capture describes what a pipeline captures and applies.
type Capture struct {
	PrepareMySQLClockSnapshot mysqlbinlog.ClockSnapshotFactory
	// PlanMySQLViewSnapshot proves final-output ranges under the coordinator read view.
	PlanMySQLViewSnapshot mysqlbinlog.SnapshotViewPlanner
	// MySQLSnapshotRecovered rebuilds disposable View state after atomic
	// SQL target reconciliation and before the new binlog boundary is saved.
	MySQLSnapshotRecovered func(context.Context) error
	// PreparePostgresViewSnapshotQueries binds initial View reads to the
	// exported snapshot before any initial target marker or row is published.
	PreparePostgresViewSnapshotQueries postgreslogical.SnapshotViewQueryFactory
	// PlanPostgresViewSnapshot plans proven final-output ranges while the source
	// coordinator holds DDL locks and keeps the common snapshot exported.
	PlanPostgresViewSnapshot func(context.Context, string, postgreslogical.Table, int) (*postgreslogical.SnapshotValuePartition, string, error)
	SnapshotShards           oraclelogminer.SnapshotShardFactory
	// OracleRowLocators retains physical redo evidence only when the View
	// adapter has admitted at least one ROWID-capable plan and capture mode.
	OracleRowLocators bool
	// atomicApply is installed by the bidirectional source preflight before
	// creating its first checkpoint. Ordinary sources leave it unset.
	atomicApply func(context.Context, *externalsource.Txn) error
	// Tables are captured: mined as OWNER.TABLE, published as SCHEMA.TABLE
	// by PostgreSQL, or read from the MySQL binlog as DATABASE.TABLE; a MySQL
	// capture without them reads the mapped tables.
	Tables []string
	// Snapshot lists the objects the initial snapshot copies; empty copies
	// Tables. PostgreSQL only reads their names, SCHEMA.NAME, and MySQL
	// DATABASE.VIEW, which must be Views with ViewDefinitions.
	Snapshot []oraclelogminer.SnapshotTable
	// ResumeCurrentSnapshot reconciles an interrupted current-read snapshot
	// in place, with no capture or target writer running. It must finish and
	// verify every mapped target, preserve unchanged operation/managed values,
	// and rebuild its disposable baseline before returning. The caller picks
	// the redo boundary before reading and saves it only after success.
	ResumeCurrentSnapshot func(context.Context) error
	// ResumePostgresSnapshot repairs eligible Views inside a newly exported
	// PostgreSQL snapshot before its WAL boundary can become a streaming checkpoint.
	ResumePostgresSnapshot postgreslogical.SnapshotRecovery
	// Views, as OWNER.VIEW, stop a LogMiner capture when DDL replaces, drops
	// or renames one of them.
	Views []string
	// IgnoreTableDDL proves that a LogMiner table DDL leaves View results unchanged.
	IgnoreTableDDL func(table, ddl string) (bool, error)
	// ViewDefinitions maps the Views of a PostgreSQL or Dameng capture,
	// SCHEMA.VIEW, or of a MySQL capture, DATABASE.VIEW, to
	// the server definition each must keep.
	ViewDefinitions map[string]string
	// PostgresViewOIDs binds compiled definitions to relation identities;
	// identical SQL on a replacement object must not reuse an older plan.
	PostgresViewOIDs map[string]uint32
	// VerifyView checks a View of a MySQL capture whose definition the
	// mapping supplies, after a DDL names it (mysqlbinlog.Config.VerifyView).
	VerifyView func(ctx context.Context, view string) error
	// RowLocation is the time zone of the TIMESTAMP values of the MySQL rows
	// that the sink Wrap returns takes; nil is the time zone of the target.
	RowLocation *time.Location
	// IgnoreLOB lists Tables whose LOB changes are skipped, because no
	// consumer reads their LOB columns.
	IgnoreLOB []string
	// IgnoreNumbers lists Tables whose rows no consumer reads, a change of
	// which tells only that they changed, so that the numbers the redo of
	// Oracle 10g and 11g rounds in them are kept as they come.
	IgnoreNumbers []string
	// SkipUndecoded passes a change that LogMiner cannot decode on as
	// Txn.Undecoded instead of failing, for a sink that reads its table
	// again (oraclelogminer.Config.SkipUndecoded).
	SkipUndecoded bool
	// StandbyStall tells a sink how long the LogMiner capture of a physical
	// standby has found no new archive (oraclelogminer.Config.StandbyStall).
	StandbyStall *oraclelogminer.StandbyStall
	// ExactNumbers stops the applier on a number that TiDB would round
	// (externalsource.Converter.ExactNumbers), unless the mapping sets
	// exact_numbers; round_numbers rounds it to the scale of its target
	// column and counts it instead (externalsource.Converter.Rounded).
	ExactNumbers bool
	// RoundNumberColumns names target SCHEMA.TABLE.COLUMN values whose source
	// type cannot always fit a TiDB DECIMAL. These columns are rounded and
	// counted even when exact_numbers is true; all other columns remain exact.
	RoundNumberColumns map[string]struct{}
	// ReadLOB reads the rows that transactions touched in the other tables
	// with LOB columns again as of their commit, except IgnoreColumns (by
	// OWNER.TABLE); otherwise their LOB changes name the LOB columns.
	ReadLOB       bool
	IgnoreColumns map[string][]string
	// BeforeColumns names, by base table in Tables, the columns a change of
	// the watermark source must carry as they were before it: the columns
	// the Views join, group and key the rows of the table by.
	BeforeColumns map[string][]string
	// RelatedTables names, by base table, the other base tables of its
	// Views. A watermark capture uses it to accelerate related hidden-version
	// scans without waking every View pipeline table at once.
	RelatedTables map[string][]string
	// OnBaseRows takes the rows of a base table the watermark source caches,
	// by the table name it reads the table by, with the BeforeColumns,
	// whenever it builds the cache (watermark.Config.OnCacheRows).
	OnBaseRows func(table string, rows watermark.BindingRows) error
	// TargetWriteGuard selects a transactional target guard for local SQL events.
	TargetWriteGuard func(schema, table string) externalsource.TargetWriteGuard
	// Wrap wraps the applier; nil applies mined transactions as they are.
	Wrap func(externalsource.TxnSink) externalsource.TxnSink
	// Close releases the resources of Setup.
	Close func()
}

func (o *Options) captureConverter(mapping *externalsource.MappingConfig, capture *Capture) *externalsource.Converter {
	conv := externalsource.NewConverter(mapping.BinaryEncoding)
	conv.ExactNumbers = mapping.ExactNumbersOr(capture.ExactNumbers)
	if target, ok := o.target().(sqlTarget); ok {
		conv.AllowNonFiniteFloats = target.kind == targetPostgres || sinkScheme(o.SinkURI) == config.OracleScheme
	}

	if mapping.RoundNumbers && conv.ExactNumbers {
		conv.Rounded = externalsource.NewRoundCounter()
	} else if len(capture.RoundNumberColumns) != 0 {
		conv.Rounded = externalsource.NewRoundCounter()
		conv.RoundColumns = capture.RoundNumberColumns
	}
	return conv
}

// Run replicates until ctx is done or a fatal error occurs. ext may be nil.
func Run(ctx context.Context, o *Options, ext Extension) error {
	if o.SelfHealPreflight {
		if err := o.complete(); err != nil {
			return err
		}
		if err := guardOracleDictionaryStart(ctx, o, ext); err != nil {
			return err
		}
		capture, err := o.fingerprintCapture()
		if err != nil {
			return err
		}
		return capture.fingerprintAdmission(ctx, false)
	}
	if o.ObjectFailurePolicy == "isolate" && !o.CheckDefaultsOnly {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("object isolation requires the command coordinator")
	}
	if err := o.complete(); err != nil {
		return err
	}
	if o.CheckDefaultsOnly || o.ValidateTargetTablesOnly {
		switch o.Source {
		case SourceLogMiner, SourceMySQL, SourceMSSQL, SourcePostgres, SourceWatermark:
		default:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("source does not support target table preflight")
		}
		if o.CheckDefaultsOnly && (!o.BaseTablesOnly || !o.CreateTargetTables || o.PrepareTargetTablesOnly || o.ValidateTargetTablesOnly) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--check-defaults-only requires automatic creation of ordinary target tables")
		}
		if o.ValidateTargetTablesOnly && (!o.BaseTablesOnly || o.CreateTargetTables || o.PrepareTargetTablesOnly) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--validate-target-tables-only requires ordinary precreated targets")
		}
		mapping, router, ext, err := pipelineMapping(o, ext)
		if err != nil {
			return err
		}
		return prepareTargetTablesOnly(ctx, o, mapping, router, ext)
	}
	if err := o.loadBaselineImport(); err != nil {
		return err
	}
	if err := guardOracleDictionaryStart(ctx, o, ext); err != nil {
		return err
	}
	if o.SnapshotOnly && o.Source == SourceLogMiner && o.Oracle.Flashback != string(oraclelogminer.FlashbackOn) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Oracle snapshot only requires --oracle-flashback=on")
	}

	if o.SnapshotOnly && o.Source == SourceLogMiner {
		o.ViewClockRefresh, o.ViewClockFullRefresh = 0, 0
	}
	stopPolicies, err := o.startRuntimePolicies(ctx)
	if err != nil {
		return err
	}
	defer stopPolicies()
	if o.PrepareTargetTablesOnly {
		if !o.CreateTargetTables {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"--prepare-target-tables-only needs --create-target-tables")
		}
		mapping, router, ext, err := pipelineMapping(o, ext)
		if err != nil {
			return err
		}
		return prepareTargetTablesOnly(ctx, o, mapping, router, ext)
	}
	if o.Source == SourceWatermark && o.Handoff == handoffAuto && o.handoff == nil {
		return runHandoff(ctx, o, ext)
	}
	if err := prepareDirectOracleFusion(ctx, o); err != nil {
		return err
	}
	if o.PprofAddr != "" {
		servePprof(o.PprofAddr)
	}
	mapping, router, ext, err := pipelineMapping(o, ext)
	if err != nil {
		return err
	}
	if o.selfHealMode() == "auto" {
		if err := oraclefingerprint.ValidateMapping(mapping); err != nil {
			return err
		}
	}
	var recovery *schemaRecovery
	if o.SchemaRecovery == schemaRecoveryFollow && !o.OracleViewSCNClock {
		recovery, err = newSchemaRecovery(ctx, o, mapping, router)
		if err != nil {
			return err
		}
		defer recovery.db.Close()
	}
	var sh *selfHeal
	clockRepair := o.FingerprintViewReads != nil && (o.selfHealMode() == "auto" || o.RuntimePolicies != nil)
	if (!o.OracleViewSCNClock || clockRepair) && (o.SelfHealInterval > 0 || o.RuntimePolicies != nil && o.Source == SourceLogMiner) {
		if o.Source != SourceLogMiner || recovery == nil && o.selfHealMode() != "auto" && o.RuntimePolicies == nil {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"--self-heal-interval takes a LogMiner capture with --schema-recovery follow")
		}
		sh = newSelfHeal(o)
		o.selfHeal = sh
		defer func() { o.selfHeal = nil }()
	}
	var retryAdapterError func(error) (retry, handled bool)
	if adapter := sourceAdapters[o.Source]; adapter.retryFatal != nil {
		retryAdapterError = adapter.retryFatal()
	}
	skipper, _ := ext.(StuckSkipper)
	faultStore, _ := oraclelogminer.OpenFaultStore(o.LogMinerTxnStateDir)
	if faultStore != nil {
		defer faultStore.Close()
	}
	return externalsource.Supervise(ctx, externalsource.SupervisorConfig{
		Name:               o.ApplierName,
		MinBackoff:         time.Second,
		MaxBackoff:         30 * time.Second,
		ErrorStuckDuration: o.ErrorStuckDuration,
		RetryFatal: func(err error) bool {
			if o.OracleViewSCNClock {
				return false
			}
			if o.Source == SourceDameng && oraclelogminer.RetryableDamengError(err) {
				return true
			}
			if retryAdapterError != nil {
				if retry, handled := retryAdapterError(err); handled {
					return retry
				}
			}
			return recovery != nil && (errors.Is(err, errors.ErrExternalSourceSchemaDrift) ||
				errors.Is(err, errors.ErrExternalSourceIncarnation) ||
				recovery.pending && errors.Is(err, errors.ErrExternalSourceObjectMissing) ||
				recovery.stalls != "" && fallbackRepairs(err))
		},
		SuspendStuckTimeout: func(error) bool { return recovery != nil && recovery.pending },
		RecordFault: func(err error) {
			if faultStore == nil {
				return
			}
			_ = faultStore.Record(o.SourceID, string(oraclelogminer.FaultKindOf(err)), externalsource.Classify(err).String(), err)
		},
		StuckSince: func(err error) (time.Time, bool) {
			if faultStore == nil {
				return time.Time{}, false
			}
			t, ok, _ := faultStore.FirstSeen(o.SourceID, string(oraclelogminer.FaultKindOf(err)), err)
			return t, ok
		},
	}, func(ctx context.Context) (bool, error) {
		if !o.OracleManagedDictionary {
			if resumed, err := resumeFingerprintHeal(ctx, o, mapping, router); err != nil || resumed {
				// Partial repair writes retain the old boundary. Only successful
				// completion returns Restart and resets supervision's stuck timer.
				return false, err
			}
		}
		// A confirmed drift is handled by the pipeline owner after all target
		// writers have joined. Auto repairs differences at a fixed SCN; legacy
		// retains its scoped schema recovery.
		if sh != nil {
			if drifts := sh.takeDrift(); len(drifts) > 0 && o.selfHealMode() != "off" {
				if o.selfHealMode() == "auto" {
					reason := "verified target differences"
					if o.OracleViewSCNClock {
						reason = "scheduled SCN clock reconciliation"
					}
					return true, beginFingerprintHeal(ctx, o, mapping, router, reason)
				}
				scope := recoveryScopeFor(o, mapping, ext, drifts)
				if recovery == nil {
					return false, externalsource.RecoveryRequired(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("legacy drift repair requires an active schema recovery owner"))
				}
				if beginErr := recovery.begin(ctx, scope); beginErr != nil {
					return false, beginErr
				}
				return false, context.Canceled
			}
		}
		var runCtx context.Context = ctx
		var cancel context.CancelFunc
		if sh != nil {
			runCtx, cancel = context.WithCancel(ctx)
			defer cancel()
			sh.setCancel(cancel)
			defer sh.clearCancel()
		}
		progressed, err := runPipeline(runCtx, o, mapping, router, ext, recovery)
		if o.OracleManagedDictionary {
			return progressed, err
		}
		// All source, View and sink workers have joined before a replacement
		// image can inspect or change the partially copied target.
		if o.RecoverExpiredSnapshot && ctx.Err() == nil && oraclelogminer.RecoverySnapshotExpired(err) {
			if handled, recoveryErr := beginExpiredSnapshotRecovery(ctx, o, mapping, router); handled {
				return false, recoveryErr
			}
		}
		var heal *fingerprintHealRequest
		if errors.As(err, &heal) {
			if o.selfHealMode() == "auto" && o.SelfHealGate()() {
				return true, beginFingerprintHeal(ctx, o, mapping, router, heal.reason)
			}
			if o.RuntimePolicies != nil {
				return true, &externalsource.Restart{Reason: "runtime policy deferred the requested repair"}
			}
		}
		if o.OracleViewSCNClock {
			// Only an explicitly requested pinned repair above may change a
			// clock generation. Never use schema recovery or checkpoint skips.
			return progressed, err
		}
		var skip *externalsource.SkipAhead
		if errors.As(err, &skip) {
			// the pipeline stopped and saved its checkpoint: the skip goes after
			return true, skipAhead(ctx, o, skip)
		}
		// A capture that fails at one change fails there again after every
		// restart, of the process too: the failures are counted beside the
		// checkpoint, and a View pipeline skips past them.
		if err != nil && !progressed && ctx.Err() == nil && skipper != nil && o.ViewSkipStuck > 0 &&
			o.SelfHealGate()() && skipper.SkipsStuck(o) && oraclelogminer.CaptureFailure(err) {
			n, countErr := countStuck(ctx, o, err)
			switch {
			case countErr != nil:
				log.Warn("external source capture cannot count its failures at the checkpoint",
					zap.String("applier", o.ApplierName), zap.Error(countErr))
			case n >= o.ViewSkipStuck:
				if o.selfHealMode() == "auto" {
					return true, beginFingerprintHeal(ctx, o, mapping, router, "repeated incremental capture failure")
				}
				if skipErr := skipStuck(ctx, o, err); skipErr != nil {
					log.Warn("external source capture cannot skip ahead past the change it keeps failing at",
						zap.String("applier", o.ApplierName), zap.Error(skipErr))
				} else {
					return true, errors.ErrExternalSourceCapture.GenWithStackByArgs("the capture starts again where it skipped ahead to")
				}
			default:
				log.Warn("external source capture failed at the checkpoint again; it skips ahead after more failures",
					zap.String("applier", o.ApplierName), zap.Int("failures", n), zap.Int("skipAfter", o.ViewSkipStuck))
			}
		}
		if o.handoff != nil && errors.Is(err, errors.ErrExternalSourceHandedOver) {
			// the windows stopped for the log-based capture
			switchErr := o.handoff.switchOver(ctx)
			return progressed, switchErr
		}
		if recovery != nil && (errors.Is(err, errors.ErrExternalSourceSchemaDrift) ||
			errors.Is(err, errors.ErrExternalSourceObjectMissing)) {
			if errors.Is(err, errors.ErrExternalSourceObjectMissing) {
				if recovery.pending {
					// the recovery waits for the object
					return progressed, err
				}
				found, checkErr := recovery.hasCheckpoint(ctx)
				if checkErr != nil {
					return progressed, checkErr
				}
				if !found {
					return progressed, err
				}
			}
			var scope *recoveryScope
			if changed, ok := oraclelogminer.ChangedObjects(err); ok {
				if scope = recoveryScopeFor(o, mapping, ext, changed); scope != nil {
					scope.SCN, _ = oraclelogminer.ChangeSCN(err)
				}
			} else if source, ok := externalsource.DriftSource(err); ok {
				// the rows of a table, or View, no longer fit its target
				if owner, name, splitErr := oraclelogminer.SplitTable(source); splitErr == nil {
					scope = recoveryScopeFor(o, mapping, ext, []string{owner + "." + name})
				}
			}
			if beginErr := recovery.begin(ctx, scope); beginErr != nil {
				return progressed, beginErr
			}
		}
		if recovery != nil && errors.Is(err, errors.ErrExternalSourceIncarnation) {
			// The database was rebuilt since the checkpoint: the redo after
			// it is gone, a new snapshot of every target replaces them.
			if beginErr := recovery.begin(ctx, nil); beginErr != nil {
				return progressed, beginErr
			}
		}
		var manualRecovery externalsource.Classifier
		if o.Source == SourceMySQL && errors.As(err, &manualRecovery) && manualRecovery.Disposition() == externalsource.RepairRequired {
			// A missing interval or an unverified source must retain its checkpoint.
			return progressed, err
		}
		if recovery != nil && recovery.stalls != "" && !recovery.pending && o.SelfHealGate()() && fallbackRepairs(err) {
			rebuild, refused, stallErr := recovery.stalled(ctx, time.Now())
			switch {
			case stallErr != nil:
				log.Warn("external source cannot record the failure for the schema recovery fallback",
					zap.String("applier", o.ApplierName), zap.Error(stallErr))
			case refused != "":
				err = errors.Annotate(err, refused)
			case rebuild:
				if o.selfHealMode() == "auto" {
					return true, beginFingerprintHeal(ctx, o, mapping, router, "incremental capture stalled")
				}
				log.Warn("external source schema recovery fallback: the capture kept failing at one checkpoint, "+
					"a new snapshot will replace the target tables",
					zap.String("applier", o.ApplierName), zap.Duration("failingFor", o.SchemaRecoveryFallback),
					zap.Error(externalsource.RedactError(err)))
				if beginErr := recovery.begin(ctx, nil); beginErr != nil {
					return progressed, beginErr
				}
			}
		}
		if o.Source == SourceMySQL && recovery == nil && errors.Is(err, errors.ErrExternalSourceSchemaDrift) {
			return progressed, externalsource.RecoveryRequired(err)
		}
		return progressed, err
	})
}

// pipelineMapping loads the mapping of a pipeline, with the binary encoding
// of its source, and the extension of mapped tables when ext is nil.
func pipelineMapping(o *Options, ext Extension) (*externalsource.MappingConfig, *externalsource.Router, Extension, error) {
	mapping, err := externalsource.LoadMappingConfig(o.MappingFile)
	if err != nil {
		return nil, nil, nil, err
	}
	if o.Postgres.OrderedCommit && (!o.target().mysql() || len(mapping.Tables) != 1) {
		return nil, nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("ordered commit requires one PostgreSQL base table and a TiDB target")
	}
	router, err := externalsource.NewRouter(mapping)
	if err != nil {
		return nil, nil, nil, err
	}
	if _, ok := ext.(ViewDefinitions); !ok {
		if err := mapping.RefuseDefinitions("applier"); err != nil {
			return nil, nil, nil, err
		}
	}
	if (o.Source == SourceLogMiner || o.Source == SourceFingerprint || o.Source == SourcePostgres || o.Source == SourceDameng || o.Source == SourceGreenplum) &&
		mapping.BinaryEncoding == "" {
		// SQL_REDO writes RAW values with HEXTORAW; PostgreSQL bytea is
		// read in hex.
		mapping.BinaryEncoding = externalsource.BinaryHex
	}
	if o.Source == SourceWatermark && mapping.BinaryEncoding == "" {
		// as the log-based source of the database reads them
		mapping.BinaryEncoding = o.Watermark.binaryEncoding()
	}
	if (o.Source == SourceMySQL || o.Source == SourceTiDB || o.Source == SourceMSSQL) && mapping.BinaryEncoding == "" {
		// The binlog, the change tables and the snapshots carry the bytes of
		// binary values.
		mapping.BinaryEncoding = externalsource.BinaryRaw
	}
	if o.OracleBidirectional.Enabled && ext != nil {
		return nil, nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Oracle bidirectional replication cannot wrap a View or transforming extension")
	}
	if ext == nil && o.Source != SourceMySQL && o.Source != SourceTiDB && o.Source != SourceMSSQL {
		ext = mappedTables{}
	}
	return mapping, router, ext, nil
}

// runPipeline resumes from the durable checkpoint and replicates until it
// fails or ctx is done. It reports whether the checkpoint advanced. With
// handoffPrepare it only prepares a new capture, into it.
func runPipeline(ctx context.Context, o *Options, mapping *externalsource.MappingConfig, router *externalsource.Router,
	ext Extension, recovery *schemaRecovery,
) (bool, error) {
	// Rebuild from the immutable receipt on in-process retries as well as
	// controller restarts. A claimed worker is fenced before opening a sink.
	local := *mapping
	local.Tables = append([]externalsource.TableRule(nil), mapping.Tables...)
	join, joinErr := openTableJoin(o, &local)
	if errors.Is(joinErr, externalsource.ErrTableJoined) {
		return false, nil
	}
	if joinErr != nil {
		return false, joinErr
	}
	if join != nil {
		mapping = &local
		router, joinErr = externalsource.NewRouter(mapping)
		if joinErr != nil {
			return false, joinErr
		}
	}
	o.healApplier = &atomic.Pointer[externalsource.Applier]{}
	if o.RowErrorDir != "" && o.handoffPrepare == nil {
		journal, err := externalsource.OpenRowErrors(filepath.Join(o.RowErrorDir, o.ApplierName), router)
		if err != nil {
			return false, err
		}
		o.RowErrors = journal
		defer func() { journal.Close(); o.RowErrors = nil }()
	}
	db, err := openTarget(ctx, o)
	if err != nil {
		return false, err
	}
	defer db.Close()
	if o.OracleManagedDictionary {
		if err := verifyManagedOracleDictionary(ctx, o, db, false); err != nil {
			return false, err
		}
	} else if err := refuseOracleDictionaryTransition(ctx, o, db); err != nil {
		return false, err
	}
	if err := checkBidirectionalMode(ctx, o, db); err != nil {
		return false, err
	}

	var store externalsource.TargetCheckpointStore = o.handoffPrepare
	if o.handoffPrepare == nil {
		if store, err = newCheckpointStore(ctx, o, db); err != nil {
			return false, err
		}
	}
	if o.Source == SourceMySQL && o.MySQL.FailoverUUIDs != "" {
		if o.handoffPrepare != nil {
			return false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("MySQL GTID failover cannot bootstrap a handoff")
		}
		gtidStore, err := openMySQLGTIDCheckpointStore(o.MySQL.GTIDStateDir, store)
		if err != nil {
			return false, err
		}
		defer gtidStore.receipts.Close()
		store = gtidStore
	}
	fusionState, err := loadFusionProtocol(ctx, o, db, store)
	if err != nil {
		return false, err
	}
	// Capture the pre-setup state: source preparation may save a starting
	// checkpoint or finish a pending recovery before the applier is built.
	exchangeCheckpoint := true
	exchangeRecovering := recovery != nil && recovery.pending
	for _, rule := range mapping.Tables {
		if rule.ExchangeType == nil {
			continue
		}
		_, exchangeCheckpoint, err = store.Load(ctx)
		if err != nil {
			return false, err
		}
		break
	}
	o.rowKeyRecovery, err = stableRowKeyRecoveryRequested(o, mapping, ext, recovery)
	if err != nil {
		return false, err
	}
	if recovery != nil {
		check := func(ctx context.Context, mapping *externalsource.MappingConfig) error {
			if o.Source == SourceLogMiner {
				if err := oracleRecoverable(ctx, o, mapping); err != nil {
					return err
				}
			}
			if !o.CreateTargetTables || !o.BaseTablesOnly {
				return nil
			}
			probe := *o
			probe.CheckDefaultsOnly = true
			return prepareTargetTablesOnly(ctx, &probe, mapping, router, ext)
		}
		if err := recovery.prepare(ctx, store, check); err != nil {
			return false, err
		}
	}
	var (
		oracleDB *sql.DB
		damengDB *sql.DB
		// A snapshot query can run longer than the capture read timeout
		// before its first row.
		snapshotDB *sql.DB
		// The snapshot reads rows with LOB values fewer per round trip.
		lobDB   *sql.DB
		stream  *oraclelogminer.Stream
		capture = &Capture{}
		// resnap copies the targets of a scoped schema recovery again.
		resnap      *oraclelogminer.Resnapshot
		atomicApply func(context.Context, *externalsource.Txn) error
	)
	if o.Source == SourceLogMiner {
		if oracleDB, err = o.Oracle.Open(o.Oracle.Service); err != nil {
			return false, err
		}
		defer oracleDB.Close()
		if o.BaselineImport != nil {
			point, found, err := store.Load(ctx)
			if err != nil {
				return false, err
			}
			if !found {
				return false, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("imported baseline checkpoint is missing")
			}
			if err := o.validateImportedSource(ctx, oracleDB, db, point); err != nil {
				return false, err
			}
		}
		if err := bindFusionSource(ctx, o, oracleDB, db, fusionState); err != nil {
			return false, err
		}
		// (before a snapshot of hours on a standby the capture cannot follow)
		if !o.noDictionary() {
			if err := oraclelogminer.CheckWritable(ctx, oracleDB); err != nil {
				return false, err
			}
		}
		if snapshotDB, err = o.Oracle.OpenSnapshot(o.Oracle.Service); err != nil {
			return false, err
		}
		defer snapshotDB.Close()
		if lobDB, err = o.Oracle.OpenLOB(o.Oracle.Service, o.LOBMaxBytes); err != nil {
			return false, err
		}
		defer lobDB.Close()
		if o.LogMinerContinuous && !o.noDictionary() {
			if stream, err = o.Oracle.OpenStream(o.Oracle.Service); err != nil {
				return false, err
			}
			defer stream.Close()
		}
		_, found, err := store.Load(ctx)
		if err != nil {
			return false, err
		}
		// A database rebuilt since the checkpoint — a physical standby
		// recreated, or RESETLOGS — has a new incarnation: the redo after
		// the checkpoint is gone, and the checkpoint can never be mined
		// again. The check records the incarnation of a capture that
		// recorded none, as a checkpoint written by an older release.
		if err := checkIncarnation(ctx, oracleDB, db, o, found); err != nil {
			return false, err
		}
		initial := !found && (o.CreateTargetTables || o.BaseTablesOnly)
		objects, err := oracleCutObjects(ctx, oracleDB, o.Oracle.PDB, mapping, o.BaseTablesOnly, initial)
		if err != nil {
			return false, err
		}
		if !o.target().mysql() {
			o.oracleUTCColumns = oracleUTCColumns(mapping, router, objects)
		}
		if err := refuseCutKeys(ctx, o.target(), db, objects, mapping, router, newTableSource(o, db), initial); err != nil {
			return false, err
		}
		var refiner ExactNumberTargetColumnRefiner
		if candidate, ok := ext.(ExactNumberTargetColumnRefiner); ok {
			refiner = candidate
		}
		// Only a new capture creates the missing target tables, as for
		// PostgreSQL below, and a scoped schema recovery those it copies
		// again.
		if initial {
			if err := createTargetTables(ctx, db, oracleDB, o.Oracle.PDB, mapping, router, o, refiner); err != nil {
				return false, err
			}
		}
		if o.selfHealMode() == "auto" {
			if err := o.fingerprintAdmission(ctx, false); err != nil {
				return false, err
			}
		}
		if resnap, err = recovery.resnapshot(ctx, store, oracleDB, func(copies *externalsource.MappingConfig) error {
			return createTargetTables(ctx, db, oracleDB, o.Oracle.PDB, copies, router, o, refiner)
		}); err != nil {
			return false, err
		}
		if found {
			if err := validateResumedOracleXML(ctx, mapping, router, newTableSource(o, db), objects); err != nil {
				return false, err
			}
		}
		if err := validateOracleZonedTargets(ctx, mapping, router, newTableSource(o, db), objects); err != nil {
			return false, err
		}
		if err := oracleWarnStructure(ctx, o.target(), db, oracleDB, o.Oracle.PDB, mapping, router, newTableSource(o, db)); err != nil {
			return false, err
		}
		if capture, err = ext.Setup(ctx, &Env{
			Options: o, Oracle: oracleDB, Target: db, Mapping: mapping, Router: router, NewCapture: !found,
			Resnapshot: resnap, PreparingHandoff: o.handoffPrepare != nil,
		}); err != nil {
			return false, err
		}
		if capture.Close != nil {
			defer capture.Close()
		}
		if resnap != nil {
			orderResnapshot(resnap, capture)
		}
		if writer, err := prepareBidirectional(ctx, o, oracleDB, db, mapping, router, capture, store); err != nil {
			return false, err
		} else if writer != nil {
			atomicApply = writer.Apply
		}

		if o.OracleFusionID != "" && !found {
			if _, _, err := oracleHandoffCheckpoint(ctx, o, capture.Tables); err != nil {
				return false, err
			}
		}
		// The objects are read as of the snapshot SCN first, which may take
		// as long as a snapshot query before its first row.
		if o.OracleAfterSCN && !found {
			if err := oraclelogminer.InitializeIncremental(ctx, oracleDB, store, o.StartSCN); err != nil {
				return false, err
			}
		}
		if err := prepareSnapshot(ctx, o.SnapshotMode, o.SnapshotLookback, oraclelogminer.Flashback(o.Oracle.Flashback), o.target(), db, mapping,
			snapshotDB, store, o.Oracle.PDB, capture, &o.Datafile); err != nil {
			return false, err
		}
		if err := bindFusionSnapshot(ctx, o, db, store, fusionState); err != nil {
			return false, err
		}
	}
	if o.Source == SourceDameng {
		if damengDB, err = o.Dameng.open(); err != nil {
			return false, err
		}
		defer damengDB.Close()
		if err := damengDB.PingContext(ctx); err != nil {
			return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "connect to Dameng")
		}
		if err := oraclelogminer.CheckDameng(ctx, damengDB); err != nil {
			return false, err
		}
		_, found, err := store.Load(ctx)
		if err != nil {
			return false, err
		}
		if o.CreateTargetTables && !found {
			var refiner ExactNumberTargetColumnRefiner
			if candidate, ok := ext.(ExactNumberTargetColumnRefiner); ok {
				refiner = candidate
			}
			if err := createTargetTables(ctx, db, damengDB, "", mapping, router, o, refiner); err != nil {
				return false, err
			}
		}
		if capture, err = ext.Setup(ctx, &Env{
			Options: o, Dameng: damengDB, Target: db, NewCapture: !found,
			Mapping: mapping, Router: router,
		}); err != nil {
			return false, err
		}
		if capture.Close != nil {
			defer capture.Close()
		}
		// Dameng base-table values must fit their inferred target columns
		// exactly. Computed View values are different: AVG(NUMBER), for
		// example, can return 36 fractional digits for a DECIMAL(65,30)
		// target and must be rounded by the normal decimal conversion.
		capture.ExactNumbers = len(capture.Views) == 0
		if err := oraclelogminer.CheckDamengTables(ctx, damengDB, capture.Tables, capture.IgnoreColumns); err != nil {
			return false, err
		}
		if err := prepareDamengSnapshot(ctx, o, db, damengDB, mapping, store, capture); err != nil {
			return false, err
		}
	}
	var pgSource postgreslogical.Config
	if o.Source == SourcePostgres {
		connCfg, err := postgresConnConfig(o)
		if err != nil {
			return false, err
		}
		start, found, err := store.Load(ctx)
		if err != nil {
			return false, err
		}
		env := &Env{
			Options: o, Postgres: connCfg, PostgresCheckpoint: &start,
			NewCapture: !found, Target: db, Mapping: mapping, Router: router,
		}
		initialize := func(ctx context.Context) error {
			// Only a new capture creates targets; recreating a dropped target
			// under an existing checkpoint would silently lose its old rows.
			if (o.CreateTargetTables || o.BaseTablesOnly) && !found {
				var refiner PostgresTargetColumnRefiner
				if candidate, ok := ext.(PostgresTargetColumnRefiner); ok {
					refiner = candidate
				}
				if err := createPostgresTargetTables(ctx, db, connCfg, o.Postgres.Database, mapping, router, o, refiner); err != nil {
					return err
				}
			}
			if capture, err = ext.Setup(ctx, env); err != nil {
				return err
			}
			var refiner PostgresTargetColumnRefiner
			if candidate, ok := ext.(PostgresTargetColumnRefiner); ok {
				refiner = candidate
			}
			if o.postgresTargetTypes, err = preparePostgresNumericTargets(ctx, o, db, connCfg, mapping, router, refiner); err != nil {
				return err
			}
			pgSource, err = preparePostgres(ctx, o, db, mapping, store, connCfg, capture, found)
			return err
		}
		if guard, ok := ext.(PostgresSetupGuard); ok {
			err = guard.GuardPostgresSetup(ctx, env, initialize)
		} else {
			err = initialize(ctx)
		}
		if capture != nil && capture.Close != nil {
			defer capture.Close()
		}
		if err != nil {
			return false, err
		}
	}
	var gpSource greenplum.Config
	if o.Source == SourceGreenplum {
		connCfg, err := greenplumConnConfig(o)
		if err != nil {
			return false, err
		}
		_, found, err := store.Load(ctx)
		if err != nil {
			return false, err
		}
		// Only a new capture creates the missing target tables, as for
		// PostgreSQL: Greenplum has the catalog of PostgreSQL.
		if o.CreateTargetTables && !found {
			if err := createPostgresTargetTables(ctx, db, connCfg, o.Greenplum.Database, mapping, router, o, nil); err != nil {
				return false, err
			}
		}
		if capture, err = ext.Setup(ctx, &Env{
			Options: o, Postgres: connCfg, NewCapture: !found, Target: db, Mapping: mapping, Router: router,
		}); err != nil {
			return false, err
		}
		if capture.Close != nil {
			defer capture.Close()
		}
		if gpSource, err = prepareGreenplum(ctx, o, db, mapping, store, connCfg, capture, found); err != nil {
			return false, err
		}
	}
	var mysqlSource mysqlbinlog.Config
	if o.Source == SourceMySQL {
		var closeSource func()
		if mysqlSource, capture, closeSource, err = prepareMySQL(ctx, o, db, mapping, router, store, ext); err != nil {
			return false, err
		}
		defer closeSource()
		if capture.Close != nil {
			defer capture.Close()
		}
		// MySQL values fit their target columns, which have the same types.
		capture.ExactNumbers = true
		atomicApply = capture.atomicApply
	}
	var tidbSource tidbcdc.Config
	if o.Source == SourceTiDB {
		var closeSource func()
		if tidbSource, capture, closeSource, err = prepareTiDB(ctx, o, db, mapping, router, store); err != nil {
			return false, err
		}
		defer closeSource()
		atomicApply = capture.atomicApply
	}
	// The target tables as the builder sees them; the SQL Server source adds
	// columns to them and has them read again.
	schemas := newTableSource(o, db)
	var fingerprintSource *oraclefingerprint.Engine
	if o.Source == SourceFingerprint {
		var closeSource func()
		fingerprintSource, closeSource, err = prepareFingerprint(ctx, o, db, mapping, router, schemas, store)
		if err != nil {
			return false, err
		}
		defer closeSource()
		capture.ExactNumbers = true
	}
	var mssqlSource mssqlcdc.Config
	if o.Source == SourceMSSQL {
		var closeSource func()
		retireOwnedCDC := recovery != nil && recovery.pending && recovery.phase == "snapshot" && o.MSSQL.RetireOwnedCDC
		if mssqlSource, capture, closeSource, err = prepareMSSQL(ctx, o, db, mapping, router, store, ext, retireOwnedCDC, schemas); err != nil {
			return false, err
		}
		defer closeSource()
		if capture.Close != nil {
			defer capture.Close()
		}
		// SQL Server decimals arrive as exact text and fit the created
		// target columns.
		capture.ExactNumbers = true
	}
	var wmSource watermark.Config
	if o.Source == SourceWatermark {
		d, err := openWatermark(o)
		if err != nil {
			return false, err
		}
		defer d.Close()
		// The tables of a mapping come with the extension of mapped tables,
		// which the watermark source reads by itself.
		if _, tables := ext.(mappedTables); ext != nil && !tables {
			// A View pipeline: the extension compiles the Views, names their
			// base tables and the columns a change carries as they were, and
			// wraps the sink that refreshes the View rows the changes reach.
			_, found, err := store.Load(ctx)
			if err != nil {
				return false, err
			}
			if o.CreateTargetTables && !found {
				if err := createWatermarkTargetTables(ctx, o, db, mapping, router, d); err != nil {
					return false, err
				}
			}
			env := &Env{Options: o, Target: db, Mapping: mapping, Router: router, NewCapture: !found}
			// The View extensions read the source through the pool of their
			// database.
			switch wd := d.(type) {
			case *watermark.MSSQL:
				env.MSSQL, env.Location = wd.DB, wd.Location
			case *watermark.MySQL:
				env.MySQL, env.Location = wd.DB, wd.Location
			case *watermark.Postgres:
				env.Postgres = wd.Config
			case *watermark.Oracle:
				if wd.Dameng {
					env.Dameng = wd.DB
				}
			}
			if capture, err = ext.Setup(ctx, env); err != nil {
				return false, err
			}
			if capture.Close != nil {
				defer capture.Close()
			}
			if capture.BeforeColumns == nil {
				return false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
					"the View applier does not support the watermark source")
			}
		}
		if wmSource, err = prepareWatermark(ctx, o, db, mapping, router, store, d, capture); err != nil {
			return false, err
		}
		wmSource.SnapshotOnly = o.SnapshotOnly
		if o.handoff != nil {
			o.handoff.setTables(mapping, wmSource)
			wmSource.Handoff = o.handoff.config()
		}
		// The values are read as the log-based sources read them, and fit
		// the target columns they create; computed View values follow the
		// View applier of the database.
		capture.ExactNumbers = capture.BeforeColumns == nil
	}
	var runAdapter runCapture
	if adapter := sourceAdapters[o.Source]; adapter.prepare != nil {
		var closeSource func()
		if runAdapter, capture, closeSource, err = adapter.prepare(ctx, o, db, mapping, router, store, ext); err != nil {
			return false, err
		}
		defer closeSource()
		if capture.Close != nil {
			defer capture.Close()
		}
	}
	if recovery != nil && !o.rowKeyRecovery {
		if err := recovery.complete(ctx, store); err != nil {
			return false, err
		}
	}
	if err := validateExchangeTargets(ctx, mapping, router, schemas); err != nil {
		return false, err
	}
	if err := prepareRowKeyIdentities(ctx, o, db, mapping, router, schemas); err != nil {
		return false, err
	}
	if o.handoffPrepare != nil {
		o.handoffPrepare.tables = capture.Tables
		return false, nil
	}
	conv := o.captureConverter(mapping, capture)
	// Times with a UTC offset are written as wall clocks of the sink time
	// zone, UTC by default.
	conv.Location = time.UTC
	if name, err := sinkTimeZone(o.SinkURI); err != nil {
		return false, err
	} else if name != "" {
		if conv.Location, err = time.LoadLocation(name); err != nil {
			return false, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "sink time-zone "+name)
		}
	}
	if o.Source == SourceWatermark && wmSource.Bindings == nil {
		// The targets hold the rows of the tables, not of the base tables of
		// a View pipeline. A converter of its own: the builder's counts
		// rounded numbers
		keyConv := *conv
		keyConv.Rounded = nil
		wmSource.TargetKeys = &watermarkTargetKeys{db: db, ts: o.target(), router: router, tables: schemas, conv: &keyConv}
	}
	if o.Postgres.OrderedCommit && (o.Source != SourcePostgres || !o.target().mysql() || len(mapping.Tables) != 1 || o.TxnSplitRows != 0 || o.TxnSplitBytes != 0 || o.SchemaRecovery == schemaRecoveryFollow || o.SnapshotMode == SnapshotTruncate || capture.Wrap != nil || atomicApply != nil) {
		return false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("ordered commit requires one PostgreSQL base table, TiDB, no transaction splitting, no rebuild")
	}
	builder := externalsource.NewBuilder(router, schemas, conv, mapping.SchemaDrift, o.TxnSplitRows)
	builder.RuntimePolicies = o.RuntimePolicies
	builder.SetRowErrors(o.RowErrors)
	wmSource.RowErrors = o.RowErrors
	builder.SetRowKeyMoves(true)
	o.builder = builder
	builder.SetByteLimits(o.TxnSplitBytes, o.MaxRowBytes)
	if o.Source != SourceWatermark || len(o.rowKeyIdentities) != 0 {
		// a log capture follows the changes of the tables without a key of
		// their rows too
		builder.SetRowKeyLookup(&targetRowKeys{db: db, t: o.TargetSQL()})
		// a replay after a restart deletes the rows they deleted before
		builder.SetRowKeyLedger(newTargetRowKeyLedger(db, o.target(), o.CheckpointSchema, o.ApplierName, false))
	}

	sinkURI := o.SinkURI
	if o.target().mysql() {
		if sinkURI, err = withSinkParams(o.SinkURI, sinkParams); err != nil {
			return false, err
		}
	}
	changefeedID := common.NewChangeFeedIDWithName(o.ApplierName, common.DefaultKeyspaceName)
	cfg := &config.ChangefeedConfig{
		ChangefeedID: changefeedID,
		SinkURI:      sinkURI,
		SinkConfig:   config.GetDefaultReplicaConfig().Sink,
		BDRMode:      o.BDRMode,
	}
	// TiDBSourceID is not kept by the replica config clone.
	cfg.SinkConfig.TiDBSourceID = config.DefaultTiDBSourceID
	if cfg.TimeZone, err = sinkTimeZone(sinkURI); err != nil {
		return false, err
	}
	if o.rowKeyRecovery {
		staged, err := beginRowKeyRecovery(ctx, o, db, mapping, builder, store, recovery)
		if err != nil {
			return false, err
		}
		recoverySink, err := newSink(ctx, o, cfg, changefeedID)
		if err != nil {
			return false, err
		}
		defer recoverySink.Close()
		return true, runRowKeyRecovery(ctx, staged, rowKeyRecoveryOracleConfig(o, capture, oracleDB, snapshotDB, lobDB, stream), recoverySink)
	}
	mysqlSink, err := newSink(ctx, o, cfg, changefeedID)
	if err != nil {
		return false, err
	}
	closeSink := sync.OnceFunc(mysqlSink.Close)
	defer closeSink()

	initialSnapshot := initialExchangeSnapshot(o, exchangeCheckpoint, exchangeRecovering)
	counterSchema := ""
	if o.WriteCountersFile != "" {
		if atomicApply != nil {
			return false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("committed write counters require ordinary external-source DML")
		}
		stop, err := o.startWriteCounters(ctx, db)
		if err != nil {
			return false, err
		}
		defer stop()
		counterSchema = o.CheckpointSchema
	}
	checkpointInterval := o.CheckpointInterval
	if o.Source == SourcePostgres && capture.Wrap == nil && o.BaseTablesOnly && !o.Postgres.OrderedCommit && pgSource.Files == nil && pgSource.DDLPrefix == "" && pgSource.Stream == nil {
		pgSource.LiveJoin = postgresLiveJoin(o, db, mapping, router, pgSource)
		// Only the temporary reader needs a low-latency durable frontier.
		if pgSource.LiveJoin != nil && pgSource.LiveJoin.Worker != "" && (checkpointInterval <= 0 || checkpointInterval > 25*time.Millisecond) {
			checkpointInterval = 25 * time.Millisecond
		}
	}
	applier, start, err := externalsource.NewApplier(ctx, externalsource.ApplierConfig{
		TargetWriteGuard:   capture.TargetWriteGuard,
		RuntimePolicies:    o.RuntimePolicies,
		InitialSnapshot:    &initialSnapshot,
		Name:               o.ApplierName,
		CounterSchema:      counterSchema,
		AtomicApply:        atomicApply,
		MaxInflightTxns:    o.MaxInflightTxns,
		MaxInflightBytes:   o.MaxInflightBytes,
		CheckpointInterval: checkpointInterval,
		ProgressInterval:   o.ProgressInterval,
	}, mysqlSink, builder, store)
	if err != nil {
		return false, err
	}
	if capture.SnapshotShards == nil && capture.Wrap == nil && o.SnapshotOnly && o.Source == SourceLogMiner && resnap == nil && o.OracleFusionID == "" {
		capture.SnapshotShards = o.fixedSnapshotShards(mapping, snapshotDB, db)
	}
	if o.Source == SourceTiDB {
		tidbSource.Persisted = applier.Persisted
	}
	var txnSink externalsource.TxnSink = applier
	if o.Source == SourceLogMiner && resnap == nil && start.Position.File == "scn" {
		applier.MarkIncrementalResume()
	}
	o.healApplier.Store(applier)
	if capture.Wrap != nil {
		txnSink = capture.Wrap(applier)
	} else if o.ObjectWorkerParent > 0 && o.Source == SourceLogMiner && o.BaseTablesOnly && atomicApply == nil && resnap == nil {
		original, loadErr := loadIsolationMapping(o)
		if loadErr != nil {
			return false, loadErr
		}
		isolated, err := newSnapshotIsolationSink(applier, o.MappingFile, original)
		if err != nil {
			return false, err
		}
		isolated.detached = o.detachedJoins
		txnSink = isolated
	}
	name := "oracle applier"
	switch o.Source {
	case SourcePostgres:
		name = "postgres applier"
	case SourceMySQL:
		name = "mysql applier"
	case SourceTiDB:
		name = "tidb native applier"
	case SourceMSSQL:
		name = "mssql applier"
	case SourceDameng:
		name = "dameng applier"
	case SourceGreenplum:
		name = "greenplum applier"
	case SourceYashan:
		name = "yashandb applier"
	case SourceCache:
		name = "cache applier"
	case SourceWatermark:
		name = "watermark applier"
	}
	log.Info(name+" started",
		zap.String("applier", o.ApplierName), zap.String("source", o.Source), zap.String("sourceID", o.SourceID),
		zap.Stringer("resumePosition", start.Position), zap.Bool("bdrMode", o.BDRMode))

	g, gctx := errgroup.WithContext(ctx)
	if o.selfHeal != nil {
		g.Go(func() error { o.selfHeal.run(gctx, applier); return nil })
	}
	// A transforming stage may also submit completed work while the source
	// is idle. Join it before the target closes, and let its errors cancel
	// capture even when capture is blocked waiting for the source database.
	var stopStage func()
	if runner, ok := txnSink.(interface{ Run(context.Context) error }); ok {
		stageCtx, cancelStage := context.WithCancel(gctx)
		stageDone := make(chan struct{})
		g.Go(func() error {
			defer close(stageDone)
			err := runner.Run(stageCtx)
			if errors.Is(err, context.Canceled) && gctx.Err() == nil && stageCtx.Err() != nil {
				// Source shutdown owns the result; do not replace its error
				// (or snapshot completion) with our cancellation.
				return nil
			}
			return err
		})
		stopStage = func() { cancelStage(); <-stageDone }
	}
	if join != nil && capture.Wrap == nil {
		join.Persisted = applier.Persisted
		join.PrepareRoute = joinRoute(o, db, mapping, router)
		mysqlSource.LiveJoin = join
		mssqlSource.LiveJoin = join
	} else {
		join = nil
	}
	sourceDone := make(chan struct{})
	g.Go(func() error { return mysqlSink.Run(gctx) })
	g.Go(func() error {
		// The sink's Run does not watch the context; it returns only after
		// Close. Close it once the source can no longer add events.
		<-sourceDone
		closeSink()
		return nil
	})
	g.Go(func() error { return applier.RunCheckpointLoop(gctx) })
	if resnap != nil {
		g.Go(func() error { return recovery.watchScope(gctx, store, resnap.SCN) })
	}
	g.Go(func() error {
		defer close(sourceDone)
		if stopStage != nil {
			defer stopStage()
		}
		var err error
		switch o.Source {
		case SourcePostgres:
			err = postgreslogical.Run(gctx, pgSource, start, txnSink)
		case SourceGreenplum:
			err = greenplum.Run(gctx, gpSource, start, txnSink)
		case SourceMySQL:
			err = mysqlbinlog.Run(gctx, mysqlSource, start, txnSink)
		case SourceTiDB:
			err = tidbcdc.Run(gctx, tidbSource, start, txnSink)
		case SourceMSSQL:
			err = mssqlcdc.Run(gctx, mssqlSource, start, txnSink)
		case SourceDameng:
			err = oraclelogminer.RunDameng(gctx, oraclelogminer.DamengConfig{
				DB: damengDB, Tables: capture.Tables, Snapshot: capture.Snapshot, Views: capture.Views,
				ViewDefinitions: capture.ViewDefinitions,
				StartSCN:        o.Dameng.StartSCN, PollInterval: o.Dameng.PollInterval,
				MaxWindow: o.Dameng.MaxWindow, Lag: o.Dameng.Lag,
				LOBMaxBytes: o.LOBMaxBytes, LOBTxnMaxBytes: o.LOBTxnMaxBytes,
				IgnoreColumns: capture.IgnoreColumns, Progress: o.ProgressInterval,
				SnapshotPacer: o.snapshotPacer(),
			}, start, txnSink)
		case SourceWatermark:
			err = watermark.Run(gctx, wmSource, start, txnSink)
		case SourceFingerprint:
			err = fingerprintSource.Run(gctx, txnSink)
			if err == nil && o.FingerprintOnce {
				err = watermark.ErrSnapshotComplete
			}
		case SourceLogMiner:
			datafile, closeDatafile, derr := o.datafileSnapshot(capture)
			if derr != nil {
				return derr
			}
			defer closeDatafile()
			err = oraclelogminer.Run(gctx, oraclelogminer.Config{
				LiveJoin:           join,
				RowLocators:        capture.OracleRowLocators,
				Fusion:             o.OracleFusionID != "",
				FusionID:           o.OracleFusionID,
				BaseTablesOnly:     o.BaseTablesOnly && capture.Wrap == nil,
				ImportedCheckpoint: o.importedCheckpoint(),
				SnapshotOnly:       o.SnapshotOnly,
				DB:                 oracleDB,
				SnapshotDB:         snapshotDB,
				LOBDB:              lobDB,
				Stream:             stream,
				PDB:                o.Oracle.PDB,
				Tables:             capture.Tables,
				Snapshot:           capture.Snapshot,
				Views:              capture.Views,
				IgnoreTableDDL:     capture.IgnoreTableDDL,
				IgnoreLOB:          capture.IgnoreLOB,
				IgnoreNumbers:      capture.IgnoreNumbers,
				SkipUndecoded:      capture.SkipUndecoded,
				StandbyStall:       capture.StandbyStall,
				ReadLOB:            capture.ReadLOB,
				IgnoreColumns:      capture.IgnoreColumns,
				LOBMaxBytes:        o.LOBMaxBytes,
				LOBTxnMaxBytes:     o.LOBTxnMaxBytes,
				LOBLookback:        o.LOBLookback,
				StartSCN:           o.StartSCN,
				AfterSCN:           o.OracleAfterSCN,
				Lag:                o.LogMinerLag,
				PollInterval:       o.PollInterval,
				Duty:               o.LogMinerDuty,
				MaxDelay:           o.LogMinerMaxDelay,
				RuntimePolicies:    o.RuntimePolicies,
				MaxWindow:          o.LogMinerWindow,
				WindowStateDir:     o.LogMinerWindowStateDir,
				WindowStateKey:     strings.Join([]string{o.SourceID, o.ApplierName, o.Oracle.Address, o.Oracle.Service, o.Oracle.PDB, o.Oracle.User}, "\x00"),
				TailInterval:       o.LogMinerTailInterval,
				Progress:           o.ProgressInterval,
				SnapshotPacer:      o.snapshotPacer(),
				SnapshotParallel:   o.logMinerSnapshotParallel(db),
				SnapshotShards:     capture.SnapshotShards,
				SnapshotStallLimit: oraclelogminer.SnapshotStallLimit(o.Oracle.SnapshotReadTimeout),
				Flashback:          oraclelogminer.Flashback(o.Oracle.Flashback),
				NoDictionary:       o.noDictionary(),
				TxnStateDir:        o.fingerprintLogDirectory(),
				Repaired:           o.fingerprintBoundary(),
				Resnapshot:         resnap,
				Datafile:           datafile,
				OriginTable:        o.OracleBidirectional.OriginTable,
				OriginSite:         o.OracleBidirectional.PeerSite,
				OriginBinding:      o.oracleOriginBinding,
			}, start, txnSink)
			if err == nil && o.SnapshotOnly {
				err = watermark.ErrSnapshotComplete
			}
		case SourceOGG:
			err = oracleogg.Run(gctx, oracleogg.FeedConfig{
				Directory:    o.FeedDir,
				Prefix:       o.FeedPrefix,
				PollInterval: o.PollInterval,
			}, start, txnSink)
		default:
			if runAdapter == nil {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unsupported external source " + o.Source)
			}
			err = runAdapter(gctx, start, txnSink)
		}
		if err != nil {
			return err
		}
		// A source only returns without error when the context is done.
		return context.Cause(gctx)
	})
	err = g.Wait()
	if errors.Is(err, postgreslogical.ErrJoined) || errors.Is(err, externalsource.ErrTableJoined) {
		err = nil
	}
	if errors.Is(err, watermark.ErrSnapshotComplete) {
		err = nil
		if o.Source == SourceLogMiner && o.BaselineOutputFile != "" {
			err = writeOracleBaselineCertificate(ctx, o, oracleDB, db, mapping, applier.Persisted())
		}
	}
	watermark := applier.Watermark()
	stats := applier.Stats()
	var writeFailure *sqltarget.TargetWriteError
	if errors.As(err, &writeFailure) {
		phase := "incremental"
		if writeFailure.Snapshot {
			phase = "snapshot"
		}
		log.Error("target DML write failed",
			zap.String("phase", phase),
			zap.String("target_schema", writeFailure.Schema),
			zap.String("target_table", writeFailure.Table),
			zap.String("target_column", writeFailure.Column),
			zap.Error(externalsource.RedactError(err)))
	}
	snapshotFailed := applier.Snapshotting()
	if writeFailure != nil {
		snapshotFailed = writeFailure.Snapshot
	}
	if err != nil && externalsource.IsFatal(err) && snapshotFailed {
		// The checkpoint keeps the snapshot position, which a restart resumes.
		log.Error(name+" stopped during the initial snapshot: the target tables hold part of the source rows, "+
			"not a complete copy, until a restart finishes the snapshot",
			zap.Stringer("checkpointPosition", watermark.Position), zap.Uint64("snapshotRowsWritten", stats.SnapshotWritten))
		err = errors.Annotate(err, "the initial snapshot is incomplete, the target tables hold part of the source rows")
	}
	log.Info(name+" stopped",
		zap.Stringer("checkpointPosition", watermark.Position), zap.Uint64("commitSeq", watermark.CommitSeq),
		zap.Uint64("appliedTxns", stats.Applied), zap.Uint64("skippedTxns", stats.Skipped),
		zap.Uint64("events", stats.Events), zap.Uint64("rows", stats.Rows),
		zap.Uint64("snapshotRows", stats.SnapshotRows), zap.Uint64("changeRows", stats.Rows-stats.SnapshotRows),
		zap.Uint64("snapshotRowsWritten", stats.SnapshotWritten),
		zap.Uint64("changeRowsWritten", stats.Written-stats.SnapshotWritten))
	return watermark.CommitSeq > start.CommitSeq, err
}

func (o *Options) complete() error {
	// Reject static conflicts before preparing any source or target state.
	// A new snapshot can truncate its target before the sink is constructed.
	if o.Postgres.OrderedCommit && (o.Source != SourcePostgres || o.SnapshotMode == SnapshotTruncate ||
		o.TxnSplitRows != 0 || o.TxnSplitBytes != 0 || o.SchemaRecovery == schemaRecoveryFollow) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("ordered commit requires one PostgreSQL base table, TiDB, no transaction splitting, no rebuild")
	}
	if o.Source == retiredSharedLogMiner {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("shared-logminer is EE-only; restore the original edition to resume")
	}
	if err := o.completeSelfHeal(); err != nil {
		return err
	}
	if o.Handoff == handoffAuto && o.Source != SourceWatermark {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--wm-handoff hands a watermark capture over: it needs the watermark capture")
	}
	if o.ObjectFailurePolicy != "" && o.ObjectFailurePolicy != "stop" && o.ObjectFailurePolicy != "isolate" {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--object-failure-policy must be stop or isolate")
	}
	if o.ObjectFailurePolicy == "isolate" && o.Source != SourceLogMiner {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("object isolation currently requires Oracle LogMiner")
	}
	// Options built without flags refresh every View with every group.
	if o.ViewRefreshDuty == 0 {
		o.ViewRefreshDuty = 1
	}
	if o.ViewRefreshDuty < 0 || o.ViewRefreshDuty > 1 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--view-refresh-duty must be above 0 and at most 1")
	}
	if o.ViewRefreshMaxDelay <= 0 {
		o.ViewRefreshMaxDelay = 30 * time.Second
	}
	if o.ViewRefreshBudget < 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--view-refresh-budget must be positive")
	}
	if o.ViewCatchUpBudget < 0 || o.ViewCatchUpBudget > 24*time.Hour {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--view-catch-up-budget must be between zero (inherit) and 24h")
	}
	if o.ViewInitializationBudget < 0 || o.ViewInitializationBudget > 24*time.Hour {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--view-initialization-budget must be between zero (12h) and 24h")
	}
	if o.ViewRefreshBudget == 0 {
		o.ViewRefreshBudget = 15 * time.Minute
	}
	if o.ViewCatchUpLag < 0 || o.ViewCatchUpRefresh < 0 || o.ViewCatchUpCooldown < 0 || o.ViewCatchUpWorkers < 0 ||
		o.ViewCatchUpStandbyLag < 0 || o.ViewCatchUpStandbyCooldown < 0 || o.ViewSkipStuck < 0 ||
		o.ViewStandbyStall < 0 || o.ViewStandbyStallCooldown < 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--view-catchup-lag, --view-catchup-refresh, --view-catchup-cooldown, --view-catchup-standby-lag, --view-catchup-standby-cooldown, --view-catchup-workers, --view-skip-stuck, --view-standby-stall and --view-standby-stall-cooldown must not be negative")
	}
	if o.ViewRefreshWorkers < 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--view-refresh-workers must not be negative")
	}
	if o.envSinkURI == "" {
		o.envSinkURI, o.envTargetDSN = envSinkURI, envTargetDSN
	}
	if o.SinkURI == "" {
		o.SinkURI = os.Getenv(o.envSinkURI)
	}
	if o.TargetDSN == "" {
		o.TargetDSN = os.Getenv(o.envTargetDSN)
	}
	switch o.Source {
	case SourceOGG:
		switch {
		case o.CreateTargetTables:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--create-target-tables needs the LogMiner source")
		case o.FeedDir == "":
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--feed-dir is required")
		case o.FeedPrefix == "":
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--feed-prefix is required")
		}
	case SourceFingerprint:
		if err := o.validateFingerprint(); err != nil {
			return err
		}
	case SourceLogMiner:
		if o.OracleAfterSCN && (o.SnapshotMode != SnapshotNone || o.StartSCN == 0 || o.CreateTargetTables || o.SnapshotOnly) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--oracle-after-scn requires --snapshot=none, a positive --start-scn and existing tables")
		}
		if err := o.Oracle.validate(); err != nil {
			return err
		}
		switch o.LogMinerDictionary {
		case "", "online", "none":
		default:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--logminer-dictionary must be online or none")
		}
		switch o.SnapshotMode {
		case SnapshotAuto, SnapshotTruncate, SnapshotNone, SnapshotDatafile:
		default:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--snapshot must be auto, truncate, none or datafile")
		}
		if err := o.Datafile.validate(o.SnapshotMode); err != nil {
			return err
		}
	case SourcePostgres:
		if o.Postgres.StartLSN != "" && (o.SnapshotMode != SnapshotNone || o.CreateTargetTables || o.SnapshotOnly) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--pg-start-lsn requires --snapshot=none and existing tables")
		}
		if err := o.Postgres.complete(o.ApplierName); err != nil {
			return err
		}
		switch o.SnapshotMode {
		case SnapshotAuto, SnapshotTruncate, SnapshotNone:
		default:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--snapshot must be auto, truncate or none")
		}
	case SourceTiDB:
		if err := o.validateTiDB(); err != nil {
			return err
		}
	case SourceMySQL:
		if err := o.MySQL.complete(o.SnapshotMode); err != nil {
			return err
		}
		switch o.SnapshotMode {
		case SnapshotAuto, SnapshotTruncate, SnapshotNone:
		default:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--snapshot must be auto, truncate or none")
		}
	case SourceMSSQL:
		if err := o.MSSQL.complete(o.SnapshotMode); err != nil {
			return err
		}
		switch o.SnapshotMode {
		case SnapshotAuto, SnapshotTruncate, SnapshotNone:
		default:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--snapshot must be auto, truncate or none")
		}
	case SourceDameng:
		if err := o.Dameng.validate(o.SnapshotMode); err != nil {
			return err
		}
		switch o.SnapshotMode {
		case SnapshotAuto, SnapshotTruncate, SnapshotNone:
		default:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--snapshot must be auto, truncate or none")
		}
	case SourceGreenplum:
		if err := o.Greenplum.complete(o.ApplierName); err != nil {
			return err
		}
		switch o.SnapshotMode {
		case SnapshotAuto, SnapshotTruncate, SnapshotNone:
		default:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--snapshot must be auto, truncate or none")
		}
		if o.SchemaRecovery == schemaRecoveryFollow {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the Greenplum source does not support --schema-recovery=follow")
		}
	case SourceYashan, SourceCache:
		adapter, available := sourceAdapters[o.Source]
		if !available {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("external source " + o.Source + " is unavailable in this build")
		}
		if err := adapter.complete(o); err != nil {
			return err
		}
		switch o.SnapshotMode {
		case SnapshotAuto, SnapshotTruncate, SnapshotNone:
		default:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--snapshot must be auto, truncate or none")
		}
	case SourceWatermark:
		if err := o.Watermark.complete(); err != nil {
			return err
		}
		switch o.SnapshotMode {
		case SnapshotAuto, SnapshotTruncate, SnapshotNone:
		default:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--snapshot must be auto, truncate or none")
		}
		if o.SchemaRecovery == schemaRecoveryFollow && o.Handoff != handoffAuto {
			// only the log-based capture that takes the tables over follows
			// schema changes (runHandoff)
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"the watermark source supports --schema-recovery=follow only with --wm-handoff=auto")
		}
		if err := o.completeHandoff(); err != nil {
			return err
		}
		if o.LOBMaxBytes <= 0 {
			o.LOBMaxBytes = oraclelogminer.DefaultLOBMaxBytes
		}
	default:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unsupported external source " + o.Source)
	}
	switch {
	case o.MappingFile == "":
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--mapping is required")
	case o.SinkURI == "":
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--sink-uri or $" + o.envSinkURI + " is required")
	case o.SourceID == "":
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--source-id is required")
	case o.TxnSplitRows < 0:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--txn-split-rows must not be negative")
	case o.SnapshotLookback < 0:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--logminer-snapshot-lookback must not be negative")
	case o.SnapshotConcurrency < 0 || o.SnapshotSlices < 0 || o.SnapshotSliceMinRows < 0:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"--snapshot-concurrency, --snapshot-slices and --snapshot-slice-min-rows must not be negative")
	case o.SnapshotBatchPause < 0 || o.SnapshotObjectPause < 0 || o.ViewRefreshPause < 0:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"--snapshot-batch-pause, --snapshot-object-pause and --view-refresh-pause must not be negative")
	case o.TxnSplitBytes < 0 || o.MaxRowBytes < 0 || o.MaxInflightBytes < 0:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--txn-split-bytes, --max-row-bytes and --max-inflight-bytes must not be negative")
	case (o.Source == SourceLogMiner || o.Source == SourcePostgres || o.Source == SourceDameng) && (o.LOBMaxBytes <= 0 || o.LOBTxnMaxBytes <= 0):
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--lob-max-bytes and --lob-txn-max-bytes must be positive")
	}
	if err := o.validateBidirectional(); err != nil {
		return err
	}
	if err := checkSQLTargetOptions(o); err != nil {
		return err
	}
	if o.TargetDSN == "" && o.target().mysql() {
		dsn, err := dsnFromSinkURI(o.SinkURI)
		if err != nil {
			return err
		}
		o.TargetDSN = dsn
	}
	if o.SchemaRecovery != "" && o.SchemaRecovery != schemaRecoveryOff && o.SchemaRecovery != schemaRecoveryFollow {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--schema-recovery must be off or follow")
	}
	if o.SchemaRecoveryTarget == "" {
		o.SchemaRecoveryTarget = schemaRecoveryTargetArchive
	}
	switch o.SchemaRecoveryTarget {
	case schemaRecoveryTargetArchive, schemaRecoveryTargetOverwrite, schemaRecoveryTargetTruncate:
	default:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--schema-recovery-target must be archive, overwrite or truncate")
	}
	if o.SchemaRecovery == schemaRecoveryFollow {
		// the applier rebuilds the targets it creates, and empties those it
		// does not create
		keeps := o.SchemaRecoveryTarget == schemaRecoveryTargetTruncate
		switch {
		case o.Source == SourceOGG || o.SnapshotMode == SnapshotNone || o.CreateTargetTables == keeps:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"--schema-recovery=follow needs a database source, --snapshot=auto or truncate, and either " +
					"--create-target-tables with --schema-recovery-target archive or overwrite, or target tables the applier " +
					"does not create with --schema-recovery-target truncate")
		}
	}
	if o.SchemaRecoveryFallback < 0 || o.SchemaRecoveryFallback > 0 && o.SchemaRecovery != schemaRecoveryFollow {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"--schema-recovery-fallback needs a positive duration and --schema-recovery=follow")
	}
	if o.MSSQL.RetireOwnedCDC && (o.Source != SourceMSSQL ||
		o.SchemaRecovery != schemaRecoveryFollow && o.MSSQL.AddedColumns != addedColumnsFollow) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"--mssql-retire-owned-cdc needs the SQL Server source with --schema-recovery=follow or --mssql-added-columns=follow")
	}
	return nil
}

// dsnFromSinkURI derives a plain go-sql-driver DSN (user, password, address)
// from a mysql:// or tidb:// sink URI. TLS deployments pass --target-dsn.
func dsnFromSinkURI(sinkURI string) (string, error) {
	u, err := url.Parse(sinkURI)
	if err != nil {
		return "", errors.WrapError(errors.ErrSinkURIInvalid, util.MaskSensitiveDataInURLError(err), "<redacted>")
	}
	if u.Scheme != "mysql" && u.Scheme != "tidb" {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the sink URI scheme must be mysql or tidb, got " + u.Scheme)
	}
	cfg := mysql.NewConfig()
	cfg.Net = "tcp"
	cfg.Addr = u.Host
	cfg.User = u.User.Username()
	cfg.Passwd, _ = u.User.Password()
	cfg.ParseTime = false
	// A hung target must fail checkpoint and schema queries instead of
	// blocking them forever, so that the pipeline restarts.
	cfg.Timeout = 10 * time.Second
	// The state pool also reads View baselines. Use the sink's bounded I/O
	// budget instead of aborting those reads after an unrelated 30 seconds.
	cfg.ReadTimeout = 2 * time.Minute
	cfg.WriteTimeout = 2 * time.Minute
	for _, option := range []struct {
		name  string
		value *time.Duration
	}{{"read-timeout", &cfg.ReadTimeout}, {"write-timeout", &cfg.WriteTimeout}} {
		if text := u.Query().Get(option.name); text != "" {
			duration, err := time.ParseDuration(text)
			if err != nil || duration <= 0 {
				return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
					"sink " + option.name + " must be a positive duration for target state queries")
			}
			*option.value = duration
		}
	}
	return cfg.FormatDSN(), nil
}

// sinkParams override the sink URI. Sources deliver at least once:
// GoldenGate writes transactions to the feed again after an Extract restart,
// and a View stage upserts rows by key, so one key can change the same way
// twice in a row. The cross-event batch SQL of the MySQL sink panics on that,
// so every transaction is written by itself, as TiCDC's MQ consumers do: an
// event, which holds one change per row (Builder), with batch SQL, as one
// statement per row was the bound of the writes of a View applier.
var sinkParams = map[string]string{"batch-dml-enable": "false", "batch-dml-per-event": "true"}

// withSinkParams returns sinkURI with params set in its query.
func withSinkParams(sinkURI string, params map[string]string) (string, error) {
	if len(params) == 0 {
		return sinkURI, nil
	}
	u, err := url.Parse(sinkURI)
	if err != nil {
		return "", errors.WrapError(errors.ErrSinkURIInvalid, util.MaskSensitiveDataInURLError(err), "<redacted>")
	}
	q := u.Query()
	for k, v := range params {
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// sinkTimeZone returns the sink URI time-zone; the MySQL sink requires the
// changefeed time zone to match it.
func sinkTimeZone(sinkURI string) (string, error) {
	u, err := url.Parse(sinkURI)
	if err != nil {
		return "", errors.WrapError(errors.ErrSinkURIInvalid, util.MaskSensitiveDataInURLError(err), "<redacted>")
	}
	name := u.Query().Get("time-zone")
	if name == "" {
		return "", nil
	}
	tz, err := util.GetTimezone(name)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "invalid sink time-zone "+name)
	}
	return tz.String(), nil
}

// snapshotParallel is the parallel Oracle snapshot of the options.
func (o *Options) snapshotParallel() externalsource.SnapshotParallel {
	return externalsource.SnapshotParallel{
		Workers: o.SnapshotConcurrency, Slices: o.SnapshotSlices, MinRows: o.SnapshotSliceMinRows,
		SliceRows: o.SnapshotSliceRows,
	}
}

// logMinerSnapshotParallel is how the LogMiner capture reads its snapshot
// in parallel: object by object, with the progress of each kept in the
// checkpoint schema of the target.
func (o *Options) logMinerSnapshotParallel(target *sql.DB) externalsource.SnapshotParallel {
	par := o.snapshotParallel()
	par.Progress = newTargetSnapshotProgress(target, o.target(), o.CheckpointSchema, o.ApplierName)
	return par
}

// RowHash hashes a row of a source table as the builder of the pipeline
// keys it in a target table keyed by externalsource.RowKeyColumn: a View
// applier that keys the rows of a View without a key of its rows itself
// writes them with these keys (Builder.RowHash).
func (o *Options) RowHash(source string, cols []externalsource.Column) (string, error) {
	return o.RowHashContext(context.Background(), source, cols)
}

// RowHashContext includes metadata loading in the caller's cancellation budget.
func (o *Options) RowHashContext(ctx context.Context, source string, cols []externalsource.Column) (string, error) {
	if o.builder == nil {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the pipeline has no builder to hash rows yet")
	}
	return o.builder.RowHashContext(ctx, source, cols)
}

// RowHashWithTable preserves the pipeline's conversion policy while using a
// target definition already pinned by an atomic reconciliation transaction.
func (o *Options) RowHashWithTable(source string, cols []externalsource.Column, target *externalsource.TargetTable) (string, error) {
	if o.builder == nil {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the pipeline has no builder to hash rows yet")
	}
	return o.builder.RowHashWithTable(source, cols, target)
}
