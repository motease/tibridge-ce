// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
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

package app

import (
	"context"
	"crypto/tls"
	"database/sql"
	"flag"
	"fmt"
	"hash/fnv"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/zap"
)

// Snapshot locks of the MySQL source.
const (
	mysqlLockTables = "tables"
	mysqlLockNone   = "none"
)

// MySQLOptions configure the MySQL source.
type MySQLOptions struct {
	FailoverUUIDs          string
	GTIDStateDir           string
	ConsistentSnapshot     bool
	BinlogContinuity       bool
	BinlogProofTimeout     time.Duration
	ViewKeyLocator         bool
	ViewConsistentRefresh  bool
	ViewRefreshTimeout     time.Duration
	SnapshotWorkers        int
	SnapshotSlices         int
	SnapshotSliceMinRows   int64
	SnapshotPlanTimeout    time.Duration
	SnapshotStartTimeout   time.Duration
	SnapshotRecovery       string
	SnapshotRepairTimeout  time.Duration
	SnapshotRepairMaxRows  int64
	SnapshotRepairMaxBytes int64
	Address                string
	User                   string
	PasswordFile           string
	TLS                    string
	TLSCA                  string
	// ServerID identifies the binlog connection as a replica; 0 derives it
	// from the applier name.
	ServerID          uint
	SnapshotLock      string
	LockWaitTimeout   time.Duration
	StartPosition     string
	Heartbeat         time.Duration
	ReadTimeout       time.Duration
	SnapshotChunkRows int
	MaxTxnRows        int
	SnapshotStateDir  string
	SnapshotMaxBytes  int64
}

func (o *MySQLOptions) registerFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.FailoverUUIDs, "mysql-failover-server-uuids", "", "comma-separated UUIDs of the MySQL instances allowed to serve a GTID failover task")
	fs.StringVar(&o.GTIDStateDir, "mysql-gtid-state-dir", "", "exclusive durable directory for MySQL GTID coverage receipts")
	fs.StringVar(&o.SnapshotStateDir, "mysql-snapshot-state-dir", "", "exclusive durable consistent-snapshot artifact directory for bidirectional MySQL full copy")
	fs.Int64Var(&o.SnapshotMaxBytes, "mysql-snapshot-max-bytes", 8<<30, "maximum encoded consistent-snapshot payload bytes; requires space for database overhead")
	fs.IntVar(&o.SnapshotSlices, "mysql-snapshot-slices", 1, "maximum exact numeric ranges per table or proven View (1-128); Views require at least 3 for NULL plus open ranges; unsupported or costly objects read whole")
	fs.Int64Var(&o.SnapshotSliceMinRows, "mysql-snapshot-slice-min-rows", 100000, "minimum estimated table rows or View input rows for range planning; 0 plans all eligible objects")
	fs.DurationVar(&o.SnapshotPlanTimeout, "mysql-snapshot-plan-timeout", 30*time.Second, "total range planning budget after the snapshot boundary; expiry stops the copy; 0 uses 30s")
	fs.IntVar(&o.SnapshotWorkers, "mysql-snapshot-workers", 1, "parallel initial table/View readers (1-8); above 1 requires --mysql-consistent-snapshot; recovery remains serial")
	fs.BoolVar(&o.ConsistentSnapshot, "mysql-consistent-snapshot", false,
		"copy InnoDB tables or native MySQL 8 Views from one snapshot while capturing binlog; MySQL 5.7 supports standalone tables with tracked definitions; interrupted copies reconcile supported targets; native View clocks require consistent refresh, UTC MySQL output and recovery state; stored functions are not supported")
	fs.BoolVar(&o.BinlogContinuity, "mysql-binlog-continuity", true, "verify Binlog content before resuming consistent capture; legacy unsealed streaming checkpoints require explicit migration or disabling this protection")
	fs.DurationVar(&o.BinlogProofTimeout, "mysql-binlog-proof-timeout", 30*time.Second, "maximum binlog proof stall outside snapshot locks and total time to finish the proof under lock; 0 uses 30s")
	fs.DurationVar(&o.SnapshotStartTimeout, "mysql-snapshot-start-timeout", 5*time.Minute,
		"time budget for establishing a consistent snapshot and protecting table definitions after unlocked binlog proof; 0 disables the setup budget")
	fs.StringVar(&o.SnapshotRecovery, "mysql-snapshot-recovery", "repair", "interrupted consistent snapshot policy: repair reconciles supported MySQL targets against a new snapshot; stop requires intervention")
	fs.DurationVar(&o.SnapshotRepairTimeout, "mysql-snapshot-repair-timeout", 30*time.Minute, "total snapshot reconciliation timeout including staging and target locking; 0 uses 30m")
	fs.Int64Var(&o.SnapshotRepairMaxRows, "mysql-snapshot-repair-max-rows", 1000000, "maximum source rows staged for one snapshot reconciliation; 0 uses 1000000")
	fs.Int64Var(&o.SnapshotRepairMaxBytes, "mysql-snapshot-repair-max-bytes", 256<<20, "maximum source payload bytes plus row overhead staged during repair; not a physical disk limit; 0 uses 256 MiB")
	fs.StringVar(&o.Address, "mysql-address", "", "MySQL host:port")
	fs.StringVar(&o.User, "mysql-user", "",
		"user with REPLICATION SLAVE, REPLICATION CLIENT, SELECT and snapshot lock privileges; bidirectional full copy also needs RELOAD or FLUSH_TABLES")
	fs.StringVar(&o.PasswordFile, "mysql-password-file", "", "file containing the password of the user")
	fs.StringVar(&o.TLS, "mysql-tls", "", "TLS to the server: empty for none, verify, or skip-verify")
	fs.StringVar(&o.TLSCA, "mysql-tls-ca", "", "PEM file of the CA that verifies the server certificate; implies --mysql-tls=verify")
	fs.UintVar(&o.ServerID, "mysql-server-id", 0,
		"server_id of the binlog connection, unique among the replicas of the server; 0 derives one from the applier name")
	fs.StringVar(&o.SnapshotLock, "mysql-snapshot-lock", mysqlLockTables,
		"how a new snapshot takes its binlog position: tables read-locks the mapped tables for a moment, which needs LOCK TABLES; "+
			"bidirectional full copy instead briefly uses FLUSH TABLES WITH READ LOCK to establish a durable consistent snapshot; "+
			"none takes no lock, and a transaction committing at that moment may be missed")
	fs.DurationVar(&o.LockWaitTimeout, "mysql-lock-wait-timeout", 10*time.Second,
		"how long the snapshot lock waits for transactions that write the tables; the pipeline retries after it")
	fs.StringVar(&o.StartPosition, "mysql-start-position", "",
		"with --snapshot=none and no checkpoint: binlog FILE:POS to stream from; the current position by default")
	fs.DurationVar(&o.Heartbeat, "mysql-heartbeat", 5*time.Second,
		"heartbeat period the server keeps an idle binlog connection alive with; one silent for 3 periods restarts the pipeline")
	fs.DurationVar(&o.ReadTimeout, "mysql-read-timeout", 10*time.Minute, "network read timeout of the snapshot and check queries")
	fs.IntVar(&o.SnapshotChunkRows, "mysql-snapshot-chunk-rows", 1000, "rows the snapshot reads and applies at once")
	fs.IntVar(&o.MaxTxnRows, "mysql-max-txn-rows", 20000,
		"rows of one source transaction held in memory; a larger transaction is applied in parts, and its target rows "+
			"are not atomic until its end; 0 disables the row limit. Ordinary consistent snapshot tasks spill rows above this limit or 64 MiB and deliver at commit")
}

func (o *MySQLOptions) complete(snapshotMode string) error {
	invalid := func(msg string) error { return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(msg) }
	switch {
	case (o.FailoverUUIDs == "") != (o.GTIDStateDir == ""):
		return invalid("MySQL GTID failover requires both the server UUID allowlist and durable state directory")
	case o.FailoverUUIDs != "" && (!o.ConsistentSnapshot || !o.BinlogContinuity || snapshotMode == SnapshotNone):
		return invalid("MySQL GTID failover requires a consistent snapshot with Binlog continuity verification")
	case o.Address == "":
		return invalid("--mysql-address is required")
	case o.User == "":
		return invalid("--mysql-user is required")
	case o.PasswordFile == "":
		return invalid("--mysql-password-file is required")
	case o.ServerID > 1<<32-1:
		return invalid("--mysql-server-id must fit in 32 bits")
	case o.SnapshotLock != mysqlLockTables && o.SnapshotLock != mysqlLockNone:
		return invalid("--mysql-snapshot-lock must be tables or none")
	case o.ConsistentSnapshot && o.SnapshotLock != mysqlLockTables:
		return invalid("--mysql-consistent-snapshot requires standalone capture and --mysql-snapshot-lock=tables")
	case o.SnapshotSlices < 1 || o.SnapshotSlices > 128:
		return invalid("--mysql-snapshot-slices must be between 1 and 128")
	case o.SnapshotSlices > 1 && o.SnapshotWorkers < 2:
		return invalid("--mysql-snapshot-slices above 1 requires multiple snapshot workers")
	case o.SnapshotSliceMinRows < 0 || o.SnapshotPlanTimeout < 0:
		return invalid("MySQL snapshot range planning budgets must not be negative")
	case o.SnapshotWorkers < 1 || o.SnapshotWorkers > 8:
		return invalid("--mysql-snapshot-workers must be between 1 and 8")
	case o.SnapshotWorkers > 1 && !o.ConsistentSnapshot:
		return invalid("--mysql-snapshot-workers above 1 requires --mysql-consistent-snapshot")
	case o.BinlogProofTimeout < 0:
		return invalid("--mysql-binlog-proof-timeout must not be negative")
	case o.SnapshotStartTimeout < 0:
		return invalid("--mysql-snapshot-start-timeout must not be negative")
	case o.SnapshotRecovery != "" && o.SnapshotRecovery != "repair" && o.SnapshotRecovery != "stop":
		return invalid("--mysql-snapshot-recovery must be repair or stop")
	case o.SnapshotRepairTimeout < 0 || o.SnapshotRepairMaxRows < 0 || o.SnapshotRepairMaxBytes < 0:
		return invalid("MySQL snapshot repair budgets must not be negative")
	case o.StartPosition != "" && snapshotMode != SnapshotNone:
		return invalid("--mysql-start-position needs --snapshot=none")
	case o.SnapshotChunkRows <= 0:
		return invalid("--mysql-snapshot-chunk-rows must be positive")
	case o.MaxTxnRows < 0:
		return invalid("--mysql-max-txn-rows must not be negative")
	case o.Heartbeat < time.Second:
		return invalid("--mysql-heartbeat must be at least 1s")
	}
	switch o.TLS {
	case "", "verify", "skip-verify":
	default:
		return invalid("--mysql-tls must be empty, verify or skip-verify")
	}
	if _, _, err := net.SplitHostPort(o.Address); err != nil {
		return invalid("--mysql-address must be host:port")
	}
	if o.StartPosition != "" {
		if _, _, err := parseBinlogPosition(o.StartPosition); err != nil {
			return err
		}
	}
	if o.FailoverUUIDs != "" {
		if _, err := mysqlbinlog.ParseFailoverServers(o.FailoverUUIDs); err != nil {
			return err
		}
	}
	return nil
}

// parseBinlogPosition parses FILE:POS.
func parseBinlogPosition(s string) (string, uint32, error) {
	i := strings.LastIndexByte(s, ':')
	if i <= 0 {
		return "", 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the binlog position must be FILE:POS, got " + s)
	}
	pos, err := strconv.ParseUint(s[i+1:], 10, 32)
	if err != nil || pos < 4 {
		return "", 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the binlog position must be FILE:POS, got " + s)
	}
	return s[:i], uint32(pos), nil
}

// defaultServerID derives the server_id of the binlog connection from the
// applier name, in the upper half of the range, away from usual server ids.
func defaultServerID(applier string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(applier))
	return 1<<31 | h.Sum32()&(1<<31-1)
}

// prepareMySQL checks the server and the mapped tables, creates missing target
// tables of a new capture when asked, runs the Setup of ext, if any, and
// prepares a new capture when there is no checkpoint: it empties the targets
// of the snapshot, takes the binlog position and persists the checkpoint that
// starts from it before anything is written. It returns the source
// configuration, the Capture of ext and the function that closes the source
// connections.
func prepareMySQL(ctx context.Context, o *Options, target *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, store externalsource.TargetCheckpointStore, ext Extension,
) (_ mysqlbinlog.Config, _ *Capture, _ func(), err error) {
	fail := func(err error) (mysqlbinlog.Config, *Capture, func(), error) {
		return mysqlbinlog.Config{}, nil, nil, err
	}
	if mapping.AutoMap {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the MySQL source needs explicit table rules; auto_map is not supported"))
	}
	loc := time.UTC
	if name, err := sinkTimeZone(o.SinkURI); err != nil {
		return fail(err)
	} else if name != "" {
		if loc, err = util.GetTimezone(name); err != nil {
			return fail(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "invalid sink time-zone "+name))
		}
	}
	if daylightSaving(loc) {
		log.Warn("mysql applier writes TIMESTAMP values as the wall clock of a time zone with daylight saving time: "+
			"a value of the hour that repeats when it ends is stored as the first pass of that hour; "+
			"use UTC or a time zone without daylight saving time in the sink URI", zap.String("timeZone", loc.String()))
	}
	db, password, tlsCfg, err := openMySQLSource(o)
	if err != nil {
		return fail(err)
	}
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	server, err := mysqlbinlog.CheckServer(ctx, db)
	if err != nil {
		return fail(err)
	}
	if o.MySQL.ConsistentSnapshot && server.Tracked && (ext != nil || o.OracleBidirectional.Enabled || o.MySQL.FailoverUUIDs != "" || o.handoffPrepare != nil) {
		return fail(externalsource.RecoveryRequired(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"MySQL 5.7 consistent snapshots require standalone base tables without GTID failover")))
	}
	var failoverServers map[string]bool
	if o.MySQL.FailoverUUIDs != "" {
		failoverServers, err = mysqlbinlog.ParseFailoverServers(o.MySQL.FailoverUUIDs)
		if err != nil {
			return fail(err)
		}
		if ext != nil || o.OracleBidirectional.Enabled || o.handoffPrepare != nil || server.GTIDMode != "ON" ||
			!failoverServers[strings.ToLower(server.UUID)] {
			return fail(externalsource.RecoveryRequired(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"MySQL GTID failover requires a configured source instance with GTID mode ON and a standalone base-table task")))
		}
	}
	syncer, err := mysqlSyncerConfig(o, password, tlsCfg)
	if err != nil {
		return fail(err)
	}
	var sealer mysqlbinlog.BinlogSealer
	var prepareSeal mysqlbinlog.BinlogProofPreparer
	if o.MySQL.ConsistentSnapshot && o.MySQL.BinlogContinuity {
		prepareSeal = mysqlbinlog.NewSnapshotBinlogPreparer(syncer, server.UUID, o.MySQL.BinlogProofTimeout)
		sealer = prepareSeal.SealPosition
	}
	checkpoint, found, err := store.Load(ctx)
	if err != nil {
		return fail(err)
	}
	if found && checkpoint.GTIDCoverage == "" {
		if err := mysqlbinlog.ValidateCheckpoint(ctx, db, server.UUID, checkpoint.Position, o.MySQL.ConsistentSnapshot); err != nil {
			return fail(mysqlbinlog.ClassifyError(err))
		}
		if len(failoverServers) > 0 && !mysqlbinlog.IsSnapshot(checkpoint.Position) {
			checkpoint.GTIDCoverage, err = mysqlbinlog.VerifyFailoverCheckpoint(ctx, mysqlbinlog.Config{
				Syncer: syncer, ServerUUID: server.UUID, FailoverServers: failoverServers, ProofTimeout: o.MySQL.BinlogProofTimeout,
			}, checkpoint)
			if err != nil {
				return fail(mysqlbinlog.ClassifyError(err))
			}
			if err := store.Save(ctx, checkpoint); err != nil {
				return fail(err)
			}
		} else if err := mysqlbinlog.VerifyCheckpointPrefix(ctx, sealer, checkpoint.Position); err != nil {
			return fail(err)
		}
	}
	var history *mysqlHistory
	if server.Tracked {
		if history, err = newMySQLHistory(ctx, o.target(), target, o.CheckpointSchema, o.ApplierName); err != nil {
			return fail(err)
		}
		log.Info("mysql applier tracks the definitions of the captured tables through the DDL of the binlog, "+
			"which carries no column names on this server", zap.String("serverVersion", server.Version))
	}
	sources := make([]string, len(mapping.Tables))
	for i, r := range mapping.Tables {
		sources[i] = r.Source
	}
	var lockedViews map[string]string
	var baseDependencies []string
	if o.MySQL.ConsistentSnapshot && ext != nil {
		setup, cancel := context.WithCancel(ctx)
		if o.MySQL.SnapshotStartTimeout > 0 {
			cancel()
			setup, cancel = context.WithTimeout(ctx, o.MySQL.SnapshotStartTimeout)
		}
		defer cancel()
		var release func()
		lockedViews, baseDependencies, release, err = mysqlbinlog.LockViewDefinitions(setup, db, sources)
		if err != nil {
			return fail(err)
		}
		defer release()
		ctx = setup
	}

	// The mapped tables are captured, or the tables ext captures for the
	// objects of the mapping, such as the base tables of Views.
	var tables []*mysqlbinlog.Table
	if ext == nil {
		if !found && (o.CreateTargetTables || o.BaseTablesOnly) {
			tables, err = describeInitialTables(ctx, mapping, db, mysqlbinlog.DescribeTables)
		} else {
			tables, err = mysqlbinlog.DescribeTables(ctx, db, sources)
		}
		if err != nil {
			return fail(err)
		}
	}
	// Only a new capture creates target tables: one dropped under a
	// checkpoint would come back empty and lack its rows.
	if !found && (o.CreateTargetTables || o.BaseTablesOnly) {
		objects := tables
		if ext != nil {
			objects = make([]*mysqlbinlog.Table, len(sources))
			for i, source := range sources {
				if objects[i], _, err = mysqlbinlog.DescribeObject(ctx, db, source); err != nil {
					return fail(err)
				}
				if objects[i] == nil {
					return fail(errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(
						fmt.Sprintf("%s does not exist or the capture user cannot see it", source)))
				}
			}
		}
		if err := createMySQLTargetTables(ctx, o, db, target, objects, mapping, router); err != nil {
			return fail(err)
		}
	}
	capture := &Capture{}
	var prior *externalsource.Checkpoint
	if found {
		prior = &checkpoint
	}
	if ext != nil {
		if capture, err = ext.Setup(ctx, &Env{
			Options: o, MySQL: db, MySQLCheckpoint: prior, MySQLViewDefinitions: lockedViews, MySQLSealPosition: sealer, Location: loc, NewCapture: !found, Target: target, Mapping: mapping, Router: router,
		}); err != nil {
			return fail(err)
		}
		defer func() {
			if err != nil && capture.Close != nil {
				capture.Close()
			}
		}()
		captured := capture.Tables
		if len(captured) == 0 {
			captured = sources
		}
		if tables, err = mysqlbinlog.DescribeTables(ctx, db, captured); err != nil {
			return fail(err)
		}
	}
	var (
		snapshot []*mysqlbinlog.Table
		views    map[string]string
	)
	if len(capture.Snapshot) > 0 {
		names := make([]string, len(capture.Snapshot))
		for i, t := range capture.Snapshot {
			names[i] = t.Name
		}
		if snapshot, err = mysqlbinlog.DescribeViews(ctx, db, names); err != nil {
			return fail(err)
		}
		views = make(map[string]string, len(snapshot))
		for _, v := range snapshot {
			definition, ok := capture.ViewDefinitions[v.String()]
			if !ok {
				return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
					fmt.Sprintf("View %s has no definition to keep", v)))
			}
			if lockedViews != nil && lockedViews[v.String()] != definition {
				return fail(errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs("View plan differs from its pinned definition: " + v.String()))
			}
			views[v.String()] = definition
		}
		if lockedViews != nil {
			views = lockedViews
			captured := make(map[string]bool, len(tables))
			for _, t := range tables {
				captured[strings.ToLower(t.String())] = true
			}
			if len(captured) != len(baseDependencies) {
				return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("View plan does not capture its complete native dependency graph"))
			}
			for _, name := range baseDependencies {
				if !captured[strings.ToLower(name)] {
					return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("View plan omits native dependency: " + name))
				}
			}
		}
	} else {
		for _, t := range tables {
			if len(t.Key) == 0 {
				log.Warn("mysql applier snapshots a table without a usable key in one query, and a resumed snapshot copies it again",
					zap.Stringer("table", t))
			}
		}
	}
	// Bind before newMySQLCapture saves its initial checkpoint, including on
	// retries after a crash between binding creation and checkpoint creation.
	if o.OracleBidirectional.Enabled {
		if server.Tracked {
			return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bidirectional MySQL requires binlog_row_metadata=FULL"))
		}
		writer, err := preparePeerBidirectional(ctx, o, db, target, mapping, router, capture, store)
		if err != nil {
			return fail(err)
		}
		capture.atomicApply = writer.Apply
	}
	if !found {
		ckpt, err := newMySQLCapture(ctx, o, target, mapping, db, server, tables, snapshot, history)
		if err != nil {
			return fail(err)
		}
		if sealer != nil && !mysqlbinlog.IsSnapshot(ckpt.Position) {
			ckpt.Position, err = sealer(ctx, ckpt.Position, externalsource.Position{})
			if err != nil {
				return fail(err)
			}
		}
		if err := store.Save(ctx, ckpt); err != nil {
			return fail(err)
		}
		log.Info("mysql applier prepared a new capture", zap.Stringer("position", ckpt.Position),
			zap.String("serverVersion", server.Version), zap.String("gtidMode", server.GTIDMode))
	}
	cfg := mysqlbinlog.Config{
		DB:                   db,
		FailoverServers:      failoverServers,
		ConsistentSnapshot:   o.MySQL.ConsistentSnapshot,
		SnapshotStartTimeout: o.MySQL.SnapshotStartTimeout,
		LockWait:             o.MySQL.LockWaitTimeout,
		Syncer:               syncer,
		SealPosition:         sealer,
		PrepareSnapshotSeal:  prepareSeal,
		ProofTimeout:         o.MySQL.BinlogProofTimeout,
		ServerUUID:           server.UUID,
		Tables:               tables,
		Snapshot:             snapshot,
		Views:                views,
		VerifyView:           capture.VerifyView,
		PollViewDefinitions:  o.SchemaRecovery == schemaRecoveryFollow,
		FoldCase:             server.FoldCase,
		Charsets:             server.Charsets,
		Collations:           server.Collations,
		Location:             loc,
		StreamLocation:       capture.RowLocation,
		SnapshotChunkRows:    o.MySQL.SnapshotChunkRows,
		SnapshotWorkers:      o.MySQL.SnapshotWorkers,
		SnapshotSlices:       o.MySQL.SnapshotSlices,
		SnapshotSliceMinRows: o.MySQL.SnapshotSliceMinRows,
		SnapshotPlanTimeout:  o.MySQL.SnapshotPlanTimeout,
		PlanViewSnapshot:     capture.PlanMySQLViewSnapshot,
		PrepareClockSnapshot: capture.PrepareMySQLClockSnapshot,
		MaxTxnRows:           o.MySQL.MaxTxnRows,
		Progress:             o.ProgressInterval,
		SnapshotPacer:        o.snapshotPacer(),
	}
	cfg.SpillLargeTransactions = o.BaseTablesOnly && cfg.ConsistentSnapshot && !o.OracleBidirectional.Enabled && capture.Wrap == nil
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = t.String()
	}
	if cfg.RowKeyTables, err = rowKeyTables(ctx, o, target, router, names); err != nil {
		return fail(err)
	}
	if len(cfg.RowKeyTables) > 0 {
		// their copies are read as of a binlog position the stream skips to
		cfg.Gates = newTargetRowKeyGates(target, o.target(), o.CheckpointSchema, o.ApplierName)
		cfg.LockWait = o.MySQL.LockWaitTimeout
	}
	if len(views) != 0 && o.ViewClockRefresh > 0 {
		// a View that reads the clock is read again on a heartbeat
		cfg.Heartbeat = min(o.ViewClockRefresh, viewHeartbeat)
	}
	if history != nil {
		cfg.History = history
	}
	if o.MySQL.ConsistentSnapshot && o.MySQL.SnapshotRecovery != "stop" {
		cfg.ResumeSnapshot = mysqlSnapshotRecovery(o, target, router, cfg, capture.MySQLSnapshotRecovered)
	}
	if o.OracleBidirectional.Enabled {
		marker, err := mysqlbinlog.DescribeTable(ctx, db, o.OracleBidirectional.OriginTable)
		if err != nil {
			return fail(err)
		}
		if marker == nil {
			return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bidirectional MySQL origin ledger is missing"))
		}
		cfg.Tables = append(append([]*mysqlbinlog.Table(nil), cfg.Tables...), marker)
		cfg.OriginTable, cfg.OriginSite = o.OracleBidirectional.OriginTable, o.OracleBidirectional.PeerSite
		cfg.ConsistentSnapshotDir, cfg.ConsistentSnapshotBinding = o.MySQL.SnapshotStateDir, o.oracleOriginBinding
	}
	return cfg, capture, func() { db.Close() }, nil
}

// daylightSaving reports whether a time zone changes its offset within a
// year.
func daylightSaving(loc *time.Location) bool {
	year := time.Now().Year()
	_, january := time.Date(year, time.January, 1, 0, 0, 0, 0, loc).Zone()
	_, july := time.Date(year, time.July, 1, 0, 0, 0, 0, loc).Zone()
	return january != july
}

// newMySQLCapture returns the checkpoint a new capture starts from. The
// snapshot position locks the captured tables and covers the objects of
// snapshot, or the tables when it is empty. A tracked capture records the
// definitions of the tables there, which history then starts from.
func newMySQLCapture(ctx context.Context, o *Options, target *sql.DB, mapping *externalsource.MappingConfig,
	db *sql.DB, server *mysqlbinlog.Server, tables, snapshot []*mysqlbinlog.Table, history *mysqlHistory,
) (externalsource.Checkpoint, error) {
	record := func(file string, pos uint32, described []*mysqlbinlog.Table) error {
		if history == nil {
			return nil
		}
		if err := history.reset(ctx); err != nil {
			return err
		}
		return history.Save(ctx, file, pos, described)
	}
	if o.SnapshotMode == SnapshotNone {
		if o.MySQL.ConsistentSnapshot && history != nil {
			return externalsource.Checkpoint{}, externalsource.RecoveryRequired(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"a new MySQL 5.7 consistent capture requires an initial snapshot to record table definitions at its binlog boundary"))
		}
		file, pos, err := parseStartPosition(ctx, o.MySQL.StartPosition, db)
		if err != nil {
			return externalsource.Checkpoint{}, err
		}
		if history != nil {
			log.Warn("mysql applier reads the binlog from the start position with the current definitions of the tables, " +
				"which must not have changed since that position")
			names := make([]string, len(tables))
			for i, t := range tables {
				names[i] = t.String()
			}
			described, err := mysqlbinlog.DescribeTables(ctx, db, names)
			if err != nil {
				return externalsource.Checkpoint{}, err
			}
			if err := record(file, pos, described); err != nil {
				return externalsource.Checkpoint{}, err
			}
		}
		return externalsource.Checkpoint{Position: mysqlbinlog.StreamPosition(server.UUID, file, pos)}, nil
	}
	if err := emptySnapshotTargets(ctx, o.SnapshotMode, o.target(), target, mapping, "mysql applier"); err != nil {
		return externalsource.Checkpoint{}, err
	}
	if o.MySQL.ConsistentSnapshot {
		if history != nil {
			if err := history.reset(ctx); err != nil {
				return externalsource.Checkpoint{}, err
			}
		}
		if len(snapshot) == 0 {
			snapshot = tables
		}
		return externalsource.Checkpoint{Position: mysqlbinlog.PendingConsistentSnapshotPosition(server.UUID, snapshot)}, nil
	}
	if o.OracleBidirectional.Enabled {
		return mysqlbinlog.PrepareConsistentSnapshot(ctx, db, server.UUID, tables, o.MySQL.SnapshotStateDir, o.oracleOriginBinding, o.MySQL.SnapshotMaxBytes, o.MySQL.SnapshotChunkRows, o.MySQL.LockWaitTimeout)
	}
	lock := o.MySQL.SnapshotLock == mysqlLockTables
	if !lock {
		log.Warn("mysql applier takes the snapshot position without locking the tables; " +
			"a transaction that commits at that moment may be neither copied nor streamed")
	}
	var (
		file      string
		pos       uint32
		described []*mysqlbinlog.Table
		err       error
	)
	if history != nil {
		file, pos, described, err = mysqlbinlog.SnapshotStartDescribed(ctx, db, tables, lock, o.MySQL.LockWaitTimeout)
	} else {
		file, pos, err = mysqlbinlog.SnapshotStart(ctx, db, tables, lock, o.MySQL.LockWaitTimeout)
	}
	if err != nil {
		return externalsource.Checkpoint{}, err
	}
	if err := record(file, pos, described); err != nil {
		return externalsource.Checkpoint{}, err
	}
	if len(snapshot) == 0 {
		snapshot = tables
	}
	return externalsource.Checkpoint{Position: mysqlbinlog.SnapshotPosition(server.UUID, file, pos, snapshot)}, nil
}

func parseStartPosition(ctx context.Context, position string, db *sql.DB) (string, uint32, error) {
	if position != "" {
		return parseBinlogPosition(position)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return "", 0, errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	defer conn.Close()
	return mysqlbinlog.BinlogPosition(ctx, conn)
}

// createMySQLTargetTables creates the missing target tables of the mapping
// rules from the MySQL tables; existing tables are left as they are.
func createMySQLTargetTables(ctx context.Context, o *Options, source, target *sql.DB, tables []*mysqlbinlog.Table,
	mapping *externalsource.MappingConfig, router *externalsource.Router,
) error {
	allowCreate := o.CreateTargetTables || !o.BaseTablesOnly
	ts := o.target()
	// Another target gets the TiDB definitions translated, where any
	// utf8mb4 collation does.
	collations := map[string]bool{}
	var sourceEnv mysqlDefinitionEnvironment
	var native bool
	if ts.mysql() {
		var err error
		if collations, err = targetCollations(ctx, target); err != nil {
			return err
		}
		if allowCreate {
			sourceEnv, err = definitionEnvironment(ctx, source)
			if err != nil {
				return err
			}
			targetEnv, err := definitionEnvironment(ctx, target)
			if err != nil {
				return err
			}
			native = canCopyMySQLDefinition(sourceEnv, targetEnv)
		}
	}
	var plan initialDDLPlan
	return plan.run(ctx, mapping.Tables, o.CheckDefaultsOnly, func(i int, r externalsource.TableRule) error {
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		indexes, err := initialddl.Read(ctx, source, initialddl.MySQLIndexes, tables[i].Schema, tables[i].Name)
		if err != nil {
			return err
		}
		primary, indexes, err := initialddl.MySQLKeys(indexes, len(r.Key) > 0)
		if err != nil {
			return fmt.Errorf("%s: %w", r.Source, err)
		}
		var attrs initialddl.Attributes
		if allowCreate && !tables[i].View {
			initialddl.BeginReport(r.Source)
			attrs, err = initialddl.ReadMySQLAttributes(ctx, source, tables[i].Schema, tables[i].Name, rule.IncludesDDLColumn)
			if err != nil {
				return err
			}
		}
		// Some empty InnoDB tables do not yet expose an allocator in TABLES.
		for _, col := range attrs.Columns {
			if col.Generator != nil && col.Generator.Next == "" {
				next, err := sourceMySQLAllocation(ctx, source, tables[i])
				if err != nil {
					return err
				}
				col.Generator.Next = strconv.FormatUint(next, 10)
			}
		}
		var ddl string
		if native {
			ddl, err = nativeMySQLDefinition(ctx, source, r, rule, tables[i], primary, sourceEnv)
			if err != nil {
				return err
			}
		}
		if allowCreate && !tables[i].View {
			t := tables[i]
			if ddl == "" {
				for _, col := range t.Columns {
					if col.Generated != "" {
						initialddl.Warn(r.Source, "跳过生成列表达式 "+col.Name+"：目标建表未复制该表达式")
					}
				}
			}
			initialddl.ReportCatalogOmissions(ctx, source, r.Source, initialddl.MySQLOmissions, t.Schema, t.Name, ddl != "", t.Schema, t.Name, t.Schema, t.Name, ddl != "")
		}
		attrs.Source = r.Source
		attrs.AllowDefaultLoss = o.AllowDefaultLoss
		attrs.SelectKey(primary, r.Key)
		if !ts.mysql() {
			cols, key := mysqlColumns(tables[i], primary)
			if err := preparePortableColumns(&plan, ctx, ts, target, rule, r, "MySQL", cols, key, indexes, attrs, allowCreate); err != nil {
				return err
			}
			return nil
		}

		if attrs.Columns != nil {
			if err := prepareMySQLAttributes(ctx, target, &attrs, indexes, rule.IncludesDDLColumn); err != nil {
				return err
			}
		}
		if ddl == "" {
			ddl, err = mysqlTargetTableSQL(rule, r, tables[i], collations, primary, indexes, attrs)
		}
		if err != nil {
			return err
		}
		return plan.add(func() error {
			return prepareInitialMySQL(ctx, ts, target, rule, ddl, allowCreate, attrs, mysqlInitialOptions{})
		})
	})
}

// targetCollations returns the collations the target supports.
func targetCollations(ctx context.Context, target *sql.DB) (map[string]bool, error) {
	rows, err := target.QueryContext(ctx, "SELECT COLLATION_NAME FROM INFORMATION_SCHEMA.COLLATIONS")
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	collations := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		collations[strings.ToLower(name)] = true
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return collations, nil
}

// mysqlTargetTableSQL renders the target table of rule for a MySQL table:
// the same column types, text in utf8mb4 (the applier writes UTF-8) with the
// collation of the source or the closest one the target supports, and the
// primary key of the source or of the rule. Generated columns become plain
// columns, since the binlog carries their values.
func mysqlTargetTableSQL(rule *externalsource.ResolvedRule, r externalsource.TableRule, t *mysqlbinlog.Table,
	collations map[string]bool, primary []string, indexes []initialddl.Index, attrs initialddl.Attributes,
) (string, error) {
	name := rule.TargetSchema + "." + rule.TargetTable
	invalid := func(reason string) error { return errors.ErrExternalSourceTargetTable.GenWithStackByArgs(name, reason) }
	types := make(map[string]string, len(r.ColumnTypes))
	for col, typ := range r.ColumnTypes {
		types[strings.ToUpper(strings.TrimSpace(col))] = strings.TrimSpace(typ)
	}
	sourceColumns, key := mysqlColumns(t, primary)
	if len(r.Key) > 0 {
		key = r.Key
	}
	key = keyOrRowKey(t.String(), key, "")
	marker, err := exchangeTargetColumn(rule, sourceColumns)
	if err != nil {
		return "", err
	}
	var (
		columns []oracleschema.TargetColumn
		// index of the target column of a source column
		index = map[string]int{}
	)
	for _, c := range t.Columns {
		targetName, included := rule.DDLColumn(c.Name, nil)
		if !included {
			continue
		}
		source := strings.ToUpper(c.Name)
		typ, ok := types[source]
		delete(types, source)
		if !ok {
			if typ, ok = tidbType(&c, collations); !ok {
				return "", invalid(fmt.Sprintf("column %s has MySQL type %s, which TiDB does not support; ignore the column or give its type in column_types",
					c.Name, c.ColumnType))
			}
		}
		index[source] = len(columns)
		columns = append(columns, oracleschema.TargetColumn{Name: targetName, Type: typ, NotNull: !c.Nullable, Attributes: attrs.Columns[c.Name]})
	}
	if externalsource.IsRowKey(key) {
		name := strings.ToUpper(externalsource.RowKeyColumn)
		index[name] = len(columns)
		columns = append(columns, oracleschema.TargetColumn{Name: externalsource.RowKeyColumn, Type: externalsource.RowKeyType, NotNull: true})
	}
	if len(types) > 0 {
		unknown := make([]string, 0, len(types))
		for col := range types {
			unknown = append(unknown, col)
		}
		sort.Strings(unknown)
		return "", invalid(fmt.Sprintf("column_types names %s, not replicated columns of %s", strings.Join(unknown, ", "), t))
	}
	for _, k := range key {
		at, ok := index[strings.ToUpper(strings.TrimSpace(k))]
		if !ok {
			return "", invalid(fmt.Sprintf("key column %s is not a replicated column of %s", k, t))
		}
		columns[at].NotNull = true
	}
	if marker != nil {
		columns = append(columns, oracleschema.TargetColumn{Name: marker.Name, Type: fmt.Sprintf("VARCHAR(%d)", marker.Type.Length)})
	}
	targetKey := make([]string, len(key))
	for i, k := range key {
		targetKey[i] = columns[index[strings.ToUpper(strings.TrimSpace(k))]].Name
	}
	indexes, err = mapInitialIndexes(r.Source, indexes, columns, index, targetKey)
	if err != nil {
		return "", err
	}
	for i := range columns {
		if !columns[i].NotNull {
			columns[i].Type += " NULL"
		}
	}
	return oracleschema.CreateTableWithAttributes(rule.TargetSchema, rule.TargetTable, columns, targetKey, indexes, attrs)
}

// tidbType is the TiDB type of a MySQL column; false for types TiDB lacks.
func tidbType(c *mysqlbinlog.Column, collations map[string]bool) (string, bool) {
	switch c.DataType {
	case "geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon",
		"geometrycollection", "geomcollection", "vector":
		return "", false
	}
	if c.Charset == "" || c.Charset == "binary" {
		return c.ColumnType, true
	}
	return c.ColumnType + " CHARACTER SET utf8mb4 COLLATE " + utf8mb4Collation(c.Collation, collations), true
}

// utf8mb4Collation returns the utf8mb4 collation of the target closest to a
// source collation: the same one, the utf8mb4 one of the same name, or else a
// case-insensitive or binary one as the source compares.
func utf8mb4Collation(source string, supported map[string]bool) string {
	source = strings.ToLower(source)
	if strings.HasPrefix(source, "utf8mb4_") && supported[source] {
		return source
	}
	for _, prefix := range []string{"utf8mb3_", "utf8_"} {
		if rest, ok := strings.CutPrefix(source, prefix); ok && supported["utf8mb4_"+rest] {
			return "utf8mb4_" + rest
		}
	}
	if strings.HasSuffix(source, "_ci") && supported["utf8mb4_general_ci"] {
		return "utf8mb4_general_ci"
	}
	return "utf8mb4_bin"
}

// mysqlColumns describes MySQL columns, whose types are TiDB types, for
// targetIRTable, with the key of the table.
func mysqlColumns(t *mysqlbinlog.Table, primary []string) ([]sourceColumn, []string) {
	src := make([]sourceColumn, len(t.Columns))
	key := primary
	for i, c := range t.Columns {
		src[i] = sourceColumn{
			Name: c.Name, Type: c.ColumnType, Nullable: c.Nullable,
			ir: func() (ir.Type, bool) { return irTypeOf(c.ColumnType) },
		}
	}
	if len(key) == 0 {
		for _, k := range t.Key {
			key = append(key, t.Columns[k].Name)
		}
	}
	return src, key
}

func mysqlSyncerConfig(o *Options, password string, tlsCfg *tls.Config) (replication.BinlogSyncerConfig, error) {
	host, portText, _ := net.SplitHostPort(o.MySQL.Address)
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		return replication.BinlogSyncerConfig{}, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "--mysql-address must be host:port")
	}
	serverID := uint32(o.MySQL.ServerID)
	if serverID == 0 {
		serverID = defaultServerID(o.ApplierName)
	}
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	return replication.BinlogSyncerConfig{
		ServerID:        serverID,
		Flavor:          "mysql",
		Host:            host,
		Port:            uint16(port),
		User:            o.MySQL.User,
		Password:        password,
		TLSConfig:       tlsCfg,
		HeartbeatPeriod: o.MySQL.Heartbeat,
		ReadTimeout:     3 * o.MySQL.Heartbeat,
		Dialer:          dialer.DialContext,
	}, nil
}

// ResolveMySQLStart validates a source boundary without opening a target,
// initializing a checkpoint, or committing a transaction on the source.
func ResolveMySQLStart(ctx context.Context, o *Options, request string) (string, string, error) {
	var at time.Time
	var file string
	var pos uint32
	var err error
	if request != "current" {
		if at, err = time.Parse(time.RFC3339Nano, request); err != nil {
			at = time.Time{}
			if file, pos, err = parseBinlogPosition(request); err != nil {
				return "", "", err
			}
		}
	}
	db, password, tlsCfg, err := openMySQLSource(o)
	if err != nil {
		return "", "", err
	}
	defer db.Close()
	sc, err := mysqlSyncerConfig(o, password, tlsCfg)
	if err != nil {
		return "", "", err
	}
	return mysqlbinlog.ResolveIncrementalStart(ctx, db, sc, file, pos, at)
}

// openMySQLSource uses the same connection settings for inspection and capture.
func openMySQLSource(o *Options) (*sql.DB, string, *tls.Config, error) {
	secret, err := os.ReadFile(o.MySQL.PasswordFile)
	if err != nil {
		return nil, "", nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read --mysql-password-file")
	}
	password := strings.TrimRight(string(secret), "\r\n")
	tlsCfg, err := mysqlbinlog.TLSConfig(o.MySQL.TLS, o.MySQL.TLSCA, o.MySQL.Address)
	if err != nil {
		return nil, "", nil, err
	}
	db, err := mysqlbinlog.Open(o.MySQL.Address, o.MySQL.User, password, tlsCfg, o.MySQL.ReadTimeout)
	return db, password, tlsCfg, err
}
