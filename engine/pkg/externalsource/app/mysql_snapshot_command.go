// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
	dmysql "github.com/go-sql-driver/mysql"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"go.uber.org/zap"
)

// MySQLSnapshotCommand deliberately exposes only the controls implemented by
// the durable read-only source task. Legacy snapshot locks, asynchronous sink,
// start positions, View options and shared capture cannot select this path.
type MySQLSnapshotCommand struct {
	Command
	Mapping, TargetDSNFile string
	Limits                 mysqlbinlog.ReadOnlySnapshotLimits
	TransactionBytes       int
	SetupTimeout           time.Duration
	CheckOnly              bool
	// ProjectionFactory is an optional internal extension constructed before any
	// target ownership or state writes. The owner validates its complete graph.
	ProjectionFactory func(context.Context, *sql.DB, *sql.DB) (MySQLReadOnlyProjection, error)
	// PreparationFactory plans the complete optional View graph and calls Apply.
	// It runs only for explicit prepare-only, before the normal projection check.
	PreparationFactory func(context.Context, *sql.DB, *sql.DB, *MySQLReadOnlyTargetPlan) error
}

func (c *MySQLSnapshotCommand) RegisterFlags(fs *flag.FlagSet) {
	o := &c.Options
	o.Source = SourceMySQL
	fs.StringVar(&o.ApplierName, "applier-name", "", "stable task name; required, at most 128 bytes")
	fs.StringVar(&o.CheckpointSchema, "checkpoint-schema", "tidb_cdc", "target state schema; all tasks sharing targets must use the same schema")
	fs.StringVar(&c.Mapping, "mapping", "", "JSON explicit source/target table mappings; integer or BINARY/VARBINARY primary keys, identity columns and matching targets (precreated or explicitly prepared)")
	fs.StringVar(&c.TargetDSNFile, "target-dsn-file", "", "file containing a go-sql-driver DSN for an independent MySQL 8.0 target")
	fs.StringVar(&o.MySQL.Address, "mysql-address", "", "direct source instance host:port; MySQL 8.0 primary or ordered replica")
	fs.StringVar(&o.MySQL.User, "mysql-user", "", "source user with SELECT, REPLICATION CLIENT and REPLICATION SLAVE; no source write or lock grants needed")
	fs.StringVar(&o.MySQL.PasswordFile, "mysql-password-file", "", "file containing the source password")
	fs.StringVar(&o.MySQL.TLS, "mysql-tls", "", "source TLS: empty, verify or skip-verify")
	fs.StringVar(&o.MySQL.TLSCA, "mysql-tls-ca", "", "source CA PEM file; implies verify")
	fs.UintVar(&o.MySQL.ServerID, "mysql-server-id", 0, "unique binlog replica server ID; 0 derives it from the task name")
	fs.DurationVar(&o.MySQL.Heartbeat, "mysql-heartbeat", 5*time.Second, "binlog heartbeat interval, at least 1s")
	fs.DurationVar(&o.MySQL.ReadTimeout, "mysql-read-timeout", 30*time.Second, "source SQL network read timeout")
	fs.IntVar(&o.MySQL.SnapshotChunkRows, "mysql-snapshot-chunk-rows", 1000, "maximum rows per bounded source read")
	fs.IntVar(&o.MySQL.MaxTxnRows, "mysql-max-txn-rows", 20000, "maximum rows per complete source transaction; exceeding the budget stops capture")
	fs.IntVar(&c.TransactionBytes, "mysql-max-txn-bytes", 64<<20, "complete source transaction byte budget")
	fs.DurationVar(&o.MySQL.BinlogProofTimeout, "mysql-binlog-proof-timeout", 30*time.Second, "deadline for source binlog prefix proof")
	fs.Int64Var(&c.Limits.MaxRows, "snapshot-max-rows", 1000000, "maximum rows retained for the common full baseline")
	fs.Int64Var(&c.Limits.MaxBytes, "snapshot-max-bytes", 256<<20, "maximum baseline payload bytes plus row overhead; not a process RSS limit")
	fs.DurationVar(&c.Limits.ReadTimeout, "snapshot-read-timeout", 30*time.Second, "deadline of each short source read transaction")
	fs.Int64Var(&o.MaxRowBytes, "max-row-bytes", 16<<20, "maximum target row payload plus overhead")
	fs.DurationVar(&o.MySQL.LockWaitTimeout, "target-lock-wait-timeout", 10*time.Second, "target row/metadata lock wait budget; no explicit source locks are taken")
	fs.DurationVar(&o.MySQL.SnapshotRepairTimeout, "target-write-timeout", 30*time.Minute, "deadline for a full publication or incremental target transaction")
	fs.DurationVar(&c.SetupTimeout, "setup-timeout", 30*time.Second, "deadline for source/target admission and task claim")
	fs.BoolVar(&c.CheckOnly, "check-only", false, "check source topology and table/target prerequisites without target writes; does not prove retained recovery history or claim task ownership")
	fs.BoolVar(&o.CreateTargetTables, "create-target-tables", false, "with --prepare-target-tables-only, create missing target objects before task ownership; existing objects must match")
	fs.BoolVar(&o.PrepareTargetTablesOnly, "prepare-target-tables-only", false, "requires --create-target-tables; prepare an unclaimed task then exit without copying data or creating task state")
	c.registerLogFlags(fs)
}

func mysqlSnapshotCommandInvalid(reason string) error {
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("mysql snapshot-sync: " + reason)
}

func (c *MySQLSnapshotCommand) complete() error {
	o := &c.Options
	if o.CreateTargetTables != o.PrepareTargetTablesOnly || c.CheckOnly && o.CreateTargetTables {
		return mysqlSnapshotCommandInvalid("target preparation requires both --create-target-tables and --prepare-target-tables-only, without --check-only")
	}
	if o.ApplierName == "" || len(o.ApplierName) > 128 || o.CheckpointSchema == "" || c.Mapping == "" || c.TargetDSNFile == "" {
		return mysqlSnapshotCommandInvalid("requires --applier-name, --checkpoint-schema, --mapping and --target-dsn-file")
	}
	if o.MySQL.User == "" || o.MySQL.PasswordFile == "" {
		return mysqlSnapshotCommandInvalid("requires --mysql-user and --mysql-password-file")
	}
	host, port, err := net.SplitHostPort(o.MySQL.Address)
	if err != nil || host == "" {
		return mysqlSnapshotCommandInvalid("--mysql-address must be host:port")
	}
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil || number == 0 || o.MySQL.ServerID > 1<<32-1 {
		return mysqlSnapshotCommandInvalid("requires a nonzero TCP port and a 32-bit replica server ID")
	}
	if o.MySQL.TLS != "" && o.MySQL.TLS != "verify" && o.MySQL.TLS != "skip-verify" {
		return mysqlSnapshotCommandInvalid("--mysql-tls must be empty, verify or skip-verify")
	}
	if c.SetupTimeout <= 0 || c.Limits.ReadTimeout <= 0 || c.Limits.MaxRows <= 0 || c.Limits.MaxBytes <= 0 || c.TransactionBytes <= 0 || o.MaxRowBytes <= 0 || o.MySQL.SnapshotChunkRows <= 0 || o.MySQL.MaxTxnRows <= 0 || o.MySQL.BinlogProofTimeout <= 0 || o.MySQL.ReadTimeout <= 0 || o.MySQL.LockWaitTimeout <= 0 || o.MySQL.SnapshotRepairTimeout <= 0 || o.MySQL.Heartbeat < time.Second || o.MySQL.Heartbeat > time.Hour {
		return mysqlSnapshotCommandInvalid("all resource/time budgets must be positive; heartbeat must be between 1s and 1h")
	}
	o.MySQL.SnapshotRepairMaxRows, o.MySQL.SnapshotRepairMaxBytes = c.Limits.MaxRows, c.Limits.MaxBytes
	return nil
}

func mysqlSnapshotReadFile(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "open snapshot-sync input file")
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "inspect snapshot-sync input file")
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, mysqlSnapshotCommandInvalid("input requires a bounded regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read snapshot-sync input file")
	}
	if int64(len(raw)) > limit {
		return nil, mysqlSnapshotCommandInvalid("input file exceeds its size budget")
	}
	return raw, nil
}

func mysqlSnapshotMapping(raw []byte) (*externalsource.MappingConfig, error) {
	// Keep this schema explicit so unsupported mapping options cannot be
	// silently dropped by the synchronous identity-column task owner.
	var config struct {
		Tables []struct {
			Source       string `json:"source"`
			TargetSchema string `json:"target_schema"`
			TargetTable  string `json:"target_table"`
		} `json:"tables"`
		AutoMap        bool   `json:"auto_map"`
		BinaryEncoding string `json:"binary_encoding"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "decode snapshot-sync mapping")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, mysqlSnapshotCommandInvalid("mapping must contain exactly one JSON object")
	}
	if config.AutoMap || len(config.Tables) == 0 || len(config.Tables) > 1024 || config.BinaryEncoding != "" && config.BinaryEncoding != "raw" {
		return nil, mysqlSnapshotCommandInvalid("mapping requires 1..1024 explicit identity table mappings and raw binary values")
	}
	mapping := &externalsource.MappingConfig{BinaryEncoding: externalsource.BinaryRaw}
	for _, table := range config.Tables {
		if table.Source == "" || table.TargetSchema == "" || table.TargetTable == "" {
			return nil, mysqlSnapshotCommandInvalid("each table requires source, target_schema and target_table")
		}
		mapping.Tables = append(mapping.Tables, externalsource.TableRule{Source: table.Source, TargetSchema: table.TargetSchema, TargetTable: table.TargetTable})
	}
	return mapping, nil
}

func (c *MySQLSnapshotCommand) Execute(ctx context.Context) error {
	return c.execute(ctx, "mysql snapshot task", func() error { return c.run(ctx) })
}

func (c *MySQLSnapshotCommand) run(ctx context.Context) error {
	if err := c.complete(); err != nil {
		return err
	}
	raw, err := mysqlSnapshotReadFile(c.Mapping, 1<<20)
	if err != nil {
		return err
	}
	mapping, err := mysqlSnapshotMapping(raw)
	if err != nil {
		return err
	}
	router, err := externalsource.NewRouter(mapping)
	if err != nil {
		return err
	}
	raw, err = mysqlSnapshotReadFile(c.TargetDSNFile, 64<<10)
	if err != nil {
		return err
	}
	dsn, err := dmysql.ParseDSN(strings.TrimRight(string(raw), "\r\n"))
	if err != nil {
		return mysqlSnapshotCommandInvalid("invalid target DSN file")
	}
	if dsn.User == "" || dsn.Net != "tcp" || dsn.Addr == "" || dsn.MultiStatements {
		return mysqlSnapshotCommandInvalid("target DSN requires an explicit TCP endpoint and user, without multiStatements")
	}
	if dsn.Timeout == 0 {
		dsn.Timeout = c.SetupTimeout
	}
	if dsn.ReadTimeout == 0 {
		dsn.ReadTimeout = c.Options.MySQL.SnapshotRepairTimeout
	}
	if dsn.WriteTimeout == 0 {
		dsn.WriteTimeout = c.Options.MySQL.SnapshotRepairTimeout
	}
	c.Options.TargetDSN = dsn.FormatDSN()
	setup, cancel := context.WithTimeout(ctx, c.SetupTimeout)
	defer cancel()
	source, password, tlsConfig, err := openMySQLSource(&c.Options)
	if err != nil {
		return err
	}
	defer source.Close()
	server, err := mysqlbinlog.CheckReadOnlySource(setup, source)
	if err != nil {
		return err
	}
	sources := make([]string, len(mapping.Tables))
	for i, rule := range mapping.Tables {
		sources[i] = rule.Source
	}
	tables, err := mysqlbinlog.DescribeTables(setup, source, sources)
	if err != nil {
		return err
	}
	target, err := openTarget(setup, &c.Options)
	if err != nil {
		return err
	}
	defer target.Close()
	host, port, _ := net.SplitHostPort(c.Options.MySQL.Address)
	number, _ := strconv.ParseUint(port, 10, 16)
	serverID := uint32(c.Options.MySQL.ServerID)
	if serverID == 0 {
		serverID = defaultServerID(c.Options.ApplierName)
	}
	cfg := MySQLReadOnlyTaskConfig{
		Name: c.Options.ApplierName, StateSchema: c.Options.CheckpointSchema, Target: target, Router: router, Options: &c.Options, Limits: c.Limits,
		Source: mysqlbinlog.Config{
			DB: source, ServerUUID: server.UUID, Tables: tables, Charsets: server.Charsets, Collations: server.Collations, FoldCase: server.FoldCase,
			Location: time.UTC, CompleteTxnBytes: c.TransactionBytes, MaxTxnRows: c.Options.MySQL.MaxTxnRows, SnapshotChunkRows: c.Options.MySQL.SnapshotChunkRows, ProofTimeout: c.Options.MySQL.BinlogProofTimeout,
			Syncer: replication.BinlogSyncerConfig{ServerID: serverID, Flavor: "mysql", Host: host, Port: uint16(number), User: c.Options.MySQL.User, Password: password, TLSConfig: tlsConfig, HeartbeatPeriod: c.Options.MySQL.Heartbeat, ReadTimeout: 3 * c.Options.MySQL.Heartbeat},
		},
	}
	preparing := c.Options.PrepareTargetTablesOnly
	if preparing {
		plan, err := PlanMySQLReadOnlyTargets(setup, cfg)
		if err != nil {
			return err
		}
		if c.PreparationFactory != nil {
			err = c.PreparationFactory(setup, source, target, plan)
		} else {
			err = plan.Apply(setup, nil)
		}
		if err != nil {
			return err
		}
	}
	if c.ProjectionFactory != nil {
		cfg.Projection, err = c.ProjectionFactory(setup, source, target)
		if err != nil {
			return err
		}
		if cfg.Projection == nil {
			return mysqlSnapshotCommandInvalid("projection factory returned no projection")
		}
		cfg.Source.Views = cfg.Projection.ViewDefinitions()
	}
	if c.CheckOnly || preparing {
		if err := CheckMySQLReadOnlyTask(setup, cfg); err != nil {
			return err
		}
		if preparing {
			return nil
		}
		log.Info("mysql snapshot task prerequisites accepted", zap.String("task", cfg.Name), zap.Int("tables", len(tables)), zap.Bool("recoveryHistoryVerified", false))
		return nil
	}
	owner, err := NewMySQLReadOnlyTask(setup, cfg)
	if err != nil {
		return err
	}
	cancel()
	log.Info("mysql snapshot task ready", zap.String("task", cfg.Name), zap.Int("tables", len(tables)), zap.Bool("resuming", owner.checkpoint != nil))
	err = owner.Run(ctx)
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
