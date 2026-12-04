// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
)

// MySQLReadOnlyTaskConfig admits base tables with an optional synchronous
// projection on an independent
// MySQL target. All cooperating tasks on that target must share StateSchema.
// No source writes/locks or legacy asynchronous sink are used by this owner.
type MySQLReadOnlyTaskConfig struct {
	Name, StateSchema string
	Source            mysqlbinlog.Config
	Target            *sql.DB
	Router            *externalsource.Router
	Options           *Options
	Limits            mysqlbinlog.ReadOnlySnapshotLimits
	Projection        MySQLReadOnlyProjection
}

type mysqlReadOnlyTable struct {
	source, target *mysqlbinlog.Table
	name           string
}

// MySQLReadOnlyTask serializes data and receipt writes, fencing superseded
// owners with a generation checked under the receipt's row lock. Call Run once
// per instance; construct a new owner after any error, including uncertain commit.
// Projection CLI and process-kill acceptance are separate integration steps.
type MySQLReadOnlyTask struct {
	cfg                              MySQLReadOnlyTaskConfig
	identity, targetUUID, generation string
	receiptTable, ownershipTable     string
	clockTable                       string
	clockProjection                  MySQLReadOnlyClockProjection
	clockState                       *mysqlReadOnlyClockState
	clockInterval                    time.Duration
	tables                           []mysqlReadOnlyTable
	projectionTargets                []*mysqlbinlog.Table
	projectionIdentity               string
	bySource                         map[string]int
	targetCase                       int
	started                          atomic.Bool
	checkpoint                       *mysqlbinlog.ReadOnlyCheckpoint
}

func mysqlReadOnlyRefused(reason string) error {
	return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("MySQL read-only task: " + reason))
}

func mysqlReadOnlyError(err error) error {
	return errors.WrapError(errors.ErrExternalSourceFeed, err, "MySQL read-only task")
}

func NewMySQLReadOnlyTask(ctx context.Context, cfg MySQLReadOnlyTaskConfig) (*MySQLReadOnlyTask, error) {
	return prepareMySQLReadOnlyTask(ctx, cfg, mysqlReadOnlyTaskRun)
}

// CheckMySQLReadOnlyTask only validates current source/target prerequisites.
// It neither creates state nor claims an owner; retained recovery history and
// an existing receipt are validated by the subsequent task run.
func CheckMySQLReadOnlyTask(ctx context.Context, cfg MySQLReadOnlyTaskConfig) error {
	_, err := prepareMySQLReadOnlyTask(ctx, cfg, mysqlReadOnlyTaskCheck)
	return err
}

type mysqlReadOnlyTaskMode int

const (
	mysqlReadOnlyTaskCheck mysqlReadOnlyTaskMode = iota
	mysqlReadOnlyTaskRun
	mysqlReadOnlyTaskPlan
)

func prepareMySQLReadOnlyTask(ctx context.Context, cfg MySQLReadOnlyTaskConfig, mode mysqlReadOnlyTaskMode) (*MySQLReadOnlyTask, error) {
	if cfg.Name == "" || len(cfg.Name) > 128 || cfg.StateSchema == "" || cfg.Source.DB == nil || cfg.Target == nil || cfg.Router == nil || cfg.Options == nil || len(cfg.Source.Tables) == 0 || len(cfg.Source.Views) != 0 && cfg.Projection == nil || len(cfg.Source.Snapshot) != 0 || cfg.Source.ConsistentSnapshot || cfg.Limits.MaxRows <= 0 || cfg.Limits.MaxBytes <= 0 || cfg.Limits.ReadTimeout <= 0 || cfg.Source.CompleteTxnBytes <= 0 {
		return nil, mysqlReadOnlyRefused("requires an explicit task, state schema, base tables and positive budgets")
	}
	if cfg.Options.MySQL.LockWaitTimeout < 0 || cfg.Options.MySQL.SnapshotRepairTimeout < 0 {
		return nil, mysqlReadOnlyRefused("target timeout budgets must not be negative")
	}
	ctx, cancel := context.WithTimeout(ctx, mysqlReadOnlyWriteTimeout(cfg.Options))
	defer cancel()
	if !cfg.Options.target().mysql() || cfg.Source.Location != nil && cfg.Source.Location != time.UTC || cfg.Source.StreamLocation != nil && cfg.Source.StreamLocation != time.UTC {
		return nil, mysqlReadOnlyRefused("requires MySQL target and UTC")
	}
	if cfg.Source.History != nil || cfg.Source.Stream != nil || cfg.Source.SealPosition != nil || cfg.Source.PrepareClockSnapshot != nil || len(cfg.Source.RowKeyTables) != 0 || cfg.Source.Gates != nil {
		return nil, mysqlReadOnlyRefused("cannot mix the read-only owner with legacy capture/gate/View paths")
	}
	sourceServer, err := mysqlbinlog.CheckReadOnlySource(ctx, cfg.Source.DB)
	if err != nil {
		return nil, err
	}
	if sourceServer.UUID != cfg.Source.ServerUUID {
		return nil, mysqlReadOnlyRefused("source identity differs")
	}
	options := *cfg.Options
	cfg.Options = &options
	cfg.Source.Tables = append([]*mysqlbinlog.Table(nil), cfg.Source.Tables...)
	for i, table := range cfg.Source.Tables {
		if table == nil || table.View || len(table.Key) == 0 {
			return nil, mysqlReadOnlyRefused("requires keyed base tables")
		}
		copy := *table
		copy.Columns, copy.Key, copy.Rows = append([]mysqlbinlog.Column(nil), table.Columns...), append([]int(nil), table.Key...), 0
		if err := mysqlbinlog.ValidateReadOnlyTableKey(&copy); err != nil {
			return nil, err
		}
		cfg.Source.Tables[i] = &copy
	}
	sort.Slice(cfg.Source.Tables, func(i, j int) bool { return cfg.Source.Tables[i].String() < cfg.Source.Tables[j].String() })
	task := &MySQLReadOnlyTask{cfg: cfg, bySource: make(map[string]int), receiptTable: common.QuoteSchema(cfg.StateSchema, "external_source_mysql_read_only"), ownershipTable: common.QuoteSchema(cfg.StateSchema, "external_source_mysql_read_only_targets")}
	task.clockTable = common.QuoteSchema(cfg.StateSchema, "external_source_mysql_read_only_clock")
	if err := task.prepareClockProjection(); err != nil {
		return nil, err
	}
	conn, err := cfg.Target.Conn(ctx)
	if err != nil {
		return nil, mysqlReadOnlyError(err)
	}
	defer func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }); _ = conn.Close() }()
	if err := task.checkTextKeySession(ctx, conn); err != nil {
		return nil, err
	}
	var version string
	if err := conn.QueryRowContext(ctx, "SELECT @@server_uuid,VERSION(),@@lower_case_table_names").Scan(&task.targetUUID, &version, &task.targetCase); err != nil {
		return nil, mysqlReadOnlyError(err)
	}
	if task.targetUUID == cfg.Source.ServerUUID || !strings.HasPrefix(version, "8.0.") {
		return nil, mysqlReadOnlyRefused("requires an independent MySQL 8.0 target")
	}
	var executed string
	if err := cfg.Source.DB.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&executed); err != nil {
		return nil, mysqlReadOnlyError(err)
	}
	origins, err := gomysql.ParseMysqlGTIDSet(executed)
	if err != nil {
		return nil, mysqlReadOnlyError(err)
	}
	if _, found := origins.(*gomysql.MysqlGTIDSet).Sets[strings.ToLower(task.targetUUID)]; found {
		return nil, mysqlReadOnlyRefused("requires an independent target outside the source GTID origins")
	}
	visible, err := externalsource.MySQLMetadataVisible(ctx, conn)
	if err != nil {
		return nil, err
	}
	if !visible {
		return nil, mysqlReadOnlyRefused("requires explicit global target SELECT/TRIGGER visibility")
	}
	var rules []externalsource.TableRule
	missing := map[string]bool{}
	seen := map[string]bool{}
	for _, source := range cfg.Source.Tables {
		rule, found, err := cfg.Router.Resolve(source.String())
		if err != nil {
			return nil, err
		}
		if !found || rule.ExchangeType != nil || len(rule.IgnoreTargetColumns) != 0 || rule.LargeObjectCount() != 0 || rule.Definition != "" || rule.Refresh != "" || len(rule.SliceColumns) != 0 {
			return nil, mysqlReadOnlyRefused("requires complete identity mappings without View options")
		}
		for _, col := range source.Columns {
			mapped, ignored := rule.TargetColumn(col.Name)
			if ignored || !strings.EqualFold(mapped, col.Name) {
				return nil, mysqlReadOnlyRefused("requires complete identity column mappings")
			}
		}

		name := common.QuoteSchema(rule.TargetSchema, rule.TargetTable)
		key := name
		if task.targetCase != 0 {
			key = strings.ToLower(key)
		}
		if seen[key] || key == task.targetKey(task.receiptTable) || key == task.targetKey(task.ownershipTable) || key == task.targetKey(task.clockTable) {
			return nil, mysqlReadOnlyRefused("target is duplicated or reserved for task state")
		}
		if _, ok := task.bySource[source.String()]; ok {
			return nil, mysqlReadOnlyRefused("source table is duplicated")
		}
		seen[key] = true
		target, err := mysqlbinlog.DescribeTable(ctx, conn, rule.TargetSchema+"."+rule.TargetTable)
		if err != nil {
			return nil, err
		}
		if target == nil {
			if mode != mysqlReadOnlyTaskPlan {
				return nil, mysqlReadOnlyRefused("target table does not exist")
			}
			copy := *source
			copy.Schema, copy.Name = rule.TargetSchema, rule.TargetTable
			target = &copy
			missing[name] = true
		}
		target.Rows = 0
		expected := *source
		expected.Schema, expected.Name = target.Schema, target.Name
		if !reflect.DeepEqual(expected, *target) {
			return nil, mysqlReadOnlyRefused("target schema must exactly match its admitted source")
		}
		task.bySource[source.String()] = len(task.tables)
		task.tables = append(task.tables, mysqlReadOnlyTable{source: source, target: target, name: name})
		rules = append(rules, externalsource.TableRule{Source: source.String(), TargetSchema: target.Schema, TargetTable: target.Name})
	}
	task.cfg.Router, err = externalsource.NewRouter(&externalsource.MappingConfig{Tables: rules})
	if err != nil {
		return nil, err
	}
	if err := task.prepareProjection(ctx); err != nil {
		return nil, err
	}
	hash := sha256.New()
	encoder := json.NewEncoder(hash)
	for _, v := range []any{1, cfg.Source.ServerUUID, task.targetUUID, task.targetCase, cfg.Source.FoldCase, cfg.Source.Tables, rules} {
		if err := encoder.Encode(v); err != nil {
			return nil, mysqlReadOnlyError(err)
		}
	}
	if cfg.Projection != nil {
		for _, value := range []any{"projection-v1", task.projectionIdentity, task.projectionTargets, task.cfg.Source.Views} {
			if err := encoder.Encode(value); err != nil {
				return nil, mysqlReadOnlyError(err)
			}
		}
	}
	if err := task.encodeClockIdentity(encoder); err != nil {
		return nil, err
	}
	task.identity = hex.EncodeToString(hash.Sum(nil))
	var generation [16]byte
	if _, err := rand.Read(generation[:]); err != nil {
		return nil, mysqlReadOnlyError(err)
	}
	task.generation = hex.EncodeToString(generation[:])
	if err := setMySQLReadOnlyWriteSession(ctx, conn, cfg.Options); err != nil {
		return nil, err
	}
	if mode != mysqlReadOnlyTaskRun {
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return nil, mysqlReadOnlyError(err)
		}
		defer tx.Rollback()
		for _, table := range task.tables {
			if missing[table.name] {
				continue
			}
			if err := guardMySQLReadOnlyTable(ctx, tx, table.target); err != nil {
				return nil, err
			}
		}
		if err := task.guardProjection(ctx, tx); err != nil {
			return nil, err
		}
		return task, nil
	}
	if err := task.initialize(ctx, conn); err != nil {
		return nil, err
	}
	return task, nil
}

// Run chooses solely from the durable receipt: pending means a fresh bounded
// baseline can be built; published means verified resume, never silent rebuild.
func (t *MySQLReadOnlyTask) Run(ctx context.Context) error {
	if !t.started.CompareAndSwap(false, true) {
		return mysqlReadOnlyRefused("construct a new owner after a task run")
	}
	if t.clockProjection != nil {
		if err := t.guardClockPolicy(); err != nil {
			return err
		}
		interval := t.clockInterval
		if t.checkpoint != nil {
			return mysqlbinlog.ResumeReadOnlySnapshotWithIdle(ctx, t.cfg.Source, *t.checkpoint, t.apply, t.idle, interval)
		}
		return mysqlbinlog.RunReadOnlySnapshotWithIdle(ctx, t.cfg.Source, t.cfg.Limits, t.publish, t.apply, t.idle, interval)
	}
	if t.checkpoint != nil {
		return mysqlbinlog.ResumeReadOnlySnapshot(ctx, t.cfg.Source, *t.checkpoint, t.apply)
	}
	return mysqlbinlog.RunReadOnlySnapshot(ctx, t.cfg.Source, t.cfg.Limits, t.publish, t.apply)
}

func (t *MySQLReadOnlyTask) targetTransaction(ctx context.Context, work func(context.Context, *sql.Tx) error) error {
	ctx, cancel := context.WithTimeout(ctx, mysqlReadOnlyWriteTimeout(t.cfg.Options))
	defer cancel()
	conn, err := t.cfg.Target.Conn(ctx)
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	// Session settings must not escape into a shared target pool.
	defer func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }); _ = conn.Close() }()
	if err := t.checkTextKeySession(ctx, conn); err != nil {
		return err
	}
	if err := setMySQLReadOnlyWriteSession(ctx, conn, t.cfg.Options); err != nil {
		return err
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	defer tx.Rollback()
	if err := work(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return mysqlReadOnlyError(err)
	}
	return nil
}

func mysqlReadOnlyWriteTimeout(o *Options) time.Duration {
	if o.MySQL.SnapshotRepairTimeout > 0 {
		return o.MySQL.SnapshotRepairTimeout
	}
	return 30 * time.Minute
}

func setMySQLReadOnlyWriteSession(ctx context.Context, conn *sql.Conn, o *Options) error {
	if _, err := conn.ExecContext(ctx, "SET SESSION time_zone='+00:00'"); err != nil {
		return mysqlReadOnlyError(err)
	}
	wait := o.MySQL.LockWaitTimeout
	if wait == 0 {
		wait = 10 * time.Second
	}
	seconds := int64(wait / time.Second)
	if wait%time.Second != 0 {
		seconds++
	}
	for _, name := range []string{"lock_wait_timeout", "innodb_lock_wait_timeout"} {
		if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET SESSION %s=%d", name, seconds)); err != nil {
			return mysqlReadOnlyError(err)
		}
	}
	return nil
}

func (t *MySQLReadOnlyTask) checkTextKeySession(ctx context.Context, q mysqlReadOnlyTargetQueryer) error {
	for _, table := range t.cfg.Source.Tables {
		for _, index := range table.Key {
			if table.Columns[index].DataType == "varchar" {
				return mysqlbinlog.CheckReadOnlyTextKeySession(ctx, q)
			}
		}
	}
	return nil
}
