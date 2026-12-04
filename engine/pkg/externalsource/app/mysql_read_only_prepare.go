// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"reflect"
	"strings"
	"sync/atomic"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
)

// MySQLReadOnlyTargetPlan prepares missing objects before a task has claimed
// ownership. Planning and existing-object checks never write target data/state.
// Apply creates objects in insertion order; MySQL DDL is not graph-atomic.
type MySQLReadOnlyTargetPlan struct {
	task         *MySQLReadOnlyTask
	objects      []mysqlReadOnlyTargetObject
	names        map[string]bool
	targetGuards []func(context.Context, *sql.Conn) error
	applied      atomic.Bool
}

type mysqlReadOnlyTargetObject struct {
	table *mysqlbinlog.Table
	ddl   string
	check func(context.Context, *sql.Conn) error
}

// PlanMySQLReadOnlyTargets reuses the task's endpoint, source, routing and
// existing-table admission, allowing only missing target tables in this mode.
// A projection must be planned separately, before Apply performs any DDL.
func PlanMySQLReadOnlyTargets(ctx context.Context, cfg MySQLReadOnlyTaskConfig) (*MySQLReadOnlyTargetPlan, error) {
	if cfg.Projection != nil || len(cfg.Source.Views) != 0 {
		return nil, mysqlReadOnlyRefused("target preparation requires an unclaimed base plan")
	}
	task, err := prepareMySQLReadOnlyTask(ctx, cfg, mysqlReadOnlyTaskPlan)
	if err != nil {
		return nil, err
	}
	p := &MySQLReadOnlyTargetPlan{task: task, names: map[string]bool{}}
	for _, table := range task.tables {
		if err := p.AddTable(ctx, table.target); err != nil {
			return nil, err
		}
	}
	return p, nil
}

func mysqlReadOnlyTargetClone(table *mysqlbinlog.Table) *mysqlbinlog.Table {
	copy := *table
	copy.Columns = append([]mysqlbinlog.Column(nil), table.Columns...)
	copy.Key = append([]int(nil), table.Key...)
	copy.Rows = 0
	return &copy
}

// Tables returns independent copies of the planned source-to-base mappings.
func (p *MySQLReadOnlyTargetPlan) Tables() map[string]*mysqlbinlog.Table {
	tables := map[string]*mysqlbinlog.Table{}
	for _, table := range p.task.tables {
		tables[table.source.String()] = mysqlReadOnlyTargetClone(table.target)
	}
	return tables
}

// AddTable admits exact target metadata and safe existing InnoDB tables. It
// does not invent a key for a View output whose uniqueness is unproved.
func (p *MySQLReadOnlyTargetPlan) AddTable(ctx context.Context, table *mysqlbinlog.Table) error {
	ddl, err := mysqlReadOnlyTargetTableSQL(table)
	if err != nil {
		return err
	}
	return p.add(ctx, mysqlReadOnlyTargetObject{table: mysqlReadOnlyTargetClone(table), ddl: ddl})
}

// AddView is an internal extension for a source-validated, rewritten SELECT.
// check must prove its evaluation context and canonical definition on the
// actual target connection, both for existing and newly created Views.
func (p *MySQLReadOnlyTargetPlan) AddView(ctx context.Context, table *mysqlbinlog.Table, selectSQL string, check func(context.Context, *sql.Conn) error) error {
	if table == nil || !table.View || selectSQL == "" || check == nil {
		return mysqlReadOnlyRefused("native View preparation requires metadata, SELECT and a definition/context guard")
	}
	ddl := "CREATE SQL SECURITY INVOKER VIEW " + common.QuoteSchema(table.Schema, table.Name) + " AS " + selectSQL
	return p.add(ctx, mysqlReadOnlyTargetObject{table: mysqlReadOnlyTargetClone(table), ddl: ddl, check: check})
}

// AddTargetGuard checks the actual pinned DDL session before any CREATE.
func (p *MySQLReadOnlyTargetPlan) AddTargetGuard(check func(context.Context, *sql.Conn) error) error {
	if p == nil || p.applied.Load() || check == nil {
		return mysqlReadOnlyRefused("invalid target preparation guard")
	}
	p.targetGuards = append(p.targetGuards, check)
	return nil
}

func (p *MySQLReadOnlyTargetPlan) add(ctx context.Context, object mysqlReadOnlyTargetObject) error {
	if p == nil || p.task == nil || p.applied.Load() || object.table.Schema == "" || object.table.Name == "" || len(p.objects) >= 2200 {
		return mysqlReadOnlyRefused("invalid or already applied target preparation plan")
	}
	key := p.task.targetKey(common.QuoteSchema(object.table.Schema, object.table.Name))
	if p.names[key] || key == p.task.targetKey(p.task.receiptTable) || key == p.task.targetKey(p.task.ownershipTable) {
		return mysqlReadOnlyRefused("prepared target is duplicated or reserved for task state")
	}
	conn, err := p.task.cfg.Target.Conn(ctx)
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	defer conn.Close()
	if _, err := object.validate(ctx, conn); err != nil {
		return err
	}
	p.names[key] = true
	p.objects = append(p.objects, object)
	return nil
}

func (o mysqlReadOnlyTargetObject) validate(ctx context.Context, conn *sql.Conn) (bool, error) {
	actual, _, err := mysqlbinlog.DescribeObject(ctx, conn, o.table.String())
	if err != nil {
		return false, err
	}
	if actual == nil {
		return false, nil
	}
	actual.Rows = 0
	if !reflect.DeepEqual(actual, o.table) {
		return false, mysqlReadOnlyRefused("existing prepared object metadata differs: " + o.table.String())
	}
	if !actual.View {
		if err := guardMySQLReadOnlyTable(ctx, conn, o.table); err != nil {
			return false, err
		}
	} else if err := o.check(ctx, conn); err != nil {
		return false, err
	}
	return true, nil
}

func (p *MySQLReadOnlyTargetPlan) guardSource(ctx context.Context) error {
	server, err := mysqlbinlog.CheckReadOnlySource(ctx, p.task.cfg.Source.DB)
	if err != nil {
		return err
	}
	if server.UUID != p.task.cfg.Source.ServerUUID {
		return mysqlReadOnlyRefused("source identity changed during target preparation")
	}
	for _, table := range p.task.tables {
		var engine string
		if err := p.task.cfg.Source.DB.QueryRowContext(ctx, "SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", table.source.Schema, table.source.Name).Scan(&engine); err != nil {
			return mysqlReadOnlyError(err)
		}
		if engine != "InnoDB" {
			return mysqlReadOnlyRefused("target preparation requires InnoDB source tables")
		}
		actual, err := mysqlbinlog.DescribeTable(ctx, p.task.cfg.Source.DB, table.source.String())
		if err != nil {
			return err
		}
		if actual != nil {
			actual.Rows = 0
		}
		if !reflect.DeepEqual(actual, table.source) {
			return mysqlReadOnlyRefused("source table changed during target preparation")
		}
	}
	return nil
}

// guardUnclaimed prevents an empty replacement from disguising data loss on
// resume, including targets already owned by a different cooperating task.
func (p *MySQLReadOnlyTargetPlan) guardUnclaimed(ctx context.Context, conn *sql.Conn, only ...mysqlReadOnlyTargetObject) error {
	visible, err := externalsource.MySQLMetadataVisible(ctx, conn)
	if err != nil {
		return err
	}
	if !visible {
		return mysqlReadOnlyRefused("target preparation requires explicit global target SELECT/TRIGGER visibility")
	}
	var count int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME IN ('external_source_mysql_read_only','external_source_mysql_read_only_targets')", p.task.cfg.StateSchema).Scan(&count); err != nil {
		return mysqlReadOnlyError(err)
	}
	if count == 0 {
		return nil
	}
	if count != 2 {
		return mysqlReadOnlyRefused("target preparation found incomplete task state; explicit recovery is required")
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	defer tx.Rollback()
	if err := p.task.guardState(ctx, tx); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+p.task.receiptTable+" WHERE task_name=?", p.task.cfg.Name).Scan(&count); err != nil {
		return mysqlReadOnlyError(err)
	}
	if count != 0 {
		return mysqlReadOnlyRefused("target preparation cannot repair an already claimed task")
	}
	objects := p.objects
	if len(only) != 0 {
		objects = only
	}
	if len(objects) != 0 {
		args := make([]any, len(objects))
		for i, object := range objects {
			args[i] = p.task.targetKey(common.QuoteSchema(object.table.Schema, object.table.Name))
		}
		query := "SELECT COUNT(*) FROM " + p.task.ownershipTable + " WHERE target_key IN (" + strings.TrimSuffix(strings.Repeat("?,", len(args)), ",") + ")"
		if err := tx.QueryRowContext(ctx, query, args...).Scan(&count); err != nil {
			return mysqlReadOnlyError(err)
		}
		if count != 0 {
			return mysqlReadOnlyRefused("prepared object is already owned by a task")
		}
	}
	return nil
}

// Apply validates the entire current graph before the first CREATE, and again
// afterwards. The callback revalidates source View metadata without holding a
// source transaction across target DDL. No object is replaced or altered.
func (p *MySQLReadOnlyTargetPlan) Apply(ctx context.Context, before func(context.Context) error) error {
	if p == nil || p.task == nil || !p.applied.CompareAndSwap(false, true) {
		return mysqlReadOnlyRefused("construct a new target preparation plan after Apply")
	}
	if err := p.guardSource(ctx); err != nil {
		return err
	}
	if before != nil {
		if err := before(ctx); err != nil {
			return err
		}
	}
	conn, err := p.task.cfg.Target.Conn(ctx)
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	defer func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }); _ = conn.Close() }()
	if err := p.task.checkTextKeySession(ctx, conn); err != nil {
		return err
	}
	if err := setMySQLReadOnlyWriteSession(ctx, conn, p.task.cfg.Options); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "SET SESSION explicit_defaults_for_timestamp=ON"); err != nil {
		return mysqlReadOnlyError(err)
	}
	var uuid, version string
	var fold int
	if err := conn.QueryRowContext(ctx, "SELECT @@server_uuid,VERSION(),@@lower_case_table_names").Scan(&uuid, &version, &fold); err != nil {
		return mysqlReadOnlyError(err)
	}
	if uuid != p.task.targetUUID || fold != p.task.targetCase || !strings.HasPrefix(version, "8.0.") {
		return mysqlReadOnlyRefused("target identity changed during preparation")
	}
	for _, guard := range p.targetGuards {
		if err := guard(ctx, conn); err != nil {
			return err
		}
	}
	if err := p.guardUnclaimed(ctx, conn); err != nil {
		return err
	}
	missing := make([]bool, len(p.objects))
	for i, object := range p.objects {
		exists, err := object.validate(ctx, conn)
		if err != nil {
			return err
		}
		missing[i] = !exists
	}
	for i, object := range p.objects {
		if !missing[i] {
			continue
		}
		for _, guard := range p.targetGuards {
			if err := guard(ctx, conn); err != nil {
				return err
			}
		}
		if err := p.guardUnclaimed(ctx, conn, object); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS "+common.QuoteName(object.table.Schema)); err != nil {
			return mysqlReadOnlyError(err)
		}
		// Without IF NOT EXISTS, an unexpected concurrent creator fails closed.
		if _, err := conn.ExecContext(ctx, object.ddl); err != nil {
			return mysqlReadOnlyError(err)
		}
		if exists, err := object.validate(ctx, conn); err != nil {
			return err
		} else if !exists {
			return mysqlReadOnlyRefused("new target object disappeared")
		}
	}
	for _, object := range p.objects {
		if exists, err := object.validate(ctx, conn); err != nil {
			return err
		} else if !exists {
			return mysqlReadOnlyRefused("prepared target object disappeared")
		}
	}
	if err := p.guardUnclaimed(ctx, conn); err != nil {
		return err
	}
	if err := p.guardSource(ctx); err != nil {
		return err
	}
	if before != nil {
		return before(ctx)
	}
	return nil
}
