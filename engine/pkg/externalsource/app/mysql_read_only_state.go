// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"reflect"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
)

const mysqlReadOnlyReceiptLimit = 1 << 20

type mysqlReadOnlyReceipt struct {
	phase      string
	checkpoint *mysqlbinlog.ReadOnlyCheckpoint
	digest     string
}

func (t *MySQLReadOnlyTask) targetKey(name string) string {
	if t.targetCase != 0 {
		return strings.ToLower(name)
	}
	return name
}

func (t *MySQLReadOnlyTask) initialize(ctx context.Context, conn *sql.Conn) error {
	statements := []string{
		"CREATE DATABASE IF NOT EXISTS " + common.QuoteName(t.cfg.StateSchema),
		"CREATE TABLE IF NOT EXISTS " + t.receiptTable + " (task_name VARBINARY(128) NOT NULL PRIMARY KEY,identity VARBINARY(64) NOT NULL,generation VARBINARY(32) NOT NULL,phase VARBINARY(16) NOT NULL,checkpoint LONGBLOB NOT NULL,baseline_digest VARBINARY(64) NOT NULL) ENGINE=InnoDB",
		"CREATE TABLE IF NOT EXISTS " + t.ownershipTable + " (target_key VARBINARY(1024) NOT NULL PRIMARY KEY,task_name VARBINARY(128) NOT NULL) ENGINE=InnoDB",
	}
	if t.clockProjection != nil {
		statements = append(statements, "CREATE TABLE IF NOT EXISTS "+t.clockTable+" (task_name VARBINARY(128) NOT NULL PRIMARY KEY,identity VARBINARY(64) NOT NULL,state LONGBLOB NOT NULL) ENGINE=InnoDB")
	}
	for _, statement := range statements {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return mysqlReadOnlyError(err)
		}
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	defer tx.Rollback()
	if err := t.guardState(ctx, tx); err != nil {
		return err
	}
	var receipt mysqlReadOnlyReceipt
	var clockState *mysqlReadOnlyClockState
	if t.clockProjection != nil {
		receipt, clockState, err = t.initializeClockReceipt(ctx, tx)
	} else {
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+t.receiptTable+" VALUES(?,?,?,'pending','','') ON DUPLICATE KEY UPDATE task_name=task_name", t.cfg.Name, t.identity, t.generation); err != nil {
			return mysqlReadOnlyError(err)
		}
		receipt, err = t.readReceipt(ctx, tx, true)
	}
	if err != nil {
		return err
	}
	for _, table := range t.managedTargets() {
		key := t.targetKey(common.QuoteSchema(table.Schema, table.Name))
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+t.ownershipTable+" VALUES(?,?) ON DUPLICATE KEY UPDATE target_key=target_key", key, t.cfg.Name); err != nil {
			return mysqlReadOnlyError(err)
		}
		var owner string
		if err := tx.QueryRowContext(ctx, "SELECT task_name FROM "+t.ownershipTable+" WHERE target_key=? FOR UPDATE", key).Scan(&owner); err != nil {
			return mysqlReadOnlyError(err)
		}
		if owner != t.cfg.Name {
			return mysqlReadOnlyRefused("target belongs to another task in the state namespace")
		}
		if err := guardMySQLReadOnlyTable(ctx, tx, table); err != nil {
			return err
		}
	}
	if err := t.guardProjection(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE "+t.receiptTable+" SET generation=? WHERE task_name=?", t.generation, t.cfg.Name); err != nil {
		return mysqlReadOnlyError(err)
	}
	if err := tx.Commit(); err != nil {
		return mysqlReadOnlyError(err)
	}
	t.checkpoint = receipt.checkpoint
	t.clockState = clockState
	return nil
}

func (t *MySQLReadOnlyTask) guardState(ctx context.Context, tx *sql.Tx) error {
	var uuid string
	var fold int
	if err := tx.QueryRowContext(ctx, "SELECT @@server_uuid,@@lower_case_table_names").Scan(&uuid, &fold); err != nil {
		return mysqlReadOnlyError(err)
	}
	if uuid != t.targetUUID || fold != t.targetCase {
		return mysqlReadOnlyRefused("actual target identity or name policy changed")
	}
	visible, err := externalsource.MySQLMetadataVisible(ctx, tx)
	if err != nil {
		return err
	}
	if !visible {
		return mysqlReadOnlyRefused("target metadata visibility changed")
	}
	specs := []struct {
		name    string
		columns []mysqlbinlog.Column
	}{
		{"external_source_mysql_read_only", []mysqlbinlog.Column{
			{Name: "task_name", DataType: "varbinary", ColumnType: "varbinary(128)", PrimaryKey: true},
			{Name: "identity", DataType: "varbinary", ColumnType: "varbinary(64)"},
			{Name: "generation", DataType: "varbinary", ColumnType: "varbinary(32)"},
			{Name: "phase", DataType: "varbinary", ColumnType: "varbinary(16)"},
			{Name: "checkpoint", DataType: "longblob", ColumnType: "longblob"},
			{Name: "baseline_digest", DataType: "varbinary", ColumnType: "varbinary(64)"},
		}},
		{"external_source_mysql_read_only_targets", []mysqlbinlog.Column{
			{Name: "target_key", DataType: "varbinary", ColumnType: "varbinary(1024)", PrimaryKey: true},
			{Name: "task_name", DataType: "varbinary", ColumnType: "varbinary(128)"},
		}},
	}
	if t.clockProjection != nil {
		specs = append(specs, struct {
			name    string
			columns []mysqlbinlog.Column
		}{"external_source_mysql_read_only_clock", []mysqlbinlog.Column{
			{Name: "task_name", DataType: "varbinary", ColumnType: "varbinary(128)", PrimaryKey: true},
			{Name: "identity", DataType: "varbinary", ColumnType: "varbinary(64)"},
			{Name: "state", DataType: "longblob", ColumnType: "longblob"},
		}})
	}
	for _, spec := range specs {
		name := common.QuoteSchema(t.cfg.StateSchema, spec.name)
		rows, err := tx.QueryContext(ctx, "SELECT 1 FROM "+name+" LIMIT 0")
		if err != nil {
			return mysqlReadOnlyError(err)
		}
		if err := rows.Close(); err != nil {
			return mysqlReadOnlyError(err)
		}
		actual, err := mysqlbinlog.DescribeTable(ctx, tx, t.cfg.StateSchema+"."+spec.name)
		if err != nil {
			return err
		}
		if actual == nil || !reflect.DeepEqual(actual.Columns, spec.columns) || !reflect.DeepEqual(actual.Key, []int{0}) {
			return mysqlReadOnlyRefused("state table schema differs from the supported format")
		}
		if err := guardMySQLReadOnlyTableSafety(ctx, tx, t.cfg.StateSchema, spec.name); err != nil {
			return err
		}
	}
	return nil
}

func (t *MySQLReadOnlyTask) readReceipt(ctx context.Context, tx *sql.Tx, claim bool) (mysqlReadOnlyReceipt, error) {
	var receipt mysqlReadOnlyReceipt
	var identity, generation string
	var size int64
	if err := tx.QueryRowContext(ctx, "SELECT identity,generation,phase,OCTET_LENGTH(checkpoint),baseline_digest FROM "+t.receiptTable+" WHERE task_name=? FOR UPDATE", t.cfg.Name).Scan(&identity, &generation, &receipt.phase, &size, &receipt.digest); err != nil {
		return receipt, mysqlReadOnlyError(err)
	}
	if identity != t.identity || !claim && generation != t.generation {
		return receipt, mysqlReadOnlyRefused("task identity changed or owner generation was superseded")
	}
	if size < 0 || size > mysqlReadOnlyReceiptLimit {
		return receipt, mysqlReadOnlyRefused("checkpoint receipt exceeds its byte budget")
	}
	var raw []byte
	if err := tx.QueryRowContext(ctx, "SELECT checkpoint FROM "+t.receiptTable+" WHERE task_name=?", t.cfg.Name).Scan(&raw); err != nil {
		return receipt, mysqlReadOnlyError(err)
	}
	switch receipt.phase {
	case "pending":
		if len(raw) != 0 || receipt.digest != "" {
			return receipt, mysqlReadOnlyRefused("pending receipt contains published state")
		}
	case "published":
		var point mysqlbinlog.ReadOnlyCheckpoint
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&point); err != nil {
			return receipt, mysqlReadOnlyError(err)
		}
		var extra any
		if err := decoder.Decode(&extra); err != io.EOF {
			return receipt, mysqlReadOnlyRefused("receipt has trailing data")
		}
		if point.Version != 1 || point.Position.File == "" || len(receipt.digest) != 64 {
			return receipt, mysqlReadOnlyRefused("published receipt is incomplete")
		}
		receipt.checkpoint = &point
	default:
		return receipt, mysqlReadOnlyRefused("unknown durable task phase")
	}
	return receipt, nil
}

func (t *MySQLReadOnlyTask) lockReceipt(ctx context.Context, tx *sql.Tx) (mysqlReadOnlyReceipt, error) {
	if err := t.guardState(ctx, tx); err != nil {
		return mysqlReadOnlyReceipt{}, err
	}
	receipt, err := t.readReceipt(ctx, tx, false)
	if err != nil {
		return receipt, err
	}
	if !reflect.DeepEqual(receipt.checkpoint, t.checkpoint) {
		return receipt, mysqlReadOnlyRefused("durable checkpoint differs from this owner's acknowledged state")
	}
	for _, table := range t.managedTargets() {
		var owner string
		if err := tx.QueryRowContext(ctx, "SELECT task_name FROM "+t.ownershipTable+" WHERE target_key=? FOR UPDATE", t.targetKey(common.QuoteSchema(table.Schema, table.Name))).Scan(&owner); err != nil {
			return receipt, mysqlReadOnlyError(err)
		}
		if owner != t.cfg.Name {
			return receipt, mysqlReadOnlyRefused("target ownership changed")
		}
	}
	if err := t.lockClockState(ctx, tx, receipt); err != nil {
		return receipt, err
	}
	return receipt, nil
}

func (t *MySQLReadOnlyTask) saveReceipt(ctx context.Context, tx *sql.Tx, point mysqlbinlog.ReadOnlyCheckpoint, digest string) error {
	raw, err := json.Marshal(point)
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	if len(raw) > mysqlReadOnlyReceiptLimit {
		return mysqlReadOnlyRefused("checkpoint receipt exceeds its byte budget")
	}
	result, err := tx.ExecContext(ctx, "UPDATE "+t.receiptTable+" SET phase='published',checkpoint=?,baseline_digest=? WHERE task_name=? AND identity=? AND generation=?", raw, digest, t.cfg.Name, t.identity, t.generation)
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	if count != 1 {
		return mysqlReadOnlyRefused("receipt owner disappeared before commit")
	}
	return nil
}

type mysqlReadOnlyTargetQueryer interface {
	mysqlbinlog.Queryer
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func guardMySQLReadOnlyTable(ctx context.Context, tx mysqlReadOnlyTargetQueryer, expected *mysqlbinlog.Table) error {
	rows, err := tx.QueryContext(ctx, "SELECT 1 FROM "+common.QuoteSchema(expected.Schema, expected.Name)+" LIMIT 0")
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	if err := rows.Close(); err != nil {
		return mysqlReadOnlyError(err)
	}
	actual, err := mysqlbinlog.DescribeTable(ctx, tx, expected.String())
	if err != nil {
		return err
	}
	if actual == nil {
		return mysqlReadOnlyRefused("target disappeared")
	}
	actual.Rows = 0
	if !reflect.DeepEqual(actual, expected) {
		return mysqlReadOnlyRefused("target definition changed")
	}
	return guardMySQLReadOnlyTableSafety(ctx, tx, expected.Schema, expected.Name)
}

func guardMySQLReadOnlyTableSafety(ctx context.Context, tx mysqlReadOnlyTargetQueryer, schema, table string) error {
	var safe bool
	err := tx.QueryRowContext(ctx, `SELECT ENGINE='InnoDB'
 AND NOT EXISTS(SELECT 1 FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=t.TABLE_SCHEMA AND EVENT_OBJECT_TABLE=t.TABLE_NAME)
 AND NOT EXISTS(SELECT 1 FROM information_schema.TABLE_CONSTRAINTS WHERE TABLE_SCHEMA=t.TABLE_SCHEMA AND TABLE_NAME=t.TABLE_NAME AND CONSTRAINT_TYPE<>'PRIMARY KEY')
 AND NOT EXISTS(SELECT 1 FROM information_schema.KEY_COLUMN_USAGE WHERE REFERENCED_TABLE_SCHEMA=t.TABLE_SCHEMA AND REFERENCED_TABLE_NAME=t.TABLE_NAME)
 AND NOT EXISTS(SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=t.TABLE_SCHEMA AND TABLE_NAME=t.TABLE_NAME AND (EXTRA LIKE '%auto_increment%' OR GENERATION_EXPRESSION<>''))
 FROM information_schema.TABLES t WHERE TABLE_SCHEMA=? AND TABLE_NAME=?`, schema, table).Scan(&safe)
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	if !safe {
		return mysqlReadOnlyRefused("target/state tables require InnoDB without triggers, foreign keys, secondary constraints or generated/auto-increment columns")
	}
	return nil
}
