// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"go.uber.org/zap"
)

func mysqlRepairRefused(reason string) error {
	return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("MySQL snapshot reconciliation requires intervention: " + reason))
}

func mysqlRepairError(err error) error {
	return errors.WrapError(errors.ErrExternalSourceFeed, err, "reconcile MySQL snapshot")
}

type mysqlRepairTable struct {
	source              *mysqlbinlog.Table
	name, stage, counts string
	columns, keys       []string
	rowKey              bool
	hashTable           *externalsource.TargetTable
}

func mysqlRepairNames(names []string, prefix string) string {
	out := make([]string, len(names))
	for i, name := range names {
		out[i] = prefix + common.QuoteName(name)
	}
	return strings.Join(out, ",")
}

// MySQLSnapshotRepairHooks binds reconciliation to an admitted writer and
// frozen source environment. The ordinary table path leaves these nil.
type MySQLSnapshotRepairHooks struct {
	// Materialized replaces source queries with a complete immutable baseline.
	// It cannot be combined with a live read connection or View snapshot list.
	Materialized *mysqlbinlog.ReadOnlySnapshot
	// BeforeWrite fences the durable owner before taking target row locks.
	BeforeWrite func(context.Context, *sql.Tx) error
	// Publish writes the owner's coverage/receipt using this exact target
	// transaction, after verification and before Commit. It must not commit it.
	Publish    func(context.Context, *sql.Tx) error
	Guard      func(schema, table string) externalsource.TargetWriteGuard
	RowHash    func(string, []externalsource.Column, *externalsource.TargetTable) (string, error)
	VerifyRead func(context.Context) error
}

// ReconcileMySQLSnapshot uses the same atomic stage/diff/verify implementation
// as ordinary interrupted copies. target must be the intended writer pool;
// guards run on its actual transaction before any business changes or USE.
func ReconcileMySQLSnapshot(ctx context.Context, o *Options, target *sql.DB, router *externalsource.Router,
	cfg mysqlbinlog.Config, read *sql.Conn, marker externalsource.Position, hooks MySQLSnapshotRepairHooks,
) error {
	return mysqlSnapshotRecovery(o, target, router, cfg, nil, hooks)(ctx, read, marker)
}

// The coordinator has persisted its replacement snapshot marker and drained
// the applier before calling this function. All source reads use the same owned
// RR connection while binlog capture continues. Stage every complete result
// before business writes; all table diffs and their verification share one
// InnoDB transaction. An ambiguous commit is safe to reconcile again because
// the durable checkpoint still denotes an incomplete snapshot.
func mysqlSnapshotRecovery(o *Options, target *sql.DB, router *externalsource.Router, cfg mysqlbinlog.Config, recovered func(context.Context) error, guards ...MySQLSnapshotRepairHooks) func(context.Context, *sql.Conn, externalsource.Position) error {
	return func(ctx context.Context, read *sql.Conn, marker externalsource.Position) (result error) {
		var hooks MySQLSnapshotRepairHooks
		if len(guards) > 0 {
			hooks = guards[0]
		}
		if hooks.Materialized != nil {
			if read != nil || len(cfg.Snapshot) != 0 || len(cfg.Views) != 0 || hooks.Materialized.ServerUUID() != cfg.ServerUUID {
				return mysqlRepairRefused("materialized baseline must match its source and cannot mix live reads or Views")
			}
			actual := hooks.Materialized.Tables()
			expected := append([]*mysqlbinlog.Table(nil), cfg.Tables...)
			for _, table := range expected {
				if table == nil {
					return mysqlRepairRefused("materialized baseline contains a nil configured table")
				}
			}
			sort.Slice(expected, func(i, j int) bool { return expected[i].String() < expected[j].String() })
			if len(actual) == 0 || len(expected) != len(actual) {
				return mysqlRepairRefused("materialized baseline table set differs")
			}
			for i, t := range expected {
				copy := *t
				copy.Rows = 0
				if !reflect.DeepEqual(copy, *actual[i]) {
					return mysqlRepairRefused("materialized baseline schema differs")
				}
			}
		} else if read == nil {
			return mysqlRepairRefused("snapshot requires a live read or complete materialized baseline")
		}
		if hooks.RowHash == nil {
			hooks.RowHash = o.RowHashWithTable
		}
		if !o.target().mysql() {
			return mysqlRepairRefused("requires a MySQL 8 InnoDB SQL target")
		}
		if cfg.Location != nil && cfg.Location != time.UTC {
			return mysqlRepairRefused("requires UTC target sessions")
		}
		timeout := o.MySQL.SnapshotRepairTimeout
		if timeout == 0 {
			timeout = 30 * time.Minute
		}
		parent := ctx
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		defer func() {
			if result != nil && parent.Err() == nil && ctx.Err() == context.DeadlineExceeded {
				result = mysqlRepairRefused("snapshot repair timeout exceeded; retry requires a new reconciliation")
			}
		}()
		conn, err := target.Conn(ctx)
		if err != nil {
			return mysqlRepairError(err)
		}
		// Temporary DDL is not rolled back. Never return a session with private
		// stage tables or changed lock budgets to the normal target connection pool.
		defer func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }); _ = conn.Close() }()
		var version string
		if err := conn.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
			return mysqlRepairError(err)
		}
		if !strings.HasPrefix(version, "8.") || strings.Contains(strings.ToLower(version), "tidb") {
			return mysqlRepairRefused("target temporary-table transaction semantics are verified only for MySQL 8: " + version)
		}
		if wait := o.MySQL.LockWaitTimeout; wait > 0 {
			seconds := int64((wait + time.Second - 1) / time.Second)
			for _, variable := range []string{"innodb_lock_wait_timeout", "lock_wait_timeout"} {
				if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET SESSION %s=%d", variable, seconds)); err != nil {
					return mysqlRepairError(err)
				}
			}
		}
		if hooks.Guard == nil {
			if _, err := conn.ExecContext(ctx, "SET SESSION time_zone='+00:00'"); err != nil {
				return mysqlRepairError(err)
			}
		}
		write, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		if err != nil {
			return mysqlRepairError(err)
		}
		defer write.Rollback()
		if hooks.BeforeWrite != nil {
			if err := hooks.BeforeWrite(ctx, write); err != nil {
				return err
			}
		}
		visible, err := externalsource.MySQLMetadataVisible(ctx, write)
		if err != nil {
			return err
		}
		if !visible {
			return mysqlRepairRefused("target catalog visibility requires explicit global SELECT and TRIGGER privileges without partial revokes")
		}
		sources := cfg.Snapshot
		if len(sources) == 0 {
			sources = cfg.Tables
		}
		sources = append([]*mysqlbinlog.Table(nil), sources...)
		sort.Slice(sources, func(i, j int) bool { return sources[i].String() < sources[j].String() })
		tables := make([]mysqlRepairTable, 0, len(sources))
		seen := map[string]bool{}
		stageID := time.Now().UnixNano()
		var defaultSchema string
		for i, source := range sources {
			rule, found, err := router.Resolve(source.String())
			if err != nil {
				return err
			}
			if !found || rule.ExchangeType != nil || len(rule.IgnoreTargetColumns) != 0 || rule.LargeObjectCount() != 0 {
				return mysqlRepairRefused("requires complete identity column mapping: " + source.String())
			}
			name := common.QuoteSchema(rule.TargetSchema, rule.TargetTable)
			if seen[name] {
				return mysqlRepairRefused("multiple sources map to " + name)
			}
			seen[name] = true
			if i == 0 {
				defaultSchema = rule.TargetSchema
			}
			// A full locking scan at RR retains row and gap locks, including the
			// empty table's supremum gap, and holds MDL against concurrent target DDL.
			rows, err := write.QueryContext(ctx, "SELECT 1 FROM "+name+" FOR UPDATE")
			if err != nil {
				return mysqlRepairError(err)
			}
			for rows.Next() {
				var one int
				if err := rows.Scan(&one); err != nil {
					rows.Close()
					return mysqlRepairError(err)
				}
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return mysqlRepairError(err)
			}
			if hooks.Guard != nil {
				if guard := hooks.Guard(rule.TargetSchema, rule.TargetTable); guard != nil {
					if err := guard(ctx, write); err != nil {
						return err
					}
				}
			}
			// This transaction already holds MDL. A different connection can
			// wait behind queued DDL that itself waits for our lock.
			current, err := mysqlbinlog.DescribeTable(ctx, write, rule.TargetSchema+"."+rule.TargetTable)
			if err != nil {
				return err
			}
			if current == nil {
				return mysqlRepairRefused("target disappeared: " + name)
			}
			table := mysqlRepairTable{source: source, name: name, stage: common.QuoteSchema(rule.TargetSchema, fmt.Sprintf("_ticdc_repair_%x_%d", stageID, i)), counts: common.QuoteSchema(rule.TargetSchema, fmt.Sprintf("_ticdc_counts_%x_%d", stageID, i))}
			for _, k := range current.Key {
				if !current.Columns[k].PrimaryKey {
					return mysqlRepairRefused("target requires a primary key: " + name)
				}
				table.keys = append(table.keys, current.Columns[k].Name)
			}
			if len(table.keys) == 0 {
				return mysqlRepairRefused("target requires a primary key: " + name)
			}
			table.rowKey = externalsource.IsRowKey(table.keys)
			if table.rowKey {
				var capacity int64
				if err := write.QueryRowContext(ctx, "SELECT COALESCE(CHARACTER_MAXIMUM_LENGTH,0) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND COLUMN_NAME=? AND DATA_TYPE IN ('varchar','varbinary')", rule.TargetSchema, rule.TargetTable, externalsource.RowKeyColumn).Scan(&capacity); err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						return mysqlRepairRefused("content row key must be VARCHAR or VARBINARY with at least 43 bytes: " + name)
					}
					return mysqlRepairError(err)
				}
				if capacity < 43 {
					return mysqlRepairRefused("content row key is too short: " + name)
				}
			}
			expected := len(source.Columns)
			if table.rowKey {
				expected++
			}
			if len(current.Columns) != expected {
				return mysqlRepairRefused("source and target columns differ: " + name)
			}
			byName := map[string]mysqlbinlog.Column{}
			for _, col := range current.Columns {
				byName[strings.ToLower(col.Name)] = col
			}
			for _, col := range source.Columns {
				mapped, ignored := rule.TargetColumn(col.Name)
				if ignored || !strings.EqualFold(mapped, col.Name) || strings.EqualFold(col.Name, externalsource.RowKeyColumn) {
					return mysqlRepairRefused("requires ordinary identity columns: " + source.String())
				}
				actual, ok := byName[strings.ToLower(col.Name)]
				if !ok || actual.Generated != "" || !strings.EqualFold(actual.StorageType(), col.StorageType()) || (actual.Charset != col.Charset && actual.Charset != "utf8mb4") {
					return mysqlRepairRefused("source and target types differ: " + name + "." + col.Name)
				}
				switch strings.ToLower(col.DataType) {
				case "tinyint", "smallint", "mediumint", "int", "bigint", "decimal", "float", "double", "char", "varchar", "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob", "tinytext", "text", "mediumtext", "longtext", "date", "datetime", "timestamp", "time", "year", "json":
				default:
					return mysqlRepairRefused("unsupported repair type: " + col.DataType)
				}
				table.columns = append(table.columns, col.Name)
			}
			if table.rowKey {
				table.columns = append(table.columns, externalsource.RowKeyColumn)
			}
			var safe bool
			err = write.QueryRowContext(ctx, `SELECT ENGINE='InnoDB'
 AND NOT EXISTS(SELECT 1 FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=t.TABLE_SCHEMA AND EVENT_OBJECT_TABLE=t.TABLE_NAME)
 AND NOT EXISTS(SELECT 1 FROM information_schema.TABLE_CONSTRAINTS WHERE TABLE_SCHEMA=t.TABLE_SCHEMA AND TABLE_NAME=t.TABLE_NAME AND CONSTRAINT_TYPE<>'PRIMARY KEY')
 AND NOT EXISTS(SELECT 1 FROM information_schema.KEY_COLUMN_USAGE WHERE REFERENCED_TABLE_SCHEMA=t.TABLE_SCHEMA AND REFERENCED_TABLE_NAME=t.TABLE_NAME)
 AND NOT EXISTS(SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=t.TABLE_SCHEMA AND TABLE_NAME=t.TABLE_NAME AND (EXTRA LIKE '%auto_increment%' OR GENERATION_EXPRESSION<>''))
 FROM information_schema.TABLES t WHERE TABLE_SCHEMA=? AND TABLE_NAME=?`, rule.TargetSchema, rule.TargetTable).Scan(&safe)
			if err != nil {
				return mysqlRepairError(err)
			}
			if !safe {
				return mysqlRepairRefused("target must be InnoDB without triggers, foreign keys, secondary constraints or generated/auto-increment columns: " + name)
			}
			if table.rowKey {
				var actual, ddl string
				if err := write.QueryRowContext(ctx, "SHOW CREATE TABLE "+name).Scan(&actual, &ddl); err != nil {
					return mysqlRepairError(err)
				}
				info, err := externalsource.TableInfoFromCreateSQL(ddl, int64(i+1))
				if err != nil {
					return err
				}
				table.hashTable, err = externalsource.NewTargetTable(rule.TargetSchema, info)
				if err != nil {
					return err
				}
			}
			tables = append(tables, table)
		}
		// MySQL resolves a DELETE target alias through the default database.
		// Apply USE only after all guards have checked the original writer
		// profile; business and temporary relations remain fully qualified.
		if _, err := write.ExecContext(ctx, "USE "+common.QuoteName(defaultSchema)); err != nil {
			return mysqlRepairError(err)
		}
		log.Info("mysql applier stages snapshot reconciliation", zap.Int("tables", len(tables)), zap.Stringer("position", marker))
		budget := mysqlRepairBudget{maxRows: o.MySQL.SnapshotRepairMaxRows, maxBytes: o.MySQL.SnapshotRepairMaxBytes}
		if budget.maxRows == 0 {
			budget.maxRows = 1000000
		}
		if budget.maxBytes == 0 {
			budget.maxBytes = 256 << 20
		}
		for _, table := range tables {
			if seen[table.stage] || seen[table.counts] {
				return mysqlRepairRefused("temporary stage name collides with mapped target")
			}
			if _, err := write.ExecContext(ctx, "CREATE TEMPORARY TABLE "+table.stage+" LIKE "+table.name); err != nil {
				return mysqlRepairError(err)
			}
			if table.rowKey {
				if _, err := write.ExecContext(ctx, "CREATE TEMPORARY TABLE "+table.counts+" (hash VARBINARY(32) PRIMARY KEY,n BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB"); err != nil {
					return mysqlRepairError(err)
				}
			}
			if hooks.VerifyRead != nil {
				if err := hooks.VerifyRead(ctx); err != nil {
					return err
				}
			}
			if hooks.Materialized != nil {
				if err := stageMaterializedMySQLRepair(ctx, o, write, table, &budget, hooks.Materialized); err != nil {
					return err
				}
			} else if err := stageMySQLRepair(ctx, o, read, write, table, &budget, cfg, hooks.RowHash); err != nil {
				return err
			}
			if hooks.VerifyRead != nil {
				if err := hooks.VerifyRead(ctx); err != nil {
					return err
				}
			}
		}
		var deleted, inserted int64
		for _, table := range tables {
			var keys, equal []string
			for _, name := range table.keys {
				q := common.QuoteName(name)
				keys = append(keys, "d."+q+"<=>s."+q)
			}
			for _, name := range table.columns {
				q := common.QuoteName(name)
				equal = append(equal, "(d."+q+"<=>s."+q+") AND (CAST(d."+q+" AS BINARY)<=>CAST(s."+q+" AS BINARY))")
			}
			match := strings.Join(keys, " AND ")
			same := strings.Join(equal, " AND ")
			// Preserve unchanged target rows; remove stale or changed versions only.
			result, err := write.ExecContext(ctx, "DELETE d FROM "+table.name+" d LEFT JOIN "+table.stage+" s ON "+match+" WHERE s."+common.QuoteName(table.keys[0])+" IS NULL OR NOT ("+same+")")
			if err != nil {
				return mysqlRepairError(err)
			}
			n, err := result.RowsAffected()
			if err != nil {
				return mysqlRepairError(err)
			}
			deleted += n
			result, err = write.ExecContext(ctx, "INSERT INTO "+table.name+" ("+mysqlRepairNames(table.columns, "")+") SELECT "+mysqlRepairNames(table.columns, "s.")+" FROM "+table.stage+" s LEFT JOIN "+table.name+" d ON "+match+" WHERE d."+common.QuoteName(table.keys[0])+" IS NULL")
			if err != nil {
				return mysqlRepairError(err)
			}
			n, err = result.RowsAffected()
			if err != nil {
				return mysqlRepairError(err)
			}
			inserted += n
			var missing bool
			if err := write.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+table.name+" d LEFT JOIN "+table.stage+" s ON "+match+" WHERE s."+common.QuoteName(table.keys[0])+" IS NULL OR NOT ("+same+"))").Scan(&missing); err != nil {
				return mysqlRepairError(err)
			}
			var targetCount, stageCount int64
			if err := write.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table.name).Scan(&targetCount); err != nil {
				return mysqlRepairError(err)
			}
			if err := write.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table.stage).Scan(&stageCount); err != nil {
				return mysqlRepairError(err)
			}
			if missing || targetCount != stageCount {
				return mysqlRepairRefused("repaired target differs from staged source: " + table.name)
			}
		}
		if hooks.VerifyRead != nil {
			if err := hooks.VerifyRead(ctx); err != nil {
				return err
			}
		}
		if hooks.Publish != nil {
			if err := hooks.Publish(ctx, write); err != nil {
				return err
			}
		}
		if err := write.Commit(); err != nil {
			return mysqlRepairError(err)
		}
		if recovered != nil {
			if err := recovered(ctx); err != nil {
				return err
			}
		}
		log.Info("mysql applier committed snapshot reconciliation", zap.Int("tables", len(tables)), zap.Int64("stagedRows", budget.rows), zap.Int64("stagedBytes", budget.bytes), zap.Int64("deletedRows", deleted), zap.Int64("insertedRows", inserted), zap.Stringer("position", marker))
		return nil
	}
}

type mysqlRepairBudget struct{ rows, bytes, maxRows, maxBytes int64 }

func stageMySQLRepair(ctx context.Context, o *Options, read *sql.Conn, write *sql.Tx, table mysqlRepairTable, budget *mysqlRepairBudget, cfg mysqlbinlog.Config, rowHash func(string, []externalsource.Column, *externalsource.TargetTable) (string, error)) error {
	names := make([]string, len(table.source.Columns))
	for i, col := range table.source.Columns {
		names[i] = col.Name
	}
	query, err := read.PrepareContext(ctx, "SELECT "+mysqlRepairNames(names, "")+" FROM "+common.QuoteSchema(table.source.Schema, table.source.Name))
	if err != nil {
		return mysqlRepairError(err)
	}
	defer query.Close()
	rows, err := query.QueryContext(ctx)
	if err != nil {
		return mysqlRepairError(err)
	}
	defer rows.Close()
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(table.columns)), ",")
	insert, err := write.PrepareContext(ctx, "INSERT INTO "+table.stage+" ("+mysqlRepairNames(table.columns, "")+") VALUES ("+placeholders+")")
	if err != nil {
		return mysqlRepairError(err)
	}
	defer insert.Close()
	values := make([]any, len(names))
	ptrs := make([]any, len(names))
	for i := range values {
		ptrs[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return mysqlRepairError(err)
		}
		columns := make([]externalsource.Column, len(names))
		size := int64(256)
		for i, value := range values {
			col := &table.source.Columns[i]
			columns[i] = externalsource.Column{Name: col.Name, Null: value == nil, Key: col.PrimaryKey}
			if value != nil {
				text, err := mysqlbinlog.SnapshotValue(col, value, time.UTC)
				if err != nil {
					return mysqlRepairError(err)
				}
				columns[i].Value = text
				size += int64(len(text))
			}
		}
		if o.MaxRowBytes > 0 && size > o.MaxRowBytes {
			return mysqlRepairRefused("repair row exceeds --max-row-bytes: " + table.source.String())
		}
		if budget.rows >= budget.maxRows || size > budget.maxBytes-budget.bytes {
			return mysqlRepairRefused("snapshot repair row or payload budget exceeded; target transaction rolled back")
		}
		budget.rows++
		budget.bytes += size
		args := values
		if table.rowKey {
			hash, err := rowHash(table.source.String(), columns, table.hashTable)
			if err != nil {
				return err
			}
			if _, err := write.ExecContext(ctx, "INSERT INTO "+table.counts+" VALUES(?,1) ON DUPLICATE KEY UPDATE n=n+1", hash); err != nil {
				return mysqlRepairError(err)
			}
			var ordinal uint64
			if err := write.QueryRowContext(ctx, "SELECT n FROM "+table.counts+" WHERE hash=?", hash).Scan(&ordinal); err != nil {
				return mysqlRepairError(err)
			}
			if ordinal > uint64(^uint32(0)) {
				return mysqlRepairRefused("duplicate row ordinal exceeds uint32")
			}
			args = append(append([]any(nil), values...), externalsource.RowKey(hash, uint32(ordinal)))
		}
		if _, err := insert.ExecContext(ctx, args...); err != nil {
			return mysqlRepairError(err)
		}
		if budget.rows%int64(max(cfg.SnapshotChunkRows, 1)) == 0 {
			if err := cfg.SnapshotPacer.AfterBatch(ctx); err != nil {
				return err
			}
		}
	}
	return mysqlRepairError(rows.Err())
}
