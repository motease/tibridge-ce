// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/go-sql-driver/mysql"
	"github.com/lib/pq"
)

type resyncRelation struct{ schema, table string }

func (r resyncRelation) name() string { return r.schema + "." + r.table }

func resyncTargets(task Task) []resyncRelation {
	targets := make([]resyncRelation, 0, len(task.Objects))
	for _, object := range task.Objects {
		targets = append(targets, resyncRelation{object.TargetSchema, object.TargetTable})
	}
	return sortResyncRelations(targets)
}

func sortResyncRelations(targets []resyncRelation) []resyncRelation {
	slices.SortFunc(targets, func(a, b resyncRelation) int {
		if n := strings.Compare(a.schema, b.schema); n != 0 {
			return n
		}
		return strings.Compare(a.table, b.table)
	})
	return slices.Compact(targets)
}

func resyncNames(targets []resyncRelation) []string {
	names := make([]string, 0, len(targets))
	for _, target := range targets {
		names = append(names, target.name())
	}
	return names
}

type postgresResyncScope struct {
	// affected includes configured tables that are yet to be created.
	affected, existing, roots, claimed []resyncRelation
}

func readPostgresResyncScope(ctx context.Context, db resyncSQL, targets []resyncRelation) (postgresResyncScope, error) {
	schemas, tables := make([]string, 0, len(targets)), make([]string, 0, len(targets))
	for _, target := range targets {
		schemas, tables = append(schemas, target.schema), append(tables, target.table)
	}
	// Only follow declarative partitions. Ordinary inherited children are
	// excluded by TRUNCATE ONLY and DROP without CASCADE.
	const query = `WITH RECURSIVE roots(oid) AS (
 SELECT c.oid FROM unnest($1::text[], $2::text[]) AS m(s, t)
 JOIN pg_namespace n ON n.nspname = m.s
 JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = m.t AND c.relkind IN ('r','p')
), affected(oid) AS (
 SELECT oid FROM roots
 UNION
 SELECT i.inhrelid FROM affected a JOIN pg_class p ON p.oid = a.oid AND p.relkind = 'p'
 JOIN pg_inherits i ON i.inhparent = a.oid
 JOIN pg_class c ON c.oid = i.inhrelid AND c.relispartition
), claimed(oid) AS (
 SELECT oid FROM affected
 UNION
 SELECT i.inhparent FROM claimed a JOIN pg_class c ON c.oid = a.oid AND c.relispartition
 JOIN pg_inherits i ON i.inhrelid = a.oid
)
SELECT n.nspname, c.relname, c.relkind = 'f',
       EXISTS (SELECT 1 FROM affected a WHERE a.oid = c.oid),
       EXISTS (SELECT 1 FROM roots r WHERE r.oid = c.oid)
FROM claimed a JOIN pg_class c ON c.oid = a.oid JOIN pg_namespace n ON n.oid = c.relnamespace`
	rows, err := db.QueryContext(ctx, query, pq.Array(schemas), pq.Array(tables))
	if err != nil {
		return postgresResyncScope{}, err
	}
	defer rows.Close()
	scope := postgresResyncScope{affected: slices.Clone(targets), claimed: slices.Clone(targets)}
	for rows.Next() {
		var obj resyncRelation
		var foreign, affected, root bool
		if err := rows.Scan(&obj.schema, &obj.table, &foreign, &affected, &root); err != nil {
			return postgresResyncScope{}, err
		}
		scope.claimed = append(scope.claimed, obj)
		if affected {
			if foreign {
				return postgresResyncScope{}, fmt.Errorf("目标分区 %s 是外部表，无法确认远程清理范围", obj.name())
			}
			scope.affected = append(scope.affected, obj)
			scope.existing = append(scope.existing, obj)
		}
		if root {
			scope.roots = append(scope.roots, obj)
		}
	}
	scope.affected = sortResyncRelations(scope.affected)
	scope.existing = sortResyncRelations(scope.existing)
	scope.roots = sortResyncRelations(scope.roots)
	scope.claimed = sortResyncRelations(scope.claimed)
	return scope, rows.Err()
}

func lockPostgresResyncScope(ctx context.Context, tx *sql.Tx, task Task, targets, confirmed []resyncRelation) (postgresResyncScope, error) {
	scope, err := readPostgresResyncScope(ctx, tx, targets)
	if err != nil {
		return postgresResyncScope{}, err
	}
	if !slices.Equal(scope.affected, confirmed) {
		return postgresResyncScope{}, fmt.Errorf("目标表的分区范围已变化，请重新确认")
	}
	for _, target := range scope.existing {
		query := "LOCK TABLE ONLY " + targetTableSQL(task, target.schema, target.table) + " IN ACCESS EXCLUSIVE MODE NOWAIT"
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return postgresResyncScope{}, fmt.Errorf("无法锁定目标表 %s: %w", target.name(), err)
		}
	}
	// Lock each affected partition before re-reading the graph. Attaching or
	// detaching a partition cannot change the verified scope before the DDL.
	locked, err := readPostgresResyncScope(ctx, tx, targets)
	if err != nil {
		return postgresResyncScope{}, err
	}
	if !slices.Equal(locked.existing, scope.existing) || !slices.Equal(locked.affected, scope.affected) ||
		!slices.Equal(locked.claimed, scope.claimed) {
		return postgresResyncScope{}, fmt.Errorf("目标表的分区范围已变化，请重新确认")
	}
	return locked, nil
}

func checkMySQLResyncForeignKeys(ctx context.Context, db resyncSQL, targets []resyncRelation) error {
	// TRUNCATE cannot clear a table referenced by another table even after
	// clearing the child. Check the entire batch before any auto-committing DDL.
	pairs, args := make([]string, 0, len(targets)), make([]any, 0, 2*len(targets))
	for _, target := range targets {
		pairs = append(pairs, "(?, ?)")
		args = append(args, target.schema, target.table)
	}
	query := `SELECT DISTINCT REFERENCED_TABLE_SCHEMA, REFERENCED_TABLE_NAME, TABLE_SCHEMA, TABLE_NAME
 FROM information_schema.KEY_COLUMN_USAGE
 WHERE (REFERENCED_TABLE_SCHEMA, REFERENCED_TABLE_NAME) IN (` + strings.Join(pairs, ", ") + `)`
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("检查 MySQL 目标表外键失败: %w", err)
	}
	for rows.Next() {
		var target, child resyncRelation
		if err := rows.Scan(&target.schema, &target.table, &child.schema, &child.table); err != nil {
			rows.Close()
			return err
		}
		if target != child {
			rows.Close()
			return fmt.Errorf("目标表 %s 被 %s 的外键引用，请先处理外键再重新全量", target.name(), child.name())
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(targets) == 1 {
		return err
	}

	// KEY_COLUMN_USAGE hides other schemas' child tables from limited users.
	// A multi-table reset requires a complete InnoDB dependency check because
	// MySQL cannot roll back earlier DDL if a hidden dependency blocks a table.
	markers, args := make([]string, 0, len(targets)), make([]any, 0, len(targets))
	for _, target := range targets {
		markers = append(markers, "?")
		args = append(args, target.schema+"/"+target.table)
	}
	where := " WHERE REF_NAME IN (" + strings.Join(markers, ", ") + ")"
	const dictionarySelect = "SELECT REF_NAME, FOR_NAME FROM information_schema."
	rows, err = db.QueryContext(ctx, dictionarySelect+"INNODB_FOREIGN"+where, args...)
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && (mysqlErr.Number == 1109 || mysqlErr.Number == 1146) {
		rows, err = db.QueryContext(ctx, dictionarySelect+"INNODB_SYS_FOREIGN"+where, args...)
	}
	if err != nil {
		return fmt.Errorf("无法核对 MySQL 多表清理的完整外键范围，请确认目标账号可读取 InnoDB 外键元数据（PROCESS 权限）: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var parent, child string
		if err := rows.Scan(&parent, &child); err != nil {
			return err
		}
		if parent != child {
			return fmt.Errorf("目标表 %s 被 %s 的外键引用，请先处理外键再重新全量", parent, child)
		}
	}
	return rows.Err()
}
