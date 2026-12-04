// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
)

type mysqlDefinitionEnvironment struct{ version, product, mode string }

func definitionEnvironment(ctx context.Context, db *sql.DB) (mysqlDefinitionEnvironment, error) {
	var e mysqlDefinitionEnvironment
	err := db.QueryRowContext(ctx, "SELECT VERSION(),@@version_comment,@@SESSION.sql_mode").Scan(&e.version, &e.product, &e.mode)
	return e, err
}

// MySQL added expression defaults in 8.0.13. TiDB has a narrower function list.
func (e mysqlDefinitionEnvironment) defaultSupport() initialddl.MySQLDefaultSupport {
	if strings.Contains(strings.ToLower(e.version+" "+e.product), "tidb") {
		return initialddl.TiDBDefaults
	}
	var major, minor, patch int
	n, _ := fmt.Sscanf(e.version, "%d.%d.%d", &major, &minor, &patch)
	if n == 3 && (major > 8 || major == 8 && (minor > 0 || patch >= 13)) {
		return initialddl.MySQL8Defaults
	}
	return initialddl.LegacyMySQLDefaults
}

// Read the table-level AUTO_INCREMENT option on the same session as its SQL mode.
func sourceMySQLAllocation(ctx context.Context, db *sql.DB, table *mysqlbinlog.Table) (uint64, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	mode, err := externalsource.CreateSQLSessionMode(ctx, conn)
	if err != nil {
		return 0, err
	}
	var name, ddl string
	if err := conn.QueryRowContext(ctx, "SHOW CREATE TABLE "+common.QuoteSchema(table.Schema, table.Name)).Scan(&name, &ddl); err != nil {
		return 0, err
	}
	p := parser.New()
	p.SetSQLMode(mode)
	stmt, err := p.ParseOneStmt(ddl, "", "")
	if err != nil {
		return 0, err
	}
	create, ok := stmt.(*ast.CreateTableStmt)
	if !ok || name != table.Name {
		return 0, fmt.Errorf("unexpected SHOW CREATE result for %s", table.Name)
	}
	for _, opt := range create.Options {
		if opt.Tp == ast.TableOptionAutoIncrement {
			return max(opt.UintValue, 1), nil
		}
	}
	return 1, nil
}

// Eligibility is deliberately strict since SHOW CREATE can contain physical
// options, generated columns and dependencies on objects outside this task.
func canCopyMySQLDefinition(src, dst mysqlDefinitionEnvironment) bool {
	product := strings.ToLower(src.version + " " + src.product)
	return src == dst && strings.Contains(product, "mysql") && !strings.Contains(product, "tidb") && !strings.Contains(product, "mariadb")
}

func nativeMySQLDefinition(ctx context.Context, db *sql.DB, r externalsource.TableRule, rule *externalsource.ResolvedRule, t *mysqlbinlog.Table, primary []string, env mysqlDefinitionEnvironment) (string, error) {
	if t.View || len(primary) == 0 || len(r.Columns)+len(r.IgnoreColumns)+len(r.IgnoreTargetColumns)+len(r.ColumnTypes)+len(r.Key) != 0 || r.ExchangeType != nil {
		return "", nil
	}
	for _, c := range t.Columns {
		if c.Generated != "" || (c.Charset != "" && c.Charset != "binary" && c.Charset != "utf8mb4") {
			return "", nil
		}
	}
	var name, ddl string
	err := db.QueryRowContext(ctx, "SHOW CREATE TABLE "+common.QuoteSchema(t.Schema, t.Name)).Scan(&name, &ddl)
	if err != nil {
		return "", err
	}
	if name != t.Name {
		return "", nil
	}
	return copyLocalMySQLDefinition(name, ddl, rule.TargetSchema, rule.TargetTable, env.mode), nil
}

// Only the verified CREATE header is rebound. Literals and expressions in
// the source body must retain their original spelling.
func copyLocalMySQLDefinition(source, ddl, schema, table, setting string) string {
	prefix := "CREATE TABLE " + common.QuoteName(source)
	body, ok := strings.CutPrefix(ddl, prefix)
	if !ok || !strings.HasPrefix(body, " (") {
		return ""
	}
	mode, err := mysql.GetSQLMode(setting)
	if err != nil {
		return ""
	}
	p := parser.New()
	p.SetSQLMode(mode)
	stmt, err := p.ParseOneStmt(ddl, "", "")
	if err != nil {
		return ""
	}
	create, ok := stmt.(*ast.CreateTableStmt)
	if !ok || create.Table.Name.O != source || create.Partition != nil || create.Select != nil || create.ReferTable != nil {
		return ""
	}
	for _, c := range create.Constraints {
		if c.Tp == ast.ConstraintForeignKey {
			return ""
		}
	}
	for _, col := range create.Cols {
		for _, option := range col.Options {
			if option.Tp == ast.ColumnOptionGenerated || option.Tp == ast.ColumnOptionReference {
				return ""
			}
		}
	}
	for _, option := range create.Options {
		switch option.Tp {
		case ast.TableOptionEngine:
			if !strings.EqualFold(option.StrValue, "InnoDB") {
				return ""
			}
		case ast.TableOptionCharset:
			if !strings.EqualFold(option.StrValue, "utf8mb4") {
				return ""
			}
		case ast.TableOptionCollate, ast.TableOptionComment, ast.TableOptionAutoIncrement, ast.TableOptionRowFormat:
		default:
			return ""
		}
	}
	return "CREATE TABLE IF NOT EXISTS " + common.QuoteSchema(schema, table) + body
}
