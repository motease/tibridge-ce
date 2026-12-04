// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"strings"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	tmysql "github.com/pingcap/tidb/pkg/parser/mysql"
)

// Native definitions can be watched while capturing only their base tables.
// This protects a future exact View reader; it does not emit View result rows.
// The durable consumer must additionally bind this definition map to its task.
func prepareReadOnlyViews(ctx context.Context, cfg *Config) error {
	if len(cfg.Views) > 64 {
		return errUnsupported("read-only View watch exceeds 64 native definitions")
	}
	definitions := make(map[string]string, len(cfg.Views))
	for name, definition := range cfg.Views {
		schema, table, err := SplitTable(name)
		if err != nil {
			return err
		}
		if name != schema+"."+table {
			return errUnsupported("read-only View watch requires canonical DATABASE.TABLE names")
		}
		if strings.TrimSpace(definition) == "" || IsSuppliedView(definition) {
			return errUnsupported("read-only View watch requires visible native definitions")
		}
		definitions[name] = definition
	}
	cfg.Views = definitions
	if len(definitions) == 0 {
		return nil
	}
	cfg.PollViewDefinitions = true
	return checkViewDefinitions(ctx, cfg)
}

// Reject the DDL itself, even when a later DDL restored the original definition.
// Only affected objects count after a successful parse; e.g. a column or string
// sharing a View name must not stop unrelated complete GTID capture.
func changesWatchedView(views []*Table, schema, query string, mode tmysql.SQLMode, foldCase bool) bool {
	if len(views) == 0 {
		return false
	}
	p := parser.New()
	p.SetSQLMode(mode)
	statements, _, err := p.ParseSQL(query)
	watched := newCapturedTables(views, foldCase)
	if err != nil {
		// MySQL accepts DDL outside this parser's grammar. Token matching is
		// not proof of irrelevance: quoted identifiers can contain spaces,
		// punctuation or escaped backticks. Preserve the checkpoint instead.
		return true
	}
	contains := func(name *ast.TableName) bool {
		if name == nil {
			return false
		}
		database := name.Schema.O
		if database == "" {
			database = schema
		}
		return watched.get(database, name.Name.O) != nil
	}
	for _, statement := range statements {
		switch s := statement.(type) {
		case *ast.CreateViewStmt:
			if contains(s.ViewName) {
				return true
			}
		case *ast.DropTableStmt:
			for _, table := range s.Tables {
				if contains(table) {
					return true
				}
			}
		case *ast.AlterTableStmt:
			if contains(s.Table) {
				return true
			}
		case *ast.RenameTableStmt:
			for _, rename := range s.TableToTables {
				if contains(rename.OldTable) || contains(rename.NewTable) {
					return true
				}
			}
		case *ast.DropDatabaseStmt:
			if watched.schemas[watched.fold(s.Name.O)] {
				return true
			}
		}
	}
	return false
}
