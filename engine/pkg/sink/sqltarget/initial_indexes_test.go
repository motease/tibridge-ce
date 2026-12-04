// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqltarget

import (
	"context"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/ir"
)

type initialIndexDialect struct {
	Dialect
	after *TargetTable
}

func (d initialIndexDialect) FoldName(s string) string { return strings.ToLower(s) }
func (d initialIndexDialect) MaxIdentLen() int         { return 63 }
func (d initialIndexDialect) SchemaChangeSQL(c ir.SchemaChange) []string {
	return []string{"CREATE INDEX " + c.Indexes[0].Name}
}

func (d initialIndexDialect) LoadTable(context.Context, Querier, string, string) (*TargetTable, error) {
	return d.after, nil
}

type initialOracleNames struct{ initialIndexDialect }

func (initialOracleNames) Name() string             { return "Oracle" }
func (initialOracleNames) FoldName(s string) string { return strings.ToUpper(s) }
func (initialOracleNames) MaxIdentLen() int         { return 30 }

func TestInitialDDLOracleIndexNames(t *testing.T) {
	a := autoDDL{dialect: initialOracleNames{}}
	table := &TargetTable{Name: "AGENT_SHARES", Columns: []TargetColumn{{Name: "ID"}, {Name: "USER_ID"}}}
	indexes := []ir.Index{{Name: "idx_agent_shares_org", Columns: []string{"ID"}}, {Name: "idx_agent_shares_user", Columns: []string{"USER_ID"}}, {Name: "检索目录检索目录检索目录"}}
	names := a.initialIndexNames(table, indexes)
	if names[0] == names[1] {
		t.Fatal("the same truncated prefix must produce distinct index names")
	}
	for _, name := range names {
		if len(name) > 30 || !utf8.ValidString(name) {
			t.Fatalf("invalid Oracle index name %q", name)
		}
	}
	legacy := a.indexName(table.Name, indexes[0].Name)
	table.Indexes = []TargetIndex{{Name: legacy, Columns: []int{0}}}
	upgraded := a.initialIndexNames(table, indexes)
	if upgraded[0] != legacy || upgraded[1] != names[1] {
		t.Fatalf("index names after upgrade: %v", upgraded)
	}
	table.Indexes = append(table.Indexes, TargetIndex{Name: names[1], Columns: []int{1}})
	if got := a.initialIndexNames(table, indexes[1:2])[0]; got != names[1] {
		t.Errorf("expected existing %s, got %s", names[1], got)
	}
}
func TestInitialDDLResumeIndexes(t *testing.T) {
	ctx := context.Background()
	db, m, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	prior := TargetTable{Schema: "s", Name: "t", Columns: []TargetColumn{{Name: "a"}, {Name: "b"}},
		Indexes: []TargetIndex{{Name: "t_ix", Columns: []int{1, 0}}}}
	after := prior
	after.Indexes = append(append([]TargetIndex(nil), prior.Indexes...), TargetIndex{Name: "t_uk", Columns: []int{0}, Unique: true})
	d := initialIndexDialect{after: &after}
	plan := []ir.Index{{Name: "ix", Columns: []string{"b", "a"}}, {Name: "uk", Columns: []string{"a"}, Unique: true}}
	m.ExpectBegin()
	m.ExpectExec("CREATE INDEX t_uk").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectCommit()
	if err := PrepareInitialIndexes(ctx, d, db, &prior, plan); err != nil {
		t.Fatal(err)
	}
	if err := PrepareInitialIndexes(ctx, d, db, &after, plan); err != nil {
		t.Fatal(err)
	}
	prior.Indexes[0].Columns = []int{0, 1}
	if err := PrepareInitialIndexes(ctx, d, db, &prior, plan); err == nil {
		t.Fatal("accepted conflicting index")
	}
	if err := m.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
