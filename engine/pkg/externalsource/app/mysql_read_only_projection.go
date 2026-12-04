// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"encoding/hex"
	"reflect"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
)

// MySQLReadOnlyProjection is a synchronous, immutable derived-result plan.
// It may only write its declared Targets, using the supplied transaction, and
// must not commit, start another transaction, or retain mutable refresh state.
// Guard pins/checks every additional read dependency and evaluation setting.
// Refresh sees all base mutations already applied; nil means initial full copy.
// A failure rolls back mirrors, results and receipt together. After an uncertain
// commit a new owner reloads the durable receipt; no in-memory cache is trusted.
type MySQLReadOnlyProjection interface {
	Identity() string
	Targets() []*mysqlbinlog.Table
	Inputs() map[string]string
	ViewDefinitions() map[string]string
	Guard(context.Context, *sql.Tx) error
	Refresh(context.Context, *sql.Tx, *externalsource.Txn) error
}

// MySQLReadOnlyPreparedProjection optionally discovers old result identities
// before the owner changes any base mirror. Prepare only reads the supplied
// transaction. Its callback runs once after all base changes, in that same
// transaction; rollback discards it. Neither phase may retain state across
// transactions. Full publication still uses Refresh with a nil source txn.
type MySQLReadOnlyPreparedProjection interface {
	Prepare(context.Context, *sql.Tx, *externalsource.Txn) (func(context.Context) error, error)
}

func (t *MySQLReadOnlyTask) prepareProjection(ctx context.Context) error {
	p := t.cfg.Projection
	if p == nil {
		return nil
	}
	inputs := p.Inputs()
	if len(inputs) != len(t.tables) || !reflect.DeepEqual(p.ViewDefinitions(), t.cfg.Source.Views) {
		return mysqlReadOnlyRefused("projection dependencies differ from the capture")
	}
	for _, table := range t.tables {
		if inputs[table.source.String()] != table.target.String() {
			return mysqlReadOnlyRefused("projection mirror differs from the captured table target")
		}
	}
	id := p.Identity()
	if _, err := hex.DecodeString(id); err != nil || len(id) != 64 {
		return mysqlReadOnlyRefused("projection requires a SHA256 identity")
	}
	targets := p.Targets()
	if len(targets) == 0 || len(targets) > 64 {
		return mysqlReadOnlyRefused("projection requires 1..64 explicit result tables")
	}
	seen := map[string]bool{t.targetKey(t.receiptTable): true, t.targetKey(t.ownershipTable): true}
	seen[t.targetKey(t.clockTable)] = true
	for _, table := range t.tables {
		seen[t.targetKey(table.name)] = true
	}
	for _, table := range targets {
		if table == nil || table.View || table.Schema == "" || table.Name == "" || len(table.Columns) == 0 {
			return mysqlReadOnlyRefused("projection result must be a described base table")
		}
		key := t.targetKey(common.QuoteSchema(table.Schema, table.Name))
		if seen[key] {
			return mysqlReadOnlyRefused("projection target is duplicated or reserved")
		}
		seen[key] = true
		copy := *table
		copy.Columns = append([]mysqlbinlog.Column(nil), table.Columns...)
		copy.Key = append([]int(nil), table.Key...)
		copy.Rows = 0
		t.projectionTargets = append(t.projectionTargets, &copy)
	}
	definitions := map[string]string{}
	if len(t.cfg.Source.Views) == 0 || len(t.cfg.Source.Views) > 64 {
		return mysqlReadOnlyRefused("projection requires its complete native source View definitions")
	}
	for name, definition := range t.cfg.Source.Views {
		schema, table, err := mysqlbinlog.SplitTable(name)
		if err != nil {
			return err
		}
		if name != schema+"."+table || strings.TrimSpace(definition) == "" || mysqlbinlog.IsSuppliedView(definition) {
			return mysqlReadOnlyRefused("projection requires canonical native View definitions")
		}
		if err := mysqlbinlog.CheckViewDefinition(ctx, t.cfg.Source.DB, schema, table, definition); err != nil {
			return err
		}
		definitions[name] = definition
	}
	t.cfg.Source.Views = definitions
	t.projectionIdentity = id
	return nil
}

func (t *MySQLReadOnlyTask) managedTargets() []*mysqlbinlog.Table {
	targets := make([]*mysqlbinlog.Table, 0, len(t.tables)+len(t.projectionTargets))
	for _, table := range t.tables {
		targets = append(targets, table.target)
	}
	return append(targets, t.projectionTargets...)
}

func (t *MySQLReadOnlyTask) guardProjection(ctx context.Context, tx *sql.Tx) error {
	if t.cfg.Projection == nil {
		return nil
	}
	if t.cfg.Projection.Identity() != t.projectionIdentity {
		return mysqlReadOnlyRefused("projection identity changed during a task")
	}
	for _, table := range t.projectionTargets {
		if err := guardMySQLReadOnlyTable(ctx, tx, table); err != nil {
			return err
		}
	}
	return t.cfg.Projection.Guard(ctx, tx)
}

func (t *MySQLReadOnlyTask) refreshProjection(ctx context.Context, tx *sql.Tx, txn *externalsource.Txn) error {
	if t.cfg.Projection == nil {
		return nil
	}
	return t.cfg.Projection.Refresh(ctx, tx, txn)
}
