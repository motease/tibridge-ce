// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"slices"
	"sort"
)

// ddlPreparedWindow contains no publication or acknowledgement. The caller must
// persist State and Groups atomically before decoding business rows or saving
// an outbox that refers to them.
type ddlPreparedWindow struct {
	Verification *ddlProducerVerifiedRange
	State        *ddlSchemaState
	Groups       map[uint64]committedDDL
	Dictionary   *nodictDict
	Rewrites     []ddlRewrite
	Tables       []string
	Query        string
	Args         []any
}

// prepareDDLWindow mines the native schema/control stream before business row
// decoding. A fenced catalog closes every prior DDL transaction; no monitored
// schema transaction can straddle that fence while retaining the producer gate.
// Business object IDs come from every frozen epoch, including dropped objects,
// rather than the current catalog. An overwritten online log invalidates the
// whole preparation before it can be persisted or published.
func (m *miner) prepareDDLWindow(ctx context.Context, p ddlCatalogProducer, state *ddlSchemaState, tail ddlCatalogTail, control *nodictTable) (*ddlPreparedWindow, error) {
	table, _, _ := p.names()
	if !m.cfg.NoDictionary || state == nil || tail.SCN <= state.ThroughSCN || control == nil || control.owner+"."+control.name != table || len(control.versions) != 1 {
		return nil, errSchema("Oracle DDL preparation requires a later fenced boundary and its fixed control object")
	}
	if _, err := p.statements(); err != nil {
		return nil, err
	}
	if m.dictConn == nil || m.journal == nil {
		return nil, errSchema("Oracle DDL preparation requires its durable original producer identity")
	}
	identity, from, saved, err := m.journal.loadDDLProducerProgress(p, state.SourceID, state.maxBytes)
	if err != nil {
		return nil, err
	}
	if state.ThroughSCN < from || saved != nil && !state.extends(saved) {
		return nil, errSchema("Oracle DDL preparation cannot skip its durable verified catalog")
	}
	if err := p.verifyIdentity(ctx, m.dictConn, identity); err != nil {
		return nil, err
	}
	verification, err := m.verifyDDLProducerWindow(ctx, p, identity, from, tail.SCN)
	if err != nil {
		return nil, err
	}
	history, err := state.history()
	if err != nil {
		return nil, err
	}
	var object uint64
	for id := range control.versions {
		object = id
	}
	if object == 0 || identity.Objects[1].ID != object {
		return nil, errSchema("Oracle DDL preparation has no original control object identity")
	}
	var scopes []string
	for _, schema := range p.Schemas {
		scopes = append(scopes, schema+".DDL_SCOPE")
	}
	query, args, err := contentsQuery(m.cfg.PDB, []string{table}, scopes, false, "", []uint64{object})
	if err != nil {
		return nil, err
	}
	a := newAssembler(nil, nil, "", p.MaxRows)
	defer a.close()
	a.ddlProducer, a.ddlMaxBytes = &p, p.MaxBytes
	a.ddlSchemas = map[string]bool{}
	for _, schema := range p.Schemas {
		a.ddlSchemas[schema] = true
	}
	a.nodict = &nodictDict{fixed: map[uint64]*nodictTable{object: control}, values: history.values}
	bytes := 0
	err = m.mine(ctx, m.conn, state.ThroughSCN+1, tail.SCN, query, args, nil, func(row minedRow) error {
		if row.Op == opDDL || row.DataObj == object {
			size := len(row.Redo) + len(row.XID) + len(row.RowID) + 128
			if size > p.MaxBytes-bytes {
				return errUnsupported("Oracle DDL preparation exceeds its aggregate redo budget")
			}
			bytes += size
		}
		if _, err := a.add(row); err != nil {
			return err
		}
		if len(a.committedDDL) > p.MaxRows {
			return errUnsupported("Oracle DDL preparation exceeds its transaction budget")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if _, err = a.flush(); err != nil {
		return nil, err
	}
	if len(a.open) != 0 {
		return nil, errSchema("Oracle DDL fence leaves an incomplete native schema transaction")
	}
	next, _, err := state.advanceWithVerifiedPrefix(p, a.committedDDL, tail, saved)
	if err != nil {
		return nil, err
	}
	prepared, err := m.restoreDDLWindow(p, next, a.committedDDL, control)
	if err != nil {
		return nil, err
	}
	prepared.Verification = verification
	return prepared, nil
}

// restoreDDLWindow rebuilds the runtime decoder/query from a durable preparation;
// it reads no current business catalog and advances no source checkpoint.
func (m *miner) restoreDDLWindow(p ddlCatalogProducer, state *ddlSchemaState, groups map[uint64]committedDDL, control *nodictTable) (*ddlPreparedWindow, error) {
	table, _, _ := p.names()
	if state == nil || state.Binding != p.Binding || !slices.Equal(state.Namespaces, p.Schemas) || control == nil || control.owner+"."+control.name != table || len(control.versions) != 1 {
		return nil, errSchema("Oracle prepared decoder requires its fixed control object")
	}
	var object uint64
	for id := range control.versions {
		object = id
	}
	if object == 0 {
		return nil, errSchema("Oracle prepared decoder lacks its control object identity")
	}
	var scopes []string
	for _, schema := range p.Schemas {
		scopes = append(scopes, schema+".DDL_SCOPE")
	}
	history, err := state.history()
	if err != nil {
		return nil, err
	}
	rewrites, err := state.prepareDDLRewrites(p, groups)
	if err != nil {
		return nil, err
	}
	names, objects := map[string]bool{table: true}, map[uint64]bool{object: true}
	for _, epoch := range history.Epochs {
		for _, layout := range epoch.Tables {
			names[layout.Owner+"."+layout.Name] = true
			for id := range layout.Versions {
				if id == object {
					return nil, errSchema("Oracle fixed control object collides with historical business identity")
				}
				objects[id] = true
			}
		}
	}
	var tables []string
	var ids []uint64
	for name := range names {
		tables = append(tables, name)
	}
	for id := range objects {
		ids = append(ids, id)
	}
	sort.Strings(tables)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	query, args, err := contentsQuery(m.cfg.PDB, tables, scopes, false, "", ids)
	if err != nil {
		return nil, err
	}
	return &ddlPreparedWindow{State: state, Groups: groups, Dictionary: &nodictDict{history: history, fixed: map[uint64]*nodictTable{object: control}, values: history.values}, Rewrites: rewrites, Tables: tables, Query: query, Args: args}, nil
}
