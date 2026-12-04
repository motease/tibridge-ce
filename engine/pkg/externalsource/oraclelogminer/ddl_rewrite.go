// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"sort"

	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
)

// A rewrite is reconstructed from a closed native DDL batch and its durable
// before/after catalogs. It never authorizes skipping arbitrary same-XID DML.
type ddlRewrite struct {
	xid           string
	thread        uint64
	first, commit uint64
	operation     txnfile.SchemaOperation
	tables        []*nodictTable
}

func (s *ddlSchemaState) prepareDDLRewrites(p ddlCatalogProducer, groups map[uint64]committedDDL) ([]ddlRewrite, error) {
	return s.prepareDDLRewritesFrom(p, groups, 0)
}

// The complete original preparation must already be validated. A DDL whose
// commit precedes the mining interval cannot rewrite any row in that interval.
// Keep commits at the boundary: their pre-commit row changes may still be mined.
func (s *ddlSchemaState) prepareDDLRewritesFrom(p ddlCatalogProducer, groups map[uint64]committedDDL, from uint64) ([]ddlRewrite, error) {
	var out []ddlRewrite
	cache := newDDLXMLCache()
	for seq, group := range groups {
		if group.SCN < from {
			continue
		}
		_, _, ops, err := s.replayPlanWithCache(p, seq, group, cache)
		if err != nil {
			return nil, err
		}
		proof := ddlRewrite{xid: group.XID, thread: group.Thread, commit: group.SCN, first: group.SCN}
		for _, row := range group.CatalogRows {
			if row.SCN < proof.first {
				proof.first = row.SCN
			}
		}
		if len(ops) == 1 {
			proof.operation = ops[0]
		}
		// replayPlan validated this exact epoch. Epochs are ordered by native
		// commit SCN; do not scan the full history for every retained group.
		at := sort.Search(len(s.Epochs), func(i int) bool { return s.Epochs[i].SCN >= group.SCN })
		event, err := s.eventWithCache(s.Epochs[at], cache)
		if err != nil {
			return nil, err
		}
		proof.tables = event.Tables
		out = append(out, proof)
	}
	return out, nil
}

// foldDDLRewrite accepts only a physical NULL-to-default update of the column
// introduced by this ADD. Other changes in a DDL transaction need mixed replay.
func (a *assembler) foldDDLRewrite(r minedRow) (bool, error) {
	if r.Op != opInsert && r.Op != opUpdate && r.Op != opDelete {
		return false, nil
	}
	if a.nodict == nil || a.nodict.fixed[r.DataObj] != nil {
		return false, nil
	}
	for _, proof := range a.ddlRewrites {
		if r.XID != proof.xid || r.Thread != proof.thread || r.SCN < proof.first || r.SCN >= proof.commit {
			continue
		}
		reject := func() (bool, error) {
			return false, errUnsupported("Oracle DDL transaction contains a row change not represented by its schema operation")
		}
		op := proof.operation
		if r.Op != opUpdate || r.Rollback || !physicalRowID(r.RowID) || op.Kind != "add-column" || op.Definition == nil || !op.Definition.Nullable || op.Definition.Default == nil {
			return reject()
		}
		var table *nodictTable
		for _, candidate := range proof.tables {
			if candidate.owner+"."+candidate.name == op.Table {
				if version, ok := candidate.versions[r.DataObj]; ok && version == r.DataObjV {
					table = candidate
				}
			}
		}
		if table == nil {
			return reject()
		}
		// Use the attested after layout, since Oracle writes the new object version
		// before the native DDL commit makes that layout effective for ordinary DML.
		translated, err := a.nodict.rewrite(table, r.Redo)
		if err != nil {
			return false, err
		}
		statement, err := parseRedo(translated)
		if err != nil {
			return false, err
		}
		if statement.table != op.Table || len(statement.set) != 1 || len(statement.lobs) != 0 {
			return reject()
		}
		value := statement.set[0]
		if value.Name != op.Column || value.Null || value.Raw || value.Value != *op.Definition.Default {
			return reject()
		}
		nullBefore := false
		for _, value := range statement.where {
			if value.Name == op.Column && value.Null {
				nullBefore = true
			}
		}
		if !nullBefore {
			return reject()
		}
		return true, nil
	}
	return false, nil
}
