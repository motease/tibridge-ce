// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
)

// Dameng tags the original rolled-back DML instead of emitting Oracle's
// inverse DML. Keep marker rollback evidence until COMMIT or full ROLLBACK.
// The open assembler entry pins the restart position: a restart rebuilds this
// evidence from redo, rather than advancing past an uncommitted marker.
type damengAssembler struct {
	*assembler
	rolledBackOrigins map[string]bool
}

func newDamengAssembler(cfg DamengConfig) (*damengAssembler, error) {
	tables := append([]string(nil), cfg.Tables...)
	if cfg.OriginTable == "" {
		if len(cfg.OriginSites) != 0 {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Dameng authorized origins require an origin table")
		}
	} else {
		if _, err := oraclebidir.Table(cfg.OriginTable); err != nil {
			return nil, err
		}
		if len(cfg.OriginSites) == 0 || cfg.MaxTxnRows <= 0 || len(cfg.Views) != 0 {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Dameng origin capture requires explicit authorized sites, bounded whole transactions and ordinary tables")
		}
		origin := Config{OriginTable: cfg.OriginTable, OriginSites: cfg.OriginSites}
		if err := origin.validateOrigin(); err != nil {
			return nil, err
		}
		for _, name := range tables {
			if strings.EqualFold(name, cfg.OriginTable) {
				return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Dameng origin ledger cannot be a business table")
			}
		}
		for _, table := range cfg.Snapshot {
			if strings.EqualFold(table.Name, cfg.OriginTable) || table.Query != "" {
				return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Dameng origin capture requires ordinary business table snapshots without the origin ledger")
			}
		}
		tables = append(tables, cfg.OriginTable)
	}
	a := newAssembler(tables, cfg.Views, "", cfg.MaxTxnRows)
	a.originTable, a.originSites = cfg.OriginTable, append([]string(nil), cfg.OriginSites...)
	return &damengAssembler{assembler: a, rolledBackOrigins: map[string]bool{}}, nil
}

func (a *damengAssembler) add(r minedRow) ([]*externalsource.Txn, error) {
	if a.originTable != "" && r.Rollback && (r.Op == opInsert || r.Op == opUpdate || r.Op == opDelete) && strings.EqualFold(r.Owner+"."+r.Table, a.originTable) {
		a.rolledBackOrigins[r.XID] = true
		a.txn(r.XID, r.SCN) // retain the safety point even if this was the only row
	}
	if r.Op == opRollback && r.Rollback {
		delete(a.rolledBackOrigins, r.XID)
	}
	if r.Op == opCommit && a.rolledBackOrigins[r.XID] {
		return nil, errUnsupported("Dameng origin marker was rolled back but its transaction committed")
	}
	if !keepDamengRow(r) {
		return nil, nil
	}
	return a.assembler.add(r)
}
