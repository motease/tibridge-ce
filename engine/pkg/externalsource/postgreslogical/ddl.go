// Copyright 2026 TenSafe, Inc.
// Licensed under Apache License, Version 2.0.

package postgreslogical

import (
	"bytes"
	"context"
	"reflect"
	"strings"

	"github.com/jackc/pglogrepl"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// DDLPlan is prepared from immutable WAL messages before any publication.
// Tables and Relations describe the decoder AFTER this committed transaction.
// Apply publishes the common schema barrier and its source checkpoint. It must
// synchronously persist both, and must not publish any following transaction.
// Preparing or rejecting a plan must have no publication side effects.
type DDLPlan struct {
	Tables    []Table
	Relations map[uint32][]Column
	Apply     func(context.Context) error
}

func (cfg Config) validateDDL() error {
	if cfg.DDLPrefix == "" && cfg.PrepareDDL == nil && cfg.VerifyDDL == nil {
		return nil
	}
	if cfg.DDLPrefix == "" || strings.ContainsRune(cfg.DDLPrefix, 0) || len(cfg.DDLPrefix) > 128 || cfg.PrepareDDL == nil || cfg.VerifyDDL == nil || cfg.CommonRelations == nil || cfg.MaxTxnRows <= 0 || cfg.MaxTxnBytes <= 0 {
		return errUnsupported("ordered PostgreSQL DDL requires a bound message prefix, planner, producer verifier and bounded common decoder")
	}
	if len(cfg.Views) != 0 || len(cfg.Files) != 0 || len(cfg.RowKeyTables) != 0 || len(cfg.LargeObjects) != 0 {
		return errUnsupported("ordered PostgreSQL DDL requires ordinary complete-image tables without view, file, row-key or large-object recovery")
	}
	return nil
}

func (a *assembler) logicalDDL(m *pglogrepl.LogicalDecodingMessage) error {
	if a.ddlPrefix == "" || m.Prefix != a.ddlPrefix {
		return nil
	}
	if !m.Transactional || a.txn == nil {
		return errUnsupported("PostgreSQL DDL messages must be transactional and inside their WAL transaction")
	}
	// Transactions are decoded in commit order. A message may precede the
	// previous commit when its own transaction wrote earlier but committed
	// later. The commit check, not the message LSN, enforces that boundary.
	if m.LSN == 0 || m.LSN > a.txn.finalLSN || m.LSN < a.txn.ddlLSN {
		return errUnsupported("PostgreSQL DDL message is outside its ordered WAL transaction")
	}
	if len(a.txn.rows) != 0 {
		return errUnsupported("PostgreSQL DDL and captured DML in one transaction require mixed-transaction replay")
	}
	size := int64(len(m.Content)) + 64
	if len(m.Content) == 0 || a.maxRows <= 0 || a.maxBytes <= 0 || len(a.txn.ddl) >= a.maxRows || size > a.maxBytes-a.txn.bytes {
		return errUnsupported("PostgreSQL DDL transaction exceeds message/byte budget or has an empty event; nothing published")
	}
	a.txn.bytes += size
	a.txn.ddlLSN = m.LSN
	a.txn.ddl = append(a.txn.ddl, bytes.Clone(m.Content))
	return nil
}

// copyDDLRelations freezes a planned decoder before Apply can have side effects.
func copyDDLRelations(plan *DDLPlan) ([]Table, map[uint32][]Column, error) {
	if plan == nil || plan.Apply == nil || len(plan.Tables) == 0 || len(plan.Relations) != len(plan.Tables) {
		return nil, nil, errUnsupported("PostgreSQL DDL plan must retain exact complete relation layouts, including the origin ledger")
	}
	tables := append([]Table(nil), plan.Tables...)
	relations := make(map[uint32][]Column, len(tables))
	names := make(map[string]bool, len(tables))
	for _, table := range tables {
		columns := plan.Relations[table.OID]
		if table.OID == 0 || table.Schema == "" || table.Name == "" || names[table.String()] || relations[table.OID] != nil || len(columns) == 0 {
			return nil, nil, errUnsupported("PostgreSQL DDL plan contains duplicate or incomplete table identities")
		}
		seen := make(map[string]bool, len(columns))
		for _, c := range columns {
			if c.Name == "" || c.OID == 0 || seen[c.Name] || c.LargeObject {
				return nil, nil, errUnsupported("PostgreSQL DDL plan contains duplicate or unsupported columns")
			}
			seen[c.Name] = true
		}
		names[table.String()] = true
		relations[table.OID] = append([]Column(nil), columns...)
	}
	return tables, relations, nil
}

func (a *assembler) applyDDL(ctx context.Context, cfg Config, txn *externalsource.Txn, durable persisted) error {
	if len(a.pendingDDL) == 0 || cfg.PrepareDDL == nil || txn == nil || len(txn.Rows) != 0 || txn.Snapshot || txn.CommitSeq != uint64(a.lastEnd) || txn.Position != lsnPosition(a.lastEnd) {
		return errUnsupported("PostgreSQL DDL publication requires its complete committed WAL transaction")
	}
	events := make([][]byte, len(a.pendingDDL))
	for i, event := range a.pendingDDL {
		events[i] = bytes.Clone(event)
	}
	nativeSeq, nativePosition, nativeXID, nativeCommit := txn.CommitSeq, txn.Position, txn.SourceXID, txn.SourceCommitID
	plan, err := cfg.PrepareDDL(ctx, txn, events)
	if err != nil {
		return err
	}
	if txn.CommitSeq != nativeSeq || txn.Position != nativePosition || txn.SourceXID != nativeXID || txn.SourceCommitID != nativeCommit {
		return errUnsupported("PostgreSQL DDL planner changed the original source transaction identity")
	}
	tables, relations, err := copyDDLRelations(plan)
	if err != nil {
		return err
	}
	if err := plan.Apply(ctx); err != nil {
		return err
	}
	cp := durable.Persisted()
	if cp.CommitSeq != nativeSeq || cp.Position != nativePosition {
		return errUnsupported("PostgreSQL DDL publisher did not confirm the exact durable WAL checkpoint")
	}
	// pgoutput may omit another Relation message for an unchanged table.
	// Retain only cache entries whose native identity and complete pinned wire
	// layout remain identical; changed/dropped tables must receive a new one.
	next := newAssembler(a.database, tables, a.baseTypes, a.lastEnd)
	for oid, table := range next.tracked {
		if old := a.relations[oid]; old != nil && old.tracked && a.tracked[oid] == table && reflect.DeepEqual(a.expected[oid], relations[oid]) {
			next.relations[oid] = old
		}
	}
	a.tracked, a.names, a.relations = next.tracked, next.names, next.relations
	a.expected = relations
	a.pendingDDL = nil
	return nil
}
