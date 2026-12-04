// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

const ddlEColIdentitySQL = `SELECT O.OBJECT_ID,O.DATA_OBJECT_ID,NVL(X.SPARE2,0)
 FROM DBA_OBJECTS O JOIN SYS.OBJ$ X ON X.OBJ#=O.OBJECT_ID
 WHERE O.OWNER='SYS' AND O.OBJECT_NAME='ECOL$' AND O.OBJECT_TYPE='TABLE'
 AND O.SUBOBJECT_NAME IS NULL AND O.STATUS='VALID' AND O.ORACLE_MAINTAINED='Y'`

// This is an original physical pin, not a name lookup when old redo is mined.
// 11g and tasks capturing SYS retain strict rejection without this capability.
func (p ddlCatalogProducer) readEColIdentity(ctx context.Context, conn *sql.Conn) (*ddlProducerObject, error) {
	if p.Owner == "SYS" || slices.Contains(p.Schemas, "SYS") {
		return nil, nil
	}
	var available int
	if err := conn.QueryRowContext(ctx, ddlAuditCapabilitySQL).Scan(&available); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle extended-column identity capability")
	}
	if available == 0 {
		return nil, nil
	}
	if available != 1 {
		return nil, errSchema("Oracle extended-column identity capability is ambiguous")
	}
	object := &ddlProducerObject{Name: "SYS.ECOL$", Kind: "TABLE"}
	if err := conn.QueryRowContext(ctx, ddlEColIdentitySQL).Scan(&object.ID, &object.DataID, &object.Version); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle extended-column identity")
	}
	return object, nil
}

func (id ddlProducerIdentity) validateECol(p ddlCatalogProducer) error {
	object := id.ECol
	if object == nil {
		return nil
	}
	if p.Owner == "SYS" || slices.Contains(p.Schemas, "SYS") || object.Name != "SYS.ECOL$" || object.Kind != "TABLE" || object.ID == 0 || object.DataID == 0 || object.Version == 0 {
		return errSchema("Oracle extended-column proof has invalid scope or identity")
	}
	for _, control := range id.Objects {
		if object.ID == control.ID || object.DataID == control.DataID {
			return errSchema("Oracle extended-column proof overlaps control identity")
		}
	}
	for _, audit := range id.AuditSegments {
		if object.ID == audit.Object || object.ID == audit.TableObject || object.DataID == audit.DataObject {
			return errSchema("Oracle extended-column proof overlaps audit identity")
		}
	}
	return nil
}

func (id ddlProducerIdentity) isPinnedECol(row minedRow) bool {
	object := id.ECol
	if object == nil || row.Op != opUnsupported || row.XID == "" || row.CSF || row.Mismatch || row.Rollback || row.DataObj != object.ID || row.DataObjD != object.DataID || row.DataObjV != object.Version {
		return false
	}
	owner, table := strings.TrimSpace(row.Owner), strings.TrimSpace(row.Table)
	return (owner == "UNKNOWN" || owner == "SYS") && (table == "ECOL$" || table == "OBJ# "+strconv.FormatUint(object.ID, 10))
}

// ECOL$ is not blanket-excluded: a pinned row must precede one monitored
// RENAME COLUMN in the same complete native transaction. The schema preparation
// still independently requires the producer's same-XID catalog and validates
// the before/after epochs before publication. No business row is skipped here.
type ddlEColTxn struct {
	start, thread, last, ddl uint64
	ecol, rename             bool
}

func (g *ddlProducerWindowGuard) ecolBoundary(row minedRow) error {
	if g.ecolTxns == nil {
		g.ecolTxns = map[string]*ddlEColTxn{}
	}
	txn := g.ecolTxns[row.XID]
	if row.Op == opStart {
		if row.Mismatch || row.Rollback {
			return errSchema("Oracle extended-column transaction has an invalid start")
		}
		if txn != nil && txn.ecol {
			return errSchema("Oracle extended-column transaction restarted before completion")
		}
		if row.XID != "" {
			g.ecolTxns[row.XID] = &ddlEColTxn{start: row.SCN, thread: row.Thread, last: row.SCN}
		}
		return nil
	}
	if txn != nil && txn.ecol {
		if row.Op != opCommit || row.Rollback || row.Thread != txn.thread || txn.ddl == 0 || !txn.rename || row.SCN <= txn.ddl || row.SCN < txn.last {
			return errSchema("Oracle extended-column redo lacks a complete same-transaction column rename")
		}
	}
	delete(g.ecolTxns, row.XID)
	return nil
}

func (g *ddlProducerWindowGuard) ecolDDL(row minedRow) {
	txn := g.ecolTxns[row.XID]
	if txn == nil {
		return
	}
	intent, err := parseOracleDDLIntent(row.Redo, strings.TrimSpace(row.Owner))
	valid := txn.ddl == 0 && row.Thread == txn.thread && row.SCN >= txn.last && row.SCN > txn.start && !row.Rollback && !row.Mismatch && row.DataObj != 0 && row.DataObjV != 0 && slices.Contains(g.producer.Schemas, strings.TrimSpace(row.Owner)) && err == nil && intent.operation.Kind == "rename-column" && intent.operation.Table == strings.TrimSpace(row.Owner)+"."+strings.TrimSpace(row.Table)
	txn.ddl, txn.rename, txn.last = row.SCN, valid, row.SCN
}

func (g *ddlProducerWindowGuard) deferECol(row minedRow) error {
	txn := g.ecolTxns[row.XID]
	if txn == nil || txn.thread != row.Thread || row.SCN <= txn.start || row.SCN < txn.last || txn.ddl != 0 {
		return errSchema("Oracle extended-column redo has no original same-thread transaction start")
	}
	txn.ecol, txn.last = true, row.SCN
	return nil
}
