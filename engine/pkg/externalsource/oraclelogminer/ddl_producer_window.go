// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"fmt"
	"strings"
)

// This pass covers the original pin through the proposed fence, independently
// of business-schema filtering. It acknowledges nothing. Current metadata must
// also be verified before using its result; neither check replaces the other.
func (m *miner) verifyDDLProducerWindow(ctx context.Context, p ddlCatalogProducer, id ddlProducerIdentity, from, through uint64) (*ddlProducerVerifiedRange, error) {
	query, args, err := ddlProducerWindowQuery(p, id, m.cfg.PDB)
	if err != nil {
		return nil, err
	}
	if !m.cfg.NoDictionary || from < id.StartSCN || through < from {
		return nil, errSchema("Oracle producer redo window requires its original boundary and native decoder")
	}
	digest, err := ddlProducerIdentityDigest(id)
	if err != nil {
		return nil, err
	}
	guard := ddlProducerWindowGuard{producer: p, identity: id, fromSCN: from, through: through}
	if through > from {
		if err := m.mine(ctx, m.conn, from+1, through, query, args, nil, guard.add); err != nil {
			return nil, err
		}
	}
	if err := guard.finish(); err != nil {
		return nil, err
	}
	return &ddlProducerVerifiedRange{identityDigest: digest, fromSCN: from, throughSCN: through}, nil
}

func ddlProducerWindowQuery(p ddlCatalogProducer, id ddlProducerIdentity, pdb string) (string, []any, error) {
	if err := id.validate(p); err != nil {
		return "", nil, err
	}
	// Fetch every DDL, including ownerless privilege/database changes. Fetch
	// unsupported/missing records too: an undecodable gap cannot prove absence
	// of control changes. Gate DML must not be hidden by dictionary/name changes.
	query := fmt.Sprintf(`SELECT SCN,THREAD#,OPERATION_CODE,RAWTOHEX(XID),NVL(SEG_OWNER,' '),NVL(TABLE_NAME,' '),
 CSF,NVL(SQL_REDO,' '),TO_CHAR(TIMESTAMP,'YYYY-MM-DD HH24:MI:SS'),ROLLBACK,NVL(ROW_ID,' '),
 CASE WHEN STATUS=2 AND INFO='Dictionary Mismatch' THEN 1 ELSE 0 END,NVL(DATA_OBJ#,0),NVL(DATA_OBJV#,0),NVL(DATA_OBJD#,0)
 FROM V$LOGMNR_CONTENTS
 WHERE (OPERATION_CODE IN (5,255) OR OPERATION='MISSING_SCN' OR DATA_OBJ#=%d)`, id.Objects[0].ID)
	if id.ECol != nil {
		query = strings.TrimSuffix(query, ")") + " OR OPERATION_CODE IN (6,7,36))"
	}
	var args []any
	if pdb != "" {
		query += " AND SRC_CON_NAME=:1"
		args = append(args, strings.ToUpper(pdb))
	}
	return query, args, nil
}

type ddlProducerWindowGuard struct {
	producer         ddlCatalogProducer
	identity         ddlProducerIdentity
	fromSCN, through uint64
	bytes, rows      int
	pending          *minedRow
	ecolTxns         map[string]*ddlEColTxn
}

func (g *ddlProducerWindowGuard) add(row minedRow) error {
	if row.SCN <= g.fromSCN || row.SCN > g.through || row.Thread == 0 {
		return errSchema("Oracle producer redo escaped its original verification window")
	}
	size := len(row.Redo) + len(row.XID) + len(row.Owner) + len(row.Table) + len(row.RowID) + 128
	if size > g.producer.MaxBytes-g.bytes || g.rows >= g.producer.MaxRows {
		return errUnsupported("Oracle producer verification exceeds its aggregate redo budget")
	}
	g.bytes += size
	g.rows++
	if g.pending != nil {
		old := g.pending
		if row.SCN != old.SCN || row.Thread != old.Thread || row.Op != old.Op || row.XID != old.XID || row.Owner != old.Owner || row.Table != old.Table || row.DataObj != old.DataObj || row.DataObjV != old.DataObjV || row.DataObjD != old.DataObjD || row.RowID != old.RowID || row.Mismatch != old.Mismatch || row.Rollback != old.Rollback {
			return errSchema("Oracle producer redo continuation is interrupted")
		}
		old.Redo += row.Redo
		old.CSF = row.CSF
		row = *old
		g.pending = nil
	}
	if row.CSF {
		copy := row
		g.pending = &copy
		return nil
	}
	if g.identity.ECol != nil && (row.Op == opStart || row.Op == opCommit || row.Op == opRollback) {
		return g.ecolBoundary(row)
	}
	if row.Op == opDDL {
		owner := strings.TrimSpace(row.Owner)
		if owner == g.producer.Owner {
			return errSchema("Oracle producer window contains control-owner DDL")
		}
		if owner == "" {
			return errSchema("Oracle producer window contains DDL without a verifiable owner")
		}
		if object := g.identity.ECol; object != nil && (row.DataObj == object.ID || owner == "SYS") {
			return errSchema("Oracle producer window contains DDL changing its extended-column proof")
		}
		for _, object := range g.identity.Objects {
			if row.DataObj == object.ID {
				return errSchema("Oracle producer window contains control-object DDL")
			}
		}
		if len(g.identity.AuditSegments) > 0 && owner == "AUDSYS" {
			return errSchema("Oracle producer window contains DDL changing its audit identity proof")
		}
		for _, segment := range g.identity.AuditSegments {
			if row.DataObj == segment.Object || row.DataObj == segment.TableObject {
				return errSchema("Oracle producer window contains DDL changing its audit identity proof")
			}
		}
		words := strings.Fields(strings.ToUpper(row.Redo))
		if len(words) == 0 {
			return errSchema("Oracle producer window contains empty DDL")
		}
		if words[0] == "GRANT" || words[0] == "REVOKE" || (words[0] == "ALTER" && len(words) > 1 && (words[1] == "DATABASE" || words[1] == "SYSTEM" || words[1] == "USER")) || words[0] == "DROP" && len(words) > 1 && words[1] == "USER" {
			return errSchema("Oracle producer window contains a database or privilege change")
		}
		g.ecolDDL(row)
		return nil
	}
	if row.DataObj == g.identity.Objects[0].ID && (row.Op == opInternal || row.Op == opSelectUpdate) {
		return nil
	}
	if g.identity.isPinnedECol(row) {
		return g.deferECol(row)
	}
	if g.identity.isPinnedAuditRow(row) {
		return nil
	}
	return errSchema(fmt.Sprintf("Oracle producer window contains a gate mutation or undecodable native record: SCN=%d operation=%d object=%d gate=%d", row.SCN, row.Op, row.DataObj, g.identity.Objects[0].ID))
}

func (g *ddlProducerWindowGuard) finish() error {
	for _, txn := range g.ecolTxns {
		if txn.ecol {
			return errSchema("Oracle extended-column transaction crosses the verification fence")
		}
	}
	if g.pending != nil {
		return errSchema("Oracle producer verification has an incomplete redo continuation")
	}
	return nil
}
