// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// DDLRecord is source redo, not a public schema operation. Recursive index
// records and their CREATE TABLE remain in the same original XID until COMMIT.
type DDLRecord struct {
	SCN, Thread, Object, Version uint64
	XID, Owner, Table, SQL       string
}

type committedDDL struct {
	CatalogBinding string
	CatalogRows    []ddlProducerRow
	XID            string
	SCN, Thread    uint64
	Records        []DDLRecord
}

func validateDDLRecords(records []DDLRecord) (int, error) {
	size := 0
	for i, record := range records {
		if record.SCN == 0 || record.Thread == 0 || record.XID == "" || record.Owner == "" || record.SQL == "" || i > 0 && (record.XID != records[0].XID || record.SCN < records[i-1].SCN) {
			return 0, errUnsupported("invalid Oracle DDL redo transaction identity or order")
		}
		size += len(record.XID) + len(record.Owner) + len(record.Table) + len(record.SQL) + 128
	}
	return size, nil
}

func (a *assembler) captureDDL(r minedRow) error {
	record := DDLRecord{SCN: r.SCN, Thread: r.Thread, Object: r.DataObj, Version: r.DataObjV, XID: r.XID, Owner: strings.ToUpper(strings.TrimSpace(r.Owner)), Table: strings.TrimSpace(r.Table), SQL: r.Redo}
	if r.Rollback {
		return errUnsupported("Oracle DDL undo record cannot be published as a schema change")
	}
	size, err := validateDDLRecords([]DDLRecord{record})
	if err != nil {
		return err
	}
	if a.ddlMaxBytes <= 0 || a.maxRows <= 0 || size > a.ddlMaxBytes {
		return errUnsupported("Oracle DDL redo exceeds transaction budget")
	}
	t := a.txn(r.XID, r.SCN)
	if t.rows.len() != 0 {
		return errUnsupported("Oracle DDL and captured business DML in one transaction require mixed replay")
	}
	if len(t.ddl) >= a.maxRows || size > a.ddlMaxBytes-t.ddlBytes {
		return errUnsupported("Oracle DDL redo exceeds transaction budget")
	}
	if len(t.ddl) > 0 && r.SCN < t.ddl[len(t.ddl)-1].SCN {
		return errUnsupported("Oracle DDL redo moved backwards within a transaction")
	}
	t.ddl = append(t.ddl, record)
	t.ddlBytes += size
	return nil
}

func (a *assembler) commitDDL(r minedRow, t *openTxn, seq uint64) (*externalsource.Txn, error) {
	if seq <= a.covered {
		return nil, nil
	}
	if t.err != nil {
		return nil, t.err
	}
	if t.rows.len() != 0 {
		return nil, errUnsupported("Oracle DDL and captured business DML in one transaction require mixed replay")
	}
	if _, err := validateDDLRecords(t.ddl); err != nil {
		return nil, err
	}
	for _, record := range t.ddl {
		if record.XID != r.XID || record.SCN > r.SCN {
			return nil, errUnsupported("Oracle DDL redo lies outside its original commit")
		}
	}
	if a.committedDDL == nil {
		a.committedDDL = make(map[uint64]committedDDL)
	}
	if _, exists := a.committedDDL[seq]; exists {
		return nil, errUnsupported("duplicate unacknowledged Oracle DDL commit")
	}
	group := committedDDL{XID: r.XID, SCN: r.SCN, Thread: r.Thread, Records: append([]DDLRecord(nil), t.ddl...)}
	if a.ddlProducer != nil {
		if len(t.ddlCatalogRows) == 0 {
			// TRUNCATE can commit before its BEFORE-DDL catalog transaction.
			// Reject its native intent without joining different original XIDs.
			for _, record := range t.ddl {
				tokens, err := oracleDDLTokens(record.SQL)
				if err == nil && len(tokens) >= 2 &&
					!tokens[0].literal && !tokens[0].quoted && tokens[0].text == "TRUNCATE" &&
					!tokens[1].literal && !tokens[1].quoted && tokens[1].text == "TABLE" {
					return nil, errSchema("unsupported Oracle ordered DDL intent: TRUNCATE TABLE")
				}
			}
			return nil, errUnsupported("Oracle DDL commit lacks its transactional catalog")
		}
		if _, err := producerEvents(t.ddlCatalogRows, a.ddlProducer.Binding, a.ddlProducer.MaxBytes, a.ddlProducer.MaxRows); err != nil {
			return nil, err
		}
		group.CatalogBinding = a.ddlProducer.Binding
		group.CatalogRows = append([]ddlProducerRow(nil), t.ddlCatalogRows...)
	}
	a.committedDDL[seq] = group
	return &externalsource.Txn{CommitSeq: seq, Position: restartPosition(a.restartSCN(r.SCN)), SourceCommitID: fmt.Sprint(r.SCN), CommitTime: r.Timestamp, ID: fmt.Sprintf("%d:%d:%s", r.SCN, r.Thread, r.XID)}, nil
}

// validateCommittedDDL binds the native payload to the ordinary transaction
// envelope. An orphaned batch or a boundary past its commit must never replay.
func validateCommittedDDL(seq uint64, group committedDDL, txn *externalsource.Txn, minedSCN uint64) error {
	if len(group.Records) == 0 || group.XID == "" || group.SCN == 0 || group.Thread == 0 || group.SCN > minedSCN || seq>>16 != group.SCN || seq&maxOrdinal == maxOrdinal {
		return errUnsupported("invalid Oracle DDL outbox commit boundary")
	}
	if _, err := validateDDLRecords(group.Records); err != nil {
		return err
	}
	for _, record := range group.Records {
		if record.XID != group.XID || record.SCN > group.SCN {
			return errUnsupported("Oracle DDL outbox record lies outside its commit")
		}
	}
	if len(group.CatalogRows) > 0 {
		for _, row := range group.CatalogRows {
			if row.SCN > group.SCN || row.UndoneAt > group.SCN {
				return errUnsupported("Oracle DDL catalog redo lies outside its commit")
			}
		}
		if _, err := producerEvents(group.CatalogRows, group.CatalogBinding, 64<<20, 100000); err != nil {
			return err
		}
	} else if group.CatalogBinding != "" {
		return errUnsupported("Oracle DDL outbox lacks catalog rows")
	}
	if txn == nil || txn.CommitSeq != seq || txn.SourceCommitID != fmt.Sprint(group.SCN) || txn.ID != fmt.Sprintf("%d:%d:%s", group.SCN, group.Thread, group.XID) || len(txn.Rows) != 0 {
		return errUnsupported("Oracle DDL outbox lacks its original transaction envelope")
	}
	return nil
}
