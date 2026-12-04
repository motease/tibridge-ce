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

// Oracle's unified audit heap/partitions are outside a business producer's
// scope, but may emit UNSUPPORTED rows in dictionary-free mining. Pin their
// physical identities before StartSCN; never classify historical redo using
// only a current table name. Partition SPARE2 is not DATA_OBJV#: redo carries
// the parent table's definition version, so retain and verify both versions.
type ddlAuditSegment struct {
	Object, DataObject, PartitionVersion, TableObject, TableVersion uint64
}

const ddlAuditCapabilitySQL = `SELECT COUNT(*) FROM DBA_TAB_COLUMNS WHERE OWNER='SYS' AND TABLE_NAME='DBA_OBJECTS' AND COLUMN_NAME='ORACLE_MAINTAINED'`

const ddlAuditSegmentsSQL = `SELECT O.OBJECT_ID,O.DATA_OBJECT_ID,NVL(X.SPARE2,0),T.OBJECT_ID,NVL(TX.SPARE2,0)
 FROM DBA_OBJECTS O JOIN SYS.OBJ$ X ON X.OBJ#=O.OBJECT_ID
 JOIN DBA_OBJECTS T ON T.OWNER=O.OWNER AND T.OBJECT_NAME=O.OBJECT_NAME AND T.OBJECT_TYPE='TABLE' AND T.SUBOBJECT_NAME IS NULL
 JOIN SYS.OBJ$ TX ON TX.OBJ#=T.OBJECT_ID
 WHERE O.OWNER='AUDSYS' AND O.OBJECT_NAME='AUD$UNIFIED' AND O.ORACLE_MAINTAINED='Y' AND T.ORACLE_MAINTAINED='Y'
 AND O.STATUS='VALID' AND T.STATUS='VALID' AND O.DATA_OBJECT_ID IS NOT NULL
 AND O.OBJECT_TYPE IN ('TABLE','TABLE PARTITION','TABLE SUBPARTITION') ORDER BY O.OBJECT_ID`

func (p ddlCatalogProducer) readAuditSegments(ctx context.Context, conn *sql.Conn) ([]ddlAuditSegment, error) {
	if p.Owner == "AUDSYS" || slices.Contains(p.Schemas, "AUDSYS") {
		return nil, nil
	}
	var available int
	if err := conn.QueryRowContext(ctx, ddlAuditCapabilitySQL).Scan(&available); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle maintained-object capability")
	}
	if available == 0 { // 11g has no unified auditing or ORACLE_MAINTAINED column.
		return nil, nil
	}
	if available != 1 {
		return nil, errSchema("Oracle maintained-object capability is ambiguous")
	}
	rows, err := conn.QueryContext(ctx, ddlAuditSegmentsSQL)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle unified audit identities")
	}
	defer rows.Close()
	var segments []ddlAuditSegment
	for rows.Next() {
		if len(segments) >= p.MaxRows {
			return nil, errUnsupported("Oracle unified audit identities exceed their budget")
		}
		var segment ddlAuditSegment
		if err := rows.Scan(&segment.Object, &segment.DataObject, &segment.PartitionVersion, &segment.TableObject, &segment.TableVersion); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode Oracle unified audit identity")
		}
		segments = append(segments, segment)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle unified audit identities")
	}
	return segments, nil
}

func (id ddlProducerIdentity) validateAuditSegments(p ddlCatalogProducer) error {
	if len(id.AuditSegments) > p.MaxRows || len(id.AuditSegments) > 0 && (p.Owner == "AUDSYS" || slices.Contains(p.Schemas, "AUDSYS")) {
		return errSchema("Oracle audit identity proof overlaps capture scope or exceeds its budget")
	}
	seenData := map[uint64]bool{}
	var previous, table, version uint64
	for _, segment := range id.AuditSegments {
		if segment.Object <= previous || segment.DataObject == 0 || seenData[segment.DataObject] || segment.TableObject == 0 || segment.TableVersion == 0 || table != 0 && (table != segment.TableObject || version != segment.TableVersion) {
			return errSchema("Oracle audit identity proof is incomplete or inconsistent")
		}
		for _, control := range id.Objects {
			if segment.Object == control.ID || segment.TableObject == control.ID || segment.DataObject == control.DataID {
				return errSchema("Oracle audit identity proof overlaps a producer control object")
			}
		}
		previous, table, version = segment.Object, segment.TableObject, segment.TableVersion
		seenData[segment.DataObject] = true
	}
	return nil
}

func (id ddlProducerIdentity) isPinnedAuditRow(row minedRow) bool {
	if row.Op != opUnsupported || row.XID == "" || row.CSF || row.Mismatch {
		return false
	}
	// Dictionary-free names are UNKNOWN / OBJ# n. Any contradictory supplied
	// name rejects the proof instead of letting a name override native identity.
	owner, table := strings.TrimSpace(row.Owner), strings.TrimSpace(row.Table)
	if owner != "UNKNOWN" && owner != "AUDSYS" || table != "AUD$UNIFIED" && table != "OBJ# "+strconv.FormatUint(row.DataObj, 10) {
		return false
	}
	for _, segment := range id.AuditSegments {
		if row.DataObj == segment.Object && row.DataObjD == segment.DataObject && row.DataObjV == segment.TableVersion {
			return true
		}
	}
	return false
}
