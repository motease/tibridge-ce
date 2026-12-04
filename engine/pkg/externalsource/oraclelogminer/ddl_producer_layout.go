// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"database/sql"
	"encoding/json"
	"reflect"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

type ddlControlColumn struct {
	ID, Segment, Internal, Precision, Scale, Bytes, Characters int
	Name, Type, CharUsed, Nullable, Hidden, Virtual            string
	Default                                                    sql.NullString
}

type ddlControlConstraint struct {
	Name, Kind, Status, Validated, Deferrable, Deferred, IndexOwner, IndexName, Column string
	Position                                                                           int
	Condition                                                                          sql.NullString
}

func (p ddlCatalogProducer) readControlLayout(ctx context.Context, conn *sql.Conn, name string, event bool, charset string) (string, ddlProducerObject, error) {
	var empty ddlProducerObject
	short := strings.Split(name, ".")[1]
	var partitioned, temporary, iot, nested, movement, logging string
	err := conn.QueryRowContext(ctx, "SELECT PARTITIONED,TEMPORARY,NVL(IOT_TYPE,'-'),NESTED,ROW_MOVEMENT,LOGGING FROM DBA_TABLES WHERE OWNER=:1 AND TABLE_NAME=:2", p.Owner, short).Scan(&partitioned, &temporary, &iot, &nested, &movement, &logging)
	if err != nil {
		return "", empty, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL control table attributes")
	}
	if partitioned != "NO" || temporary != "N" || iot != "-" || nested != "NO" || movement != "DISABLED" || logging != "YES" {
		return "", empty, errSchema("Oracle DDL control table has unsupported physical attributes")
	}
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_ID,SEGMENT_COLUMN_ID,INTERNAL_COLUMN_ID,COLUMN_NAME,DATA_TYPE,
 NVL(DATA_PRECISION,-1),NVL(DATA_SCALE,-1),DATA_LENGTH,NVL(CHAR_LENGTH,0),NVL(CHAR_USED,'-'),NULLABLE,HIDDEN_COLUMN,VIRTUAL_COLUMN,DATA_DEFAULT
 FROM DBA_TAB_COLS WHERE OWNER=:1 AND TABLE_NAME=:2 ORDER BY INTERNAL_COLUMN_ID`, p.Owner, short)
	if err != nil {
		return "", empty, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL control columns")
	}
	var columns []ddlControlColumn
	for rows.Next() {
		var c ddlControlColumn
		if err := rows.Scan(&c.ID, &c.Segment, &c.Internal, &c.Name, &c.Type, &c.Precision, &c.Scale, &c.Bytes, &c.Characters, &c.CharUsed, &c.Nullable, &c.Hidden, &c.Virtual, &c.Default); err != nil {
			rows.Close()
			return "", empty, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode Oracle DDL control column")
		}
		if len(columns) >= 4 {
			rows.Close()
			return "", empty, errSchema("Oracle DDL control table has extra columns")
		}
		columns = append(columns, c)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return "", empty, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL control columns")
	}
	expected := []ddlControlColumn{{ID: 1, Segment: 1, Internal: 1, Name: "ID", Type: "NUMBER", Precision: 1, Scale: 0, Bytes: 22, CharUsed: "-", Nullable: "N", Hidden: "NO", Virtual: "NO"}}
	key := []string{"ID"}
	if event {
		width := 4
		if charset == "ZHS16GBK" {
			width = 2
		}
		expected = []ddlControlColumn{
			{ID: 1, Segment: 1, Internal: 1, Name: "EVENT_ID", Type: "NUMBER", Precision: 20, Scale: 0, Bytes: 22, CharUsed: "-", Nullable: "N", Hidden: "NO", Virtual: "NO"},
			{ID: 2, Segment: 2, Internal: 2, Name: "ENTRY_NO", Type: "NUMBER", Precision: 10, Scale: 0, Bytes: 22, CharUsed: "-", Nullable: "N", Hidden: "NO", Virtual: "NO"},
			{ID: 3, Segment: 3, Internal: 3, Name: "KIND", Type: "VARCHAR2", Precision: -1, Scale: -1, Bytes: 16 * width, Characters: 16, CharUsed: "C", Nullable: "N", Hidden: "NO", Virtual: "NO"},
			{ID: 4, Segment: 4, Internal: 4, Name: "PAYLOAD", Type: "VARCHAR2", Precision: -1, Scale: -1, Bytes: 4000, Characters: 4000, CharUsed: "B", Nullable: "N", Hidden: "NO", Virtual: "NO"},
		}
		key = []string{"EVENT_ID", "ENTRY_NO"}
	}
	if !reflect.DeepEqual(expected, columns) {
		return "", empty, errSchema("Oracle DDL control column layout changed")
	}
	var triggers int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM DBA_TRIGGERS WHERE TABLE_OWNER=:1 AND TABLE_NAME=:2", p.Owner, short).Scan(&triggers); err != nil {
		return "", empty, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL control table triggers")
	}
	if triggers != 0 {
		return "", empty, errSchema("Oracle DDL control table has an extra trigger")
	}
	rows, err = conn.QueryContext(ctx, `SELECT C.CONSTRAINT_NAME,C.CONSTRAINT_TYPE,C.STATUS,C.VALIDATED,C.DEFERRABLE,C.DEFERRED,
 NVL(C.INDEX_OWNER,'-'),NVL(C.INDEX_NAME,'-'),NVL(K.COLUMN_NAME,'-'),NVL(K.POSITION,0),C.SEARCH_CONDITION
 FROM DBA_CONSTRAINTS C LEFT JOIN DBA_CONS_COLUMNS K ON K.OWNER=C.OWNER AND K.CONSTRAINT_NAME=C.CONSTRAINT_NAME
 WHERE C.OWNER=:1 AND C.TABLE_NAME=:2 ORDER BY C.CONSTRAINT_NAME,K.POSITION`, p.Owner, short)
	if err != nil {
		return "", empty, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL control constraints")
	}
	var constraints []ddlControlConstraint
	var pk []string
	pkName, indexName := "", ""
	allowed := map[string]bool{}
	for _, c := range columns {
		allowed[c.Name] = true
	}
	for rows.Next() {
		var c ddlControlConstraint
		if err := rows.Scan(&c.Name, &c.Kind, &c.Status, &c.Validated, &c.Deferrable, &c.Deferred, &c.IndexOwner, &c.IndexName, &c.Column, &c.Position, &c.Condition); err != nil {
			rows.Close()
			return "", empty, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode Oracle DDL control constraint")
		}
		if len(constraints) >= 16 || c.Status != "ENABLED" || c.Validated != "VALIDATED" || c.Deferrable != "NOT DEFERRABLE" || c.Deferred != "IMMEDIATE" {
			rows.Close()
			return "", empty, errSchema("Oracle DDL control constraint attributes changed")
		}
		if c.Kind == "P" {
			if pkName != "" && pkName != c.Name || c.IndexOwner != p.Owner || c.IndexName == "-" || c.Position != len(pk)+1 || c.Condition.Valid {
				rows.Close()
				return "", empty, errSchema("Oracle DDL control primary key changed")
			}
			pkName, indexName = c.Name, c.IndexName
			pk = append(pk, c.Column)
		} else {
			match := oracleDDLNotNull.FindStringSubmatch(strings.TrimSpace(c.Condition.String))
			if c.Kind != "C" || len(match) != 2 || !allowed[match[1]] || c.IndexOwner != "-" || c.IndexName != "-" {
				rows.Close()
				return "", empty, errSchema("Oracle DDL control table has an unexpected constraint")
			}
		}
		constraints = append(constraints, c)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return "", empty, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL control constraints")
	}
	if !reflect.DeepEqual(pk, key) {
		return "", empty, errSchema("Oracle DDL control primary key columns changed")
	}
	var indexes int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM DBA_INDEXES WHERE TABLE_OWNER=:1 AND TABLE_NAME=:2", p.Owner, short).Scan(&indexes); err != nil {
		return "", empty, errors.WrapError(errors.ErrExternalSourceFeed, err, "count Oracle DDL control indexes")
	}
	var validIndex int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM DBA_INDEXES WHERE OWNER=:1 AND INDEX_NAME=:2 AND TABLE_OWNER=:3 AND TABLE_NAME=:4 AND INDEX_TYPE='NORMAL' AND UNIQUENESS='UNIQUE' AND STATUS='VALID' AND PARTITIONED='NO'", p.Owner, indexName, p.Owner, short).Scan(&validIndex); err != nil {
		return "", empty, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL control primary index")
	}
	if indexes != 1 || validIndex != 1 {
		return "", empty, errSchema("Oracle DDL control indexes changed")
	}
	index, err := p.readIdentityObject(ctx, conn, p.Owner+"."+indexName, "INDEX")
	if err != nil {
		return "", empty, err
	}
	var supplemental int
	if event {
		if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM DBA_LOG_GROUPS WHERE OWNER=:1 AND TABLE_NAME=:2 AND LOG_GROUP_TYPE='ALL COLUMN LOGGING'", p.Owner, short).Scan(&supplemental); err != nil {
			return "", empty, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL complete supplemental logging")
		}
		if supplemental != 1 {
			return "", empty, errSchema("Oracle DDL control table lost complete supplemental logging")
		}
	}
	if !event {
		var count, total int
		if err := conn.QueryRowContext(ctx, "SELECT COUNT(*),NVL(SUM(ID),0) FROM "+name).Scan(&count, &total); err != nil {
			return "", empty, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL gate row")
		}
		if count != 1 || total != 1 {
			return "", empty, errSchema("Oracle DDL gate must contain exactly its original row")
		}
	}
	data, err := json.Marshal(struct {
		Columns      []ddlControlColumn
		Constraints  []ddlControlConstraint
		Supplemental int
	}{columns, constraints, supplemental})
	if err != nil {
		return "", empty, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle DDL control layout")
	}
	return string(data), index, nil
}
