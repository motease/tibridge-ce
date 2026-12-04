// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License").

package oraclelogminer

import (
	"context"
	"database/sql"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

// XMLCapability describes a live storage proof, never a cached permission to
// skip capture checks. This implementation supports non-schema CLOB XML columns
// with the online dictionary, or ROWID notifications without a dictionary on
// primary and physical standby databases. Other storage needs different proofs.
type XMLCapability struct {
	Supported      bool   `json:"supported"`
	Reason         string `json:"reason"`
	Version        string `json:"version"`
	Compatible     string `json:"compatible"`
	Storage        string `json:"storage"`
	Role           string `json:"role"`
	Dictionary     string `json:"dictionary,omitempty"`
	ObjectIdentity bool   `json:"object_identity,omitempty"`
}

type xmlQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func ProbeXMLColumn(ctx context.Context, db xmlQueryer, table, column string) (XMLCapability, error) {
	return ProbeXMLColumnForCapture(ctx, db, table, column, false)
}

// ProbeXMLColumnForCapture also proves the object identity used by the
// dictionaryless decoder. It never treats query errors as unsupported storage.
func ProbeXMLColumnForCapture(ctx context.Context, db xmlQueryer, table, column string, noDictionary bool) (XMLCapability, error) {
	var proof XMLCapability
	proof.Dictionary = "online"
	if noDictionary {
		proof.Dictionary = "none"
	}
	if err := db.QueryRowContext(ctx, "SELECT VERSION FROM PRODUCT_COMPONENT_VERSION WHERE PRODUCT LIKE 'Oracle%'").Scan(&proof.Version); err != nil {
		return proof, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "probe XML Oracle version")
	}
	if err := db.QueryRowContext(ctx, "SELECT VALUE FROM V$PARAMETER WHERE NAME = 'compatible'").Scan(&proof.Compatible); err != nil {
		return proof, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "probe XML COMPATIBLE")
	}
	if err := db.QueryRowContext(ctx, "SELECT DATABASE_ROLE FROM V$DATABASE").Scan(&proof.Role); err != nil {
		return proof, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "probe XML database role")
	}
	owner, name, err := SplitTable(table)
	if err != nil {
		return proof, err
	}
	var schema sql.NullString
	if err := db.QueryRowContext(ctx, "SELECT STORAGE_TYPE, XMLSCHEMA FROM ALL_XML_TAB_COLS WHERE OWNER = :1 AND TABLE_NAME = :2 AND COLUMN_NAME = :3", owner, name, column).Scan(&proof.Storage, &schema); err != nil {
		return proof, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "probe XML storage for "+table+"."+column)
	}
	proof.Reason = xmlCaptureCapabilityReason(proof.Version, proof.Compatible, proof.Role, proof.Storage, schema.Valid && schema.String != "", noDictionary)
	if proof.Reason == "" && noDictionary {
		var objects int
		err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_OBJECTS o JOIN SYS.OBJ$ x ON x.OBJ# = o.OBJECT_ID
 WHERE o.OWNER = :1 AND o.OBJECT_NAME = :2 AND o.OBJECT_TYPE = 'TABLE' AND o.STATUS = 'VALID'`, owner, name).Scan(&objects)
		if err != nil {
			return proof, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "prove XML dictionaryless object identity")
		}
		proof.ObjectIdentity = objects == 1
		if !proof.ObjectIdentity {
			proof.Reason = "XML dictionaryless capture requires one valid base table and readable SYS.OBJ$ identity"
		}
	}
	proof.Supported = proof.Reason == ""
	if proof.Supported {
		proof.Reason = "XML CLOB commit notification and bounded full-text reread"
		if noDictionary {
			proof.Reason = "XML CLOB dictionaryless transaction notification and commit row reread"
		}
	}
	return proof, nil
}

func xmlCaptureCapabilityReason(version, compatible, role, storage string, schema, noDictionary bool) string {
	role = strings.ToUpper(strings.TrimSpace(role))
	major := func(v string) int { n, _ := strconv.Atoi(strings.SplitN(v, ".", 2)[0]); return n }
	switch {
	case major(version) < 11 || major(compatible) < 11:
		return "XML CLOB redo requires Oracle and COMPATIBLE >= 11.0"
	case noDictionary && role != "PRIMARY" && role != "PHYSICAL STANDBY":
		return "XML dictionaryless capture requires PRIMARY or PHYSICAL STANDBY"
	case !noDictionary && role != "PRIMARY":
		return "XML capture currently requires a primary online dictionary; standby XML redo is not proven"
	case strings.ToUpper(strings.TrimSpace(storage)) != "CLOB" || schema:
		return "XML capture currently supports non-schema CLOB storage only; binary/object-relational/schema XML redo is not proven"
	default:
		return ""
	}
}
