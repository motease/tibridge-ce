// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
)

type ddlCatalogTail struct {
	Head, SCN uint64
	EventIDs  []uint64
	Event     ddlProducerEvent
}

// tail pins a closed DDL boundary under the producer gate, then releases it
// before reading catalog bytes. Session flashback keeps every dictionary query
// (including nested XML/LONG reads) at that SCN while business DDL can proceed.
func (p ddlCatalogProducer) tail(ctx context.Context, conn *sql.Conn) (out ddlCatalogTail, err error) {
	if _, err = p.statements(); err != nil {
		return out, err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return out, errors.WrapError(errors.ErrExternalSourceFeed, err, "begin Oracle DDL catalog fence")
	}
	defer tx.Rollback()
	var id int
	if err = tx.QueryRowContext(ctx, "SELECT ID FROM "+p.gateName()+" WHERE ID=1 FOR UPDATE WAIT 5").Scan(&id); err != nil {
		return out, errors.WrapError(errors.ErrExternalSourceFeed, err, "lock Oracle DDL catalog fence")
	}
	table, _, _ := p.names()
	if err = tx.QueryRowContext(ctx, "SELECT NVL(MAX(EVENT_ID),0) FROM "+table).Scan(&out.Head); err != nil {
		return out, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL event head")
	}
	rows, err := tx.QueryContext(ctx, "SELECT EVENT_ID FROM "+table+" GROUP BY EVENT_ID ORDER BY EVENT_ID")
	if err != nil {
		return out, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle fenced event identities")
	}
	for rows.Next() {
		var eventID uint64
		if err = rows.Scan(&eventID); err != nil {
			rows.Close()
			return out, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode Oracle fenced event identity")
		}
		if eventID == 0 || len(out.EventIDs) >= p.MaxRows {
			rows.Close()
			return out, errUnsupported("Oracle fenced event identities exceed their budget")
		}
		out.EventIDs = append(out.EventIDs, eventID)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return out, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle fenced event identities")
	}
	var scn uint64
	if err = tx.QueryRowContext(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&scn); err != nil {
		return out, errors.WrapError(errors.ErrExternalSourceFeed, err, "read fenced Oracle DDL catalog boundary")
	}
	if err = tx.Commit(); err != nil {
		return out, errors.WrapError(errors.ErrExternalSourceFeed, err, "release Oracle DDL catalog fence")
	}
	if scn == 0 {
		return out, errSchema("Oracle DDL catalog requires a nonzero historical boundary")
	}
	var entries []ddlProducerEntry
	out.SCN = scn
	out, entries, err = p.readTailAtSCN(ctx, conn, out)
	if err != nil {
		return out, err
	}
	out.Event, err = decodeDDLProducerEvent(entries, p.Binding, p.MaxBytes, p.MaxRows)
	return out, err
}

// Never return a session whose flashback mode could not be reset to the pool.
// Cleanup uses a bounded independent context even if the read was cancelled.
func (p ddlCatalogProducer) readTailAtSCN(ctx context.Context, conn *sql.Conn, boundary ddlCatalogTail) (out ddlCatalogTail, entries []ddlProducerEntry, err error) {
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, disableErr := conn.ExecContext(cleanup, "BEGIN DBMS_FLASHBACK.DISABLE; END;"); disableErr != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			if err == nil {
				err = errors.WrapError(errors.ErrExternalSourceFeed, disableErr, "disable Oracle historical catalog session")
			}
		}
	}()
	if _, err = conn.ExecContext(ctx, "BEGIN DBMS_FLASHBACK.ENABLE_AT_SYSTEM_CHANGE_NUMBER(:1); END;", boundary.SCN); err != nil {
		return out, nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "pin Oracle historical catalog session")
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return out, nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "begin Oracle historical catalog read")
	}
	defer tx.Rollback()
	out, entries, err = p.tailSnapshot(ctx, tx, boundary)
	if err != nil {
		return out, nil, err
	}
	if err = tx.Commit(); err != nil {
		return out, nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "finish Oracle historical catalog read")
	}
	return out, entries, nil
}

func (p ddlCatalogProducer) tailSnapshot(ctx context.Context, tx *sql.Tx, boundary ddlCatalogTail) (out ddlCatalogTail, entries []ddlProducerEntry, err error) {
	out = boundary
	var schemas []string
	for _, schema := range p.Schemas {
		schemas = append(schemas, "'"+schema+"'")
	}
	entries = []ddlProducerEntry{{ID: 1, Ordinal: 1, Kind: "BINDING", Payload: p.Binding}, {ID: 1, Ordinal: 2, Kind: "EVENT", Payload: "TAIL"}, {ID: 1, Ordinal: 3, Kind: "SQL", Payload: "fenced historical catalog"}}
	// Reserve every non-catalog payload, including the final marker, before
	// fetching any XML. No complete CLOB is transferred into a client string.
	remaining := p.MaxBytes - len("complete")
	for _, entry := range entries {
		remaining -= len(entry.Payload)
	}
	for _, query := range p.catalogQueries(strings.Join(schemas, ",")) {
		document, readErr := readDDLCatalogSection(ctx, tx, query.sql, remaining)
		if readErr != nil {
			return out, nil, readErr
		}
		remaining -= len(document)
		entries = append(entries, ddlProducerEntry{ID: 1, Ordinal: len(entries) + 1, Kind: query.kind, Payload: document})
	}
	entries = append(entries, ddlProducerEntry{ID: 1, Ordinal: len(entries) + 1, Kind: "END", Payload: "complete"})
	return out, entries, nil
}

// Oracle 11g SQL VARCHAR2 values are limited to 4000 bytes. A 1000-character
// fragment fits even with four-byte UTF-8 characters. Oversized documents
// return only their length and a NULL fragment; the full CLOB stays on server.
// INLINE avoids losing temporary CLOB contents in a materialized CTE on 11g.
// Session flashback keeps the catalog stable while fragments are evaluated.
const ddlCatalogSectionSQL = `WITH catalog AS (
 SELECT /*+ INLINE */ NVL(DBMS_XMLGEN.GETXML(:1),TO_CLOB('<ROWSET/>')) document FROM DUAL
), fragments(total,start_pos,payload) AS (
 SELECT DBMS_LOB.GETLENGTH(document),1,
  CASE WHEN DBMS_LOB.GETLENGTH(document)<=:2 THEN DBMS_LOB.SUBSTR(document,1000,1) END
 FROM catalog
 UNION ALL
 SELECT f.total,f.start_pos+LENGTH2(f.payload),
  DBMS_LOB.SUBSTR(c.document,1000,f.start_pos+LENGTH2(f.payload))
 FROM fragments f CROSS JOIN catalog c
 WHERE f.start_pos+LENGTH2(f.payload)<=f.total
) CYCLE start_pos SET is_cycle TO 'Y' DEFAULT 'N'
SELECT total,start_pos,payload FROM fragments WHERE is_cycle='N' ORDER BY start_pos`

func readDDLCatalogSection(ctx context.Context, tx *sql.Tx, query string, remaining int) (string, error) {
	if remaining <= 0 {
		return "", errUnsupported("Oracle fenced catalog exceeds its aggregate byte budget")
	}
	rows, err := tx.QueryContext(ctx, ddlCatalogSectionSQL, query, remaining)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "read bounded fenced Oracle DDL catalog")
	}
	defer rows.Close()
	var document strings.Builder
	total, characters, fragments := 0, 0, 0
	for rows.Next() {
		var length, offset int
		var fragment sql.NullString
		if err := rows.Scan(&length, &offset, &fragment); err != nil {
			return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "decode fenced Oracle DDL catalog fragment")
		}
		if length > remaining {
			return "", errUnsupported("Oracle fenced catalog exceeds its aggregate byte budget")
		}
		if fragments == 0 {
			total = length
		}
		// LOB offsets use UCS2 units, not UTF-8 bytes or Go rune counts. A
		// fragment can end early to avoid splitting a supplementary character.
		units := 0
		for _, r := range fragment.String {
			units++
			if r > 0xffff {
				units++
			}
		}
		if length <= 0 || length != total || offset != characters+1 || units <= 0 || units > min(1000, total-characters) || !fragment.Valid || !utf8.ValidString(fragment.String) {
			return "", errSchema("Oracle fenced catalog has incomplete or inconsistent fragments")
		}
		if len(fragment.String) > remaining-document.Len() {
			return "", errUnsupported("Oracle fenced catalog exceeds its aggregate byte budget")
		}
		document.WriteString(fragment.String)
		characters += units
		fragments++
	}
	if err := rows.Err(); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "read fenced Oracle DDL catalog fragments")
	}
	if fragments == 0 || characters != total {
		return "", errSchema("Oracle fenced catalog has incomplete or inconsistent fragments")
	}
	return document.String(), nil
}
