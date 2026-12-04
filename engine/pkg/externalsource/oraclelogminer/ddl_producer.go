// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"github.com/pingcap/ticdc/pkg/errors"
	"regexp"
	"strings"
)

var ddlProducerIdentifier = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,29}$`)

// ddlCatalogProducer is private until its bootstrap, attestation and ordered
// public barriers are wired. Its ordinary inserts participate in the DDL
// transaction; the fenced tail closes the last commit after its BEFORE event.
type ddlCatalogProducer struct {
	Owner, Binding    string
	Schemas           []string
	MaxBytes, MaxRows int
}

func (p ddlCatalogProducer) names() (string, string, string) {
	sum := sha256.Sum256([]byte(p.Binding))
	prefix := p.Owner + ".TCDC_DDL_" + strings.ToUpper(hex.EncodeToString(sum[:6]))
	return prefix + "_E", prefix + "_S", prefix + "_T"
}

func (p ddlCatalogProducer) statements() ([]string, error) {
	if !ddlProducerIdentifier.MatchString(p.Owner) || p.Binding == "" || len(p.Binding) > 128 || len(p.Schemas) == 0 || p.MaxBytes < 4096 || p.MaxBytes > 64<<20 || p.MaxRows < 16 || p.MaxRows > 100000 {
		return nil, errUnsupported("invalid Oracle DDL catalog producer scope or budget")
	}
	var schemas []string
	seen := map[string]bool{}
	for _, schema := range p.Schemas {
		if !ddlProducerIdentifier.MatchString(schema) || schema == p.Owner || seen[schema] {
			return nil, errUnsupported("invalid or repeated Oracle DDL business schema")
		}
		seen[schema] = true
		schemas = append(schemas, "'"+schema+"'")
	}
	table, sequence, trigger := p.names()
	gate := p.gateName()
	scope := strings.Join(schemas, ",")
	literal := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	queries := p.catalogQueries(scope)
	var body strings.Builder
	fmt.Fprintf(&body, `CREATE TRIGGER %s BEFORE DDL ON DATABASE
DECLARE
 v_id NUMBER; v_ordinal NUMBER:=0; v_bytes NUMBER:=0;
 v_sql ORA_NAME_LIST_T; v_count PLS_INTEGER; v_text CLOB; v_gate NUMBER;
 PROCEDURE emit(p_kind VARCHAR2,p_text CLOB) IS
  v_pos PLS_INTEGER:=1; v_part VARCHAR2(4000); v_len PLS_INTEGER;
 BEGIN
  IF p_text IS NULL THEN RETURN;END IF;
  v_len:=DBMS_LOB.GETLENGTH(p_text);
  WHILE v_pos<=v_len LOOP
   v_part:=DBMS_LOB.SUBSTR(p_text,1000,v_pos);
   IF v_part IS NULL THEN RAISE_APPLICATION_ERROR(-20071,'empty DDL catalog fragment'); END IF;
   v_bytes:=v_bytes+LENGTHB(v_part);v_ordinal:=v_ordinal+1;
   IF v_bytes>%d OR v_ordinal>%d THEN RAISE_APPLICATION_ERROR(-20072,'DDL catalog exceeds transaction budget');END IF;
   INSERT INTO %s(EVENT_ID,ENTRY_NO,KIND,PAYLOAD) VALUES(v_id,v_ordinal,p_kind,v_part);
   v_pos:=v_pos+LENGTH2(v_part);
  END LOOP;
 END;
BEGIN
 IF ORA_DICT_OBJ_OWNER NOT IN (%s) OR ORA_DICT_OBJ_OWNER IS NULL THEN RETURN;END IF;
 SELECT ID INTO v_gate FROM %s WHERE ID=1 FOR UPDATE WAIT 5;
 SELECT %s.NEXTVAL INTO v_id FROM DUAL;
 emit('BINDING',TO_CLOB(%s));
 emit('EVENT',TO_CLOB('BEFORE:'||ORA_SYSEVENT||':'||ORA_DICT_OBJ_OWNER||':'||ORA_DICT_OBJ_NAME||':'||ORA_DICT_OBJ_TYPE));
 DBMS_LOB.CREATETEMPORARY(v_text,TRUE);
 v_count:=ORA_SQL_TXT(v_sql);
 FOR i IN 1..v_count LOOP DBMS_LOB.WRITEAPPEND(v_text,LENGTH2(v_sql(i)),v_sql(i)); END LOOP;
 emit('SQL',v_text);DBMS_LOB.FREETEMPORARY(v_text);
`, trigger, p.MaxBytes, p.MaxRows, table, scope, gate, sequence, literal(p.Binding))
	for _, query := range queries {
		fmt.Fprintf(&body, " emit('%s',NVL(DBMS_XMLGEN.GETXML(%s),TO_CLOB('<ROWSET/>')));\n", query.kind, literal(query.sql))
	}
	body.WriteString(" emit('END',TO_CLOB('complete'));\nEND;")

	return []string{
		"CREATE TABLE " + gate + " (ID NUMBER(1,0) PRIMARY KEY)",
		"INSERT INTO " + gate + " VALUES(1)",
		"CREATE TABLE " + table + " (EVENT_ID NUMBER(20,0) NOT NULL,ENTRY_NO NUMBER(10,0) NOT NULL,KIND VARCHAR2(16 CHAR) NOT NULL,PAYLOAD VARCHAR2(4000 BYTE) NOT NULL,PRIMARY KEY(EVENT_ID,ENTRY_NO)) SEGMENT CREATION IMMEDIATE",
		"ALTER TABLE " + table + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
		"CREATE SEQUENCE " + sequence + " NOCACHE",
		p.longReaderStatement(),
		body.String(),
	}, nil
}

// install requires fresh names and never replaces existing producer objects.
// Caller owns cleanup and must persist/verify producer identity before use.
func (p ddlCatalogProducer) install(ctx context.Context, conn *sql.Conn) error {
	statements, err := p.statements()
	if err != nil {
		return err
	}
	var owner string
	if err := conn.QueryRowContext(ctx, "SELECT USER FROM DUAL").Scan(&owner); err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "verify Oracle DDL producer owner")
	}
	var direct int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM USER_SYS_PRIVS WHERE PRIVILEGE='SELECT ANY DICTIONARY'").Scan(&direct); err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "verify direct Oracle DDL catalog privilege")
	}
	if owner != p.Owner || direct != 1 {
		return errUnsupported("Oracle DDL producer owner requires a direct SELECT ANY DICTIONARY grant; role grants do not apply in triggers")
	}
	for _, statement := range statements {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "install Oracle DDL catalog producer")
		}
	}
	_, _, trigger := p.names()
	for _, object := range []struct{ name, kind string }{{p.longReaderName(), "FUNCTION"}, {trigger, "TRIGGER"}} {
		parts := strings.Split(object.name, ".")
		var status string
		if err := conn.QueryRowContext(ctx, "SELECT STATUS FROM DBA_OBJECTS WHERE OWNER=:1 AND OBJECT_NAME=:2 AND OBJECT_TYPE=:3", parts[0], parts[1], object.kind).Scan(&status); err != nil {
			return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "verify Oracle DDL catalog trigger")
		}
		if status != "VALID" {
			var messages []string
			err := eachRow(ctx, conn, "SELECT TEXT FROM ALL_ERRORS WHERE OWNER=:1 AND NAME=:2 AND TYPE=:3 ORDER BY SEQUENCE", []any{parts[0], parts[1], object.kind}, func(rows *sql.Rows) error {
				var message string
				if err := rows.Scan(&message); err != nil {
					return err
				}
				messages = append(messages, message)
				return nil
			})
			if err != nil {
				return err
			}
			return errUnsupported("Oracle DDL producer compilation failed: " + strings.Join(messages, "; "))
		}
	}
	return nil
}

type ddlProducerQuery struct{ kind, sql string }

func (p ddlCatalogProducer) catalogQueries(scope string) []ddlProducerQuery {
	return []ddlProducerQuery{
		{"TABLE", `SELECT OWNER,TABLE_NAME,PARTITIONED,TEMPORARY,IOT_TYPE,NESTED FROM DBA_TABLES WHERE OWNER IN (` + scope + `) ORDER BY OWNER,TABLE_NAME`},
		{"OBJECT", `SELECT O.OWNER,O.OBJECT_NAME,O.OBJECT_TYPE,O.OBJECT_ID,NVL(X.SPARE2,0) OBJECT_VERSION FROM DBA_OBJECTS O JOIN SYS.OBJ$ X ON X.OBJ#=O.OBJECT_ID WHERE O.OWNER IN (` + scope + `) AND O.OBJECT_TYPE IN ('TABLE','TABLE PARTITION','TABLE SUBPARTITION') ORDER BY O.OWNER,O.OBJECT_NAME,O.OBJECT_ID`},
		{"COLUMN", `SELECT OWNER,TABLE_NAME,SEGMENT_COLUMN_ID,COLUMN_ID,COLUMN_NAME,DATA_TYPE,HIDDEN_COLUMN,CASE WHEN HIDDEN_COLUMN='YES' THEN ` + p.longReaderName() + ` ('COLUMN_ORIGIN',OWNER,TABLE_NAME,COLUMN_NAME) ELSE TO_CLOB('YES') END USER_GENERATED,NULLABLE,` + p.longReaderName() + ` ('COLUMN',OWNER,TABLE_NAME,COLUMN_NAME) DATA_DEFAULT_HEX,DATA_PRECISION,DATA_SCALE,CHAR_LENGTH,CHAR_USED,CHARACTER_SET_NAME,VIRTUAL_COLUMN,DATA_LENGTH,DATA_TYPE_OWNER FROM DBA_TAB_COLS WHERE OWNER IN (` + scope + `) ORDER BY OWNER,TABLE_NAME,INTERNAL_COLUMN_ID`},
		{"INDEX", `SELECT I.TABLE_OWNER,I.TABLE_NAME,I.OWNER INDEX_OWNER,I.INDEX_NAME,I.INDEX_TYPE,I.UNIQUENESS,I.STATUS,I.VISIBILITY,O.OBJECT_ID INDEX_OBJECT_ID,C.COLUMN_POSITION,C.COLUMN_NAME,C.DESCEND FROM DBA_INDEXES I JOIN DBA_OBJECTS O ON O.OWNER=I.OWNER AND O.OBJECT_NAME=I.INDEX_NAME AND O.OBJECT_TYPE='INDEX' JOIN DBA_IND_COLUMNS C ON C.INDEX_OWNER=I.OWNER AND C.INDEX_NAME=I.INDEX_NAME WHERE I.TABLE_OWNER IN (` + scope + `) ORDER BY I.TABLE_OWNER,I.TABLE_NAME,I.INDEX_NAME,C.COLUMN_POSITION`},
		{"TRIGGER", `SELECT TABLE_OWNER OWNER,TABLE_NAME,TRIGGER_NAME,STATUS FROM DBA_TRIGGERS WHERE TABLE_OWNER IN (` + scope + `) ORDER BY TABLE_OWNER,TABLE_NAME,TRIGGER_NAME`},
		{"KEY", `SELECT C.OWNER,C.TABLE_NAME,C.CONSTRAINT_NAME,C.CONSTRAINT_TYPE,C.STATUS,C.VALIDATED,C.DEFERRABLE,C.DEFERRED,C.R_OWNER,C.R_CONSTRAINT_NAME,C.INDEX_OWNER,C.INDEX_NAME,` + p.longReaderName() + ` ('KEY',C.OWNER,C.TABLE_NAME,C.CONSTRAINT_NAME) SEARCH_CONDITION_HEX,K.POSITION,K.COLUMN_NAME FROM DBA_CONSTRAINTS C LEFT JOIN DBA_CONS_COLUMNS K ON K.OWNER=C.OWNER AND K.CONSTRAINT_NAME=C.CONSTRAINT_NAME WHERE (C.OWNER IN (` + scope + `) OR EXISTS (SELECT 1 FROM DBA_CONSTRAINTS P WHERE P.OWNER=C.R_OWNER AND P.CONSTRAINT_NAME=C.R_CONSTRAINT_NAME AND P.OWNER IN (` + scope + `))) ORDER BY C.OWNER,C.TABLE_NAME,C.CONSTRAINT_NAME,K.POSITION`},
	}
}

func (p ddlCatalogProducer) gateName() string {
	_, _, trigger := p.names()
	return strings.TrimSuffix(trigger, "_T") + "_G"
}
