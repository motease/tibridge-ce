// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"fmt"
	"strings"
)

func (p ddlCatalogProducer) longReaderName() string {
	_, _, trigger := p.names()
	return strings.TrimSuffix(trigger, "_T") + "_L"
}

// Oracle 11.2 XML generation can truncate a LONG/VARCHAR2 scalar containing
// supplementary characters. Fetch catalog LONGs by byte count and expose a
// ASCII hex CLOB to XMLGEN instead. Values beyond the bounded scalar buffer are rejected,
// never partially serialized. All dictionary lookups use fixed SQL and binds.
func (p ddlCatalogProducer) longReaderStatement() string {
	return fmt.Sprintf(`CREATE FUNCTION %s(p_kind VARCHAR2,p_owner VARCHAR2,p_table VARCHAR2,p_name VARCHAR2) RETURN CLOB AUTHID DEFINER IS
 v_cursor INTEGER; v_sql VARCHAR2(1000); v_result CLOB;
 v_part VARCHAR2(32767); v_extra VARCHAR2(32767); v_size INTEGER; v_more INTEGER; v_rows INTEGER;
 v_pos PLS_INTEGER:=1; v_text VARCHAR2(4000); v_hex VARCHAR2(8000);
BEGIN
 IF p_kind='COLUMN_ORIGIN' THEN
  -- Only hidden columns reach this branch. Invisible user columns were
  -- introduced in 12c; 11g has neither those columns nor USER_GENERATED.
  IF DBMS_DB_VERSION.VERSION<12 THEN RETURN TO_CLOB('NO');END IF;
  EXECUTE IMMEDIATE 'SELECT USER_GENERATED FROM DBA_TAB_COLS WHERE OWNER=:owner AND TABLE_NAME=:table_name AND COLUMN_NAME=:item_name'
   INTO v_text USING p_owner,p_table,p_name;
  RETURN TO_CLOB(v_text);
 END IF;
 IF p_kind='COLUMN' THEN
  v_sql:='SELECT DATA_DEFAULT FROM DBA_TAB_COLS WHERE OWNER=:owner AND TABLE_NAME=:table_name AND COLUMN_NAME=:item_name';
 ELSIF p_kind='KEY' THEN
  v_sql:='SELECT SEARCH_CONDITION FROM DBA_CONSTRAINTS WHERE OWNER=:owner AND TABLE_NAME=:table_name AND CONSTRAINT_NAME=:item_name';
 ELSE RAISE_APPLICATION_ERROR(-20073,'invalid catalog LONG kind'); END IF;
 v_cursor:=DBMS_SQL.OPEN_CURSOR;
 DBMS_SQL.PARSE(v_cursor,v_sql,DBMS_SQL.NATIVE);
 DBMS_SQL.BIND_VARIABLE(v_cursor,':owner',p_owner);
 DBMS_SQL.BIND_VARIABLE(v_cursor,':table_name',p_table);
 DBMS_SQL.BIND_VARIABLE(v_cursor,':item_name',p_name);
 DBMS_SQL.DEFINE_COLUMN_LONG(v_cursor,1);
 v_rows:=DBMS_SQL.EXECUTE(v_cursor);
 IF DBMS_SQL.FETCH_ROWS(v_cursor)<>1 THEN RAISE_APPLICATION_ERROR(-20074,'missing catalog LONG identity');END IF;
 DBMS_SQL.COLUMN_VALUE_LONG(v_cursor,1,%d,0,v_part,v_size);
 DBMS_SQL.COLUMN_VALUE_LONG(v_cursor,1,32760,v_size,v_extra,v_more);
 IF v_more<>0 OR v_size>LENGTHB(v_part) THEN RAISE_APPLICATION_ERROR(-20075,'catalog LONG exceeds scalar byte budget');END IF;
 IF DBMS_SQL.FETCH_ROWS(v_cursor)<>0 THEN RAISE_APPLICATION_ERROR(-20074,'repeated catalog LONG identity');END IF;
 DBMS_SQL.CLOSE_CURSOR(v_cursor);
 IF v_size=0 THEN RETURN NULL;END IF;
 DBMS_LOB.CREATETEMPORARY(v_result,TRUE,DBMS_LOB.CALL);
 WHILE v_pos<=LENGTH(v_part) LOOP
  v_text:=SUBSTR(v_part,v_pos,1000);
  v_hex:=RAWTOHEX(UTL_I18N.STRING_TO_RAW(v_text,'AL32UTF8'));
  DBMS_LOB.WRITEAPPEND(v_result,LENGTH(v_hex),v_hex);
  v_pos:=v_pos+LENGTH(v_text);
 END LOOP;
 RETURN v_result;
EXCEPTION WHEN OTHERS THEN
 IF v_cursor IS NOT NULL AND DBMS_SQL.IS_OPEN(v_cursor) THEN DBMS_SQL.CLOSE_CURSOR(v_cursor);END IF;
 IF DBMS_LOB.ISTEMPORARY(v_result)=1 THEN DBMS_LOB.FREETEMPORARY(v_result);END IF;
 RAISE;
END;`, p.longReaderName(), min(p.MaxBytes, 32760))
}
