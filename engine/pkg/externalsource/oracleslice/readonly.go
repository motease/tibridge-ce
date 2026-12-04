// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package oracleslice

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
)

type slicePlanner struct {
	readOnly                                   bool
	candidates                                 int
	modeTime, cursorTime, planTime, boundsTime time.Duration
}

func (p *slicePlanner) explain(ctx context.Context, conn *sql.Conn, r Request, c Column, typ string) ([]step, error) {
	p.candidates++
	if !p.readOnly {
		start := time.Now()
		steps, err := explain(ctx, conn, r, c, typ)
		p.planTime += time.Since(start)
		if err == nil {
			return steps, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !strings.Contains(err.Error(), "ORA-16000") {
			return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "explain Oracle slice query")
		}
		p.readOnly = true
	}
	return p.cursorPlan(ctx, conn, r, c, typ)
}

// Open this generated SELECT without FETCH. Oracle 11g defers optimization
// until EXECUTE; PARSE alone can leave PLAN_HASH_VALUE=0. No business result
// is fetched and PLAN_TABLE is never written. Close on both paths.
const parseSliceCursor = `DECLARE
 c INTEGER;
 n INTEGER;
BEGIN
 c := DBMS_SQL.OPEN_CURSOR;
 BEGIN
  DBMS_SQL.PARSE(c, :1, DBMS_SQL.NATIVE);
  DBMS_SQL.BIND_VARIABLE(c, ':VCDC_LO', :2);
  DBMS_SQL.BIND_VARIABLE(c, ':VCDC_HI', :3);
  n := DBMS_SQL.EXECUTE(c);
 EXCEPTION WHEN OTHERS THEN
  DBMS_SQL.CLOSE_CURSOR(c);
  RAISE;
 END;
 DBMS_SQL.CLOSE_CURSOR(c);
END;`

func (p *slicePlanner) cursorPlan(ctx context.Context, conn *sql.Conn, r Request, c Column, typ string) ([]step, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "identify Oracle slice cursor")
	}
	marker := "VCDC_SLICE_" + hex.EncodeToString(nonce[:])
	col := quote(c.Name)
	from, where := r.rangeRelation(c.Name, fmt.Sprintf("%s >= %s AND %s < %s", col, lowParam(typ), col, highParam(typ)))
	q := fmt.Sprintf("SELECT /* %s */ * FROM %s%s", marker, from, where)
	started := time.Now()
	lo, hi := "0", "1"
	if typ == "DATE" {
		lo, hi = "2000-01-01 00:00:00", "2001-01-01 00:00:00"
	}
	if typ == "TIMESTAMP" {
		lo, hi = "2000-01-01 00:00:00.000000000", "2001-01-01 00:00:00.000000000"
	}
	_, err := conn.ExecContext(ctx, parseSliceCursor, q, lo, hi)
	p.cursorTime += time.Since(started)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "open read only Oracle slice cursor")
	}
	started = time.Now()
	defer func() { p.planTime += time.Since(started) }()
	// A unique marker and full SQL equality identify this parse on this same
	// instance/schema. Never borrow a similarly shaped query or merge children.
	rows, err := conn.QueryContext(ctx, `SELECT SQL_ID, CHILD_NUMBER, PLAN_HASH_VALUE FROM V$SQL
 WHERE SQL_TEXT LIKE :1 AND PARSING_SCHEMA_NAME = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
 AND DBMS_LOB.COMPARE(SQL_FULLTEXT, TO_CLOB(:2)) = 0`, "SELECT /* "+marker+" */%", q)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "locate read only Oracle slice cursor (V$SQL)")
	}
	var id string
	var child, hash uint64
	count := 0
	for rows.Next() {
		if err = rows.Scan(&id, &child, &hash); err != nil {
			break
		}
		count++
		if count > 1 {
			break
		}
	}
	if err == nil {
		err = rows.Err()
	}
	_ = rows.Close()
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle slice cursor identity")
	}
	if count != 1 || id == "" || hash == 0 {
		return nil, errors.ErrExternalSourceFeed.GenWithStackByArgs("read only slice plan requires exactly one compiled cursor with a plan")
	}
	rows, err = conn.QueryContext(ctx, `SELECT p.OPERATION, NVL(p.OPTIONS, ' '), NVL(p.OBJECT_OWNER, ' '), NVL(p.OBJECT_NAME, ' '),
 NVL(p.ACCESS_PREDICATES, ' '), NVL(t.OWNER, NVL(i.TABLE_OWNER, ' ')), NVL(t.TABLE_NAME, NVL(i.TABLE_NAME, ' ')),
 NVL(NVL(t.NUM_ROWS, it.NUM_ROWS), -1)
 FROM V$SQL_PLAN p
 LEFT JOIN ALL_TABLES t ON t.OWNER = p.OBJECT_OWNER AND t.TABLE_NAME = p.OBJECT_NAME AND p.OPERATION <> 'INDEX'
 LEFT JOIN ALL_INDEXES i ON i.OWNER = p.OBJECT_OWNER AND i.INDEX_NAME = p.OBJECT_NAME AND p.OPERATION = 'INDEX'
 LEFT JOIN ALL_TABLES it ON it.OWNER = i.TABLE_OWNER AND it.TABLE_NAME = i.TABLE_NAME
 WHERE p.SQL_ID = :1 AND p.CHILD_NUMBER = :2 AND p.PLAN_HASH_VALUE = :3 ORDER BY p.ID`, id, child, hash)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle slice cursor plan (V$SQL_PLAN)")
	}
	defer rows.Close()
	var steps []step
	for rows.Next() {
		var s step
		var owner, table string
		if err := rows.Scan(&s.operation, &s.options, &s.owner, &s.object, &s.access, &owner, &table, &s.rows); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode Oracle slice cursor plan")
		}
		s.options, s.access = strings.TrimSpace(s.options), strings.TrimSpace(s.access)
		if table = strings.TrimSpace(table); table != "" {
			s.table = QualifiedName(strings.TrimSpace(owner), table)
		}
		steps = append(steps, s)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle slice cursor plan rows")
	}
	if len(steps) == 0 {
		return nil, errors.ErrExternalSourceFeed.GenWithStackByArgs("read only slice cursor plan is absent or aged out")
	}
	return steps, nil
}
