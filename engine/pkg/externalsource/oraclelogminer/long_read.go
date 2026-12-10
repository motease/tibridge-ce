// Copyright 2026 TenSafe, Inc.

package oraclelogminer

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/sijms/go-ora/v2/network"
)

type rowQuery interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

// QueryRows keeps the size check and the read of a LONG at the same point
// in time. A caller that pins an SCN in SQL or on the session can reuse it.
// Call the returned cleanup after consuming the rows.
func (r *RowReader) QueryRows(ctx context.Context, conn interface {
	rowQuery
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}, query, from string, fixedSCN bool, args ...any) (*sql.Rows, func(), error) {
	var session rowQuery = conn
	release := func() {}
	if r.longColumn() != "" && !fixedSCN {
		// go-ora does not accept TxOptions.ReadOnly. Set it in the transaction.
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return nil, nil, err
		}
		release = func() { _ = tx.Rollback() }
		if _, err := tx.ExecContext(ctx, "SET TRANSACTION READ ONLY"); err != nil {
			release()
			return nil, nil, err
		}
		session = tx
	}
	if err := r.checkLong(ctx, session, from, args...); err != nil {
		release()
		return nil, nil, err
	}
	rows, err := session.QueryContext(ctx, query, args...)
	if err != nil {
		release()
		return nil, nil, err
	}
	return rows, func() { rows.Close(); release() }, nil
}

// checkLong reads native LONGs on the server in bounded chunks before go-ora
// can buffer them. The subsequent SELECT must read the same rows at the same
// SCN. The scan still checks the decoded UTF-8 length after conversion.
func (r *RowReader) checkLong(ctx context.Context, conn rowQuery, from string, args ...any) error {
	column := r.longColumn()
	if column == "" {
		return nil
	}
	var binds strings.Builder
	for i := range args {
		n := strconv.Itoa(i + 1)
		fmt.Fprintf(&binds, " DBMS_SQL.BIND_VARIABLE(c, ':%s', :v%s);\n", n, n)
	}
	block := `DECLARE
 c INTEGER;
 n INTEGER;
 pos INTEGER;
 max_bytes INTEGER := :max_bytes;
 piece VARCHAR2(32767);
 q VARCHAR2(32767) := :query_text;
BEGIN
 c := DBMS_SQL.OPEN_CURSOR;
 DBMS_SQL.PARSE(c, q, DBMS_SQL.NATIVE);
` + binds.String() + `
 DBMS_SQL.DEFINE_COLUMN_LONG(c, 1);
 n := DBMS_SQL.EXECUTE(c);
 WHILE DBMS_SQL.FETCH_ROWS(c) > 0 LOOP
  pos := 0;
  LOOP
   DBMS_SQL.COLUMN_VALUE_LONG(c, 1, 32760, pos, piece, n);
   EXIT WHEN n = 0;
   pos := pos + n;
   IF pos > max_bytes THEN
    RAISE_APPLICATION_ERROR(-20086, 'native LONG exceeds source byte limit');
   END IF;
  END LOOP;
 END LOOP;
 DBMS_SQL.CLOSE_CURSOR(c);
EXCEPTION WHEN OTHERS THEN
 IF c IS NOT NULL AND DBMS_SQL.IS_OPEN(c) THEN DBMS_SQL.CLOSE_CURSOR(c); END IF;
 RAISE;
END;`
	bound := []any{sql.Named("max_bytes", r.maxLOB), sql.Named("query_text", "SELECT "+quoteOracle(column)+" FROM "+from)}
	for i, value := range args {
		bound = append(bound, sql.Named("v"+strconv.Itoa(i+1), value))
	}
	_, err := conn.ExecContext(ctx, block, bound...)
	var oracleErr *network.OracleError
	if errors.As(err, &oracleErr) && oracleErr.ErrCode == 20086 {
		return errors.ErrExternalSourceConvertValue.GenWithStackByArgs(fmt.Sprintf(
			"LONG column %s exceeds %d source bytes (--lob-max-bytes)", column, r.maxLOB))
	}
	return err
}

func (r *RowReader) longColumn() string {
	if !r.directLOB {
		for i, kind := range r.kinds {
			if kind == longText {
				return r.names[i]
			}
		}
	}
	return ""
}
