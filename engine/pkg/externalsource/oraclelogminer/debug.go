// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclelogminer

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"reflect"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource"
	go_ora "github.com/sijms/go-ora/v2"
)

func debugURLPassword(value string) string {
	u, err := url.Parse(value)
	if err != nil || u.User == nil {
		return ""
	}
	secret, _ := u.User.Password()
	return secret
}

// Embed the concrete Oracle connection to preserve all its optional driver
// interfaces; Close must still release the original admission reservation.
type debugOracleConn struct {
	*go_ora.Connection
	base        driver.Conn
	policies    *externalsource.RuntimePolicies
	secret, scn string
}

func newDebugOracleConn(base driver.Conn, p *externalsource.RuntimePolicies, secret string) driver.Conn {
	var conn *go_ora.Connection
	switch c := base.(type) {
	case *go_ora.Connection:
		conn = c
	case *admittedOracleConn:
		conn = c.Connection
	default:
		return base
	}
	return &debugOracleConn{Connection: conn, base: base, policies: p, secret: secret}
}
func (c *debugOracleConn) Close() error { return c.base.Close() }
func (c *debugOracleConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	trace := c.start(ctx, "query", q, args)
	start := time.Now()
	rows, err := c.Connection.QueryContext(ctx, q, args)
	if trace == nil {
		return rows, err
	}
	trace.queryElapsed = time.Since(start)
	if err != nil {
		trace.finish(err)
		return rows, err
	}
	return &debugOracleRows{Rows: rows, trace: trace}, nil
}

func (c *debugOracleConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	trace := c.start(ctx, "exec", q, args)
	result, err := c.Connection.ExecContext(ctx, q, args)
	if trace != nil {
		if result != nil {
			trace.rows, _ = result.RowsAffected()
		}
		trace.finish(err)
	}
	if err == nil {
		upper := strings.ToUpper(q)
		if strings.Contains(upper, "DBMS_FLASHBACK.ENABLE_AT_SYSTEM_CHANGE_NUMBER") && len(args) > 0 {
			c.scn = fmt.Sprint(args[0].Value)
		}
		if strings.Contains(upper, "DBMS_FLASHBACK.DISABLE") {
			c.scn = ""
		}
	}
	return result, err
}

func (c *debugOracleConn) PrepareContext(ctx context.Context, q string) (driver.Stmt, error) {
	stmt, err := c.Connection.PrepareContext(ctx, q)
	if err != nil {
		return nil, err
	}
	if oracle, ok := stmt.(*go_ora.Stmt); ok {
		return &debugOracleStmt{Stmt: oracle, conn: c, query: q}, nil
	}
	return stmt, nil
}

func (c *debugOracleConn) Prepare(q string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), q)
}

type debugOracleStmt struct {
	*go_ora.Stmt
	conn  *debugOracleConn
	query string
}

func (s *debugOracleStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	trace := s.conn.start(ctx, "prepared query", s.query, args)
	start := time.Now()
	rows, err := s.Stmt.QueryContext(ctx, args)
	if trace == nil {
		return rows, err
	}
	trace.queryElapsed = time.Since(start)
	if err != nil {
		trace.finish(err)
		return rows, err
	}
	return &debugOracleRows{Rows: rows, trace: trace}, nil
}

func (s *debugOracleStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	trace := s.conn.start(ctx, "prepared exec", s.query, args)
	result, err := s.Stmt.ExecContext(ctx, args)
	if trace != nil {
		if result != nil {
			trace.rows, _ = result.RowsAffected()
		}
		trace.finish(err)
	}
	return result, err
}

func (s *debugOracleStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), debugNamedValues(args))
}

func (s *debugOracleStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), debugNamedValues(args))
}

func debugNamedValues(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, v := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return out
}

type oracleQueryTrace struct {
	p                          *externalsource.RuntimePolicies
	id, secret                 string
	started                    time.Time
	queryElapsed, fetchElapsed time.Duration
	rows                       int64
	err                        error
	closed                     bool
}

func (c *debugOracleConn) start(ctx context.Context, operation, q string, args []driver.NamedValue) *oracleQueryTrace {
	if !c.policies.DebugEnabled("sql") {
		return nil
	}
	trace := &oracleQueryTrace{p: c.policies, id: externalsource.NewDebugQueryID(), secret: c.secret, started: time.Now()}
	details := externalsource.DebugContext(ctx)
	sum := sha256.Sum256([]byte(q))
	details["queryID"], details["operation"], details["sqlHash"] = trace.id, operation, hex.EncodeToString(sum[:8])
	details["bindCount"], details["scn"] = len(args), c.scn
	c.policies.DebugLog("sql", "query started", details)
	policy := c.policies.Current().Policy.Debug
	if policy.SQL {
		c.policies.DebugText(trace.id, "sql", debugRedact(q, c.secret))
	}
	if policy.BindValues {
		values := make([]map[string]any, len(args))
		for i, arg := range args {
			value := arg.Value
			name := strings.ToLower(arg.Name)
			if strings.Contains(name, "password") || strings.Contains(name, "secret") || strings.Contains(name, "token") {
				value = "[redacted]"
			} else {
				switch v := value.(type) {
				case nil, bool, int64, int32, int, float64, float32, string, []byte:
				case time.Time:
					value = v.Format(time.RFC3339Nano)
				default:
					value = "<" + fmt.Sprintf("%T", value) + ">"
				}
			}
			values[i] = map[string]any{"ordinal": arg.Ordinal, "name": arg.Name, "type": fmt.Sprintf("%T", arg.Value), "value": value}
		}
		if raw, err := json.Marshal(values); err == nil {
			c.policies.DebugText(trace.id, "binds", debugRedact(string(raw), c.secret))
		}
	}
	return trace
}

func debugRedact(value, secret string) string {
	if secret != "" {
		value = strings.ReplaceAll(value, secret, "[redacted]")
		escaped, _ := json.Marshal(secret)
		if len(escaped) > 2 {
			value = strings.ReplaceAll(value, string(escaped[1:len(escaped)-1]), "[redacted]")
		}
	}
	return value
}

func (t *oracleQueryTrace) finish(err error) {
	if t.closed {
		return
	}
	t.closed = true
	if err == nil {
		err = t.err
	}
	details := map[string]any{"queryID": t.id}
	if t.p.Current().Policy.Debug.QueryTiming {
		details["rows"], details["elapsedMS"] = t.rows, float64(time.Since(t.started))/float64(time.Millisecond)
		details["queryElapsedMS"], details["fetchElapsedMS"] = float64(t.queryElapsed)/float64(time.Millisecond), float64(t.fetchElapsed)/float64(time.Millisecond)
	}
	if err != nil && err != io.EOF {
		details["error"] = debugRedact(externalsource.RedactError(err).Error(), t.secret)
	}
	t.p.DebugLog("sql", "query finished", details)
}

type debugOracleRows struct {
	driver.Rows
	trace *oracleQueryTrace
}

func (r *debugOracleRows) Next(dest []driver.Value) error {
	start := time.Now()
	err := r.Rows.Next(dest)
	r.trace.fetchElapsed += time.Since(start)
	if err == nil {
		r.trace.rows++
	} else if err != io.EOF {
		r.trace.err = err
	}
	return err
}
func (r *debugOracleRows) Close() error { err := r.Rows.Close(); r.trace.finish(err); return err }
func (r *debugOracleRows) ColumnTypeDatabaseTypeName(i int) string {
	if x, ok := r.Rows.(driver.RowsColumnTypeDatabaseTypeName); ok {
		return x.ColumnTypeDatabaseTypeName(i)
	}
	return ""
}

func (r *debugOracleRows) ColumnTypeLength(i int) (int64, bool) {
	if x, ok := r.Rows.(driver.RowsColumnTypeLength); ok {
		return x.ColumnTypeLength(i)
	}
	return 0, false
}

func (r *debugOracleRows) ColumnTypeNullable(i int) (bool, bool) {
	if x, ok := r.Rows.(driver.RowsColumnTypeNullable); ok {
		return x.ColumnTypeNullable(i)
	}
	return false, false
}

func (r *debugOracleRows) ColumnTypePrecisionScale(i int) (int64, int64, bool) {
	if x, ok := r.Rows.(driver.RowsColumnTypePrecisionScale); ok {
		return x.ColumnTypePrecisionScale(i)
	}
	return 0, 0, false
}

func (r *debugOracleRows) ColumnTypeScanType(i int) reflect.Type {
	if x, ok := r.Rows.(driver.RowsColumnTypeScanType); ok {
		return x.ColumnTypeScanType(i)
	}
	return reflect.TypeOf((*any)(nil)).Elem()
}

func (r *debugOracleRows) HasNextResultSet() bool {
	if x, ok := r.Rows.(driver.RowsNextResultSet); ok {
		return x.HasNextResultSet()
	}
	return false
}

func (r *debugOracleRows) NextResultSet() error {
	if x, ok := r.Rows.(driver.RowsNextResultSet); ok {
		return x.NextResultSet()
	}
	return io.EOF
}

// Stream sessions use the same instrumentation without replacing their dialer.
type debugOracleConnector struct {
	driver.Connector
	policies *externalsource.RuntimePolicies
	secret   string
}

func (c *debugOracleConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return newDebugOracleConn(conn, c.policies, c.secret), nil
}
