// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

// Package postgres is the PostgreSQL dialect of the SQL target sink.
package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

const (
	// maxParams is the bind parameter limit of the wire protocol.
	maxParams = 65535

	ackTable = "ddl_manual_ack"
)

// Dialect is the PostgreSQL dialect.
type Dialect struct{}

var _ sqltarget.Dialect = Dialect{}

// Name implements sqltarget.Dialect.
func (Dialect) Name() string { return "PostgreSQL" }

// Open implements sqltarget.Dialect.
func (Dialect) Open(ctx context.Context, uri *url.URL, cfg *sqltarget.Config) (*sql.DB, error) {
	connCfg, err := pgx.ParseConfig(uri.String())
	if err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetInvalidConfig, err, "parse PostgreSQL URI")
	}
	tz := cfg.TimeZone.String()
	if tz == "Local" || tz == "" {
		return nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs(
			"the TiCDC server time zone has no name PostgreSQL knows; set the server tz explicitly")
	}
	connCfg.RuntimeParams["timezone"] = tz
	// Replication must never acknowledge a DELETE or comparison that RLS
	// silently filtered. This rejects policy-filtered access; it grants no
	// bypass privilege. Apply it to every physical connection in both the
	// writer and metadata pools, including connections opened after a retry.
	connCfg.RuntimeParams["row_security"] = "off"
	// Write guards acquire each target table's lock before reading its catalog.
	// A transaction-wide snapshot could hide a DDL committed between guards
	// and acknowledge a lossy write (for example, numeric scale rounding).
	// Set every physical connection, including reconnects and metadata pools.
	// Callers that need a stable read snapshot explicitly request that level.
	connCfg.RuntimeParams["default_transaction_isolation"] = "read committed"
	if connCfg.RuntimeParams["application_name"] == "" {
		connCfg.RuntimeParams["application_name"] = "ticdc"
	}
	if connCfg.RuntimeParams["extra_float_digits"] == "" {
		// The text of a float in all its digits: PostgreSQL before 12
		// rounds it to 6 or 15 digits otherwise.
		connCfg.RuntimeParams["extra_float_digits"] = "3"
	}
	db := stdlib.OpenDB(*connCfg)
	db.SetMaxOpenConns(cfg.WorkerCount + 2)
	db.SetMaxIdleConns(cfg.WorkerCount + 2)
	db.SetConnMaxIdleTime(5 * time.Minute)
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "connect to PostgreSQL")
	}
	return db, nil
}

// QuoteIdent implements sqltarget.Dialect.
func (Dialect) QuoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// Placeholder implements sqltarget.Dialect.
func (Dialect) Placeholder(i int) string { return "$" + strconv.Itoa(i) }

// MaxParams implements sqltarget.Dialect.
func (Dialect) MaxParams() int { return maxParams }

// MaxRows implements sqltarget.Dialect.
func (Dialect) MaxRows() int { return maxParams }

func (d Dialect) qualified(t *sqltarget.TargetTable) string {
	return d.QuoteIdent(t.Schema) + "." + d.QuoteIdent(t.Name)
}

// UpsertSQL implements sqltarget.Dialect.
func (d Dialect) UpsertSQL(t *sqltarget.TargetTable, cols []int, key []int, rows int) string {
	var b strings.Builder
	b.WriteString("INSERT INTO ")
	b.WriteString(d.qualified(t))
	b.WriteString(" (")
	identity := false
	for i, c := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(d.QuoteIdent(t.Columns[c].Name))
		identity = identity || t.Columns[c].Identity
	}
	b.WriteString(")")
	if identity {
		b.WriteString(" OVERRIDING SYSTEM VALUE")
	}
	b.WriteString(" VALUES ")
	n := 1
	for r := 0; r < rows; r++ {
		if r > 0 {
			b.WriteString(", ")
		}
		b.WriteString("(")
		for i := range cols {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(d.Placeholder(n))
			n++
		}
		b.WriteString(")")
	}
	b.WriteString(" ON CONFLICT (")
	isKey := make(map[int]bool, len(key))
	for i, k := range key {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(d.QuoteIdent(t.Columns[k].Name))
		isKey[k] = true
	}
	b.WriteString(")")
	first := true
	for _, c := range cols {
		if isKey[c] {
			continue
		}
		if first {
			b.WriteString(" DO UPDATE SET ")
			first = false
		} else {
			b.WriteString(", ")
		}
		name := d.QuoteIdent(t.Columns[c].Name)
		b.WriteString(name)
		b.WriteString(" = EXCLUDED.")
		b.WriteString(name)
	}
	if first {
		b.WriteString(" DO NOTHING")
	}
	return b.String()
}

// DeleteSQL implements sqltarget.Dialect.
func (d Dialect) DeleteSQL(t *sqltarget.TargetTable, key []int, rows int) string {
	var b strings.Builder
	b.WriteString("DELETE FROM ")
	b.WriteString(d.qualified(t))
	b.WriteString(" WHERE ")
	if len(key) > 1 {
		b.WriteString("(")
	}
	for i, k := range key {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(d.QuoteIdent(t.Columns[k].Name))
	}
	if len(key) > 1 {
		b.WriteString(")")
	}
	b.WriteString(" IN (")
	n := 1
	for r := 0; r < rows; r++ {
		if r > 0 {
			b.WriteString(", ")
		}
		if len(key) > 1 {
			b.WriteString("(")
		}
		for i := range key {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(d.Placeholder(n))
			n++
		}
		if len(key) > 1 {
			b.WriteString(")")
		}
	}
	b.WriteString(")")
	return b.String()
}

// BootstrapSQL implements sqltarget.Dialect.
func (d Dialect) BootstrapSQL() []string {
	schema := d.QuoteIdent(filter.TiCDCSystemSchema)
	return []string{
		"CREATE SCHEMA IF NOT EXISTS " + schema,
		"CREATE TABLE IF NOT EXISTS " + schema + "." + d.QuoteIdent(filter.DDLTsTable) + ` (
	ticdc_cluster_id varchar(255) NOT NULL,
	changefeed varchar(255) NOT NULL,
	table_id bigint NOT NULL,
	ddl_ts bigint NOT NULL,
	finished boolean NOT NULL,
	is_syncpoint boolean NOT NULL,
	PRIMARY KEY (ticdc_cluster_id, changefeed, table_id))`,
		"CREATE TABLE IF NOT EXISTS " + schema + "." + d.QuoteIdent(ackTable) + ` (
	ticdc_cluster_id varchar(255) NOT NULL,
	changefeed varchar(255) NOT NULL,
	ddl_ts bigint NOT NULL,
	acked_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (ticdc_cluster_id, changefeed, ddl_ts))`,
	}
}

// DDLTsTable implements sqltarget.Dialect.
func (Dialect) DDLTsTable() *sqltarget.TargetTable {
	return &sqltarget.TargetTable{
		Schema: filter.TiCDCSystemSchema,
		Name:   filter.DDLTsTable,
		Columns: []sqltarget.TargetColumn{
			{Name: "ticdc_cluster_id"},
			{Name: "changefeed"},
			{Name: "table_id"},
			{Name: "ddl_ts"},
			{Name: "finished"},
			{Name: "is_syncpoint"},
		},
		UniqueKeys: [][]int{{0, 1, 2}},
	}
}

// AckTable implements sqltarget.Dialect.
func (Dialect) AckTable() *sqltarget.TargetTable {
	return &sqltarget.TargetTable{
		Schema:     filter.TiCDCSystemSchema,
		Name:       ackTable,
		Columns:    []sqltarget.TargetColumn{{Name: "ticdc_cluster_id"}, {Name: "changefeed"}, {Name: "ddl_ts"}},
		UniqueKeys: [][]int{{0, 1, 2}},
	}
}

// IsRetryable implements sqltarget.Dialect.
func (Dialect) IsRetryable(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch {
		case strings.HasPrefix(pgErr.Code, "08"), // connection exception
			pgErr.Code == "40001", // serialization_failure
			pgErr.Code == "40P01", // deadlock_detected
			pgErr.Code == "55P03", // lock_not_available
			pgErr.Code == "57014", // query_canceled
			pgErr.Code == "57P01", // admin_shutdown
			pgErr.Code == "57P02", // crash_shutdown
			pgErr.Code == "57P03", // cannot_connect_now
			pgErr.Code == "53300": // too_many_connections
			return true
		}
		return false
	}
	var connectErr *pgconn.ConnectError
	var netErr net.Error
	return errors.As(err, &connectErr) || errors.As(err, &netErr) ||
		errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		pgconn.SafeToRetry(err) || pgconn.Timeout(err)
}

// IsDuplicateKey implements sqltarget.Dialect.
func (Dialect) IsDuplicateKey(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

// Bind implements sqltarget.Dialect. Values go as text, which PostgreSQL
// parses by the type of the target column, except bytea and boolean.
func (Dialect) Bind(src ir.Type, v ir.Value, dst *sqltarget.TargetColumn) (any, error) {
	if v.Null {
		return nil, nil
	}
	switch dst.Type.Kind {
	case ir.KindUUID:
		if src.Kind == ir.KindUUID {
			// Only the canonical 8-4-4-4-12 representation is reversible.
			// Do not include the rejected value in a task error.
			id, err := uuid.Parse(v.Text)
			if err != nil || v.Binary || len(v.Text) != 36 {
				return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs("expected a UUID in 8-4-4-4-12 hexadecimal format")
			}
			return id.String(), nil
		}
	case ir.KindBool:
		if v.Binary {
			return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs("binary value for a boolean column")
		}
		switch v.Text {
		case "0":
			return false, nil
		case "1":
			return true, nil
		}
		if _, err := strconv.ParseInt(v.Text, 10, 64); err == nil {
			// MySQL reads any non-zero integer as true.
			return true, nil
		}
		return v.Text, nil
	case ir.KindBytes:
		if v.Binary {
			if v.Bytes == nil {
				return []byte{}, nil
			}
			return v.Bytes, nil
		}
		if src.Kind == ir.KindBit {
			return bitBytes(v.Text, src.Length)
		}
		return []byte(v.Text), nil
	case ir.KindBit:
		if src.Kind == ir.KindBit || src.Kind == ir.KindInt {
			width := src.Length
			if dst.Type.Fixed && dst.Type.Length > 0 {
				width = dst.Type.Length
			}
			return bitString(v.Text, width)
		}
	}
	s := v.Text
	if v.Binary {
		s = string(v.Bytes)
		if !utf8Valid(v.Bytes) {
			return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs(
				fmt.Sprintf("binary value is not UTF-8 text for %s", dst.TypeName))
		}
	}
	if strings.IndexByte(s, 0) >= 0 {
		return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs("PostgreSQL text cannot hold a NUL character")
	}
	switch dst.Type.Kind {
	case ir.KindDate, ir.KindTimestamp, ir.KindTimestampTZ:
		if zeroDate(s) {
			return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs(
				fmt.Sprintf("zero date %q has no PostgreSQL value", s))
		}
	}
	return s, nil
}

// zeroDate reports a MySQL date with a zero year, month or day.
func zeroDate(s string) bool {
	if len(s) < 10 || s[4] != '-' || s[7] != '-' {
		return false
	}
	return s[0:4] == "0000" || s[5:7] == "00" || s[8:10] == "00"
}

func bitString(text string, width int) (string, error) {
	n, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return "", errors.WrapError(errors.ErrSQLTargetConvertValue, err, "bit value "+text)
	}
	s := strconv.FormatUint(n, 2)
	if width > 0 {
		if len(s) > width {
			return "", errors.ErrSQLTargetConvertValue.GenWithStackByArgs(
				fmt.Sprintf("bit value %s is wider than %d bits", text, width))
		}
		s = strings.Repeat("0", width-len(s)) + s
	}
	return s, nil
}

func bitBytes(text string, width int) ([]byte, error) {
	n, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetConvertValue, err, "bit value "+text)
	}
	size := (width + 7) / 8
	if size <= 0 || size > 8 {
		size = 8
	}
	out := make([]byte, size)
	for i := size - 1; i >= 0; i-- {
		out[i] = byte(n)
		n >>= 8
	}
	return out, nil
}
