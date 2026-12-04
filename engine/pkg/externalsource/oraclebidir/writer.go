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

// TenSafe modified this file for TiBridge Community Edition.

package oraclebidir

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/runtimeguard"
	go_ora "github.com/sijms/go-ora/v2"
)

// Column describes one column whose image must be present. Types are checked
// at startup against both Oracle catalogs, before any business write.
type Column struct{ Name, Target, Type string }

// TableSpec fixes the routing and complete scalar images of a source table.
type TableSpec struct {
	Source, Target string
	Columns        []Column
}

// Writer applies in source commit order. Its ledger is retained until an
// operator can prove that neither direction can replay the recorded commits.
type Writer struct {
	db                   *sql.DB
	site, source, marker string
	specs                map[string]TableSpec
	mysql                bool
	rawSource            bool
	guardTables          []string
}

// New constructs the atomic writer. source is DBID:RESETLOGS_CHANGE# read
// from V$DATABASE, never the operator's changefeed name.
func New(db *sql.DB, site, source, marker string, specs []TableSpec) (*Writer, error) {
	q, err := Table(marker)
	if err != nil {
		return nil, err
	}
	if !Site(site) || source == "" || db == nil || len(specs) == 0 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bidirectional writer requires a site, database incarnation, target and tables")
	}
	w := &Writer{db: db, site: site, source: source, marker: q, specs: map[string]TableSpec{}}
	w.guardTables = []string{marker}
	targets := map[string]bool{}
	for _, spec := range specs {
		if _, err := Table(spec.Target); err != nil {
			return nil, err
		}
		if _, err := Table(spec.Source); err != nil {
			return nil, err
		}
		if spec.Source == marker || spec.Target == marker || targets[spec.Target] || len(spec.Columns) == 0 {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("origin ledger cannot be mapped; target routes must be unique")
		}
		if _, exists := w.specs[spec.Source]; exists {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("duplicate source route")
		}
		seen, targetCols := map[string]bool{}, map[string]bool{}
		for _, c := range spec.Columns {
			if !identifier.MatchString(c.Name) || !identifier.MatchString(c.Target) || !Supported(c.Type) || seen[c.Name] || targetCols[c.Target] {
				return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bidirectional columns require unique Oracle names and supported scalar types")
			}
			seen[c.Name], targetCols[c.Target] = true, true
		}
		spec.Columns = append([]Column(nil), spec.Columns...)
		w.specs[spec.Source] = spec
		w.guardTables = append(w.guardTables, spec.Target)
		targets[spec.Target] = true
	}
	return w, nil
}

// NewMySQL constructs the same atomic origin-ledger protocol for a MySQL or
// TiDB target. Specs use the checked Oracle scalar types as the common domain;
// the caller must verify the corresponding target types and strict SQL mode.
// The DB must use clientFoundRows=true so a matching no-op UPDATE counts one.
func NewMySQL(db *sql.DB, site, source, marker string, specs []TableSpec) (*Writer, error) {
	w, err := New(db, site, source, marker, specs)
	if err != nil {
		return nil, err
	}
	w.mysql = true
	w.marker = strings.ReplaceAll(w.marker, `"`, "`")
	return w, nil
}

// UseRawSourceBinary configures the source's native binary encoding, before
// Apply is called. Binlog columns carry raw bytes without setting Column.Raw;
// Oracle LogMiner columns carry hexadecimal strings instead.
func (w *Writer) UseRawSourceBinary() { w.rawSource = true }

func rawColumns(spec TableSpec, cols []externalsource.Column) []externalsource.Column {
	out := append([]externalsource.Column(nil), cols...)
	for i := range out {
		for _, c := range spec.Columns {
			if c.Name == out[i].Name && (c.Type == "RAW" || c.Type == "BYTEA" || strings.HasPrefix(c.Type, "VARBINARY(")) && !out[i].Null {
				out[i].Raw = true
			}
		}
	}
	return out
}

// Supported deliberately excludes LOB, local-time-zone, virtual and complex
// columns: conflict detection requires complete, comparable old values.
func Supported(typ string) bool {
	switch typ {
	case "NUMBER", "FLOAT", "VARCHAR2", "NVARCHAR2", "DATE", "RAW":
		return true
	}
	return regexpTimestamp.MatchString(typ)
}

// Apply returns only after the ledger and all DML have committed atomically,
// or a matching ledger proves that the very same transaction committed before.
// A failed/ambiguous COMMIT is retried with the original identity and payload.
func (w *Writer) Apply(ctx context.Context, txn *externalsource.Txn) error {
	if txn == nil {
		return feed("nil bidirectional transaction")
	}
	id := txn.ID
	if txn.Snapshot {
		id = "snapshot:" + txn.Position.String() + ":" + strconv.FormatUint(txn.CommitSeq, 10)
	}
	return w.applyOnce(ctx, txn, w.site, sum(w.source+"\x00"+id), id)
}

func (w *Writer) originLookupSQL() string {
	switch {
	case w.mysql:
		return "SELECT ORIGIN_SITE, PAYLOAD_HASH FROM " + w.marker + " WHERE TX_ID = ?"
	default:
		return "SELECT ORIGIN_SITE, PAYLOAD_HASH FROM " + w.marker + " WHERE TX_ID = :1"
	}
}

func (w *Writer) applyOnce(ctx context.Context, txn *externalsource.Txn, originSite, token, id string) error {
	if len(txn.Undecoded) != 0 {
		return feed("bidirectional transaction contains undecoded changes")
	}
	if len(txn.Rows) == 0 {
		return nil
	} // heartbeat or filtered remote transaction
	if id == "" {
		return feed("bidirectional transaction has no stable identity")
	}
	plans := make([]statement, 0, len(txn.Rows))
	// Normalize binary bytes before JSON encoding (JSON replaces invalid UTF-8).
	executable := make([]externalsource.RowChange, len(txn.Rows))
	for i, row := range txn.Rows {
		spec, ok := w.specs[row.SourceTable]
		if !ok {
			return feed("unmapped bidirectional table " + row.SourceTable)
		}
		if w.rawSource {
			row.Before = rawColumns(spec, row.Before)
			row.After = rawColumns(spec, row.After)
		}
		st, err := w.rowPlan(spec, row)
		if err != nil {
			return err
		}
		plans = append(plans, st)
		executable[i] = row
	}
	hash, err := w.payloadHash(originSite, executable)
	if err != nil {
		return err
	}
	conn, err := w.db.Conn(ctx)
	if err != nil {
		return queryError(err, "pin bidirectional connection")
	}
	defer conn.Close()
	discard := func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }) }
	if w.mysql {
		// Only this pinned replay session is changed. Conversion warnings must
		// become errors before any ledger or business mutation can commit.
		if _, err := conn.ExecContext(ctx, "SET SESSION sql_mode='STRICT_ALL_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION'"); err != nil {
			discard()
			return queryError(err, "set strict bidirectional SQL mode")
		}
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		discard()
		return queryError(err, "begin bidirectional transaction")
	}
	defer func() {
		if err := tx.Rollback(); err != nil && err != sql.ErrTxDone {
			discard()
		}
	}()
	if err := runtimeguard.Protect(ctx, tx, "oracle", w.guardTables); err != nil {
		return err
	}
	if w.mysql {
		if err := w.guardMySQLTables(ctx, tx); err != nil {
			return err
		}
	}
	var site, stored string
	query := w.originLookupSQL()
	insert := "INSERT INTO " + w.marker + " (TX_ID, ORIGIN_SITE, PAYLOAD_HASH) VALUES (:1, :2, :3)"
	if w.mysql {
		insert = "INSERT INTO " + w.marker + " (TX_ID, ORIGIN_SITE, PAYLOAD_HASH) VALUES (?, ?, ?)"
	}
	err = tx.QueryRowContext(ctx, query, token).Scan(&site, &stored)
	switch {
	case err == nil:
		if site != originSite || stored != hash {
			return feed("origin ledger identity exists with a different site or payload")
		}
		return nil // the read-only transaction is rolled back
	case err != sql.ErrNoRows:
		return queryError(err, "read origin ledger")
	}
	if _, err = tx.ExecContext(ctx, insert, token, originSite, hash); err != nil {
		// A competing writer may have committed this same identity while SELECT
		// saw none. Roll back and let the supervisor retry the ledger lookup.
		return queryError(err, "reserve origin ledger identity")
	}
	for i, st := range plans {
		row := executable[i]
		result, err := tx.ExecContext(ctx, st.sql, st.args...)
		if err != nil {
			if uniqueViolation(err) {
				return rowConflict("unique constraint violation", i, row)
			}
			return queryError(err, "apply bidirectional row")
		}
		n, err := result.RowsAffected()
		if err != nil {
			return queryError(err, "count bidirectional affected rows")
		}
		if n != 1 {
			return rowConflict(fmt.Sprintf("expected one affected row, got %d", n), i, row)
		}
	}
	if err := tx.Commit(); err != nil {
		// The server may have committed, or may still hold an open transaction.
		// Never reuse an Oracle session whose transaction outcome is unknown.
		discard()
		return queryError(err, "commit bidirectional transaction; outcome may be unknown")
	}
	return nil
}

type statement struct {
	sql  string
	args []any
}

func planScalar(spec TableSpec, row externalsource.RowChange, mysql bool) (statement, error) {
	var st statement
	if len(row.LOBs) != 0 || row.RowKeyGroup {
		return st, feed("bidirectional replay requires scalar rows with database keys")
	}
	targetName := Table
	if mysql {
		targetName = CommonTable
	}
	table, nameErr := targetName(spec.Target)
	if nameErr != nil {
		return st, nameErr
	}
	quote := func(s string) string { return `"` + s + `"` }
	if mysql {
		table = strings.ReplaceAll(table, `"`, "`")
		quote = func(s string) string { return "`" + s + "`" }
	}
	image := func(cols []externalsource.Column) (map[string]externalsource.Column, error) {
		values := map[string]externalsource.Column{}
		for _, c := range cols {
			if _, exists := values[c.Name]; exists || c.Bits {
				return nil, feed("invalid bidirectional image")
			}
			values[c.Name] = c
		}
		if len(values) != len(spec.Columns) {
			return nil, feed("incomplete bidirectional image; enable ALL COLUMNS supplemental logging")
		}
		for _, c := range spec.Columns {
			if _, ok := values[c.Name]; !ok {
				return nil, feed("bidirectional image does not match the table definition")
			}
		}
		return values, nil
	}
	bind := func(c Column, v externalsource.Column) (string, error) {
		if v.Null {
			return "NULL", nil
		}
		value := v.Value
		if !mysql && value == "" && (c.Type == "VARCHAR2" || c.Type == "NVARCHAR2" || c.Type == "RAW") {
			return "", feed("non-null empty text/binary image cannot be represented by Oracle")
		}
		if c.Type == "RAW" {
			if v.Raw {
				value = hex.EncodeToString([]byte(value))
			}
			if _, err := hex.DecodeString(value); err != nil {
				return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "invalid RAW image")
			}
		} else if v.Raw {
			return "", feed("binary image in a non-RAW column")
		}
		if c.Type == "NVARCHAR2" && !mysql {
			st.args = append(st.args, go_ora.NVarChar(value))
		} else {
			st.args = append(st.args, value)
		}
		p := ":" + strconv.Itoa(len(st.args))
		if mysql {
			if c.Type == "RAW" {
				return "UNHEX(?)", nil
			}
			return "?", nil
		}
		switch c.Type {
		case "RAW":
			return "HEXTORAW(" + p + ")", nil
		case "NUMBER", "FLOAT":
			return "TO_NUMBER(" + p + ")", nil
		case "DATE":
			return "TO_DATE(" + p + ", 'YYYY-MM-DD HH24:MI:SS')", nil
		case "NVARCHAR2":
			return "TO_NCHAR(" + p + ")", nil
		}
		if regexpTimestamp.MatchString(c.Type) {
			return "TO_TIMESTAMP(" + p + ", 'YYYY-MM-DD HH24:MI:SS.FF9')", nil
		}
		return p, nil
	}
	var after, before map[string]externalsource.Column
	var err error
	if row.Op == externalsource.OpInsert || row.Op == externalsource.OpUpdate {
		if after, err = image(row.After); err != nil {
			return st, err
		}
	}
	if row.Op == externalsource.OpUpdate || row.Op == externalsource.OpDelete {
		if before, err = image(row.Before); err != nil {
			return st, err
		}
	}
	var names, values, sets, preds []string
	if after != nil {
		for _, c := range spec.Columns {
			expr, err := bind(c, after[c.Name])
			if err != nil {
				return st, err
			}
			name := quote(c.Target)
			names = append(names, name)
			values = append(values, expr)
			sets = append(sets, name+" = "+expr)
		}
	}
	if before != nil {
		for _, c := range spec.Columns {
			v := before[c.Name]
			expr, err := bind(c, v)
			if err != nil {
				return st, err
			}
			op := " = "
			if v.Null {
				op = " IS "
			}
			name := quote(c.Target)
			if mysql && !v.Null && (c.Type == "VARCHAR2" || c.Type == "NVARCHAR2") {
				// MySQL collations may ignore case or trailing spaces. Conflict
				// detection must compare the actual bytes of the complete image.
				name, expr = "BINARY "+name, "BINARY "+expr
			}
			preds = append(preds, name+op+expr)
		}
	}
	switch row.Op {
	case externalsource.OpInsert:
		st.sql = "INSERT INTO " + table + " (" + strings.Join(names, ", ") + ") VALUES (" + strings.Join(values, ", ") + ")"
	case externalsource.OpUpdate:
		st.sql = "UPDATE " + table + " SET " + strings.Join(sets, ", ") + " WHERE " + strings.Join(preds, " AND ")
	case externalsource.OpDelete:
		st.sql = "DELETE FROM " + table + " WHERE " + strings.Join(preds, " AND ")
	default:
		return st, feed("unsupported bidirectional operation")
	}
	return st, nil
}

func (w *Writer) payloadHash(originSite string, rows []externalsource.RowChange) (string, error) {
	canonical := make([]externalsource.RowChange, len(rows))
	for i, row := range rows {
		canonical[i] = row
		canonical[i].Before = canonicalColumns(row.Before)
		canonical[i].After = canonicalColumns(row.After)
	}
	payload, err := json.Marshal(struct {
		Site  string
		Specs map[string]TableSpec
		Rows  []externalsource.RowChange
	}{originSite, w.specs, canonical})
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "hash bidirectional transaction")
	}
	return sum(string(payload)), nil
}

func canonicalColumns(cols []externalsource.Column) []externalsource.Column {
	out := append([]externalsource.Column(nil), cols...)
	for i := range out {
		if out[i].Raw {
			out[i].Value = hex.EncodeToString([]byte(out[i].Value))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
func sum(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }
func feed(s string) error { return errors.ErrExternalSourceFeed.GenWithStackByArgs(s) }
func queryError(err error, what string) error {
	return errors.WrapError(errors.ErrSQLTargetQuery, err, what)
}
