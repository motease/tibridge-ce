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

package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
)

// mysqlHistory records the tracked definitions of the captured tables of a
// MySQL 5.7 source in the checkpoint schema of the target, by the binlog
// position they hold from: the snapshot position, and the end of every DDL
// that changed one.
type mysqlHistory struct {
	t       targetSQL
	db      *sql.DB
	table   string
	applier string
}

func newMySQLHistory(ctx context.Context, t targetSQL, db *sql.DB, schema, applier string) (*mysqlHistory, error) {
	h := &mysqlHistory{t: t, db: db, table: t.quote(schema, "external_source_mysql_definitions"), applier: applier}
	if _, err := db.ExecContext(ctx, t.createSchema(schema)); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if _, err := db.ExecContext(ctx, t.createTableIfMissing(h.table, ` (
  applier_name VARCHAR(128) NOT NULL,
  table_name VARCHAR(255) NOT NULL,
  binlog_file VARCHAR(255) NOT NULL,
  binlog_pos `+t.uint64Type()+` NOT NULL,
  definition `+t.longTextType()+` NOT NULL,
  PRIMARY KEY (applier_name, table_name, binlog_file, binlog_pos))`)); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return h, nil
}

// reset forgets the definitions of the applier, for a new capture.
func (h *mysqlHistory) reset(ctx context.Context) error {
	_, err := h.db.ExecContext(ctx, h.t.rebind("DELETE FROM "+h.table+" WHERE applier_name = ?"), h.applier)
	return errors.WrapError(errors.ErrMySQLQueryError, err)
}

func (h *mysqlHistory) Load(ctx context.Context, file string, pos uint32) ([]*mysqlbinlog.Table, error) {
	rows, err := h.db.QueryContext(ctx, h.t.rebind("SELECT table_name, binlog_file, binlog_pos, definition FROM "+h.table+
		" WHERE applier_name = ?"), h.applier)
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	type recorded struct {
		file string
		pos  uint32
		def  string
	}
	last := make(map[string]recorded)
	for rows.Next() {
		var (
			name string
			r    recorded
		)
		if err := rows.Scan(&name, &r.file, &r.pos, &r.def); err != nil {
			return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		if !binlogAtOrBefore(r.file, r.pos, file, pos) {
			continue
		}
		if l, ok := last[name]; !ok || binlogAtOrBefore(l.file, l.pos, r.file, r.pos) {
			last[name] = r
		}
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	tables := make([]*mysqlbinlog.Table, 0, len(last))
	for name, r := range last {
		t := &mysqlbinlog.Table{}
		if err := json.Unmarshal([]byte(r.def), t); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "the recorded definition of "+name)
		}
		tables = append(tables, t)
	}
	return tables, nil
}

func (h *mysqlHistory) Save(ctx context.Context, file string, pos uint32, tables []*mysqlbinlog.Table) error {
	wrap := func(err error) error { return errors.WrapError(errors.ErrMySQLQueryError, err) }
	tx, err := h.db.BeginTx(ctx, nil)
	if err != nil {
		return wrap(err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, t := range tables {
		def, err := json.Marshal(t)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "the definition of "+t.String())
		}
		if h.t.mysql() {
			if _, err := tx.ExecContext(ctx, "REPLACE INTO "+h.table+" VALUES (?, ?, ?, ?, ?)",
				h.applier, t.String(), file, pos, string(def)); err != nil {
				return wrap(err)
			}
			continue
		}
		if _, err := tx.ExecContext(ctx, h.t.rebind("DELETE FROM "+h.table+
			" WHERE applier_name = ? AND table_name = ? AND binlog_file = ? AND binlog_pos = ?"),
			h.applier, t.String(), file, pos); err != nil {
			return wrap(err)
		}
		if _, err := tx.ExecContext(ctx, h.t.rebind("INSERT INTO "+h.table+" VALUES (?, ?, ?, ?, ?)"),
			h.applier, t.String(), file, pos, string(def)); err != nil {
			return wrap(err)
		}
	}
	return wrap(tx.Commit())
}

// binlogAtOrBefore reports whether the binlog position f1:p1 is at or before
// f2:p2: files are ordered by their sequence numbers, such as 000153 of
// binlog.000153.
func binlogAtOrBefore(f1 string, p1 uint32, f2 string, p2 uint32) bool {
	if f1 == f2 {
		return p1 <= p2
	}
	n1, err1 := strconv.ParseUint(f1[strings.LastIndexByte(f1, '.')+1:], 10, 64)
	n2, err2 := strconv.ParseUint(f2[strings.LastIndexByte(f2, '.')+1:], 10, 64)
	if err1 != nil || err2 != nil {
		return f1 < f2
	}
	return n1 < n2
}
