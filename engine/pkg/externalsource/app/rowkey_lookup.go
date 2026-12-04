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
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// targetRowKeys reads the row keys of the target tables keyed by
// externalsource.RowKeyColumn, to which the builder applies the deletes and
// updates of a log capture.
type targetRowKeys struct {
	db *sql.DB
	t  TargetSQL
}

var _ externalsource.RowKeyLookup = (*targetRowKeys)(nil)

func (k *targetRowKeys) RowKeys(ctx context.Context, target *externalsource.TargetTable, hash string,
	deleted *externalsource.Tombstone,
) ([]string, error) {
	if target.Identities != nil {
		rows, err := target.Identities.ByHash(ctx, []string{hash})
		if err != nil {
			return nil, err
		}
		keys := make([]string, 0, len(rows[hash]))
		for _, row := range rows[hash] {
			keys = append(keys, row.Key)
		}
		return keys, nil
	}
	col := k.t.QuoteName(externalsource.RowKeyColumn)
	rangeCol := k.rangeColumn(col)
	live, args := k.live(deleted)
	// the keys of a hash run from hash#, '$' following '#'
	query := k.t.Rebind("SELECT " + col + " FROM " + k.t.Quote(target.Info.TableName.Schema, target.Info.TableName.Table) +
		" WHERE " + rangeCol + " >= ? AND " + rangeCol + " < ?" + live)
	rows, err := k.db.QueryContext(ctx, query, append([]any{hash + "#", hash + "$"}, args...)...)
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return keys, nil
}

// The hash#..hash$ interval is a byte-order interval. PostgreSQL locale
// collations can ignore/reorder punctuation and exclude every matching key.
// Apply C to the comparison, including existing targets with locale indexes.
func (k *targetRowKeys) rangeColumn(column string) string {
	if k.t.Name() == "PostgreSQL" {
		return column + ` COLLATE "C"`
	}
	return column
}

// live is the condition, and its arguments, that leaves out the rows deleted
// marks: a NULL marker marks none.
func (k *targetRowKeys) live(deleted *externalsource.Tombstone) (string, []any) {
	if deleted == nil {
		return "", nil
	}
	col := k.t.QuoteName(deleted.Column)
	return " AND (" + col + " IS NULL OR " + col + " <> ?)", []any{deleted.Value}
}

// rowKeyBatch bounds the contents one query of RowKeysOf reads the keys of.
const rowKeyBatch = 200

// RowKeysOf reads the keys of many contents at once, each the range of its
// hash, as RowKeys reads one (externalsource.RowKeyBatchLookup).
func (k *targetRowKeys) RowKeysOf(ctx context.Context, target *externalsource.TargetTable, hashes []string,
	deleted *externalsource.Tombstone,
) (map[string][]string, error) {
	if target.Identities != nil {
		rows, err := target.Identities.ByHash(ctx, hashes)
		if err != nil {
			return nil, err
		}
		keys := make(map[string][]string, len(rows))
		for hash, identities := range rows {
			for _, row := range identities {
				keys[hash] = append(keys[hash], row.Key)
			}
		}
		return keys, nil
	}
	col := k.t.QuoteName(externalsource.RowKeyColumn)
	rangeCol := k.rangeColumn(col)
	live, liveArgs := k.live(deleted)
	table := k.t.Quote(target.Info.TableName.Schema, target.Info.TableName.Table)
	out := make(map[string][]string, len(hashes))
	for start := 0; start < len(hashes); start += rowKeyBatch {
		batch := hashes[start:min(start+rowKeyBatch, len(hashes))]
		ranges := make([]string, len(batch))
		args := make([]any, 0, 2*len(batch))
		for i, hash := range batch {
			ranges[i] = "(" + rangeCol + " >= ? AND " + rangeCol + " < ?)"
			args = append(args, hash+"#", hash+"$")
		}
		rows, err := k.db.QueryContext(ctx, k.t.Rebind("SELECT "+col+" FROM "+table+" WHERE ("+strings.Join(ranges, " OR ")+")"+live),
			append(args, liveArgs...)...)
		if err != nil {
			return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		for rows.Next() {
			var key string
			if err := rows.Scan(&key); err != nil {
				rows.Close()
				return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			hash, _, _ := strings.Cut(key, "#")
			out[hash] = append(out[hash], key)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
	}
	return out, nil
}

// targetRowKeyLedger keeps the row key ledger of an applier in its
// checkpoint schema, created when a transaction first deletes a row of a
// table keyed by externalsource.RowKeyColumn.
type targetRowKeyLedger struct {
	db         *sql.DB
	t          targetSQL
	schema     string
	applier    string
	table      string
	precreated bool                 // shared consumers bind once-provisioned metadata without DDL
	recovery   *rowKeyRecoveryStore // only a running recovery job; nil in normal capture
}

var _ externalsource.RowKeyLedger = (*targetRowKeyLedger)(nil)

func newTargetRowKeyLedger(db *sql.DB, t targetSQL, schema, applier string, precreated bool) *targetRowKeyLedger {
	return &targetRowKeyLedger{
		db: db, t: t, schema: schema, applier: applier,
		table: t.quote(schema, "external_source_row_key_deletes"), precreated: precreated,
	}
}

func (l *targetRowKeyLedger) wrap(err error, what string) error {
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, what+" the row key ledger")
}

func (l *targetRowKeyLedger) Load(ctx context.Context) (map[string][]string, error) {
	if !l.precreated {
		if _, err := l.db.ExecContext(ctx, l.t.createSchema(l.schema)); err != nil {
			return nil, l.wrap(err, "create the schema of")
		}
		if _, err := l.db.ExecContext(ctx, l.t.createTableIfMissing(l.table, ` (
  applier_name VARCHAR(128) NOT NULL,
  txn_id VARCHAR(255) NOT NULL,
  deletes `+l.t.longTextType()+`,
  PRIMARY KEY (applier_name, txn_id))`)); err != nil {
			return nil, l.wrap(err, "create")
		}
	}
	rows, err := l.db.QueryContext(ctx, l.t.rebind("SELECT txn_id, deletes FROM "+l.table+" WHERE applier_name = ?"), l.applier)
	if err != nil {
		return nil, l.wrap(err, "load")
	}
	defer rows.Close()
	out := make(map[string][]string)
	for rows.Next() {
		var (
			txn     string
			deletes sql.NullString
		)
		if err := rows.Scan(&txn, &deletes); err != nil {
			return nil, l.wrap(err, "load")
		}
		var entries []string
		if err := json.Unmarshal([]byte(deletes.String), &entries); err != nil {
			return nil, l.wrap(err, "decode")
		}
		out[txn] = entries
	}
	if err := rows.Err(); err != nil {
		return nil, l.wrap(err, "load")
	}
	return out, nil
}

func (l *targetRowKeyLedger) Record(ctx context.Context, txn string, deletes []string) error {
	data, err := json.Marshal(deletes)
	if err != nil {
		return l.wrap(err, "encode")
	}
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return l.wrap(err, "record in")
	}
	defer func() { _ = tx.Rollback() }()
	if l.recovery != nil {
		if err := l.recovery.guardWrites(ctx, tx); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, l.t.rebind("DELETE FROM "+l.table+" WHERE applier_name = ? AND txn_id = ?"), l.applier, txn); err != nil {
		return l.wrap(err, "record in")
	}
	if _, err := tx.ExecContext(ctx, l.t.rebind("INSERT INTO "+l.table+" (applier_name, txn_id, deletes) VALUES (?, ?, ?)"),
		l.applier, txn, string(data)); err != nil {
		return l.wrap(err, "record in")
	}
	return l.wrap(tx.Commit(), "record in")
}

func (l *targetRowKeyLedger) Forget(ctx context.Context, txns []string) error {
	if len(txns) == 0 {
		return nil
	}
	var executor interface {
		ExecContext(context.Context, string, ...any) (sql.Result, error)
	} = l.db
	var tx *sql.Tx
	if l.recovery != nil {
		var err error
		tx, err = l.db.BeginTx(ctx, nil)
		if err != nil {
			return l.wrap(err, "begin recovery ledger cleanup")
		}
		defer tx.Rollback()
		if err := l.recovery.guardWrites(ctx, tx); err != nil {
			return err
		}
		executor = tx
	}
	for start := 0; start < len(txns); start += 200 {
		batch := txns[start:min(start+200, len(txns))]
		args := make([]any, 0, len(batch)+1)
		args = append(args, l.applier)
		marks := make([]string, len(batch))
		for i, txn := range batch {
			marks[i], args = "?", append(args, txn)
		}
		if _, err := executor.ExecContext(ctx, l.t.rebind("DELETE FROM "+l.table+" WHERE applier_name = ? AND txn_id IN ("+
			strings.Join(marks, ", ")+")"), args...); err != nil {
			return l.wrap(err, "forget in")
		}
	}
	if tx != nil {
		return l.wrap(tx.Commit(), "commit recovery ledger cleanup")
	}
	return nil
}

// targetRowKeyGates keeps the copy gates of an applier in its checkpoint
// schema.
type targetRowKeyGates struct {
	db      *sql.DB
	t       targetSQL
	schema  string
	applier string
	table   string
}

var _ externalsource.RowKeyGates = (*targetRowKeyGates)(nil)

func newTargetRowKeyGates(db *sql.DB, t targetSQL, schema, applier string) *targetRowKeyGates {
	return &targetRowKeyGates{
		db: db, t: t, schema: schema, applier: applier,
		table: t.quote(schema, "external_source_row_key_gates"),
	}
}

func (g *targetRowKeyGates) wrap(err error, what string) error {
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, what+" the row key copy gates")
}

func (g *targetRowKeyGates) Load(ctx context.Context) (map[string]string, error) {
	if _, err := g.db.ExecContext(ctx, g.t.createSchema(g.schema)); err != nil {
		return nil, g.wrap(err, "create the schema of")
	}
	if _, err := g.db.ExecContext(ctx, g.t.createTableIfMissing(g.table, ` (
  applier_name VARCHAR(128) NOT NULL,
  source_table VARCHAR(255) NOT NULL,
  gate VARCHAR(255) NOT NULL,
  PRIMARY KEY (applier_name, source_table))`)); err != nil {
		return nil, g.wrap(err, "create")
	}
	rows, err := g.db.QueryContext(ctx, g.t.rebind("SELECT source_table, gate FROM "+g.table+" WHERE applier_name = ?"), g.applier)
	if err != nil {
		return nil, g.wrap(err, "load")
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var table, gate string
		if err := rows.Scan(&table, &gate); err != nil {
			return nil, g.wrap(err, "load")
		}
		out[table] = gate
	}
	if err := rows.Err(); err != nil {
		return nil, g.wrap(err, "load")
	}
	return out, nil
}

func (g *targetRowKeyGates) Save(ctx context.Context, table, gate string) error {
	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return g.wrap(err, "save")
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, g.t.rebind("DELETE FROM "+g.table+" WHERE applier_name = ? AND source_table = ?"), g.applier, table); err != nil {
		return g.wrap(err, "save")
	}
	if _, err := tx.ExecContext(ctx, g.t.rebind("INSERT INTO "+g.table+" (applier_name, source_table, gate) VALUES (?, ?, ?)"),
		g.applier, table, gate); err != nil {
		return g.wrap(err, "save")
	}
	return g.wrap(tx.Commit(), "save")
}

// rowKeyTables returns the source tables among names whose target tables
// are keyed by externalsource.RowKeyColumn: those the mapping rules name it
// for, and those created so for having no key.
func rowKeyTables(ctx context.Context, o *Options, target *sql.DB, router *externalsource.Router, names []string) (map[string]bool, error) {
	out := map[string]bool{}
	for _, name := range names {
		rule, ok, err := router.Resolve(name)
		if err != nil || !ok {
			continue
		}
		has, _, err := targetHasRowKey(ctx, o, target, rule)
		if err != nil {
			return nil, err
		}
		if has {
			out[name] = true
		}
	}
	return out, nil
}
