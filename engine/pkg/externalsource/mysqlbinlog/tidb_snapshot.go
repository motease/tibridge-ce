// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// TiBridge CE contributions by TenSafe.

package mysqlbinlog

import (
	"context"
	"crypto/tls"
	"database/sql"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// TiDBSnapshot is a bounded reader of ordinary tables at one immutable TSO.
// The caller must verify the source cluster and maintain its GC protection
// until a downstream changefeed takes over the same boundary.
type TiDBSnapshot struct {
	db     *sql.DB
	tso    uint64
	tables []*Table
}

// TiDBSnapshotCursor resumes after the last key of a batch in one historical
// table. Persist it only after all rows in the batch commit at the target.
// It belongs to the same source cluster and task binding as the stored TSO.
type TiDBSnapshotCursor struct {
	TSO   uint64
	Table string
	Key   string
}

// OpenTiDBTableSnapshot verifies all requested tables and their explicit
// primary keys in the historical catalog. All reads, including on a
// replacement connection, use the same TSO. No current-catalog fallback is
// possible. Table names use DATABASE.TABLE.
func OpenTiDBTableSnapshot(ctx context.Context, address, user, password string, tlsCfg *tls.Config,
	readTimeout time.Duration, tso uint64, sources []string,
) (*TiDBSnapshot, error) {
	if len(sources) == 0 || readTimeout <= 0 {
		return nil, errUnsupported("TiDB table snapshot requires an explicit table list and positive read timeout")
	}
	db, err := OpenTiDBSnapshot(address, user, password, tlsCfg, readTimeout, tso)
	if err != nil {
		return nil, err
	}
	tables, err := describeTiDBSnapshotTables(ctx, db, sources)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return &TiDBSnapshot{db: db, tso: tso, tables: tables}, nil
}

func describeTiDBSnapshotTables(ctx context.Context, db *sql.DB, sources []string) ([]*Table, error) {
	var version string
	if err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if !strings.Contains(strings.ToLower(version), "-tidb-") {
		return nil, errUnsupported("fixed-TSO table snapshot requires an actual TiDB SQL endpoint")
	}
	tables, err := DescribeTables(ctx, db, sources)
	if err != nil {
		return nil, err
	}
	for _, table := range tables {
		for _, col := range table.Columns {
			if col.Generated != "" {
				return nil, errUnsupported("fixed-TSO table snapshot requires a table without generated columns: " + table.String())
			}
		}
		if err := verifyTiDBSnapshotKey(ctx, db, table); err != nil {
			return nil, err
		}
	}
	return tables, nil
}

const tiDBSnapshotPrimaryKeySQL = `SELECT COLUMN_NAME FROM information_schema.STATISTICS
 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' ORDER BY SEQ_IN_INDEX`

func verifyTiDBSnapshotKey(ctx context.Context, db *sql.DB, table *Table) error {
	// DescribeTables may choose a secondary unique index if the primary key
	// cannot be paged exactly. The bootstrap requires the actual primary key.
	invalid := func() error {
		return errUnsupported("fixed-TSO table snapshot requires a pageable primary key: " + table.String())
	}
	if len(table.Key) == 0 {
		return invalid()
	}
	rows, err := db.QueryContext(ctx, tiDBSnapshotPrimaryKeySQL, table.Schema, table.Name)
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	i := 0
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		if i >= len(table.Key) || column != table.Columns[table.Key[i]].Name {
			return invalid()
		}
		i++
	}
	if err := rows.Err(); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if i != len(table.Key) {
		return invalid()
	}
	for j := range table.Columns {
		table.Columns[j].PrimaryKey = slices.Contains(table.Key, j)
	}
	return nil
}

// Tables returns independent copies of the verified historical definitions,
// including empty tables, so a caller can preflight every target before writes.
func (s *TiDBSnapshot) Tables() []*Table {
	tables := make([]*Table, 0, len(s.tables))
	for _, table := range s.tables {
		copy := *table
		copy.Columns = slices.Clone(table.Columns)
		copy.Key = slices.Clone(table.Key)
		tables = append(tables, &copy)
	}
	return tables
}

// ShowCreateTable retrieves a verified table definition through the same historical pool.
func (s *TiDBSnapshot) ShowCreateTable(ctx context.Context, name string) (string, error) {
	for _, table := range s.tables {
		if table.String() == name {
			var shown, definition string
			if err := s.db.QueryRowContext(ctx, "SHOW CREATE TABLE "+table.quoted()).Scan(&shown, &definition); err != nil {
				return "", errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			if shown != table.Name {
				return "", errUnsupported("TiDB historical table name changed: " + name)
			}
			return definition, nil
		}
	}
	return "", errUnsupported("table was not included in the fixed-TSO snapshot: " + name)
}

// ScanTable reads ordered batches from a verified table. An all-zero cursor
// starts at the first key. The callback receives a distinct row slice and
// the cursor for its last row. Scanning does not advance any checkpoint.
func (s *TiDBSnapshot) ScanTable(ctx context.Context, name string, after TiDBSnapshotCursor, batchRows int,
	apply func(context.Context, []externalsource.RowChange, TiDBSnapshotCursor) error,
) error {
	if batchRows <= 0 || batchRows > 10000 || apply == nil {
		return errUnsupported("fixed-TSO snapshot requires batch rows between 1 and 10000 and a batch consumer")
	}
	for _, table := range s.tables {
		if table.String() == name {
			return s.scanTable(ctx, table, after, batchRows, apply)
		}
	}
	return errUnsupported("table was not included in the fixed-TSO snapshot: " + name)
}

func (s *TiDBSnapshot) scanTable(ctx context.Context, table *Table, after TiDBSnapshotCursor, batchRows int,
	apply func(context.Context, []externalsource.RowChange, TiDBSnapshotCursor) error,
) error {
	var from []string
	if after != (TiDBSnapshotCursor{}) {
		if after.TSO != s.tso || after.Table != table.String() || after.Key == "" {
			return errUnsupported("snapshot cursor does not match the fixed TSO and table")
		}
		var err error
		if from, err = decodeKey(table, after.Key); err != nil {
			return errUnsupported("invalid key for the fixed-TSO snapshot cursor")
		}
		if _, err := keyArgs(table, from); err != nil {
			return errUnsupported("invalid key value for the fixed-TSO snapshot cursor")
		}
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	defer conn.Close()
	columns := make([]string, len(table.Columns))
	for i, col := range table.Columns {
		columns[i] = quoteIdent(col.Name)
	}
	query := "SELECT " + strings.Join(columns, ", ") + " FROM " + table.quoted()
	c := &copier{conn: conn, cfg: &Config{SnapshotChunkRows: batchRows, Location: time.UTC}, table: table}
	return c.copyKeyed(ctx, query, from, func(ctx context.Context, rows []externalsource.RowChange, size int, key string) error {
		if size > 8<<20 {
			return errUnsupported("fixed-TSO snapshot batch exceeds the decoded value budget")
		}
		last := rows[len(rows)-1].After
		for _, i := range table.Key {
			if !table.Columns[i].binary() && !utf8.ValidString(last[i].Value) {
				return errUnsupported("fixed-TSO snapshot cannot checkpoint a non-UTF-8 text key")
			}
		}
		for i := range rows {
			for j := range rows[i].After {
				value := &rows[i].After[j]
				value.Raw = !value.Null && table.Columns[j].binary()
			}
		}
		return apply(ctx, rows, TiDBSnapshotCursor{TSO: s.tso, Table: table.String(), Key: key})
	})
}

// Close releases the historical pool.
func (s *TiDBSnapshot) Close() error { return s.db.Close() }
