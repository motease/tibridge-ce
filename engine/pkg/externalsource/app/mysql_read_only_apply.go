// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"reflect"
	"strings"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
)

func (t *MySQLReadOnlyTask) publish(ctx context.Context, baseline *mysqlbinlog.ReadOnlySnapshot) error {
	if t.checkpoint != nil {
		return mysqlReadOnlyRefused("published task cannot silently replace its baseline")
	}
	point := baseline.Checkpoint()
	// View definitions guard capture; the materialized baseline contains only
	// base tables. Derived results are written by the same transaction below.
	base := t.cfg.Source
	base.Views = nil
	var clockNext *mysqlReadOnlyClockState
	err := ReconcileMySQLSnapshot(ctx, t.cfg.Options, t.cfg.Target, t.cfg.Router, base, nil, point.Position, MySQLSnapshotRepairHooks{
		Materialized: baseline,
		BeforeWrite: func(ctx context.Context, tx *sql.Tx) error {
			if err := t.checkTextKeySession(ctx, tx); err != nil {
				return err
			}
			receipt, err := t.lockReceipt(ctx, tx)
			if err != nil {
				return err
			}
			if receipt.phase != "pending" {
				return mysqlReadOnlyRefused("baseline requires a pending receipt")
			}
			return t.guardProjection(ctx, tx)
		},
		Publish: func(ctx context.Context, tx *sql.Tx) error {
			if t.clockProjection != nil {
				if t.clockState == nil {
					return mysqlReadOnlyRefused("clock publication has no frozen initial state")
				}
				stamp := t.clockState.InitialTimestamp
				if err := t.clockProjection.RefreshClock(ctx, tx, stamp); err != nil {
					return err
				}
				var err error
				clockNext, err = t.saveClockState(ctx, tx, stamp, &point, baseline.Digest())
				if err != nil {
					return err
				}
			} else if err := t.refreshProjection(ctx, tx, nil); err != nil {
				return err
			}
			return t.saveReceipt(ctx, tx, point, baseline.Digest())
		},
	})
	if err != nil {
		return err
	}
	t.checkpoint = &point
	if t.clockProjection != nil {
		t.clockState = clockNext
	}
	return nil
}

func (t *MySQLReadOnlyTask) apply(ctx context.Context, txn *externalsource.Txn, before, after string) error {
	if t.checkpoint == nil || t.checkpoint.GTIDs != before || txn == nil || txn.SourceCommitID == "" || txn.Snapshot || txn.Checkpoint != nil || len(txn.Undecoded) != 0 {
		return mysqlReadOnlyRefused("incremental write lacks its acknowledged complete transaction boundary")
	}
	seen, err := gomysql.ParseMysqlGTIDSet(before)
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	one, err := gomysql.ParseMysqlGTIDSet(txn.SourceCommitID)
	if err != nil {
		return mysqlReadOnlyError(err)
	}
	if seen.Contain(one) {
		return mysqlReadOnlyRefused("incremental write repeats acknowledged GTID")
	}
	if err := seen.Update(txn.SourceCommitID); err != nil {
		return mysqlReadOnlyError(err)
	}
	if seen.String() != after {
		return mysqlReadOnlyRefused("incremental coverage differs from its transaction")
	}
	point := mysqlbinlog.ReadOnlyCheckpoint{Version: 1, GTIDs: after, PurgedGTIDs: t.checkpoint.PurgedGTIDs, Position: txn.Position}
	var clockNext *mysqlReadOnlyClockState
	err = t.targetTransaction(ctx, func(ctx context.Context, tx *sql.Tx) error {
		receipt, err := t.lockReceipt(ctx, tx)
		if err != nil {
			return err
		}
		if receipt.phase != "published" {
			return mysqlReadOnlyRefused("incremental write requires a published receipt")
		}
		for _, table := range t.tables {
			if err := guardMySQLReadOnlyTable(ctx, tx, table.target); err != nil {
				return err
			}
		}
		if err := t.guardProjection(ctx, tx); err != nil {
			return err
		}
		finish := func(ctx context.Context) error { return t.refreshProjection(ctx, tx, txn) }
		var stamp string
		if t.clockProjection != nil {
			stamp, err = t.clockProjection.SampleClock(ctx)
			if err != nil {
				return err
			}
			finish = func(ctx context.Context) error { return t.clockProjection.RefreshClock(ctx, tx, stamp) }
		} else if prepared, ok := t.cfg.Projection.(MySQLReadOnlyPreparedProjection); ok {
			finish, err = prepared.Prepare(ctx, tx, txn)
			if err != nil {
				return err
			}
			if finish == nil {
				return mysqlReadOnlyRefused("projection preparation returned no completion")
			}
		}
		for _, row := range txn.Rows {
			index, ok := t.bySource[row.SourceTable]
			if !ok || row.Quarantined || row.Upsert || len(row.LOBs) != 0 {
				return mysqlReadOnlyRefused("incremental row is not an admitted complete base-table mutation")
			}
			table := t.tables[index]
			if row.Op != externalsource.OpInsert && row.Op != externalsource.OpUpdate && row.Op != externalsource.OpDelete {
				return mysqlReadOnlyRefused("unsupported row operation")
			}
			if row.Op != externalsource.OpInsert {
				values, err := mysqlReadOnlyValues(table.source, row.Before, t.cfg.Options.MaxRowBytes)
				if err != nil {
					return err
				}
				keys := make([]string, len(table.source.Key))
				args := make([]any, len(keys))
				for i, k := range table.source.Key {
					parameter, err := mysqlbinlog.ReadOnlyKeyParameter(table.source.Columns[k])
					if err != nil {
						return err
					}
					keys[i] = mysqlRepairNames([]string{table.source.Columns[k].Name}, "") + "=" + parameter
					args[i] = values[k]
				}
				result, err := tx.ExecContext(ctx, "DELETE FROM "+table.name+" WHERE "+strings.Join(keys, " AND "), args...)
				if err != nil {
					return mysqlReadOnlyError(err)
				}
				count, err := result.RowsAffected()
				if err != nil {
					return mysqlReadOnlyError(err)
				}
				if count != 1 {
					return mysqlReadOnlyRefused("target row missing before source update/delete")
				}
			}
			if row.Op != externalsource.OpDelete {
				values, err := mysqlReadOnlyValues(table.source, row.After, t.cfg.Options.MaxRowBytes)
				if err != nil {
					return err
				}
				names := make([]string, len(table.source.Columns))
				for i, col := range table.source.Columns {
					names[i] = col.Name
				}
				query := "INSERT INTO " + table.name + " (" + mysqlRepairNames(names, "") + ") VALUES (" + strings.TrimSuffix(strings.Repeat("?,", len(values)), ",") + ")"
				if _, err := tx.ExecContext(ctx, query, values...); err != nil {
					return mysqlReadOnlyError(err)
				}
			}
		}
		if err := finish(ctx); err != nil {
			return err
		}
		if t.clockProjection != nil {
			clockNext, err = t.saveClockState(ctx, tx, stamp, &point, receipt.digest)
			if err != nil {
				return err
			}
		}
		return t.saveReceipt(ctx, tx, point, receipt.digest)
	})
	if err != nil {
		return err
	}
	t.checkpoint = &point
	if t.clockProjection != nil {
		t.clockState = clockNext
	}
	return nil
}

// idle is called only by the verified capture's serial delivery loop. It
// keeps the entire source receipt byte-for-byte unchanged; only clock state and
// all derived outputs commit. A new owner reloads both after an uncertain commit.
func (t *MySQLReadOnlyTask) idle(ctx context.Context, point mysqlbinlog.ReadOnlyCheckpoint) error {
	if t.clockProjection == nil || t.checkpoint == nil || !reflect.DeepEqual(t.checkpoint, &point) {
		return mysqlReadOnlyRefused("clock idle lacks its acknowledged complete source checkpoint")
	}
	var next *mysqlReadOnlyClockState
	err := t.targetTransaction(ctx, func(ctx context.Context, tx *sql.Tx) error {
		receipt, err := t.lockReceipt(ctx, tx)
		if err != nil {
			return err
		}
		if receipt.phase != "published" {
			return mysqlReadOnlyRefused("clock idle requires a published baseline")
		}
		for _, table := range t.tables {
			if err := guardMySQLReadOnlyTable(ctx, tx, table.target); err != nil {
				return err
			}
		}
		if err := t.guardProjection(ctx, tx); err != nil {
			return err
		}
		stamp, err := t.clockProjection.SampleClock(ctx)
		if err != nil {
			return err
		}
		if err := t.clockProjection.RefreshClock(ctx, tx, stamp); err != nil {
			return err
		}
		next, err = t.saveClockState(ctx, tx, stamp, &point, receipt.digest)
		return err
	})
	if err != nil {
		return err
	}
	t.clockState = next
	return nil
}

func mysqlReadOnlyValues(table *mysqlbinlog.Table, columns []externalsource.Column, maxBytes int64) ([]any, error) {
	if len(columns) != len(table.Columns) {
		return nil, mysqlReadOnlyRefused("row image does not contain every source column")
	}
	values := make([]any, len(columns))
	size := int64(256)
	for i, col := range columns {
		expected := table.Columns[i]
		if col.Name != expected.Name || col.Bits {
			return nil, mysqlReadOnlyRefused("row image columns differ from admitted schema")
		}
		size += int64(len(col.Value))
		if maxBytes > 0 && size > maxBytes {
			return nil, mysqlReadOnlyRefused("incremental row exceeds max row bytes")
		}
		if col.Null {
			if !expected.Nullable {
				return nil, mysqlReadOnlyRefused("NULL in non-null source column")
			}
			continue
		}
		if expected.PrimaryKey && expected.DataType == "varchar" {
			if col.Raw {
				return nil, mysqlReadOnlyRefused("text primary key requires an ordinary UTF-8 row image")
			}
			if err := mysqlbinlog.ValidateReadOnlyTextKeyValue(expected, col.Value); err != nil {
				return nil, err
			}
		}
		switch expected.DataType {
		case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
			values[i] = []byte(col.Value)
		default:
			values[i] = col.Value
		}
	}
	return values, nil
}
