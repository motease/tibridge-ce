// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbbootstrap

import (
	"context"
	"database/sql"
	"fmt"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/sink/mysql"
	"github.com/stretchr/testify/require"
)

func TestMySQLBootstrapRouteUsesNativeMySQLDDLAndUTC(t *testing.T) {
	for _, scheme := range []string{"mysql+ssl", "tidb", "tidb+ssl"} {
		t.Run(scheme, func(t *testing.T) {
			uri, err := url.Parse(scheme + "://app:secret@127.0.0.1:3306/?ssl-ca=/etc/sql/ca.pem")
			require.NoError(t, err)
			uri, err = normalizeTargetURI(uri)
			require.NoError(t, err)
			require.Equal(t, scheme, uri.Scheme)
			require.Empty(t, uri.Query().Get("ddl-policy"))
			require.Equal(t, "UTC", uri.Query().Get("time-zone"))
			request, err := nativeChangefeedRequest(Config{
				Changefeed: "fixed-bootstrap", Keyspace: common.DefaultKeyspaceName, StartTS: 123,
				Routes: []Route{{Source: "app.original", TargetSchema: "downstream", TargetTable: "replica"}},
			}, uri)
			require.NoError(t, err)
			require.Equal(t, uri.String(), request.SinkURI)
			require.Equal(t, uint64(123), request.StartTs)
			require.Equal(t, []string{"app.original"}, request.ReplicaConfig.Filter.Rules)
			require.Equal(t, "downstream", request.ReplicaConfig.Sink.DispatchRules[0].TargetSchema)
			require.Equal(t, "replica", request.ReplicaConfig.Sink.DispatchRules[0].TargetTable)
		})
	}
}

func TestMySQLBootstrapRejectsAmbiguousTargetOptions(t *testing.T) {
	for _, test := range []struct{ uri, reason string }{
		{"mysql://app@host", "explicit TCP"},
		{"mysql://app@host:3306/other", "no database path"},
		{"tidb://app@host", "explicit TCP"},
		{"mysql://app@host:3306?time-zone=+08%3A00", "must use UTC"},
		{"mysql://app@host:3306?safe-mode=false", "unsupported MySQL"},
		{"mysql://app@host:3306?dry-run=true", "unsupported MySQL"},
		{"mysql://app@host:3306?where-clause=false", "unsupported MySQL"},
		{"mysql://app@host:3306?ssl-ca=relative.pem", "absolute paths"},
		{"mysql+ssl://app@host:3306", "TLS needs a CA"},
		{"tidb+ssl://app@host:4000", "TLS needs a CA"},
		{"mysql://app@host:3306?ssl-ca=/ca.pem&ssl-key=/key.pem", "supplied together"},
		{"mysql://app@host:3306?time-zone=UTC&time-zone=UTC", "must be unique"},
	} {
		t.Run(test.reason, func(t *testing.T) {
			uri, err := url.Parse(test.uri)
			require.NoError(t, err)
			_, err = normalizeTargetURI(uri)
			require.ErrorContains(t, err, test.reason)
		})
	}
}

func TestMySQLBootstrapRejectsConnectionToDifferentServerBeforeCatalog(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	target := &mySQLSnapshotTarget{uuid: "51be8c47-3847-4ecb-9176-c7845054a394"}
	mock.ExpectBegin()
	mock.ExpectQuery(mySQLTargetIdentity).WillReturnRows(sqlmock.NewRows([]string{"uuid", "version", "comment", "names", "read", "super"}).
		AddRow("d7be2026-3cfd-408b-8882-707dec4311e9", "8.4.13", "MySQL Community Server", 0, false, false))
	mock.ExpectRollback()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = target.protectTable(ctx, tx, nil, "dst.orders")
	require.ErrorContains(t, err, "UUID changed")
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestTiDBBootstrapRejectsChangedTargetBeforeCatalog(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	target := &mySQLSnapshotTarget{tidbClusterID: 100}
	mock.ExpectBegin()
	mock.ExpectQuery(tiDBTargetIdentity).
		WillReturnRows(sqlmock.NewRows([]string{"id", "super_read_only", "restricted_read_only", "metadata_lock"}).
			AddRow("101", "OFF", "OFF", "ON"))
	mock.ExpectRollback()
	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	_, err = target.protectTable(t.Context(), tx, nil, "dst.orders")
	require.ErrorContains(t, err, "target cluster ID changed")
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMySQLBootstrapRequiresExactTypesAndNumericPrimaryKey(t *testing.T) {
	source := mysqlbinlog.Table{Key: []int{0, 1}, Columns: []mysqlbinlog.Column{
		{Name: "id", DataType: "bigint", ColumnType: "bigint(20) unsigned", PrimaryKey: true},
		{Name: "sequence", DataType: "int", ColumnType: "int(11)", Precision: 11, PrimaryKey: true},
		{Name: "note", DataType: "varchar", ColumnType: "varchar(20)", Charset: "utf8mb4", Collation: "utf8mb4_bin", Nullable: true},
		{Name: "amount", DataType: "decimal", ColumnType: "decimal(18,5)", Precision: 18, Scale: 5, Nullable: true},
		{Name: "flag", DataType: "tinyint", ColumnType: "tinyint(1)", Precision: 1, Nullable: true},
	}}
	newTarget := func() mysqlbinlog.Table {
		columns := append([]mysqlbinlog.Column(nil), source.Columns...)
		columns[0].ColumnType, columns[1].ColumnType = "bigint unsigned", "int"
		columns[1].Precision, columns[4].Precision = 10, 3
		return mysqlbinlog.Table{Key: []int{0, 1}, Columns: columns}
	}
	target := newTarget()
	require.True(t, matchesMySQLShape(&source, &target))
	target.Columns[0].Name, target.Columns[2].Name = "ID", "Note"
	require.True(t, matchesMySQLShape(&source, &target))
	require.Equal(t, "ID", target.Columns[0].Name)
	require.Equal(t, "Note", target.Columns[2].Name)
	require.True(t, matchesMySQLShape(&source, &target, "NOTE"))
	for _, test := range []struct {
		name   string
		change func(*mysqlbinlog.Table)
	}{
		{"different name", func(t *mysqlbinlog.Table) { t.Columns[0].Name = "order_id" }},
		{"signed", func(t *mysqlbinlog.Table) { t.Columns[0].ColumnType = "bigint" }},
		{"not null", func(t *mysqlbinlog.Table) { t.Columns[2].Nullable = false }},
		{"short text", func(t *mysqlbinlog.Table) { t.Columns[2].ColumnType = "varchar(19)" }},
		{"decimal precision", func(t *mysqlbinlog.Table) { t.Columns[3].Precision = 17 }},
		{"decimal scale", func(t *mysqlbinlog.Table) { t.Columns[3].Scale = 4 }},
		{"collation", func(t *mysqlbinlog.Table) { t.Columns[2].Collation = "utf8mb4_0900_ai_ci" }},
		{"generated", func(t *mysqlbinlog.Table) { t.Columns[2].Generated = "cast(id as char)" }},
		{"different key order", func(t *mysqlbinlog.Table) { t.Key = []int{1, 0} }},
		{"not primary", func(t *mysqlbinlog.Table) { t.Columns[1].PrimaryKey = false }},
	} {
		t.Run(test.name, func(t *testing.T) {
			target := newTarget()
			test.change(&target)
			require.False(t, matchesMySQLShape(&source, &target))
		})
	}
}

func TestMySQLBootstrapWriterChecksActualTransactionBeforeReplace(t *testing.T) {
	model, err := externalsource.TableInfoFromCreateSQL("CREATE TABLE orders (id bigint primary key)", 1)
	require.NoError(t, err)
	info := common.WrapTableInfo("app", model).CloneWithRouting("dst", "replica")
	ctx := context.Background()
	id := common.NewChangeFeedIDWithName("snapshot-mysql", common.DefaultKeyspaceName)
	stats := metrics.NewStatistics(id, common.DefaultKeyspaceID, "TiDBSnapshot")
	defer stats.Close()
	for _, permitted := range []bool{false, true} {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		cfg := mysql.New()
		cfg.SafeMode = true
		cfg.MultiStmtEnable = true
		cfg.CachePrepStmts = false
		cfg.BatchDMLEnable = false
		cfg.DMLMaxRetry = 1
		event, err := snapshotEvent(externalsource.NewConverter(externalsource.BinaryRaw), info,
			[]externalsource.RowChange{{SourceTable: "app.orders", Op: externalsource.OpInsert,
				After: []externalsource.Column{{Name: "id", Value: "42", Key: true}}}}, 123, false)
		require.NoError(t, err)
		w := mysql.NewWriter(ctx, -1, db, cfg, id, stats, nil)
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT @@server_uuid").WillReturnRows(sqlmock.NewRows([]string{"server_uuid"}).AddRow("target"))
		if permitted {
			mock.ExpectExec("^REPLACE INTO `dst`\\.`replica`").WithArgs(int64(42)).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()
		} else {
			mock.ExpectRollback()
		}
		got := w.FlushSnapshotPage(event, func(ctx context.Context, tx *sql.Tx) error {
			var actual string
			if err := tx.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&actual); err != nil {
				return err
			}
			require.Equal(t, "target", actual)
			if !permitted {
				return bootstrapConfigError("different target")
			}
			return nil
		})
		if permitted {
			require.NoError(t, got)
		} else {
			require.ErrorContains(t, got, "different target")
		}
		require.NoError(t, mock.ExpectationsWereMet())
		w.Close()
		_ = db.Close()
	}
}

// Exercise the native SQL sink against an isolated schema in a test MySQL-compatible database.
func TestNativeTargetColumnsWriter(t *testing.T) {
	dsn := os.Getenv("TIBRIDGE_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("test SQL endpoint not configured")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	defer db.Close()
	schema := fmt.Sprintf("tb_owned_%d", time.Now().UnixNano())
	_, err = db.Exec("CREATE DATABASE " + schema)
	require.NoError(t, err)
	defer func() { _, err := db.Exec("DROP DATABASE " + schema); require.NoError(t, err) }()
	const shape = " (id bigint PRIMARY KEY COMMENT 'Stable identity', amount bigint COMMENT 'Replicated value',remark varchar(30) DEFAULT 'new' COMMENT 'Downstream note') COMMENT='Managed column replication fixture'"
	_, err = db.Exec("CREATE TABLE " + schema + ".replica" + shape)
	require.NoError(t, err)
	model, err := externalsource.TableInfoFromCreateSQL("CREATE TABLE original"+shape, 1)
	require.NoError(t, err)
	info := common.WrapTableInfo("app", model).CloneWithRouting(schema, "replica")
	_, err = info.TargetColumnMask([]string{"ID"})
	require.Error(t, err)
	cfg := mysql.New()
	cfg.SafeMode = true
	cfg.MultiStmtEnable = false
	cfg.CachePrepStmts = false
	cfg.DMLMaxRetry = 1
	cfg.IgnoreTargetColumns = map[string][]string{"app.original": {"REMARK"}}
	id := common.NewChangeFeedIDWithName("owned-test", common.DefaultKeyspaceName)
	stats := metrics.NewStatistics(id, common.DefaultKeyspaceID, "TiDB")
	defer stats.Close()
	w := mysql.NewWriter(t.Context(), 0, db, cfg, id, stats, nil)
	defer w.Close()
	write := func(kind common.RowType, amounts ...int64) {
		ev := commonEvent.NewDMLEvent(common.NewDispatcherID(), 1, 123, 124, info)
		data := chunk.NewChunkWithCapacity(info.GetFieldSlice(), len(amounts))
		for _, v := range amounts {
			data.AppendInt64(0, 1)
			data.AppendInt64(1, v)
			data.AppendString(2, "source")
		}
		ev.RowTypes = []common.RowType{kind}
		if kind == common.RowTypeUpdate {
			ev.RowTypes = append(ev.RowTypes, kind)
		}
		ev.Length = 1
		ev.SetRows(data)
		require.NoError(t, w.Flush([]*commonEvent.DMLEvent{ev}))
	}
	check := func(n int, want string) {
		var v int
		var note string
		require.NoError(t, db.QueryRow("SELECT amount,remark FROM "+schema+".replica WHERE id=1").Scan(&v, &note))
		require.Equal(t, n, v)
		require.Equal(t, want, note)
	}
	write(common.RowTypeInsert, 10)
	check(10, "new")
	_, err = db.Exec("UPDATE " + schema + ".replica SET remark='local' WHERE id=1")
	require.NoError(t, err)
	write(common.RowTypeUpdate, 10, 12)
	check(12, "local")
	write(common.RowTypeInsert, 12)
	check(12, "local")
	write(common.RowTypeDelete, 12)
	var count int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+schema+".replica").Scan(&count))
	require.Zero(t, count)
}
