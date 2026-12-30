// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/lib/pq"
)

func TestNativeMySQLTriggerPreflight(t *testing.T) {
	for _, tc := range []struct {
		name, source string
		count        int
		catalogErr   bool
		want         string
	}{
		{"trigger", "tidb", 2, false, "dst.orders（2 个）"},
		{"safe", "tidb", 0, false, ""},
		{"catalog failure", "tidb", 0, true, "无法检查 MySQL 目标表 dst.orders 的触发器"},
		{"external source", "oracle", 2, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			task := Task{Engine: tc.source, TargetEngine: "mysql", TargetTableMode: TargetTableModeExisting,
				Incremental: &IncrementalStart{Mode: "position"},
				Objects:     []Object{{Source: "src.sales", Kind: "table", TargetSchema: "dst", TargetTable: "orders"}}}
			mock.ExpectQuery("FROM information_schema.TABLES").WithArgs("dst", "orders").
				WillReturnRows(sqlmock.NewRows([]string{"TABLE_SCHEMA", "TABLE_NAME"}).AddRow("dst", "orders"))
			if tc.source == "tidb" {
				query := mock.ExpectQuery("FROM INFORMATION_SCHEMA.TRIGGERS").WithArgs("dst", "orders")
				if tc.catalogErr {
					query.WillReturnError(errors.New("cannot query catalog secret_value"))
				} else {
					query.WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(tc.count))
				}
			}
			got := mappedTargetTablesCheck(t.Context(), db, task, "secret_value")
			if got.OK != (tc.want == "") || !strings.Contains(got.Detail, tc.want) || strings.Contains(got.Detail, "secret_value") {
				t.Fatalf("unexpected preflight: %+v", got)
			}
			if tc.name == "trigger" && (!strings.Contains(got.Detail, "重放") || !strings.Contains(got.Detail, "无触发器")) {
				t.Fatalf("missing replay and remediation guidance: %s", got.Detail)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOracleSQLServerNumericPreflight(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	objects := []Object{
		{Source: "APP.LEGACY", TargetSchema: "app", TargetTable: "legacy"},
		{Source: "APP.COPY", TargetSchema: "app", TargetTable: "copy",
			ColumnTypes:   map[string]string{"val": "DECIMAL(38,0)", "as_text": "VARCHAR(100)", "bad_override": "DECIMAL(39,0)"},
			IgnoreColumns: []string{"ignored"}},
	}
	mock.ExpectQuery("SELECT COUNT").WithArgs("app", "legacy").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
	mock.ExpectQuery("SELECT COUNT").WithArgs("app", "copy").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
	missing, err := missingSQLServerTargets(ctx, conn, objects)
	if err != nil || len(missing) != 1 || missing[0].Source != "APP.COPY" {
		t.Fatalf("unexpected missing tables: %+v, %v", missing, err)
	}
	mock.ExpectQuery("FROM ALL_TAB_COLS").WithArgs("APP", "COPY").
		WillReturnRows(sqlmock.NewRows([]string{"name", "type", "precision", "scale"}).
			AddRow("FREE_NUMBER", "NUMBER", nil, nil).
			AddRow("WIDE_INTEGER", "NUMBER", 38, -1).
			AddRow("WIDE_FRACTION", "NUMBER", 4, 39).
			AddRow("ORACLE_FLOAT", "FLOAT", 126, nil).
			AddRow("AMOUNT", "NUMBER", 38, 19).
			AddRow("SIGNED_SCALE", "NUMBER", 36, -2).
			AddRow("SMALL_FLOAT", "FLOAT", 49, nil).
			AddRow("VAL", "NUMBER", nil, nil).
			AddRow("AS_TEXT", "NUMBER", nil, nil).
			AddRow("IGNORED", "NUMBER", nil, nil))
	failures, err := oracleSQLServerNumericFailures(ctx, conn, "", missing)
	if err != nil || len(failures) != 1 || failures[0].Object != "APP.COPY" {
		t.Fatalf("unexpected preflight failures: %+v, %v", failures, err)
	}
	for _, want := range []string{"FREE_NUMBER", "WIDE_INTEGER", "DECIMAL(39,0)", "WIDE_FRACTION", "DECIMAL(39,39)", "ORACLE_FLOAT", "bad_override", "显式选择"} {
		if !strings.Contains(failures[0].Reason, want) {
			t.Errorf("missing %q in %s", want, failures[0].Reason)
		}
	}
	for _, accepted := range []string{"AMOUNT", "SIGNED_SCALE", "SMALL_FLOAT", "VAL", "AS_TEXT", "IGNORED"} {
		if strings.Contains(failures[0].Reason, accepted) {
			t.Errorf("unexpected failure for %q in %s", accepted, failures[0].Reason)
		}
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestOracleSQLServerUnicodePreflight(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	objects := []Object{{Source: "APP.TEXT", TargetSchema: "replica", TargetTable: "text",
		Columns: map[string]string{"NVAR": "national_variable"}, IgnoreColumns: []string{"IGNORED"},
		IgnoreTargetColumns: []string{"omitted"}}}
	meta := []Check{{oracleOutputColumns: &oracleOutputMetadata{source: "APP.TEXT", columns: []oracleColumn{
		{"NVAR", "NVARCHAR2"}, {"LONG_TEXT", "NCLOB"}, {"BODY", "CLOB"}, {"IGNORED", "VARCHAR2"},
		{"OMITTED", "VARCHAR2"}, {"ID", "NUMBER"},
	}}}}
	mock.ExpectQuery("FROM sys.columns").WithArgs("replica", "text").
		WillReturnRows(sqlmock.NewRows([]string{"column", "collation", "version"}).
			AddRow("national_variable", "Chinese_PRC_CI_AS", 0).
			AddRow("long_text", "Latin1_General_100_CI_AS_SC", 2).
			AddRow("body", "Japanese_XJIS_140_CI_AS", 3).
			AddRow("ignored", "Chinese_PRC_CI_AS", 0).
			AddRow("omitted", "Chinese_PRC_CI_AS", 0).
			AddRow("id", "Chinese_PRC_CI_AS", 0))
	got := sqlServerUnicodeTargetChecks(t.Context(), db, objects, meta)
	if len(got) != 1 || !got[0].OK || got[0].Level != CheckWarning ||
		!strings.HasSuffix(got[0].Detail, "\nreplica.text.national_variable (Chinese_PRC_CI_AS)") ||
		strings.Count(got[0].Detail, "\n") != 1 {
		t.Fatalf("unexpected preflight checks: %+v", got)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestTargetSinkURLDialects(t *testing.T) {
	endpoint := Endpoint{
		Address: "db.example.test:2345", User: "capture", Password: "unused-secret",
		Service: "FREEPDB1", Database: "app",
	}
	for _, test := range []struct {
		source, target, engine, scheme, path, database, checkpoint, bind string
	}{
		{"oracle", "", "tidb", "mysql", "/", "", "tidb_cdc", "?"},
		{"tidb", "tidb", "tidb", "tidb", "/", "", "tidb_cdc", "?"},
		{"mysql", "mysql", "mysql", "mysql", "/", "", "tidb_cdc", "?"},
		{"postgres", "oracle", "oracle", "oracle", "/FREEPDB1", "", "CAPTURE", ":2"},
		{"postgres", "postgres", "postgres", "postgres", "/app", "", "tidb_cdc", "$2"},
		{"oracle", "mssql", "mssql", "sqlserver", "/", "app", "tidb_cdc", "@p2"},
	} {
		t.Run(test.source+"/"+test.engine, func(t *testing.T) {
			task := Task{Engine: test.source, TargetEngine: test.target, Target: endpoint}
			u := targetSinkURL(task)
			if u.Scheme != test.scheme || u.Host != endpoint.Address || u.Path != test.path ||
				u.Query().Get("database") != test.database || u.User.Username() != endpoint.User ||
				targetEngine(task) != test.engine || targetCheckpointSchema(task) != test.checkpoint ||
				targetParameter(task, 2) != test.bind {
				t.Fatalf("incorrect downstream configuration: %s", u)
			}
			if _, ok := u.User.Password(); ok {
				t.Fatal("downstream comparison URI contains an embedded credential")
			}
			if test.engine == "oracle" && u.Query().Get("oracle-strict") != "true" {
				t.Fatal("Oracle downstream must use strict mode")
			}
		})
	}
}

func TestTargetCheckpointRowSQL(t *testing.T) {
	task := Task{TargetEngine: "oracle", Target: Endpoint{User: "capture"}}
	want := `SELECT position_file,TO_CHAR(position_offset),TO_CHAR(commit_seq),source_commit_time,updated_at FROM "CAPTURE"."external_source_checkpoint" WHERE applier_name=:1`
	if got := checkpointRowSQL(task, true); got != want {
		t.Fatalf("Oracle checkpoint query = %q, want %q", got, want)
	}
	task.TargetEngine = "mysql"
	want = "SELECT position_file,position_offset,commit_seq,updated_at FROM `tidb_cdc`.`external_source_checkpoint` WHERE applier_name=?"
	if got := checkpointRowSQL(task, false); got != want {
		t.Fatalf("legacy MySQL checkpoint query = %q, want %q", got, want)
	}
}

func TestMSSQLCaptureOracleMetadata(t *testing.T) {
	task := Task{ID: "so", Engine: "mssql", TargetEngine: "oracle", Target: Endpoint{User: "capture"}}
	if got := mssqlCaptureTableSQL(task); got != `"CAPTURE"."external_source_mssql_capture"` {
		t.Fatal(got)
	}
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now()
	mock.ExpectQuery("SELECT").WillReturnRows(sqlmock.NewRows([]string{"applier_name", "source_id", "source_table", "capture_instance", "state", "start_lsn", "detail", "updated_at"}).
		AddRow("so_table", "mssql:so:table", "dbo.t", "ticdc_t", "reading", nil, nil, now).
		AddRow("so_table", "mssql:so:table", "dbo.t", "ticdc_t", "released", "0123", "previous", now))
	rows, err := db.Query("SELECT * FROM " + mssqlCaptureTableSQL(task))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var usages []MSSQLCaptureUsage
	for rows.Next() {
		u, err := scanMSSQLCaptureUsage(rows, task)
		if err != nil {
			t.Fatal(err)
		}
		usages = append(usages, u)
	}
	if rows.Err() != nil || len(usages) != 2 || usages[0].TaskID != "so" || usages[0].StartLSN != "" || usages[0].Detail != "" || usages[1].StartLSN != "0123" || usages[1].Detail != "previous" {
		t.Fatalf("invalid capture usage: %+v, %v", usages, rows.Err())
	}
	if len(mssqlCaptureCandidates(usages)) != 0 {
		t.Fatal("active reader must prevent retirement")
	}
}

func TestCheckpointMonitoringBeforeFirstStart(t *testing.T) {
	missing := &mysql.MySQLError{Number: 1146, Message: "checkpoint table doesn't exist"}
	denied := &mysql.MySQLError{Number: 1142, Message: "SELECT denied"}
	started := "2026-12-01T07:00:00Z"
	for _, test := range []struct {
		name string
		task Task
		err  error
		want error
	}{
		{"new MySQL to TiDB", Task{Engine: "mysql", State: "stopped"}, missing, nil},
		{"new PostgreSQL target", Task{Engine: "mysql", State: "stopped", TargetEngine: "postgres"}, &pq.Error{Code: "42P01"}, nil},
		{"previously started", Task{Engine: "mysql", State: "stopped", LastStartedAt: started}, missing, missing},
		{"running", Task{Engine: "mysql", State: "running"}, missing, missing},
		{"failed", Task{Engine: "mysql", State: "failed"}, missing, missing},
		{"native TiDB source", Task{Engine: "tidb", State: "stopped"}, missing, missing},
		{"read denied", Task{Engine: "mysql", State: "stopped"}, denied, denied},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := checkpointMonitoringError(test.task, test.err); !errors.Is(got, test.want) {
				t.Fatalf("checkpoint monitoring error = %v, want %v", got, test.want)
			}
		})
	}
}

func TestTargetAdmissionPrecreatedTables(t *testing.T) {
	if got := targetTableMode(Task{Engine: "postgres", TargetEngine: "mysql"}); got != TargetTableModeExisting {
		t.Fatalf("legacy task switched to %s", got)
	}
	t.Run("Oracle quoted mapping and legacy container", func(t *testing.T) {
		db, m, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		m.ExpectQuery("SELECT SYS_CONTEXT").WillReturnRows(sqlmock.NewRows([]string{"container"}).AddRow(nil))
		m.ExpectQuery(`FROM SYS\.V_\$VERSION`).WillReturnRows(sqlmock.NewRows([]string{"legacy"}).AddRow(1))
		if name, err := oracleSessionContainer(context.Background(), db); err != nil || name != "" {
			t.Fatal(name, err)
		}
		m.ExpectQuery("SELECT OWNER,TABLE_NAME").WithArgs("Archive", "OrderCopy").WillReturnRows(sqlmock.NewRows([]string{"owner", "table"}).AddRow("ARCHIVE", "ORDERCOPY").AddRow("Archive", "OrderCopy"))
		s, n, err := oracleMappedTarget(context.Background(), db, "Archive", "OrderCopy")
		if err != nil || s != "Archive" || n != "OrderCopy" {
			t.Fatal(s, n, err)
		}
		if err := m.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})
	task := Task{
		Engine: "mssql", TargetEngine: "postgres", TargetTableMode: TargetTableModeExisting,
		Target:  Endpoint{Address: "pg:5432", Database: "app", User: "loader"},
		Objects: []Object{{Source: "dbo.orders", Kind: "table", TargetSchema: "public", TargetTable: "orders"}},
	}
	if err := validateTaskTarget(task); err != nil {
		t.Fatalf("valid foreign target was refused: %v", err)
	}
	auto := task
	auto.TargetTableMode = TargetTableModeAuto
	auto.Objects = []Object{{Source: "dbo.orders", Kind: "table", TargetSchema: "Archive", TargetTable: "OrderCopy", Columns: map[string]string{"id": "OrderID"}}}
	if err := validateTaskTarget(auto); err != nil {
		t.Fatalf("external initial DDL refused: %v", err)
	}
	if err := validateRecoveryConfig(&task); err != nil || task.MSSQLAddedColumns != "stop" {
		t.Fatalf("precreated target must stop at MSSQL additions: %q %v", task.MSSQLAddedColumns, err)
	}
	for _, test := range []struct {
		name string
		set  func(*Task)
		want string
	}{
		{"unknown target", func(task *Task) { task.TargetEngine = "unknown" }, "不支持的目标库类型"},
		{"missing database", func(task *Task) { task.Target.Database = "" }, "目标数据库名必填"},
		{"non-log capture", func(task *Task) { task.CaptureMode = CaptureModeWatermark }, "单向日志增量"},
		{"automatic schema rewrite", func(task *Task) { task.MSSQLAddedColumns = "follow" }, "遇新增列停止"},
	} {
		t.Run(test.name, func(t *testing.T) {
			invalid := task
			test.set(&invalid)
			if err := validateTaskTarget(invalid); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("invalid downstream configuration accepted: %v", err)
			}
		})
	}
}

func TestTargetSourceOverlapAcrossMappings(t *testing.T) {
	task := Task{Engine: "oracle", TargetEngine: "oracle", Objects: []Object{
		{Source: "FREEPDB1.APP.ORDERS", TargetSchema: "warehouse", TargetTable: "orders"},
		{Source: "FREEPDB1.APP.CUSTOMERS", TargetSchema: "app", TargetTable: "orders"},
	}}
	if overlaps := sourceTargetOverlaps(task); !reflect.DeepEqual(overlaps, []string{"app.orders"}) {
		t.Fatalf("incorrect physical overlap candidates: %v", overlaps)
	}
	task.TargetEngine = "postgres"
	if overlaps := sourceTargetOverlaps(task); len(overlaps) != 0 {
		t.Fatalf("different database protocols cannot overlap: %v", overlaps)
	}
}

func TestTargetOwnershipUsesDatabaseNamespace(t *testing.T) {
	for _, test := range []struct {
		name, engine, first, second string
		want                        bool
	}{
		{"legacy TiDB keeps address ownership", "", "app1", "app2", true},
		{"MySQL schema mapping decides ownership", "mysql", "app1", "app2", true},
		{"PostgreSQL distinct databases", "postgres", "app1", "app2", false},
		{"PostgreSQL same database", "postgres", "app1", "app1", true},
		{"SQL Server distinct databases", "mssql", "app1", "app2", false},
		{"SQL Server same folded database", "mssql", "App1", "app1", true},
		{"unknown database conservatively overlaps", "mssql", "", "app2", true},
		{"Oracle service aliases conservatively overlap", "oracle", "PDB1", "PDB_APP", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			first := Task{TargetEngine: test.engine, Target: Endpoint{Address: "localhost:5432", Database: test.first, Service: test.first}}
			second := Task{TargetEngine: test.engine, Target: Endpoint{Address: "[::1]:5432", Database: test.second, Service: test.second}}
			if got := sameTargetEndpoint(first, second); got != test.want {
				t.Fatalf("target endpoint overlap = %t; want %t", got, test.want)
			}
		})
	}

	first := Task{TargetEngine: "postgres", TargetDataSourceID: "same", Target: Endpoint{Address: "db.example.test:5432", Database: "app"}}
	second := Task{TargetEngine: "postgres", TargetDataSourceID: "same", Target: Endpoint{Address: "db-alias.example.test:5432", Database: "app"}}
	if !sameTargetEndpoint(first, second) {
		t.Fatal("same saved target identity should preserve alias ownership")
	}
	second.Target.Database = "other"
	if sameTargetEndpoint(first, second) {
		t.Fatal("distinct databases must remain separate even with the same saved target identity")
	}
}

func TestInitializeMySQLCheckpointTable(t *testing.T) {
	missing := &mysql.MySQLError{Number: 1146}
	denied := &mysql.MySQLError{Number: 1142}
	for _, test := range []struct {
		name  string
		first bool
		probe error
		ddl   bool
		want  error
	}{
		{"first task", true, missing, true, nil},
		{"existing table", true, nil, false, nil},
		{"resume with lost checkpoint", false, missing, false, missing},
		{"permission denied", true, denied, false, denied},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			probe := mock.ExpectQuery("SELECT 1 FROM tidb_cdc.external_source_checkpoint LIMIT 0")
			if test.probe != nil {
				probe.WillReturnError(test.probe)
			} else {
				probe.WillReturnRows(sqlmock.NewRows([]string{"1"}))
			}
			if test.ddl {
				mock.ExpectExec("CREATE DATABASE IF NOT EXISTS tidb_cdc").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec("CREATE TABLE IF NOT EXISTS tidb_cdc.external_source_checkpoint").WillReturnResult(sqlmock.NewResult(0, 0))
			}
			if err := ensureMySQLCheckpointTable(context.Background(), db, test.first); !errors.Is(err, test.want) {
				t.Fatalf("init error: %v", err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTaskStageProgress(t *testing.T) {
	t.Run("PostgreSQL snapshot names and existing ledger", testPostgresSnapshotObjectProgress)
	task := Task{Engine: "mysql", Objects: []Object{
		{Kind: "table", Source: "a.one", TargetSchema: "b", TargetTable: "one"},
		{Kind: "table", Source: "a.two", TargetSchema: "b", TargetTable: "two"},
		{Kind: "table", Source: "a.three", TargetSchema: "b", TargetTable: "three"},
	}}
	ledger := writeCounterLedger{Prepared: map[string]bool{}}
	ledger.observeEvents(task, "table", "[INFO] [\"validated initial target structure\"] [source=A.TWO]")
	stats := taskLogStats{
		prepared: ledger.Prepared, fullRows: map[string]int64{"A.ONE": 0},
		targetCreatedAt: map[string]time.Time{"b.one": time.Now()},
		snapshotWritten: map[string]int64{"table": 12}, incrementalRows: map[string]int64{"table": 0},
	}
	p := taskStageProgress(task, stats, nil, nativeState{})
	if p.Prepared != 2 || p.Copied != 1 || p.Objects != 3 || *p.SnapshotWritten != 12 || *p.ChangeWritten != 0 {
		t.Fatalf("stage report: %+v", p)
	}

	phase, ok := parseSyncProgress("[INFO] [\"mysql snapshot progress\"] [rowsRead=400] [rowsEstimated=1000]")
	if !ok || !phase.PercentEstimated || phase.Percent != 40 {
		t.Fatalf("mysql estimate: %+v", phase)
	}
}

func testPostgresSnapshotObjectProgress(t *testing.T) {
	c := &Controller{store: newTestStore(t)}
	task := newTestTask("pg_snapshot_progress")
	task.Engine, task.Source.Database = "postgres", "app"
	task.Objects = []Object{
		{Kind: "table", Source: "app.sales.orders", TargetSchema: "dst", TargetTable: "sales_orders"},
		{Kind: "table", Source: "app.audit.orders", TargetSchema: "dst", TargetTable: "audit_orders"},
		{Kind: "table", Source: "app.sales.empty", TargetSchema: "dst", TargetTable: "empty"},
	}
	if _, err := c.store.create(task); err != nil {
		t.Fatal(err)
	}
	task.State = "running"
	ledger := `{"event_version":4,"reliable":true,"reported":true,"snapshot":12,"change":3,"full_objects":{"SALES.ORDERS":12,"OTHER.AUDIT.ORDERS":3}}`
	if err := os.WriteFile(c.store.path(task.ID, "table-write-counters.json"), []byte(ledger), 0600); err != nil {
		t.Fatal(err)
	}
	empty := `[2026/12/02 17:45:39.000 +08:00] [INFO] ["postgres snapshot copied a table"] [table=sales.empty] [rows=0]` + "\n"
	logPath := c.store.path(task.ID, "table.log")
	if err := os.WriteFile(logPath, []byte(empty), 0600); err != nil {
		t.Fatal(err)
	}
	phases := map[string]SyncProgress{"table": {Phase: "incremental"}}
	stats := c.taskLogStatistics(task)
	p := taskStageProgress(task, stats, phases, nativeState{})
	if p.Copied != 2 || p.Results["app.sales.empty"].State != "copied" || p.Results["app.sales.orders"].State != "copied" ||
		p.Results["app.audit.orders"].State != "pending" || *p.SnapshotWritten != 12 || *p.ChangeWritten != 3 {
		t.Fatalf("old completion records and new empty table: %+v", p)
	}
	orders := `[2026/12/02 17:45:40.000 +08:00] [INFO] ["postgres snapshot copied a table"] [table=audit.orders] [rows=2]` + "\n"
	if err := os.WriteFile(logPath, []byte(empty+orders), 0600); err != nil {
		t.Fatal(err)
	}
	p = taskStageProgress(task, c.taskLogStatistics(task), phases, nativeState{})
	if p.Copied != 3 || p.Results["app.audit.orders"].State != "copied" {
		t.Fatalf("incremental poll after all tables finished: %+v", p)
	}
	drained := empty + orders + `["external source applier progress"] [inflightTxns=0] [totalSnapshotRowsWritten=14]`
	if snapshotWritesComplete(task, "table", drained) ||
		!snapshotWritesComplete(task, "table", `["postgres snapshot copied a table"] [table=sales.orders] [rows=12]`+"\n"+drained) {
		t.Fatal("writer completion must match every selected PostgreSQL object")
	}
}

// Run against an empty, dedicated local TiDB instance. This test never drops
// a schema or table and refuses an instance with existing checkpoint data.
func TestNewTaskInitializesEmptyTiDB(t *testing.T) {
	addr := os.Getenv("TIBRIDGE_TEST_EMPTY_TIDB")
	if addr == "" {
		t.Skip("dedicated TiDB not configured")
	}
	ctx := context.Background()
	task := Task{ID: "checkpoint_test", Name: "checkpoint init", Engine: "mysql",
		Source:  Endpoint{Address: "source.example:3306", User: "reader", Password: "fixture", Database: "sales"},
		Target:  Endpoint{Address: addr, Database: "not_created_yet", User: "root"},
		Objects: []Object{{Source: "sales.orders", Kind: "table", TargetSchema: "copy", TargetTable: "orders"}},
	}
	db, err := openCheckpointTarget(ctx, task, "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tidb_cdc' AND table_name='external_source_checkpoint'").Scan(&count); err != nil || count != 0 {
		t.Fatalf("test requires an empty checkpoint namespace: count=%d err=%v", count, err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewController(exe, t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	created, err := c.Create(task)
	if err != nil {
		t.Fatal(err)
	}
	if created.LastStartedAt != "" || created.State != "stopped" {
		t.Fatalf("task started during initialization")
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM tidb_cdc.external_source_checkpoint").Scan(&count); err != nil || count != 0 {
		t.Fatalf("expected initialized, empty table: count=%d err=%v", count, err)
	}
	if err := c.runner.prepareTaskCheckpoint(ctx, created); err != nil {
		t.Fatal(err)
	}
	progress, err := c.Progress(ctx, created.ID)
	if err != nil || progress["checkpoint_error"] != "" {
		t.Fatalf("unexpected progress error: %v / %v", err, progress["checkpoint_error"])
	}
}
