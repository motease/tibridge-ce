// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
)

func TestResyncPlanForEachTarget(t *testing.T) {
	for _, engine := range []string{"tidb", "mysql", "mssql", "oracle"} {
		t.Run(engine, func(t *testing.T) {
			task := newTestTask("resync_plan")
			task.Engine = "oracle"
			task.Source = Endpoint{Address: "127.0.0.1:1521", User: "CAPTURE", Service: "SOURCEPDB", Password: "source-secret"}
			task.TargetEngine = engine
			task.Target.Database = "replica"
			task.Target.Service = "TARGETPDB"
			task.TargetTableMode = TargetTableModeExisting
			s := newTestStore(t)
			if _, err := s.create(task); err != nil {
				t.Fatal(err)
			}
			c := &Controller{store: s, runner: newRunner(s, "")}
			plan, err := c.PrepareResync(task.ID)
			if err != nil {
				t.Fatal(err)
			}
			db := task.Target.Database
			if engine == "oracle" {
				db = task.Target.Service
			}
			if plan.TargetDatabase != db || plan.ConfirmationText != task.Name ||
				!slices.Equal(plan.TargetObjects, resyncTargetObjects(task)) || !strings.Contains(plan.ResetAction, "保留") {
				t.Fatalf("invalid resync plan for %s: %+v", engine, plan)
			}
			if err := s.update(task.ID, func(task *Task) error {
				task.Objects[0].TargetTable = "different_target"
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			err = c.Resync(task.ID, ResyncRequest{Challenge: plan.Challenge, ConfirmationText: plan.ConfirmationText})
			if err == nil || !strings.Contains(err.Error(), "已变化") {
				t.Fatalf("stale confirmation should fail before reset, got %v", err)
			}
			if err := s.update(task.ID, func(task *Task) error {
				task.State = "running"
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := c.PrepareResync(task.ID); err == nil {
				t.Fatal("running task received a resync confirmation")
			}
		})
	}
}

func TestResyncMySQLForeignKeyPreflight(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	targets := []resyncRelation{{"copy", "a"}, {"copy", "z"}}
	mock.ExpectQuery("SELECT DISTINCT REFERENCED_TABLE_SCHEMA").
		WithArgs("copy", "a", "copy", "z").
		WillReturnRows(sqlmock.NewRows([]string{"parent_schema", "parent_table", "child_schema", "child_table"}).
			AddRow("copy", "a", "copy", "a").
			AddRow("copy", "z", "external", "child"))
	err = checkMySQLResyncForeignKeys(context.Background(), db, targets)
	if err == nil || !strings.Contains(err.Error(), "目标表 copy.z 被 external.child 的外键引用") {
		t.Fatalf("expected the incoming foreign key to reject the batch, got %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestResyncMissingMySQLCheckpointSchema(t *testing.T) {
	if !missingStateTable(&mysql.MySQLError{Number: 1049, Message: "Unknown database 'tidb_cdc'"}) {
		t.Fatal("a new target need not have a checkpoint schema")
	}
	if missingStateTable(&mysql.MySQLError{Number: 1142, Message: "DELETE command denied"}) {
		t.Fatal("a permission failure must not be treated as a missing checkpoint table")
	}
}

func TestResyncMySQLRequiresCompleteForeignKeyVisibilityForBatch(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectQuery("SELECT DISTINCT REFERENCED_TABLE_SCHEMA").WithArgs("copy", "a", "copy", "z").
		WillReturnRows(sqlmock.NewRows([]string{"parent_schema", "parent_table", "child_schema", "child_table"}))
	mock.ExpectQuery("FROM information_schema.INNODB_FOREIGN").WithArgs("copy/a", "copy/z").
		WillReturnError(&mysql.MySQLError{Number: 1227, Message: "Access denied"})
	err = checkMySQLResyncForeignKeys(context.Background(), db, []resyncRelation{{"copy", "a"}, {"copy", "z"}})
	if err == nil || !strings.Contains(err.Error(), "完整外键范围") {
		t.Fatalf("a partially visible dependency catalog must block the batch, got %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestResyncMySQLLegacyForeignKeyCatalog(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectQuery("SELECT DISTINCT REFERENCED_TABLE_SCHEMA").
		WillReturnRows(sqlmock.NewRows([]string{"parent_schema", "parent_table", "child_schema", "child_table"}))
	mock.ExpectQuery("FROM information_schema.INNODB_FOREIGN").WithArgs("copy/a", "copy/z").
		WillReturnError(&mysql.MySQLError{Number: 1109, Message: "Unknown table"})
	mock.ExpectQuery("FROM information_schema.INNODB_SYS_FOREIGN").WithArgs("copy/a", "copy/z").
		WillReturnRows(sqlmock.NewRows([]string{"REF_NAME", "FOR_NAME"}).AddRow("copy/z", "external/child"))
	err = checkMySQLResyncForeignKeys(context.Background(), db, []resyncRelation{{"copy", "a"}, {"copy", "z"}})
	if err == nil || !strings.Contains(err.Error(), "external/child") {
		t.Fatalf("expected foreign key from the legacy catalog, got %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestResyncPostgresPartitionScope(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectQuery("WITH RECURSIVE roots").WithArgs(`{"copy"}`, `{"parent"}`).
		WillReturnRows(sqlmock.NewRows([]string{"schema", "name", "foreign", "affected", "root"}).
			AddRow("copy", "top_parent", false, false, false).
			AddRow("copy", "parent", false, true, true).
			AddRow("partitions", "leaf", false, true, false))
	scope, err := readPostgresResyncScope(context.Background(), db, []resyncRelation{{"copy", "parent"}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(resyncNames(scope.affected), []string{"copy.parent", "partitions.leaf"}) ||
		!slices.Equal(resyncNames(scope.claimed), []string{"copy.parent", "copy.top_parent", "partitions.leaf"}) {
		t.Fatalf("unexpected confirmation or reservation scope: %+v", scope)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestResyncRejectsPostgresForeignPartition(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectQuery("WITH RECURSIVE roots").
		WillReturnRows(sqlmock.NewRows([]string{"schema", "name", "foreign", "affected", "root"}).
			AddRow("copy", "parent", false, true, true).
			AddRow("copy", "remote_leaf", true, true, false))
	_, err = readPostgresResyncScope(context.Background(), db, []resyncRelation{{"copy", "parent"}})
	if err == nil || !strings.Contains(err.Error(), "copy.remote_leaf") {
		t.Fatalf("resync must reject foreign partitions, got %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestResyncTableDialect(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		engine string
		clear  []string
		drop   []string
	}{
		{"tidb", []string{"TRUNCATE TABLE `replica`.`orders`", "TRUNCATE TABLE `replica`.`users`"}, []string{"DROP TABLE IF EXISTS `replica`.`orders`", "DROP TABLE IF EXISTS `replica`.`users`"}},
		{"mysql", []string{"TRUNCATE TABLE `replica`.`orders`", "TRUNCATE TABLE `replica`.`users`"}, []string{"DROP TABLE IF EXISTS `replica`.`orders`", "DROP TABLE IF EXISTS `replica`.`users`"}},
		{"postgres", []string{`TRUNCATE TABLE ONLY "replica"."orders", "replica"."users"`}, []string{`DROP TABLE IF EXISTS "replica"."orders", "replica"."users"`}},
		{"mssql", []string{"TRUNCATE TABLE [replica].[orders]", "TRUNCATE TABLE [replica].[users]"}, []string{"DROP TABLE IF EXISTS [replica].[orders]", "DROP TABLE IF EXISTS [replica].[users]"}},
		{"oracle", []string{`TRUNCATE TABLE "REPLICA"."ORDERS"`, `TRUNCATE TABLE "REPLICA"."Users"`}, []string{`DROP TABLE "REPLICA"."ORDERS"`, `DROP TABLE "REPLICA"."Users"`}},
	} {
		t.Run(tt.engine, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			task := Task{TargetEngine: tt.engine}
			for _, existing := range []bool{true, false} {
				if tt.engine == "postgres" && existing {
					mock.ExpectQuery("SELECT relkind").WithArgs(`"replica"."orders"`).
						WillReturnRows(sqlmock.NewRows([]string{"partitioned"}).AddRow(false))
					mock.ExpectQuery("SELECT relkind").WithArgs(`"replica"."users"`).
						WillReturnRows(sqlmock.NewRows([]string{"partitioned"}).AddRow(true))
				}
				if tt.engine == "oracle" {
					for _, names := range [][2]string{{"orders", "ORDERS"}, {"users", "Users"}} {
						mock.ExpectQuery("SELECT OWNER,TABLE_NAME FROM ALL_TABLES").WithArgs("replica", names[0]).
							WillReturnRows(sqlmock.NewRows([]string{"OWNER", "TABLE_NAME"}).AddRow("REPLICA", names[1]))
					}
				}
				result, err := resyncTableStatements(ctx, db, task, []resyncRelation{{"replica", "orders"}, {"replica", "users"}}, existing)
				if err != nil {
					t.Fatal(err)
				}
				want := tt.drop
				if existing {
					want = tt.clear
				}
				actual := make([]string, 0, len(result))
				for _, stmt := range result {
					actual = append(actual, stmt.sql)
				}
				if !slices.Equal(actual, want) {
					t.Fatalf("SQL %v, want %v", actual, want)
				}
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestResyncPortableCheckpointCleanup(t *testing.T) {
	for _, test := range []struct {
		engine, probe, checkpoint, snapshot, applier, source string
	}{
		{"postgres", "SELECT to_regclass($1) IS NOT NULL", `"tidb_cdc"."external_source_checkpoint"`, `"tidb_cdc"."external_source_snapshot_progress"`, "$1", "$2"},
		{"mssql", "SELECT CASE WHEN OBJECT_ID(@p1, 'U') IS NULL THEN 0 ELSE 1 END", "[tidb_cdc].[external_source_checkpoint]", "[tidb_cdc].[external_source_snapshot_progress]", "@p1", "@p2"},
		{"oracle", "", `"CAPTURE"."external_source_checkpoint"`, `"CAPTURE"."es_snapshot_progress"`, ":1", ":2"},
	} {
		t.Run(test.engine, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			task := Task{ID: "copy", Engine: "mysql", TargetEngine: test.engine, Target: Endpoint{User: "capture"},
				Objects: []Object{{Kind: "table"}}}
			if test.probe != "" {
				mock.ExpectQuery(test.probe).WithArgs(test.checkpoint).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))
			}
			mock.ExpectExec("DELETE FROM "+test.checkpoint+" WHERE applier_name = "+test.applier+" AND source_id = "+test.source).
				WithArgs("copy_table", "mysql:copy:table").WillReturnResult(sqlmock.NewResult(0, 1))
			if test.probe != "" {
				mock.ExpectQuery(test.probe).WithArgs(test.snapshot).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))
			}
			mock.ExpectExec("DELETE FROM " + test.snapshot + " WHERE applier_name = " + test.applier).
				WithArgs("copy_table").WillReturnResult(sqlmock.NewResult(0, 1))
			if err := deleteTaskCheckpoints(context.Background(), db, task); err != nil {
				t.Fatal(err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
