// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/lib/pq"
)

func TestManagedTargetDDLQuoting(t *testing.T) {
	createSchema := "CREATE DATABASE `body--cam`"
	createTable := "CREATE TABLE `body--cam`.`market-info` (`a``b` INT, note VARCHAR(100) DEFAULT 'it''s; -- /* text */ #')"
	ddl := createSchema + ";\n" + createTable + ";"
	task := newTestTask("managed_target")
	task.Objects = []Object{{Kind: "table", Source: "body--cam.market-info", TargetSchema: "body--cam", TargetTable: "market-info"}}
	task.TargetTableMode, task.TargetTableDDL = TargetTableModeManaged, ddl
	if err := validateTask(&task); err != nil {
		t.Fatalf("valid task with preconfigured target DDL rejected: %v", err)
	}

	escaped := "CREATE TABLE t (s VARCHAR(30) DEFAULT 'x\\'; --x', z VARCHAR(30) DEFAULT \"x\"\";/*y*/\")"
	got, err := splitDialectDDL(ddl+escaped, "tidb")
	if err != nil || !slices.Equal(got, []string{createSchema, createTable, escaped}) {
		t.Fatalf("splitTargetDDL = %q, %v", got, err)
	}

	for _, comment := range []string{"-- note", "/* note */", "/*! option */", "# note", "*/"} {
		if err := validateTargetDDL("tidb", TargetTableModeManaged, ddl+comment); err == nil || !strings.Contains(err.Error(), "不支持注释") {
			t.Errorf("unexpected result for comment %q: %v", comment, err)
		}
	}
	for _, invalid := range []string{
		"CREATE TABLE `body--cam",
		"CREATE TABLE t (s VARCHAR(30) DEFAULT 'x",
		ddl + "SELECT 1",
	} {
		if err := validateTargetDDL("tidb", TargetTableModeManaged, invalid); err == nil {
			t.Errorf("accepted invalid DDL %q", invalid)
		}
	}
	const statement = "CREATE TABLE t (id INT)"
	limit := strings.Repeat(statement+";", 256)
	if err := validateTargetDDL("tidb", TargetTableModeManaged, limit); err != nil {
		t.Errorf("256 statements rejected: %v", err)
	}
	if err := validateTargetDDL("tidb", TargetTableModeManaged, limit+statement); err == nil {
		t.Error("accepted 257 statements without a final semicolon")
	}
}

func TestManagedTargetSQLDialect(t *testing.T) {
	const ddl = "CREATE SCHEMA [archive]; CREATE TABLE [archive].[orders] ([id] bigint PRIMARY KEY, [label] varchar(32) DEFAULT 'paid;order'); CREATE INDEX [by_label] ON [archive].[orders] ([label])"
	if err := validateTargetDDL("mssql", TargetTableModeManaged, ddl); err != nil {
		t.Fatal(err)
	}
	if err := validateTargetDDL("mssql", TargetTableModeManaged, ddl+" SELECT 1"); err == nil {
		t.Fatal("accepted a second command in an index batch")
	}
}

func TestManagedTargetDDLRecovery(t *testing.T) {
	const ddl = `CREATE TABLE archive.orders (id BIGINT PRIMARY KEY)`
	const readCheckpoint = `SELECT 1 FROM "tidb_cdc"."external_source_checkpoint" WHERE applier_name = $1`
	const readTarget = `SELECT COUNT(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2 AND c.relkind IN ('r','p')`
	for _, tc := range []struct {
		name          string
		checkpointErr error
		targetErr     error
		targetCount   int
		manual        bool
		wantError     string
		needsRepair   bool
	}{
		{name: "fresh target", checkpointErr: &pq.Error{Code: "42P01"}},
		{name: "reset checkpoint", checkpointErr: sql.ErrNoRows},
		{name: "unreadable checkpoint", checkpointErr: &pq.Error{Code: "42501"}, wantError: "读取目标恢复点失败"},
		{name: "missing target during resume", wantError: "archive.orders", needsRepair: true},
		{name: "catalog timeout can retry", targetErr: context.DeadlineExceeded, wantError: "读取映射目标表失败"},
		{name: "existing target during resume", targetCount: 1},
		{name: "manual prepare with checkpoint", targetCount: 1, manual: true, wantError: "仅在首次启动或重新全量同步时执行"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := newTestTask("managed_target")
			task.TargetEngine = "postgres"
			task.TargetTableMode, task.TargetTableDDL = TargetTableModeManaged, ddl
			task.Objects = []Object{{Kind: "table", Source: "db.orders", TargetSchema: "archive", TargetTable: "orders"}}
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			checkpoint := mock.ExpectQuery(readCheckpoint).WithArgs("managed_target_table")
			switch {
			case tc.checkpointErr == nil:
				checkpoint.WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(1))
				target := mock.ExpectQuery(readTarget).WithArgs("archive", "orders")
				if tc.targetErr != nil {
					target.WillReturnError(tc.targetErr)
				} else {
					target.WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(tc.targetCount))
				}
			case errors.Is(tc.checkpointErr, sql.ErrNoRows) || targetTableMissing(task, tc.checkpointErr):
				checkpoint.WillReturnError(tc.checkpointErr)
				mock.ExpectExec(ddl).WillReturnResult(sqlmock.NewResult(0, 0))
			default:
				checkpoint.WillReturnError(tc.checkpointErr)
			}
			err = prepareManagedTargetTables(t.Context(), db, task, "", tc.manual)
			if tc.wantError == "" && err != nil || tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
				t.Fatalf("want %q, got %v", tc.wantError, err)
			}
			if err != nil && needsTaskCorrection(err.Error()) != tc.needsRepair {
				t.Fatalf("incorrect recovery policy for %v", err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPostgresTextDefaultsBeforeResync(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "cdc")
	const probe = `#!/bin/sh
case " $* " in
  *" --help "*) exit 0 ;;
  *" --check-defaults-only "*) ;;
  *) exit 2 ;;
esac
case " $* " in
  *" --allow-default-loss "*) exit 0 ;;
esac
echo '[initial_structure_failed] [{"object":"app.public.messages","reason":"rendered_content (LONGTEXT) 源默认值 \"示例\""}]'
exit 1
`
	if err := os.WriteFile(binary, []byte(probe), 0700); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{CaptureModeLog, CaptureModeSnapshot} {
		t.Run(mode, func(t *testing.T) {
			store := newTestStore(t)
			task := newTestTask("defaults")
			task.Engine, task.Source.Database, task.CaptureMode = "postgres", "app", mode
			task.Objects = []Object{{Kind: "table", Source: "app.public.messages", TargetSchema: "dst", TargetTable: "messages"}}
			created, err := store.create(task)
			if err != nil {
				t.Fatal(err)
			}
			r := newRunner(store, binary)
			c := &Controller{runner: r, store: store}
			err = c.checkResyncDDL(t.Context(), created)
			if err == nil || !strings.Contains(err.Error(), "app.public.messages：rendered_content") {
				t.Fatalf("missing default did not block reset with a column-specific error: %v", err)
			}
			updated, err := r.updateTargetTables(task.ID, TargetTableConfig{Mode: TargetTableModeAuto, AllowDefaultLoss: true})
			if err != nil {
				t.Fatal(err)
			}
			if !updated.AllowDefaultLoss || resyncFingerprint(updated) == resyncFingerprint(created) {
				t.Fatal("acceptance must invalidate the old reset confirmation")
			}
			if err := c.checkResyncDDL(t.Context(), updated); err != nil {
				t.Fatal(err)
			}
			existing, err := r.updateTargetTables(task.ID, TargetTableConfig{Mode: TargetTableModeExisting, AllowDefaultLoss: true})
			if err != nil || existing.AllowDefaultLoss {
				t.Fatalf("switching to existing targets should clear acceptance: %v", err)
			}
		})
	}
}

func TestInferredTargetPreparationRequiresNoCheckpoint(t *testing.T) {
	store := newTestStore(t)
	const ddl = "CREATE TABLE db.t (id BIGINT PRIMARY KEY)"
	task := newTestTask("inferred_target")
	task.TargetTableMode, task.TargetTableDDL = TargetTableModeManaged, ddl
	created, err := store.create(task)
	if err != nil {
		t.Fatal(err)
	}
	runner := newRunner(store, "unused-engine")
	runner.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	updated, err := runner.updateTargetTables(created.ID, TargetTableConfig{Mode: TargetTableModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	if updated.TargetTableMode != TargetTableModeAuto || updated.TargetTableDDL != "" {
		t.Fatalf("automatic preparation was not saved: mode=%s, DDL=%q", updated.TargetTableMode, updated.TargetTableDDL)
	}
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const lookup = "SELECT 1 FROM `tidb_cdc`.`external_source_checkpoint` WHERE applier_name = ?"
	mock.ExpectQuery(lookup).WithArgs("inferred_target_table").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(1))
	if err := requireNoInferredTargetCheckpoint(t.Context(), db, updated, ""); err == nil || !strings.Contains(err.Error(), "目标恢复点已存在") {
		t.Fatalf("changing to automatic preparation bypassed checkpoint protection: %v", err)
	}
	mock.ExpectQuery(lookup).WithArgs("inferred_target_table").WillReturnRows(sqlmock.NewRows([]string{"exists"}))
	if err := requireNoInferredTargetCheckpoint(t.Context(), db, updated, ""); err != nil {
		t.Fatalf("fresh preparation was blocked: %v", err)
	}
	mock.ExpectQuery(lookup).WithArgs("inferred_target_table").WillReturnError(context.DeadlineExceeded)
	if err := requireNoInferredTargetCheckpoint(t.Context(), db, updated, ""); err == nil || !strings.Contains(err.Error(), "读取目标恢复点失败") {
		t.Fatalf("preparation was allowed without reading the checkpoint: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(store.path(created.ID, "target.pwd")); err != nil {
		t.Fatal(err)
	}
	if err := runner.applyTargetTables(t.Context(), created.ID); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("manual automatic preparation did not check target credentials: %v", err)
	}
	if _, err := os.Stat(store.path(created.ID, "tables.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("manual automatic preparation reached the engine before checking the checkpoint: %v", err)
	}
}

func TestManagedTargetDDLProtectsOracleIsolationCheckpoint(t *testing.T) {
	task := newTestTask("managed_target")
	task.Engine, task.ObjectFailurePolicy = "oracle", "isolate"
	task.TargetTableMode, task.TargetTableDDL = TargetTableModeManaged, "CREATE TABLE db.orders (id BIGINT PRIMARY KEY)"
	task.Objects = []Object{{Kind: "table", Source: "APP.ORDERS", TargetSchema: "db", TargetTable: "orders"}}
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const readCheckpoint = "SELECT 1 FROM `tidb_cdc`.`external_source_checkpoint` WHERE applier_name = ? OR SUBSTR(applier_name, 1, ?) = ?"
	const readTarget = "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE'"
	const prefix = "managed_target_table.oi."
	mock.ExpectQuery(readCheckpoint).WithArgs("managed_target_table", len(prefix), prefix).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(1))
	mock.ExpectQuery(readTarget).WithArgs("db", "orders").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
	if err := prepareManagedTargetTables(t.Context(), db, task, "", false); err == nil || !needsTaskCorrection(err.Error()) {
		t.Fatalf("a missing target with an isolation checkpoint must stop retries, got %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestManagedTargetDDLAllRoutes(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "fake-cdc-source")
	const help = "#!/bin/sh\nprintf '%s\\n' '-object-failure-policy -object-state-file -object-retry-file'\n"
	if err := os.WriteFile(binary, []byte(help), 0700); err != nil {
		t.Fatal(err)
	}
	engines := []struct {
		name, source, ddl string
	}{
		{"mysql", "app.orders", "CREATE TABLE `archive`.`orders` (`id` BIGINT PRIMARY KEY)"},
		{"postgres", "app.public.orders", `CREATE TABLE "archive"."orders" ("id" BIGINT PRIMARY KEY)`},
		{"oracle", "APP.ORDERS", `CREATE TABLE "ARCHIVE"."ORDERS" ("ID" NUMBER(19) PRIMARY KEY)`},
		{"mssql", "dbo.orders", "CREATE TABLE [archive].[orders] ([id] BIGINT PRIMARY KEY)"},
		{"tidb", "app.orders", "CREATE TABLE `archive`.`orders` (`id` BIGINT PRIMARY KEY)"},
	}
	for _, source := range engines {
		for _, target := range engines {
			for _, mode := range []string{CaptureModeSnapshot, CaptureModeLog} {
				t.Run(source.name+"_to_"+target.name+"/"+mode, func(t *testing.T) {
					task := newTestTask("managed_target")
					task.Engine, task.TargetEngine, task.CaptureMode = source.name, target.name, mode
					task.Source.Database, task.Source.Service = "app", "FREEPDB1"
					task.Target.Database, task.Target.Service = "replica", "FREEPDB1"
					task.Objects = []Object{{Kind: "table", Source: source.source, TargetSchema: "archive", TargetTable: "orders"}}
					if source.name == "tidb" && mode == CaptureModeLog {
						task.TiDBCDCAddress, task.TiDBTimeZone = "http://127.0.0.1:8300", "UTC"
					}
					if source.name == "oracle" && target.name == "tidb" && mode == CaptureModeLog {
						task.ObjectFailurePolicy = "isolate"
					}
					task.TargetTableMode, task.TargetTableDDL = TargetTableModeManaged, target.ddl
					store := newTestStore(t)
					created, err := store.create(task)
					if err != nil {
						t.Fatal(err)
					}
					if created.TargetTableMode != TargetTableModeManaged || created.TargetTableDDL != target.ddl {
						t.Fatal("new task did not preserve managed target DDL")
					}
					runner := newRunner(store, binary)
					if _, err := runner.updateTargetTables(created.ID, TargetTableConfig{Mode: TargetTableModeExisting}); err != nil {
						t.Fatal(err)
					}
					updated, err := runner.updateTargetTables(created.ID, TargetTableConfig{Mode: TargetTableModeManaged, DDL: target.ddl})
					if err != nil {
						t.Fatal(err)
					}
					if updated.TargetTableMode != TargetTableModeManaged || updated.TargetTableDDL != target.ddl || updated.ObjectFailurePolicy != created.ObjectFailurePolicy {
						t.Fatal("updating the target DDL did not preserve the saved configuration")
					}
					cmd, err := runner.command(updated, "table", "sync")
					if err != nil {
						t.Fatal(err)
					}
					if slices.Contains(cmd.Args, "--create-target-tables") {
						t.Fatal("managed DDL must not enable inferred target creation")
					}
					if updated.ObjectFailurePolicy == "isolate" && !slices.Contains(cmd.Args, "--object-failure-policy") {
						t.Fatal("managed DDL did not retain per-object isolation in the engine command")
					}
					db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					mock.ExpectExec(target.ddl).WillReturnResult(sqlmock.NewResult(0, 0))
					if err := executeManagedDDL(t.Context(), db, updated, ""); err != nil {
						t.Fatal(err)
					}
					if err := mock.ExpectationsWereMet(); err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}

func TestOracleToSQLServerManagedDDL(t *testing.T) {
	const schema = "CREATE SCHEMA [archive]"
	const table = "CREATE TABLE [archive].[orders] ([id] bigint PRIMARY KEY, [label] nvarchar(40) COLLATE Latin1_General_100_CI_AS_SC)"
	ddl := schema + "; " + table
	for _, captureMode := range []string{CaptureModeLog, CaptureModeSnapshot} {
		t.Run(captureMode, func(t *testing.T) {
			task := newTestTask("managed_oracle_mssql")
			task.Engine, task.TargetEngine, task.CaptureMode = "oracle", "mssql", captureMode
			task.Source.Address, task.Source.Service = "127.0.0.1:1521", "FREEPDB1"
			task.Target.Address, task.Target.Database = "127.0.0.1:1433", "replica"
			task.Objects = []Object{{Kind: "table", Source: "APP.ORDERS", TargetSchema: "archive", TargetTable: "orders"}}
			task.TargetTableMode, task.TargetTableDDL = TargetTableModeManaged, ddl
			store := newTestStore(t)
			created, err := store.create(task)
			if err != nil {
				t.Fatal(err)
			}
			runner := newRunner(store, "fake-cdc-source")
			updated, err := runner.updateTargetTables(created.ID, TargetTableConfig{Mode: TargetTableModeManaged, DDL: ddl})
			if err != nil || updated.TargetTableMode != TargetTableModeManaged || updated.TargetTableDDL != ddl {
				t.Fatalf("managed target settings were not saved: mode=%s, %v", updated.TargetTableMode, err)
			}
			cmd, err := runner.command(updated, "table", "sync")
			if err != nil {
				t.Fatal(err)
			}
			if slices.Contains(cmd.Args, "--create-target-tables") {
				t.Fatal("managed DDL must not enable inferred target creation")
			}
			// Manual prepare must reach the managed path before opening a database.
			if err := os.Remove(store.path(created.ID, "target.pwd")); err != nil {
				t.Fatal(err)
			}
			if err := runner.applyTargetTables(t.Context(), created.ID); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected managed preparation to read target credentials, got %v", err)
			}
			if _, err := runner.updateTargetTables(created.ID, TargetTableConfig{Mode: TargetTableModeManaged}); err == nil {
				t.Fatal("saved managed mode without SQL")
			}
			if _, err := runner.updateTargetTables(created.ID, TargetTableConfig{Mode: TargetTableModeAuto}); err != nil {
				t.Fatal(err)
			}
			if err := runner.applyTargetTables(t.Context(), created.ID); !errors.Is(err, errPrecreatedTargetDDL) {
				t.Fatalf("manual inferred preparation should retain its existing restriction, got %v", err)
			}

			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for _, statement := range []string{schema, table} {
				mock.ExpectExec(regexp.QuoteMeta(statement)).WillReturnResult(sqlmock.NewResult(0, 0))
			}
			if err := executeManagedDDL(t.Context(), db, updated, ""); err != nil {
				t.Fatal(err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAutoDefaultPolicyRoutes(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "cdc-source")
	const probe = `#!/bin/sh
case " $* " in
  *" --help "*) echo '-object-failure-policy -object-state-file -object-retry-file'; exit 0 ;;
esac
for flag in --create-target-tables --check-defaults-only; do
  case " $* " in *" $flag "*) ;; *) exit 2 ;; esac
done
case " $* " in
  *" --allow-default-loss "*) exit 0 ;;
esac
echo 'blocked incompatible default'
exit 1
`
	if err := os.WriteFile(binary, []byte(probe), 0700); err != nil {
		t.Fatal(err)
	}
	sources := map[string]string{"oracle": "APP.ORDERS", "mysql": "app.orders", "tidb": "app.orders", "postgres": "app.public.orders", "mssql": "dbo.orders"}
	for source, table := range sources {
		for target := range sources {
			for _, mode := range []string{CaptureModeSnapshot, CaptureModeLog} {
				t.Run(source+"_to_"+target+"/"+mode, func(t *testing.T) {
					task := newTestTask("defaults")
					task.Engine, task.TargetEngine, task.CaptureMode = source, target, mode
					task.Source.Database, task.Source.Service = "app", "FREEPDB1"
					task.Target.Database, task.Target.Service = "replica", "FREEPDB1"
					task.Objects = []Object{{Kind: "table", Source: table, TargetSchema: "archive", TargetTable: "orders"}}
					task.TargetTableMode = TargetTableModeAuto
					if source == "tidb" && mode == CaptureModeLog {
						task.TiDBCDCAddress, task.TiDBTimeZone = "http://127.0.0.1:8300", "UTC"
					}
					store := newTestStore(t)
					created, err := store.create(task)
					if err != nil {
						t.Fatal(err)
					}
					if source == "tidb" && target == "tidb" && mode == CaptureModeLog {
						if usesDefaultConversion(created) {
							t.Fatal("native DDL should be copied directly")
						}
						return
					}
					if !usesDefaultConversion(created) {
						t.Fatal("missing default check")
					}
					r := newRunner(store, binary)
					if err := r.checkTableDefinitions(t.Context(), created, "--check-defaults-only"); err == nil || !strings.Contains(err.Error(), "blocked incompatible default") {
						t.Fatalf("expected strict preflight: %v", err)
					}
					created.AllowDefaultLoss = true
					if err := r.checkTableDefinitions(t.Context(), created, "--check-defaults-only"); err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}
