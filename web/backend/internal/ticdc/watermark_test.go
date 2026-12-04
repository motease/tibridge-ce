// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
)

func newWatermarkTask(id string) Task {
	task := newTestTask(id)
	task.CaptureMode = CaptureModeWatermark
	task.Objects = []Object{{Source: "db.t", Kind: "table", TargetSchema: "db", TargetTable: "t", Watermark: "updated_at"}}
	return task
}

func TestValidateWatermarkTask(t *testing.T) {
	task := newWatermarkTask("wm_ok")
	if err := validateTask(&task); err != nil {
		t.Fatal(err)
	}
	if task.Watermark == nil || *task.Watermark != defaultWatermarkConfig() {
		t.Fatalf("defaults not applied: %+v", task.Watermark)
	}

	refused := map[string]func(*Task){
		"keyless view": func(t *Task) {
			t.Objects = append(t.Objects, Object{Source: "db.v", Kind: "view", TargetSchema: "db", TargetTable: "v"})
		},
		"tidb":    func(t *Task) { t.Engine = "tidb" },
		"isolate": func(t *Task) { t.Engine, t.Source.Service, t.ObjectFailurePolicy = "oracle", "XE", "isolate" },
		"follow":  func(t *Task) { t.SchemaRecovery, t.SchemaRecoveryTarget = "follow", "archive" },
		"pdb":     func(t *Task) { t.Engine, t.Source.Service, t.Source.PDB = "oracle", "ORCLCDB", "ORCLPDB1" },
		"column":  func(t *Task) { t.Objects[0].Watermark = "bad name" },
		"mode":    func(t *Task) { t.CaptureMode = "trigger" },
		"poll":    func(t *Task) { t.Watermark = &WatermarkConfig{PollIntervalSeconds: 0, MaxPollIntervalSeconds: 30} },
		"full-compare": func(t *Task) {
			c := defaultWatermarkConfig()
			c.FullCompareIntervalHours = 745
			t.Watermark = &c
		},
		"fingerprint": func(t *Task) {
			c := defaultWatermarkConfig()
			c.Fingerprint = "always"
			t.Watermark = &c
		},
		"max-below": func(t *Task) {
			c := defaultWatermarkConfig()
			c.MaxPollIntervalSeconds = 1
			c.PollIntervalSeconds = 5
			t.Watermark = &c
		},
	}
	for name, change := range refused {
		task := newWatermarkTask("wm_" + strings.ReplaceAll(name, "-", "_"))
		change(&task)
		if err := validateTask(&task); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}

	// Explicit keys cannot turn a view into a table task.
	views := newWatermarkTask("wm_view")
	views.Objects = append(views.Objects, Object{Source: "db.v", Kind: "view", TargetSchema: "db", TargetTable: "v", Key: []string{"id"}, Watermark: "changed_at"})
	if err := validateTask(&views); err == nil {
		t.Fatal("accepted a view task")
	}

	// A log task keeps no watermark settings and takes no watermark column.
	log := newTestTask("log_task")
	log.Watermark = &WatermarkConfig{PollIntervalSeconds: 9}
	if err := validateTask(&log); err != nil || log.Watermark != nil || log.CaptureMode != "" {
		t.Fatalf("log task: %v %+v %q", err, log.Watermark, log.CaptureMode)
	}
	log.Objects[0].Watermark = "updated_at"
	if err := validateTask(&log); err == nil {
		t.Fatal("a log task took a watermark column")
	}

	// An Oracle table of a watermark task may name its key.
	oracle := newWatermarkTask("wm_oracle")
	oracle.Engine, oracle.Source.Service = "oracle", "ORCLCDB"
	oracle.Source.PDB, oracle.Source.PDBService = "ORCLPDB1", "orclpdb1"
	oracle.Objects = []Object{{Source: "ORCLPDB1.APP.T", Kind: "table", TargetSchema: "app", TargetTable: "t", Key: []string{"ID"}}}
	if err := validateTask(&oracle); err != nil {
		t.Fatal(err)
	}
	if got := watermarkDatabase(oracle); got != "orclpdb1" {
		t.Fatalf("Oracle watermark database %q", got)
	}
}

func TestValidateSnapshotOnlyTask(t *testing.T) {
	task := newTestTask("snapshot_only")
	task.CaptureMode = CaptureModeSnapshot
	task.Watermark = nil
	if err := validateTask(&task); err != nil {
		t.Fatal(err)
	}
	if !task.FullSyncOnly || task.FullSyncReason == "" || task.Watermark != nil {
		t.Fatalf("snapshot-only task was not normalized: %+v", task)
	}

	s := newTestStore(t)
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := newRunner(s, "/opt/ticdc/cdc").command(created, "table", "sync")
	if err != nil {
		t.Fatal(err)
	}
	args := strings.Join(cmd.Args, " ")
	if !strings.Contains(args, "source mysql snapshot") {
		t.Fatalf("snapshot-only command is incomplete: %s", args)
	}
}

func TestHybridPreflightFallsBackToSnapshot(t *testing.T) {
	task := newWatermarkTask("hybrid_fallback")
	task.Watermark = &WatermarkConfig{Handoff: WatermarkHandoffAuto}
	result := Preflight{Checks: []Check{
		{Name: "连接源库", OK: true, Detail: "连接成功"},
		{Name: "日志接管 · SQL Server CDC 权限", Detail: "缺少 VIEW DATABASE STATE"},
		{Name: "dbo.v View 融合接管", Detail: "View definition is missing or encrypted"},
	}}
	applySnapshotFallback(&result, task)
	if result.FallbackMode != CaptureModeSnapshot || result.FallbackReason == "" {
		t.Fatalf("hybrid fallback missing: %+v", result)
	}
	for _, check := range result.Checks {
		if !check.OK {
			t.Fatalf("log-only failure still blocks start: %+v", check)
		}
	}
}

func TestWatermarkCommand(t *testing.T) {
	s := newTestStore(t)
	task := newWatermarkTask("wm_cmd")
	task.Engine, task.Source.Database = "postgres", "app"
	task.Objects[0].Source = "app.public.t"
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/opt/ticdc/cdc")
	cmd, err := r.command(created, "table", "sync")
	if err != nil {
		t.Fatal(err)
	}
	args := strings.Join(cmd.Args, " ")
	for _, want := range []string{
		"/opt/ticdc/cdc source watermark sync --wm-type postgres --wm-address 127.0.0.1:3306 --wm-user root",
		"--wm-database app", "--wm-poll-interval 2s", "--wm-max-poll-interval 2s", "--wm-safety-lag 1s",
		"--wm-whole-read-interval 60s", "--wm-full-compare-max-rows 20000", "--wm-open-txn-max-wait 10m",
		"--snapshot auto", "--create-target-tables", "--source-id postgres:wm_cmd:table", "--applier-name wm_cmd_table",
	} {
		if !strings.Contains(args, want) {
			t.Errorf("missing %q in %s", want, args)
		}
	}
	for _, unwanted := range []string{"--pg-address", "logminer", "--view-"} {
		if strings.Contains(args, unwanted) {
			t.Errorf("unexpected %q in %s", unwanted, args)
		}
	}
	env := strings.Join(cmd.Env, "\n")
	if !strings.Contains(env, "WATERMARK_APPLIER_SINK_URI=mysql://") {
		t.Error("the sink URI is not in WATERMARK_APPLIER_SINK_URI")
	}

	if _, err := r.command(created, "view", "sync"); err == nil {
		t.Fatal("accepted a view worker")
	}

	// The comparison keeps the sync-cmp of the database.
	cmp, err := r.command(created, "table", "sync-cmp")
	if err != nil {
		t.Fatal(err)
	}
	if args := strings.Join(cmp.Args, " "); !strings.Contains(args, "source postgres sync-cmp --pg-address") {
		t.Errorf("compare: %s", args)
	}

	data, err := mapping(created, "table")
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Tables []struct {
			Watermark string `json:"watermark"`
		} `json:"tables"`
	}
	if err := json.Unmarshal(data, &m); err != nil || len(m.Tables) != 1 || m.Tables[0].Watermark != "updated_at" {
		t.Fatalf("mapping %s: %v", data, err)
	}
}

func TestCompareScope(t *testing.T) {
	task := newWatermarkTask("wm_scope")
	if err := validateTask(&task); err != nil {
		t.Fatal(err)
	}
	// Scheduled comparisons are quick, with a rolling full part; a manual
	// one is full, and a repair repeats the scope that found the
	// differences.
	if got := compareScope(task, "scheduled"); got != CompareScopeQuick {
		t.Fatalf("scheduled: %s", got)
	}
	if got := compareScope(task, "manual"); got != CompareScopeFull {
		t.Fatalf("manual: %s", got)
	}
	task.LastCompareScope = CompareScopeQuick
	if got := compareScope(task, "repair"); got != CompareScopeQuick {
		t.Fatalf("repair after a quick comparison: %s", got)
	}
	// The rolling part reads every row in the full comparison interval.
	task.CompareIntervalMinutes = 60
	if got := rollingRuns(task); got != 168 {
		t.Fatalf("hourly comparisons over a week: %d parts", got)
	}
	task.CompareIntervalMinutes = 1440
	if got := rollingRuns(task); got != 7 {
		t.Fatalf("daily comparisons over a week: %d parts", got)
	}
	task.CompareIntervalMinutes = 0
	if got := rollingRuns(task); got != 0 {
		t.Fatalf("no schedule: %d parts", got)
	}
	// 0 makes every comparison full, and a log task is always full.
	task.Watermark.FullCompareIntervalHours = 0
	if got := compareScope(task, "scheduled"); got != CompareScopeFull {
		t.Fatalf("interval 0: %s", got)
	}
	log := newTestTask("log_scope")
	log.LastCompareScope = CompareScopeQuick
	if got := compareScope(log, "scheduled"); got != CompareScopeFull {
		t.Fatalf("log task: %s", got)
	}
	if got := compareScope(log, "repair"); got != CompareScopeFull {
		t.Fatalf("log task repair: %s", got)
	}
}

func TestQuickCompareCommand(t *testing.T) {
	s := newTestStore(t)
	task := newWatermarkTask("wm_quick")
	task.Engine, task.Source.Database = "mssql", "app"
	task.Objects[0].Source = "dbo.t"
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, "/opt/ticdc/cdc")
	cmd, err := r.quickCompareCommand(created, "table")
	if err != nil {
		t.Fatal(err)
	}
	args := strings.Join(cmd.Args, " ")
	for _, want := range []string{
		"/opt/ticdc/cdc source watermark sync-cmp --wm-type mssql --wm-address 127.0.0.1:3306 --wm-user root",
		"--wm-database app", "--mapping " + s.path("wm_quick", "tables.json"), "--tidb-address",
		"--output-dir " + s.path("wm_quick", "diff-table"), "--scope keys,recent", "--recent-whole-max-rows 20000",
	} {
		if !strings.Contains(args, want) {
			t.Errorf("missing %q in %s", want, args)
		}
	}
	if strings.Contains(args, "--wm-poll-interval") {
		t.Errorf("a comparison takes no polling flags: %s", args)
	}
	// A scheduled quick comparison is followed by the rolling full part.
	created.CompareIntervalMinutes = 60
	cmds, err := r.compareCommands(created, "table", CompareScopeQuick)
	if err != nil || len(cmds) != 2 {
		t.Fatalf("quick commands: %v %d", err, len(cmds))
	}
	if args := strings.Join(cmds[1].Args, " "); !strings.Contains(args, "source mssql sync-cmp") || !strings.Contains(args, "--rolling 168") {
		t.Errorf("rolling part: %s", args)
	}
	// A full comparison lets the engine decide on fingerprints by table.
	if full, err := r.compareCommands(created, "table", CompareScopeFull); err != nil || len(full) != 1 || strings.Contains(strings.Join(full[0].Args, " "), "--rolling") ||
		!strings.Contains(strings.Join(full[0].Args, " "), "--fingerprint auto") {
		t.Errorf("full comparison: %v", err)
	}
	created.Watermark.Fingerprint = "off"
	if full, err := r.compareCommands(created, "table", CompareScopeFull); err != nil || strings.Contains(strings.Join(full[0].Args, " "), "--fingerprint") {
		t.Errorf("full comparison without fingerprints: %v", err)
	}
}

// The range of the full copy is normalized, ordered, and given to the
// table mapping.
func TestWatermarkSnapshotRange(t *testing.T) {
	task := newWatermarkTask("wm_range")
	config := defaultWatermarkConfig()
	config.SnapshotFrom, config.SnapshotTo = "2025-01-01", "2025-06-30T18:30"
	task.Watermark = &config
	if err := validateTask(&task); err != nil {
		t.Fatal(err)
	}
	if task.Watermark.SnapshotFrom != "2025-01-01 00:00:00" || task.Watermark.SnapshotTo != "2025-06-30 18:30:00" {
		t.Fatalf("bounds not normalized: %+v", task.Watermark)
	}
	tables, err := mapping(task, "table")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(tables), `"snapshot_from": "2025-01-01 00:00:00"`) ||
		!strings.Contains(string(tables), `"snapshot_to": "2025-06-30 18:30:00"`) {
		t.Errorf("table mapping without the range: %s", tables)
	}
	for name, bounds := range map[string][2]string{
		"reversed": {"2025-07-01", "2025-01-01"},
		"bad":      {"2025/01/01", ""},
	} {
		bad := newWatermarkTask("wm_range_" + name)
		c := defaultWatermarkConfig()
		c.SnapshotFrom, c.SnapshotTo = bounds[0], bounds[1]
		bad.Watermark = &c
		if err := validateTask(&bad); err == nil {
			t.Errorf("%s range accepted", name)
		}
	}
}

// With an engine whose watermark sync-cmp takes a range, every comparison of
// a watermark task runs it, with the range of the task.
func TestWatermarkCompareCommands(t *testing.T) {
	s := newTestStore(t)
	task := newWatermarkTask("wm_cmp_range")
	task.Engine, task.Source.Database = "postgres", "app"
	task.Objects[0].Source = "app.public.t"
	config := defaultWatermarkConfig()
	config.SnapshotFrom, config.FullCompareIntervalHours = "2025-01-01", 24
	task.Watermark = &config
	task.CompareIntervalMinutes = 60
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	from := "2025-03-01T00:00"
	if err := setCompareRange(&created, &from, nil); err != nil {
		t.Fatal(err)
	}
	if created.CompareFrom != "2025-03-01 00:00:00" {
		t.Fatalf("compare from %q", created.CompareFrom)
	}
	fake := filepath.Join(t.TempDir(), "cdc")
	if err := os.WriteFile(fake, []byte("#!/bin/sh\necho '  -compare-from string'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, fake)
	full, err := r.compareCommands(created, "table", CompareScopeFull)
	if err != nil || len(full) != 1 {
		t.Fatal(full, err)
	}
	args := strings.Join(full[0].Args, " ")
	for _, want := range []string{"source watermark sync-cmp --wm-type postgres", "--scope full", "--compare-from 2025-03-01 00:00:00",
		"--fingerprint auto"} {
		if !strings.Contains(args, want) {
			t.Errorf("missing %q in %s", want, args)
		}
	}
	quick, err := r.compareCommands(created, "table", CompareScopeQuick)
	if err != nil || len(quick) != 2 {
		t.Fatal(quick, err)
	}
	for i, want := range []string{"--scope keys,recent", "--rolling 24"} {
		args := strings.Join(quick[i].Args, " ")
		if !strings.Contains(args, "source watermark sync-cmp") || !strings.Contains(args, want) ||
			!strings.Contains(args, "--compare-from 2025-03-01 00:00:00") {
			t.Errorf("quick %d: %s", i, args)
		}
	}
	// a log task has no range
	logTask := newTestTask("log_cmp_range")
	if err := setCompareRange(&logTask, &from, nil); err == nil {
		t.Error("a log task took a range")
	}
}

// The last days of a comparison are counted from its start; a custom start
// wins over them.
func TestCompareRecentDays(t *testing.T) {
	task := newWatermarkTask("wm_recent_days")
	if err := validateTask(&task); err != nil {
		t.Fatal(err)
	}
	seven := 7
	if err := setCompareRecentDays(&task, &seven); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 10, 9, 12, 0, 0, 0, time.Local)
	if got := compareFrom(task, now); got != "2026-10-02 12:00:00" {
		t.Fatalf("from %q", got)
	}
	task.CompareFrom = "2026-01-01 00:00:00"
	if got := compareFrom(task, now); got != "2026-01-01 00:00:00" {
		t.Fatalf("custom from %q", got)
	}
	bad := -1
	if err := setCompareRecentDays(&task, &bad); err == nil {
		t.Error("negative days accepted")
	}
}

func TestOpenTransactionsGrant(t *testing.T) {
	for engine, want := range map[string]string{
		"oracle":   "GRANT SELECT ON V_$TRANSACTION TO TICDCT;",
		"mysql":    "GRANT PROCESS ON *.* TO 'ticdct'@'%';",
		"postgres": `GRANT pg_read_all_stats TO "ticdct";`,
		"mssql":    "IF CONVERT(int,PARSENAME(CONVERT(varchar(128),SERVERPROPERTY('ProductVersion')),4)) >= 16 EXEC(N'GRANT VIEW SERVER PERFORMANCE STATE TO [ticdct];') ELSE EXEC(N'GRANT VIEW SERVER STATE TO [ticdct];');",
	} {
		if got := openTransactionsGrant(engine, "ticdct"); got != want {
			t.Errorf("%s: %q, want %q", engine, got, want)
		}
	}
}

func TestWatermarkColumnOfAndIndexSQL(t *testing.T) {
	if got := watermarkColumnOf("oracle", [][2]string{{"ID", "NUMBER"}, {"UPDATE_TIME", "VARCHAR2"}, {"GMT_MODIFIED", "TIMESTAMP(6)"}}); got != "GMT_MODIFIED" {
		t.Errorf("oracle: %q", got)
	}
	if got := watermarkColumnOf("mssql", [][2]string{{"updated_at", "datetime2"}, {"rv", "timestamp"}}); got != "rv" {
		t.Errorf("mssql rowversion first: %q", got)
	}
	if got := watermarkColumnOf("mysql", [][2]string{{"id", "int"}, {"created_at", "datetime"}}); got != "" {
		t.Errorf("mysql: %q", got)
	}
	r := sourceRelation{schema: "app", name: "orders"}
	for engine, want := range map[string]string{
		"mysql":    "CREATE INDEX `IX_ORDERS_UPDATED_AT` ON `app`.`orders` (`updated_at`);",
		"mssql":    "CREATE INDEX [IX_ORDERS_UPDATED_AT] ON [app].[orders] ([updated_at]);",
		"postgres": `CREATE INDEX CONCURRENTLY "ix_orders_updated_at" ON "app"."orders" ("updated_at");`,
		"oracle":   `CREATE INDEX "app"."IX_ORDERS_UPDATED_AT" ON "app"."orders" ("updated_at");`,
	} {
		if got := createIndexSQL(engine, r, "updated_at", "IX_ORDERS_UPDATED_AT"); got != want {
			t.Errorf("%s: %s", engine, got)
		}
	}
}

func TestSnapshotReadPermissions(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	task := Task{Engine: "postgres", CaptureMode: CaptureModeSnapshot, Objects: []Object{
		{Kind: "table", Source: "db.public.orders"},
		{Kind: "table", Source: "db.public.invoices"},
	}}
	mock.ExpectQuery(`SELECT * FROM "public"."orders" WHERE 1 = 0`).WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectQuery(`SELECT * FROM "public"."invoices" WHERE 1 = 0`).WillReturnError(errors.New("permission denied"))
	checks := directReadObjectChecks(context.Background(), db, task)
	if len(checks) != 2 || !checks[0].OK || checks[1].OK || !strings.Contains(checks[1].Detail, "permission denied") {
		t.Fatalf("expected only the two table reads: %+v", checks)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
