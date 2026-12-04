//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
)

func TestCommunityDataSourceMutation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	tasks, err := newStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	sources, err := newDataSourceStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sources.close()
	controller := &Controller{store: tasks, dataSources: sources}
	connection := DataSource{
		Name: "orders source", Type: "mysql", Enabled: true,
		Endpoint: Endpoint{Address: "source.example:3306", Database: "sales", User: "capture", Password: "fixture"},
	}
	source, err := controller.CreateDataSource(ctx, connection)
	if err != nil {
		t.Fatal(err)
	}
	connection.Name = "renamed orders source"
	updated, err := controller.UpdateDataSource(ctx, source.ID, connection)
	if err != nil || updated.Name != connection.Name {
		t.Fatalf("update unreferenced CE data source: name %q, error %v", updated.Name, err)
	}
	for _, engine := range []string{"dameng", "yashandb", "oceanbase"} {
		unsupported := connection
		unsupported.Type = engine
		if _, err := controller.CreateDataSource(ctx, unsupported); err == nil || !strings.Contains(err.Error(), "不支持该数据源类型") {
			t.Fatalf("CE create accepted or mishandled data source type %q: %v", engine, err)
		}
		if _, err := controller.UpdateDataSource(ctx, source.ID, unsupported); err == nil || !strings.Contains(err.Error(), "不支持该数据源类型") {
			t.Fatalf("CE update accepted or mishandled data source type %q: %v", engine, err)
		}
	}
	_, err = controller.Create(Task{
		ID: "orders", Name: "Orders copy", Engine: "mysql", SourceDataSourceID: source.ID,
		Target:  Endpoint{Address: "target.example:4000", User: "writer", Password: "fixture"},
		Objects: []Object{{Source: "sales.orders", Kind: "table", TargetSchema: "copy", TargetTable: "orders"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.DeleteDataSource(ctx, source.ID); err == nil || !strings.Contains(err.Error(), "数据源仍被任务引用") {
		t.Fatalf("delete should preserve the ordinary task reference: %v", err)
	}
	connection.Name = "unused source"
	unused, err := controller.CreateDataSource(ctx, connection)
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.DeleteDataSource(ctx, unused.ID); err != nil {
		t.Fatalf("delete unreferenced CE data source: %v", err)
	}
	remaining, err := controller.ListDataSources(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 1 || remaining[0].ID != source.ID || remaining[0].Name != updated.Name {
		t.Fatalf("unexpected remaining data sources: %v", remaining)
	}
}

func TestCommunitySavedNonTiDBTargetOnCreate(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	tasks, err := newStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	sources, err := newDataSourceStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sources.close()
	controller := &Controller{store: tasks, dataSources: sources}
	target, err := controller.CreateDataSource(ctx, DataSource{
		Name: "MySQL target", Type: "mysql", Enabled: true,
		Endpoint: Endpoint{Address: "target.example:3306", Database: "copy", User: "writer", Password: "fixture"},
	})
	if err != nil {
		t.Fatal(err)
	}
	task := Task{
		ID: "orders", Name: "Orders copy", Engine: "mysql", TargetEngine: "mysql",
		Source:             Endpoint{Address: "source.example:3306", Database: "sales", User: "capture", Password: "fixture"},
		TargetDataSourceID: target.ID, TargetTableMode: TargetTableModeExisting,
		Objects: []Object{{Source: "sales.orders", Kind: "table", TargetSchema: "copy", TargetTable: "orders"}},
	}
	if candidates, err := controller.BaselineCandidates(ctx, task); err != nil || len(candidates) != 0 {
		t.Fatalf("new task baseline lookup: candidates %v, error %v", candidates, err)
	}
	if _, err := controller.Create(task); err != nil {
		t.Fatal(err)
	}
	task.ID = "orders_copy"
	candidates, err := controller.BaselineCandidates(ctx, task)
	if err != nil || len(candidates) != 1 || candidates[0].CanResume || candidates[0].CanReset || candidates[0].Reason != errBaselineTarget.Error() {
		t.Fatalf("overlapping target must remain blocked: candidates %v, error %v", candidates, err)
	}
	if _, err := controller.CreateBaselineTask(ctx, BaselineCreateRequest{Task: task, OriginTaskID: "orders", Action: "continue"}); !errors.Is(err, errBaselineTarget) {
		t.Fatalf("unexpected baseline import result: %v", err)
	}
}

func TestCommunityRuntimePreservesActiveWorkflowHistory(t *testing.T) {
	t.Setenv("DBNGINX_WEB_CHAOS_ENABLED", "1")
	ctx := context.Background()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	controller, err := NewController(binary, t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = controller.Close() })

	db := controller.dataSources.db
	var enterpriseTables int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master
		WHERE type='table' AND (name LIKE 'sync_workflow%' OR name LIKE 'sync_notification%')`).Scan(&enterpriseTables); err != nil {
		t.Fatal(err)
	}
	if enterpriseTables != 0 || controller.store.onTransition != nil {
		t.Fatalf("CE initialized enterprise runtime tables or task transition hook: %d", enterpriseTables)
	}
	if err := validateEditionTask(Task{TestOnly: true}); err != nil {
		t.Fatalf("ordinary test task: %v", err)
	}
	task := Task{TestOnly: true, ChaosProxies: map[string]string{"source": "http://127.0.0.1:3900"}}
	if err := validateEditionTask(task); !errors.Is(err, errEnterpriseFeature) {
		t.Fatalf("chaos proxy settings were not rejected: %v", err)
	}

	release, err := controller.LockWorkflowTaskMutation(ctx, "ordinary")
	if err != nil {
		t.Fatalf("fresh CE registry blocked ordinary task mutation: %v", err)
	}
	release()
	if _, err := db.ExecContext(ctx, `CREATE TABLE sync_workflow_runs (id TEXT PRIMARY KEY, body TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	const body = `{"id":"saved","state":"paused","workflow":{"id":"legacy","version":2,"nodes":[{"id":"node","task_id":"old_task"}],"elements":[{"id":"sql","source_id":"claimed_source"}]},"sqls":{"sql":{"task_id":"compiled_task","plan":{"unknown":"historic"}}},"relays":{"old":{"phase":"paused"}}}`
	if _, err := db.ExecContext(ctx, `INSERT INTO sync_workflow_runs(id, body) VALUES ('saved', ?)`, body); err != nil {
		t.Fatal(err)
	}
	owners, err := controller.WorkflowTaskOwners(ctx, []Task{{ID: "ordinary"}, {ID: "old_task"}, {ID: "compiled_task"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(owners) != 2 ||
		owners["old_task"] != (WorkflowTaskOwner{WorkflowID: "legacy", RunID: "saved", NodeID: "node", Version: 2}) ||
		owners["compiled_task"] != (WorkflowTaskOwner{WorkflowID: "legacy", RunID: "saved", NodeID: "sql", Version: 2}) {
		t.Fatalf("unexpected historical task owners: %+v", owners)
	}
	for _, id := range []string{"old_task", "compiled_task"} {
		if release, err := controller.LockWorkflowTaskMutation(ctx, id); err == nil {
			release()
			t.Fatalf("active workflow reservation did not protect task %s", id)
		}
	}
	if err := controller.DeleteDataSource(ctx, "claimed_source"); err == nil ||
		!strings.Contains(err.Error(), "数据源被活动工作流占用") {
		t.Fatalf("saved workflow source reference was not protected: %v", err)
	}
	release, err = controller.LockWorkflowTaskMutation(ctx, "ordinary")
	if err != nil {
		t.Fatalf("historical run blocked an unrelated ordinary task: %v", err)
	}
	release()
	var saved string
	if err := db.QueryRowContext(ctx, `SELECT body FROM sync_workflow_runs WHERE id='saved'`).Scan(&saved); err != nil || saved != body {
		t.Fatalf("historical workflow row changed: %v", err)
	}
}
