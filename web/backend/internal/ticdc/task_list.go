// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"strings"
)

type TaskListQuery struct {
	Page, PageSize                  int
	Search, State, Kind, DataSource string
}
type TaskListPage struct {
	Items    []Task `json:"items"`
	Total    int    `json:"total"`
	Page     int    `json:"page"`
	PageSize int    `json:"page_size"`
}
type WorkflowTaskOwner struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	NodeID     string `json:"node_id"`
	Version    int    `json:"version"`
}

// WorkflowTaskOwners annotates only the requested page with the version and line
// that own each task, including the task compiled from a managed SQL line.
func (c *Controller) WorkflowTaskOwners(ctx context.Context, tasks []Task) (map[string]WorkflowTaskOwner, error) {
	owners := make(map[string]WorkflowTaskOwner)
	if c.dataSources == nil || len(tasks) == 0 {
		return owners, nil
	}
	runs, err := c.activeWorkflowReferences(ctx)
	if err != nil {
		return nil, err
	}
	remaining := make(map[string]struct{}, len(tasks))
	for _, task := range tasks {
		remaining[task.ID] = struct{}{}
	}
	for _, run := range runs {
		for _, node := range run.taskReferences() {
			if _, found := remaining[node.TaskID]; found {
				owners[node.TaskID] = WorkflowTaskOwner{WorkflowID: run.Workflow.ID, RunID: run.ID, NodeID: node.ID, Version: run.Workflow.Version}
				delete(remaining, node.TaskID)
			}
		}
		if len(remaining) == 0 {
			break
		}
	}
	return owners, nil
}

type TaskListSummary struct {
	Total     int `json:"total"`
	Running   int `json:"running"`
	Failed    int `json:"failed"`
	Formal    int `json:"formal"`
	Test      int `json:"test"`
	Different int `json:"different"`
}

// The full-copy worker stays completed while the Web scheduler owns ongoing
// updates. This presentation state must never replace its durable full gate.
func taskPresentationState(t Task) string {
	if t.Engine != "oracle" || !scnScheduleOwned(t) {
		return t.State
	}
	cfg := intelligentConfig(t)
	active := t.SCNSync != nil && (t.SCNSync.State == "running" || t.SCNSync.State == "requested")
	if cfg.Paused {
		if active {
			return "pausing"
		}
		return "paused"
	}
	if cfg.Enabled || active {
		return "running"
	}
	return t.State
}

func lightTask(t Task) Task {
	// Connection and object identities are needed by selectors, actions and counts;
	// analysis maps, custom DDL and diagnostic payloads belong to the detail API.
	t.TargetTableDDL = ""
	t.Error = RedactPublicText(t.Error)
	t.LastExitReason = RedactPublicText(t.LastExitReason)
	t.Source.Password = ""
	t.Target.Password = ""
	t.Objects = append([]Object(nil), t.Objects...)
	for i := range t.Objects {
		t.Objects[i].Columns = nil
		t.Objects[i].ColumnTypes = nil
		t.Objects[i].IgnoreColumns = nil
		t.Objects[i].IgnoreTargetColumns = nil

		t.Objects[i].Key = nil
	}
	return t
}
func (c *Controller) TaskOptions() []Task {
	tasks := c.List()
	for i := range tasks {
		tasks[i] = lightTask(tasks[i])
	}
	return tasks
}
func (c *Controller) TaskSummary() TaskListSummary {
	var out TaskListSummary
	for _, t := range c.store.visibleTasks() {
		out.Total++
		if t.TestOnly {
			out.Test++
		} else {
			out.Formal++
		}
		if taskPresentationState(t) == "running" {
			out.Running++
		}
		if t.State == "failed" || t.State == "interrupted" || c.pipelineAffected(t) || c.objectAffected(t) || addedTableFailed(t) {
			out.Failed++
		}
		if t.Compare == "different" {
			out.Different++
		}
	}
	return out
}
func (c *Controller) TaskPage(q TaskListQuery) TaskListPage {
	if q.PageSize < 1 {
		q.PageSize = 10
	}
	if q.PageSize > 100 {
		q.PageSize = 100
	}
	if q.Page < 1 {
		q.Page = 1
	}
	out := TaskListPage{Items: []Task{}, Page: q.Page, PageSize: q.PageSize}
	search := strings.ToLower(strings.TrimSpace(q.Search))
	for _, t := range c.store.visibleTasks() {
		if q.State != "" && q.State != "all" && taskPresentationState(t) != q.State && !(q.State == "failed" && (c.pipelineAffected(t) || c.objectAffected(t) || addedTableFailed(t))) {
			continue
		}
		if q.Kind != "" && q.Kind != "all" && (q.Kind == "test") != t.TestOnly {
			continue
		}
		if q.DataSource != "" && t.SourceDataSourceID != q.DataSource && t.TargetDataSourceID != q.DataSource {
			continue
		}
		if !strings.Contains(strings.ToLower(t.ID+" "+t.Name+" "+t.Engine+" "+t.Source.Address+" "+t.Target.Address), search) {
			continue
		}
		out.Total++
		if out.Total > (q.Page-1)*q.PageSize && len(out.Items) < q.PageSize {
			t.Error = c.redactTaskSecrets(t.ID, t.Error)
			t.LastExitReason = c.redactTaskSecrets(t.ID, t.LastExitReason)
			t.Compare = c.redactTaskSecrets(t.ID, t.Compare)
			out.Items = append(out.Items, lightTask(t))
		}
	}
	return out
}
