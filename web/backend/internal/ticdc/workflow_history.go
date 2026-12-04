// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
)

var activeWorkflowStates = [...]string{"running", "pausing", "paused", "stopping"}

type workflowTaskReference struct {
	ID     string `json:"id"`
	TaskID string `json:"task_id"`
}

type workflowElementReference struct {
	ID       string `json:"id"`
	SourceID string `json:"source_id"`
	TargetID string `json:"target_id"`
}

// Project the references needed to protect ordinary tasks and connections from
// edits while a saved run owns them. Leave the original records untouched.
type workflowRunReference struct {
	ID       string `json:"id"`
	Workflow struct {
		ID       string                     `json:"id"`
		Version  int                        `json:"version"`
		Nodes    []workflowTaskReference    `json:"nodes"`
		Elements []workflowElementReference `json:"elements"`
	} `json:"workflow"`
	SQLs map[string]workflowTaskReference `json:"sqls"`
}

func (run workflowRunReference) taskReferences() []workflowTaskReference {
	refs := append([]workflowTaskReference(nil), run.Workflow.Nodes...)
	for _, element := range run.Workflow.Elements {
		if task, ok := run.SQLs[element.ID]; ok {
			refs = append(refs, workflowTaskReference{ID: element.ID, TaskID: task.TaskID})
		}
	}
	return refs
}

func (c *Controller) activeWorkflowReferences(ctx context.Context) ([]workflowRunReference, error) {
	if c.dataSources == nil {
		return nil, nil
	}
	// New CE registries omit the workflow tables. Existing registries can
	// still contain active reservations written by a full-edition controller.
	var exists bool
	err := c.dataSources.db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type='table' AND name='sync_workflow_runs')`).Scan(&exists)
	if err != nil || !exists {
		return nil, err
	}
	rows, err := c.dataSources.db.QueryContext(ctx, `SELECT body FROM sync_workflow_runs
		WHERE json_extract(body, '$.state') IN (?, ?, ?, ?) ORDER BY rowid DESC`,
		activeWorkflowStates[0], activeWorkflowStates[1], activeWorkflowStates[2], activeWorkflowStates[3])
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var refs []workflowRunReference
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			return nil, err
		}
		var run workflowRunReference
		if err := json.Unmarshal([]byte(body), &run); err != nil {
			return nil, err
		}
		refs = append(refs, run)
	}
	return refs, rows.Err()
}

// The caller holds workflowMu, matching workflow admission lock ordering.
func (c *Controller) workflowDataSourceMutable(ctx context.Context, id string) error {
	runs, err := c.activeWorkflowReferences(ctx)
	if err != nil {
		return err
	}
	for _, run := range runs {
		for _, element := range run.Workflow.Elements {
			if element.SourceID == id || element.TargetID == id {
				return errors.New("数据源被活动工作流占用，请先停止工作流")
			}
		}
	}
	return nil
}

// Hold the admission lock through a standalone task mutation.
func (c *Controller) LockWorkflowTaskMutation(ctx context.Context, id string) (func(), error) {
	c.workflowMu.Lock()
	release := c.workflowMu.Unlock
	runs, err := c.activeWorkflowReferences(ctx)
	if err != nil {
		release()
		return nil, err
	}
	for _, run := range runs {
		for _, task := range run.taskReferences() {
			if task.TaskID == id {
				release()
				return nil, errors.New("任务由活动工作流管理，请先停止工作流再修改或单独控制")
			}
		}
	}
	return release, nil
}
