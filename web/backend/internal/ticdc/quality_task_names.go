// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"fmt"
	"strings"
)

func qualityNamePart(value string, maxBytes int) string {
	value = strings.TrimSpace(value)
	if len(value) <= maxBytes {
		return value
	}
	result := ""
	for _, char := range value {
		if len(result)+len(string(char)) > maxBytes-3 {
			break
		}
		result += string(char)
	}
	return result + "…"
}

func qualityAvailableTaskName(base string, used map[string]bool) string {
	if !used[base] {
		return base
	}
	for n := 2; ; n++ {
		suffix := fmt.Sprintf("（%d）", n)
		candidate := qualityNamePart(base, 256-len(suffix)) + suffix
		if !used[candidate] {
			return candidate
		}
	}
}

type QualityTaskConflictError struct {
	Tasks []QualityTaskConflict `json:"tasks"`
}

func (*QualityTaskConflictError) Error() string {
	return "目标表已关联同步任务。请查看原任务接续处理，或调整目标库／目标表后创建"
}

func qualityTargetConflict(task Task, existing []Task) error {
	conflict := &QualityTaskConflictError{}
	for _, other := range existing {
		if other.ID == task.ID || !overlappingTargets(task, other) {
			continue
		}
		item := QualityTaskConflict{ID: other.ID, Name: other.Name, State: other.State}
		for _, object := range task.Objects {
			for _, target := range other.Objects {
				if strings.EqualFold(object.TargetSchema, target.TargetSchema) && strings.EqualFold(object.TargetTable, target.TargetTable) {
					item.Tables = append(item.Tables, object.TargetSchema+"."+object.TargetTable)
					break
				}
			}
		}
		conflict.Tasks = append(conflict.Tasks, item)
	}
	if len(conflict.Tasks) > 0 {
		return conflict
	}
	return nil
}

type QualityTaskConflict struct {
	ID     string   `json:"id"`
	Name   string   `json:"name"`
	State  string   `json:"state"`
	Tables []string `json:"tables"`
}
