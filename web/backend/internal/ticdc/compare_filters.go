// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// CompareFilter is an AND-connected condition on a source column. The engine
// converts values through the mapping and binds them in both database queries.
type CompareFilter struct {
	Column string   `json:"column"`
	Op     string   `json:"op"`
	Values []string `json:"values,omitempty"`
}

// CompareSelection freezes the predicates used by a run, including a resolved
// relative time window. Repairs use this snapshot even if the schedule changed.
type CompareSelection struct {
	Filters map[string][]CompareFilter `json:"filters,omitempty"`
	From    string                     `json:"from,omitempty"`
	To      string                     `json:"to,omitempty"`
}

func cloneCompareFilters(filters map[string][]CompareFilter) map[string][]CompareFilter {
	out := make(map[string][]CompareFilter, len(filters))
	for source, list := range filters {
		for _, f := range list {
			f.Values = append([]string(nil), f.Values...)
			out[source] = append(out[source], f)
		}
	}
	return out
}

func validateCompareFilters(t Task, filters map[string][]CompareFilter) error {
	objects := map[string]Object{}
	for _, o := range t.Objects {
		objects[o.Source] = o
	}
	for source, list := range filters {
		o, ok := objects[source]
		if !ok {
			return fmt.Errorf("过滤条件引用了任务之外的对象: %s", source)
		}
		for _, f := range list {
			if strings.TrimSpace(f.Column) == "" || strings.ContainsRune(f.Column, 0) {
				return fmt.Errorf("%s 请选择过滤字段", source)
			}
			for _, ignored := range o.IgnoreColumns {
				if strings.EqualFold(ignored, f.Column) {
					return fmt.Errorf("%s 的字段 %s 未同步，不能用于两端过滤", source, f.Column)
				}
			}
			n, valid := len(f.Values), false
			switch f.Op {
			case "eq", "ne", "gt", "ge", "lt", "le":
				valid = n == 1
			case "between":
				valid = n == 2
			case "in", "not_in":
				valid = n > 0
			case "is_null", "is_not_null":
				valid = n == 0
			}
			if !valid {
				return fmt.Errorf("%s 字段 %s 的过滤运算符或值数量无效", source, f.Column)
			}
		}
	}
	return nil
}

func hasCompareFilters(t Task) bool {
	for _, o := range t.Objects {
		if len(t.CompareFilters[o.Source]) > 0 {
			return true
		}
	}
	return false
}

func (r *runner) compareFilterFile(t Task, kind string) (string, error) {
	filters := map[string][]CompareFilter{}
	for _, o := range t.Objects {
		if o.Kind == kind || datafileSnapshotOnly(t) && kind == "table" {
			if list := t.CompareFilters[o.Source]; len(list) > 0 {
				filters[o.Source] = list
			}
		}
	}
	if len(filters) == 0 {
		return "", nil
	}
	data, err := json.MarshalIndent(filters, "", "  ")
	if err != nil {
		return "", err
	}
	path := r.store.path(t.ID, "compare-filters-"+kind+".json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		return "", err
	}
	return path, nil
}

type CompareColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// CompareColumns only describes an object already included in the task. The
// zero-row query also works when catalog metadata access is unavailable.
func (c *Controller) CompareColumns(ctx context.Context, id, source string) ([]CompareColumn, error) {
	task, workers, ok := c.store.groupSnapshot(id)
	if !ok {
		return nil, os.ErrNotExist
	}
	task = withTableWorkers(task, workers)
	var object *Object
	for _, o := range task.Objects {
		if o.Source == source {
			copy := o
			object = &copy
			break
		}
	}
	if object == nil {
		return nil, fmt.Errorf("对象不在当前任务中: %s", source)
	}
	var relation string
	if task.Engine == "oracle" {
		r, err := oracleObjectName(source, task.Source.PDB)
		if err != nil {
			return nil, err
		}
		relation = r.quoted()
	} else {
		r, err := relationFromObject(task, *object)
		if err != nil {
			return nil, err
		}
		relation = r.quoted(task.Engine)
	}
	password, err := os.ReadFile(c.store.path(id, "source.pwd"))
	if err != nil {
		return nil, err
	}
	endpoint := task.Source
	endpoint.Password = string(password)
	db, err := openDB(ctx, task.Engine, endpoint)
	if err != nil {
		return nil, redactDBError(err, endpoint.Password)
	}
	defer db.Close()
	conn, err := sourceConn(ctx, db, task)
	if err != nil {
		return nil, redactDBError(err, endpoint.Password)
	}
	defer conn.Close()
	rows, err := conn.QueryContext(ctx, "SELECT * FROM "+relation+" WHERE 1=0")
	if err != nil {
		return nil, redactDBError(err, endpoint.Password)
	}
	defer rows.Close()
	columns, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	out := []CompareColumn{}
	for _, col := range columns {
		ignored := false
		for _, name := range object.IgnoreColumns {
			ignored = ignored || strings.EqualFold(name, col.Name())
		}
		if !ignored {
			out = append(out, CompareColumn{Name: col.Name(), Type: col.DatabaseTypeName()})
		}
	}
	return out, nil
}
