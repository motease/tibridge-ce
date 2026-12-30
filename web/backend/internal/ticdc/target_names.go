// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
)

type TargetNameCandidate struct {
	TargetSchema string `json:"target_schema" public:"identifier"`
	TargetTable  string `json:"target_table" public:"identifier"`
}

type TargetNameItem struct {
	Source       string                `json:"source" public:"identifier"`
	TargetSchema string                `json:"target_schema" public:"identifier"`
	TargetTable  string                `json:"target_table" public:"identifier"`
	Status       string                `json:"status"`
	Candidates   []TargetNameCandidate `json:"candidates,omitempty"`
	Detail       string                `json:"detail,omitempty"`
}

type TargetNameReport struct {
	Items      []TargetNameItem `json:"items"`
	Changed    int              `json:"changed"`
	Unresolved int              `json:"unresolved"`
}

func standaloneIncremental(t Task) bool {
	return t.Incremental != nil && t.ReverseOf == "" && t.parentID == ""
}

// Never reinterpret the destination of a resumed task or a task whose
// mapping was inherited from the other direction.
func checkInitialTargetNames(t Task) bool {
	return standaloneIncremental(t) && t.FirstStartedAt == "" && t.LastStartedAt == ""
}

func resolveTaskTargetNames(ctx context.Context, task Task, password string) (TargetNameReport, error) {
	ctx, cancel := context.WithTimeout(ctx, CatalogTimeout)
	defer cancel()
	db, err := openTaskTarget(ctx, task, password)
	if err != nil {
		return TargetNameReport{}, redactDBError(err, password)
	}
	defer db.Close()
	report, err := resolveTargetNames(ctx, db, task)
	if err != nil {
		return TargetNameReport{}, redactDBError(err, password)
	}
	return report, nil
}

// Query only selected names. The predicate narrows the catalog search;
// the database collation alone cannot establish identifier equality.
func targetNameQuery(task Task, n int) (string, error) {
	var prefix, schema, table string
	fold := "LOWER"
	switch targetEngine(task) {
	case "mysql", "tidb":
		prefix = "SELECT TABLE_SCHEMA,TABLE_NAME FROM information_schema.TABLES WHERE TABLE_TYPE='BASE TABLE'"
		schema, table = "TABLE_SCHEMA", "TABLE_NAME"
	case "postgres":
		prefix = "SELECT n.nspname,c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.relkind IN ('r','p')"
		schema, table = "n.nspname", "c.relname"
	case "mssql":
		prefix = "SELECT s.name,t.name FROM sys.tables t JOIN sys.schemas s ON t.schema_id=s.schema_id WHERE t.is_ms_shipped=0"
		schema, table = "s.name", "t.name"
	case "oracle":
		prefix = "SELECT OWNER,TABLE_NAME FROM ALL_TABLES WHERE TEMPORARY='N'"
		schema, table, fold = "OWNER", "TABLE_NAME", "UPPER"
	default:
		return "", errors.New("不支持的目标数据库")
	}
	folded := func(name string) string { return fold + "(" + name + ")" }
	params := make([]string, n)
	for i := range params {
		params[i] = folded(targetParameter(task, i+2))
	}
	return prefix + " AND " + folded(schema) + "=" + folded(targetParameter(task, 1)) + " AND " + folded(table) + " IN (" + strings.Join(params, ",") + ")", nil
}

func resolveTargetNames(ctx context.Context, db targetQuerier, task Task) (TargetNameReport, error) {
	if len(task.Objects) == 0 {
		return TargetNameReport{}, errors.New("请先选择要同步的表")
	}
	var schemas []string
	bySchema := make(map[string][]string)
	type key struct{ schema, table string }
	index := make(map[key][]TargetNameCandidate)
	for _, o := range task.Objects {
		if !validRelationName(targetEngine(task), o.TargetSchema) || !validRelationName(targetEngine(task), o.TargetTable) {
			return TargetNameReport{}, fmt.Errorf("无效目标表: %s.%s", o.TargetSchema, o.TargetTable)
		}
		if _, ok := bySchema[o.TargetSchema]; !ok {
			schemas = append(schemas, o.TargetSchema)
		}
		bySchema[o.TargetSchema] = append(bySchema[o.TargetSchema], o.TargetTable)
	}
	// Keep bind counts below Oracle's IN-list limit and SQL Server's
	// parameter limit. Do not truncate the list of possible spellings.
	const batchSize = 128
	for _, schema := range schemas {
		names := bySchema[schema]
		for len(names) > 0 {
			n := min(len(names), batchSize)
			query, err := targetNameQuery(task, n)
			if err != nil {
				return TargetNameReport{}, err
			}
			args := make([]any, n+1)
			args[0] = schema
			for i, name := range names[:n] {
				args[i+1] = name
			}
			names = names[n:]
			rows, err := db.QueryContext(ctx, query, args...)
			if err != nil {
				return TargetNameReport{}, err
			}
			for rows.Next() {
				var candidate TargetNameCandidate
				if err := rows.Scan(&candidate.TargetSchema, &candidate.TargetTable); err != nil {
					rows.Close()
					return TargetNameReport{}, err
				}
				if !validRelationName(targetEngine(task), candidate.TargetSchema) || !validRelationName(targetEngine(task), candidate.TargetTable) {
					continue
				}
				k := key{strings.ToLower(candidate.TargetSchema), strings.ToLower(candidate.TargetTable)}
				index[k] = append(index[k], candidate)
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return TargetNameReport{}, err
			}
			if err := rows.Close(); err != nil {
				return TargetNameReport{}, err
			}
		}
	}
	r := TargetNameReport{Items: make([]TargetNameItem, 0, len(task.Objects))}
	for _, o := range task.Objects {
		k := key{strings.ToLower(o.TargetSchema), strings.ToLower(o.TargetTable)}
		item := matchTargetName(o, index[k])
		switch item.Status {
		case "matched":
			r.Changed++
		case "missing", "ambiguous":
			r.Unresolved++
		}
		r.Items = append(r.Items, item)
	}
	return r, nil
}

func matchTargetName(o Object, found []TargetNameCandidate) TargetNameItem {
	item := TargetNameItem{Source: o.Source, TargetSchema: o.TargetSchema, TargetTable: o.TargetTable, Status: "exact"}
	// Repeated schema names and adjacent batches may see the same physical
	// table. Deduplicate only byte-identical names, never folded ones.
	seen := make(map[TargetNameCandidate]bool)
	for _, candidate := range found {
		if candidate.TargetSchema == o.TargetSchema && candidate.TargetTable == o.TargetTable {
			return item
		}
		if strings.EqualFold(candidate.TargetSchema, o.TargetSchema) && strings.EqualFold(candidate.TargetTable, o.TargetTable) {
			seen[candidate] = true
		}
	}
	name := o.TargetSchema + "." + o.TargetTable
	switch len(seen) {
	case 0:
		item.Status = "missing"
		item.Detail = "目标库缺少可见的预建普通表: " + name
	case 1:
		for c := range seen {
			item.TargetSchema, item.TargetTable = c.TargetSchema, c.TargetTable
		}
		item.Status = "matched"
		item.Detail = name + " 大小写不一致，建议使用 " + item.TargetSchema + "." + item.TargetTable
	default:
		item.Status = "ambiguous"
		for c := range seen {
			item.Candidates = append(item.Candidates, c)
		}
		sort.Slice(item.Candidates, func(i, j int) bool {
			a, b := item.Candidates[i], item.Candidates[j]
			if a.TargetSchema != b.TargetSchema {
				return a.TargetSchema < b.TargetSchema
			}
			return a.TargetTable < b.TargetTable
		})
		var names []string
		for _, c := range item.Candidates {
			names = append(names, c.TargetSchema+"."+c.TargetTable)
		}
		item.Detail = name + " 匹配多个仅大小写不同的表，请指定实际名称: " + strings.Join(names, "、")
	}
	return item
}

func (r TargetNameReport) problems(includeChanges bool) error {
	var issues []string
	for _, item := range r.Items {
		if item.Status == "exact" || item.Status == "matched" && !includeChanges {
			continue
		}
		issues = append(issues, item.Detail)
	}
	if len(issues) == 0 {
		return nil
	}
	if len(issues) > 10 {
		issues = append(issues[:10], fmt.Sprintf("共 %d 项", len(issues)))
	}
	return errors.New(strings.Join(issues, "；") + "。请重新识别并核对目标映射")
}

// A signed position preview also binds the table mappings. Reject drift
// after confirmation instead of silently applying a different destination.
func (r TargetNameReport) applyAtCreation(task *Task) error {
	if task.Incremental.Proof != "" {
		return r.problems(true)
	}
	return r.Apply(task)
}

// Apply only a complete report for these exact source rows and target
// identifiers. A failed validation must not mutate even a shared object slice.
func (r TargetNameReport) Apply(task *Task) error {
	if task == nil || len(r.Items) == 0 || len(r.Items) != len(task.Objects) {
		return errors.New("目标表清单已变化，请重新识别")
	}
	if err := r.problems(false); err != nil {
		return err
	}
	objects := append([]Object(nil), task.Objects...)
	seen := make(map[string]bool)
	for i, item := range r.Items {
		o := &objects[i]
		if item.Source != o.Source || !strings.EqualFold(o.TargetSchema, item.TargetSchema) || !strings.EqualFold(o.TargetTable, item.TargetTable) {
			return errors.New("目标映射已变化，请重新识别")
		}
		k := strings.ToLower(item.TargetSchema + "." + item.TargetTable)
		if seen[k] {
			return fmt.Errorf("重复目标表: %s", k)
		}
		seen[k] = true
		o.TargetSchema, o.TargetTable = item.TargetSchema, item.TargetTable
	}
	task.Objects = objects
	return nil
}
