// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package txnfile

import (
	"bytes"
	"slices"
	"strings"
	"unicode/utf8"
)

// IndexSchema describes ordinary column indexes, without SQL expressions.
// Primary keys remain in TableSchema.PrimaryKey.
type IndexSchema struct {
	Name    string
	Columns []string
	Unique  bool
}

// SchemaChange is an ordered barrier from Record.Schema to After. The source
// transaction's original identity also identifies this DDL after a restart.
// Operations carry intent that cannot be inferred by comparing two catalogs,
// particularly rename versus drop followed by add. They never contain SQL.
type SchemaChange struct {
	After      string
	Operations []SchemaOperation
}

// SchemaOperation names one logical change. Definitions come from the immutable
// after schema. Multiple operations retain their source execution order.
type SchemaOperation struct {
	Kind      string
	Table     string
	NewTable  string `json:",omitempty"`
	Column    string `json:",omitempty"`
	NewColumn string `json:",omitempty"`
	Index     string `json:",omitempty"`
	NewIndex  string `json:",omitempty"`
	// Definitions retain the intermediate meaning of a source operation,
	// even when a later operation renames or removes the same object.
	Definition      *ColumnSchema `json:",omitempty"`
	TableDefinition *TableSchema  `json:",omitempty"`
	IndexDefinition *IndexSchema  `json:",omitempty"`
	BeforeColumn    string        `json:",omitempty"`
}

func cloneSchema(s Schema) Schema {
	s.Namespaces = slices.Clone(s.Namespaces)
	s.Tables = slices.Clone(s.Tables)
	for i := range s.Tables {
		t := &s.Tables[i]
		t.Columns, t.PrimaryKey, t.Indexes = slices.Clone(t.Columns), slices.Clone(t.PrimaryKey), slices.Clone(t.Indexes)
		for j := range t.Indexes {
			t.Indexes[j].Columns = slices.Clone(t.Indexes[j].Columns)
		}
	}
	return s
}

// ValidateSchemaChange proves that the complete after artifact is exactly the
// result of the declared compatible operations. Extra drift cannot ride along
// with an unrelated, valid operation. Authority is checked by the subscription.
func ValidateSchemaChange(before, after Schema, change SchemaChange) error {
	_, err := PlanSchemaChange(before, after, change)
	return err
}

// SchemaTransition is one validated intermediate schema barrier.
type SchemaTransition struct {
	Operation SchemaOperation
	Before    Schema
	After     Schema
}

// PlanSchemaChange produces exact intermediate states for durable target
// execution. The caller cannot attach unrelated SQL steps to an event.
func PlanSchemaChange(before, after Schema, change SchemaChange) ([]SchemaTransition, error) {
	if before.Version != 2 || after.Version != 2 || before.SourceID != after.SourceID || before.SourceKind != after.SourceKind || len(change.Operations) == 0 || len(change.Operations) > 128 {
		return nil, invalid("DDL requires version two schemas, one physical source and bounded operations")
	}
	if err := before.validate(); err != nil {
		return nil, err
	}
	if err := after.validate(); err != nil {
		return nil, err
	}
	current := cloneSchema(before)
	var steps []SchemaTransition
	for _, op := range change.Operations {
		if !qualifiedSchemaName(op.Table) {
			return nil, invalid("DDL requires a qualified table")
		}
		prior := cloneSchema(current)
		if err := applySchemaOperation(&current, after, op); err != nil {
			return nil, err
		}
		if err := current.validate(); err != nil {
			return nil, err
		}
		steps = append(steps, SchemaTransition{Operation: op, Before: prior, After: cloneSchema(current)})
	}
	actual, err := EncodeSchema(current)
	if err != nil {
		return nil, err
	}
	expected, err := EncodeSchema(after)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(actual, expected) {
		return nil, invalid("DDL intent does not account for the complete schema transition")
	}
	return steps, nil
}

func qualifiedSchemaName(name string) bool {
	parts := strings.Split(name, ".")
	return len(parts) == 2 && identity(parts[0]) && identity(parts[1])
}

func tableIndex(s Schema, name string) int {
	return slices.IndexFunc(s.Tables, func(t TableSchema) bool { return t.Name == name })
}

func columnIndex(t TableSchema, name string) int {
	return slices.IndexFunc(t.Columns, func(c ColumnSchema) bool { return c.Name == name })
}

func indexIndex(t TableSchema, name string) int {
	return slices.IndexFunc(t.Indexes, func(i IndexSchema) bool { return i.Name == name })
}

func applySchemaOperation(current *Schema, after Schema, op SchemaOperation) error {
	i := tableIndex(*current, op.Table)
	if op.Kind == "create-table" {
		j := tableIndex(after, op.Table)
		if i >= 0 || j < 0 && op.TableDefinition == nil || op.Definition != nil || op.IndexDefinition != nil || op.BeforeColumn != "" || op.NewTable != "" || op.Column != "" || op.NewColumn != "" || op.Index != "" || op.NewIndex != "" {
			return invalid("invalid create table intent")
		}
		var table TableSchema
		if op.TableDefinition != nil {
			table = *op.TableDefinition
		} else {
			table = after.Tables[j]
		}
		if table.Name != op.Table {
			return invalid("create table definition names another object")
		}
		// Indexes are separate operations, each with its own durable step.
		table.Indexes = nil
		current.Tables = append(current.Tables, cloneSchema(Schema{Tables: []TableSchema{table}}).Tables[0])
		return nil
	}
	if op.TableDefinition != nil || op.Kind != "add-column" && op.Kind != "alter-column" && op.Definition != nil || op.Kind != "add-index" && op.IndexDefinition != nil || op.Kind != "add-column" && op.BeforeColumn != "" {
		return invalid("DDL has definition fields unrelated to its operation")
	}
	if i < 0 {
		return invalid("DDL names a table absent from the prior schema")
	}
	t := &current.Tables[i]
	switch op.Kind {
	case "drop-table":
		if op.NewTable != "" || op.Column != "" || op.NewColumn != "" || op.Index != "" || op.NewIndex != "" {
			return invalid("invalid drop table intent")
		}
		current.Tables = slices.Delete(current.Tables, i, i+1)
		return nil
	case "rename-table":
		if !qualifiedSchemaName(op.NewTable) || tableIndex(*current, op.NewTable) >= 0 || op.Column != "" || op.NewColumn != "" || op.Index != "" || op.NewIndex != "" {
			return invalid("invalid or colliding table rename")
		}
		t.Name = op.NewTable
		return nil
	}
	if op.NewTable != "" {
		return invalid("unexpected table rename field")
	}
	if op.Kind == "add-index" || op.Kind == "drop-index" || op.Kind == "rename-index" {
		if !identity(op.Index) || op.Column != "" || op.NewColumn != "" {
			return invalid("invalid index change intent")
		}
		k := indexIndex(*t, op.Index)
		switch op.Kind {
		case "drop-index":
			if k < 0 || op.NewIndex != "" {
				return invalid("index to drop is absent")
			}
			t.Indexes = slices.Delete(t.Indexes, k, k+1)
		case "rename-index":
			if k < 0 || !identity(op.NewIndex) || indexIndex(*t, op.NewIndex) >= 0 {
				return invalid("invalid or colliding index rename")
			}
			t.Indexes[k].Name = op.NewIndex
		case "add-index":
			j := tableIndex(after, t.Name)
			if k >= 0 || j < 0 && op.IndexDefinition == nil || op.NewIndex != "" {
				return invalid("invalid index addition")
			}
			var index IndexSchema
			if op.IndexDefinition != nil {
				index = *op.IndexDefinition
			} else {
				k = indexIndex(after.Tables[j], op.Index)
				if k < 0 {
					return invalid("added index is absent from the after schema")
				}
				index = after.Tables[j].Indexes[k]
			}
			if index.Name != op.Index {
				return invalid("index definition names another object")
			}
			index.Columns = slices.Clone(index.Columns)
			t.Indexes = append(t.Indexes, index)
		}
		return nil
	}
	if !identity(op.Column) || op.Index != "" || op.NewIndex != "" || op.Kind != "rename-column" && op.NewColumn != "" {
		return invalid("invalid column change intent")
	}
	k := columnIndex(*t, op.Column)
	switch op.Kind {
	case "drop-column":
		if k < 0 || slices.Contains(t.PrimaryKey, op.Column) {
			return invalid("column to drop is absent or part of the replay key")
		}
		t.Columns = slices.Delete(t.Columns, k, k+1)
	case "rename-column":
		if k < 0 || !identity(op.NewColumn) || columnIndex(*t, op.NewColumn) >= 0 {
			return invalid("invalid or colliding column rename")
		}
		t.Columns[k].Name = op.NewColumn
		for n, name := range t.PrimaryKey {
			if name == op.Column {
				t.PrimaryKey[n] = op.NewColumn
			}
		}
		for n := range t.Indexes {
			for m, name := range t.Indexes[n].Columns {
				if name == op.Column {
					t.Indexes[n].Columns[m] = op.NewColumn
				}
			}
		}
	case "add-column", "alter-column":
		var col ColumnSchema
		if op.Definition != nil {
			col = *op.Definition
		} else {
			j := tableIndex(after, t.Name)
			if j < 0 {
				return invalid("changed column requires an explicit intermediate definition")
			}
			n := columnIndex(after.Tables[j], op.Column)
			if n < 0 {
				return invalid("changed column is absent from after schema")
			}
			col = after.Tables[j].Columns[n]
		}
		if col.Name != op.Column {
			return invalid("column definition names another object")
		}
		if op.Kind == "alter-column" {
			if k < 0 || !compatibleColumnChange(t.Columns[k], col) {
				return invalid("incompatible or narrowing column change")
			}
			t.Columns[k] = col
		} else {
			if k >= 0 || col.AutoIncrement || !col.Nullable && col.Default == nil || !validColumnDefault(col) {
				return invalid("added column needs a compatible scalar default or NULL")
			}
			at := len(t.Columns)
			if op.BeforeColumn != "" {
				at = columnIndex(*t, op.BeforeColumn)
				if at < 0 {
					return invalid("column position names an absent column")
				}
			} else if op.Definition == nil {
				j := tableIndex(after, t.Name)
				n := columnIndex(after.Tables[j], op.Column)
				at = 0
				for _, preceding := range after.Tables[j].Columns[:n] {
					if columnIndex(*t, preceding.Name) >= 0 {
						at++
					}
				}
			}
			t.Columns = slices.Insert(t.Columns, at, col)
		}
	default:
		return invalid("unsupported DDL operation")
	}
	return nil
}

func compatibleColumnChange(old, next ColumnSchema) bool {
	if old.Kind != next.Kind || old.AutoIncrement != next.AutoIncrement || old.Charset != next.Charset || old.Collation != next.Collation || old.Nullable && !next.Nullable || !validColumnDefault(next) {
		return false
	}
	switch old.Kind {
	case "decimal":
		if old.IntegerBits != 0 || next.IntegerBits != 0 {
			return NumericCompatible(old, next)
		}
		return next.Scale >= old.Scale && next.Precision-next.Scale >= old.Precision-old.Scale
	case "text", "binary":
		return next.Length >= old.Length
	case "datetime":
		return next.Scale >= old.Scale
	}
	return false
}

func validColumnDefault(c ColumnSchema) bool {
	if c.Default == nil {
		return true
	}
	switch c.Kind {
	case "decimal":
		return validNumericValue(*c.Default, c)
	case "text":
		return utf8.ValidString(*c.Default) && int64(utf8.RuneCountInString(*c.Default)) <= c.Length
	}
	// Binary and datetime defaults need an explicit canonical adapter.
	return false
}

// EvolveSchema interprets explicit source definitions in their original order.
// Unlike PlanSchemaChange, it never fills definitions from a later catalog.
func EvolveSchema(before Schema, operations []SchemaOperation) (Schema, error) {
	if before.Version != 2 || len(operations) == 0 || len(operations) > 128 {
		return Schema{}, invalid("source DDL requires version two and bounded explicit operations")
	}
	if err := before.validate(); err != nil {
		return Schema{}, err
	}
	current := cloneSchema(before)
	noCatalog := before
	noCatalog.Tables = nil
	for _, op := range operations {
		if !qualifiedSchemaName(op.Table) {
			return Schema{}, invalid("source DDL requires a qualified table")
		}
		if err := applySchemaOperation(&current, noCatalog, op); err != nil {
			return Schema{}, err
		}
		if err := current.validate(); err != nil {
			return Schema{}, err
		}
	}
	return current, nil
}
