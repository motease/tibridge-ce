// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package ir

// ChangeKind is the kind of a schema change.
type ChangeKind int

const (
	// CreateSchema creates Schema.
	CreateSchema ChangeKind = iota + 1
	// DropSchema drops Schema with everything in it.
	DropSchema
	// CreateTable creates Schema.Table with Columns and Indexes.
	CreateTable
	// DropTable drops Schema.Table.
	DropTable
	// TruncateTable deletes every row of Schema.Table.
	TruncateTable
	// RenameTable renames Schema.Table to NewSchema.NewTable.
	RenameTable
	// AddColumn adds Columns[0], filling existing rows with Default.
	AddColumn
	// DropColumn drops Column.
	DropColumn
	// AlterColumnType changes the type of Columns[0].
	AlterColumnType
	// SetNullable lets Column hold NULL.
	SetNullable
	// RenameColumn renames Column to NewColumn.
	RenameColumn
	// AddIndex creates Indexes[0].
	AddIndex
	// DropIndex drops the index or key named Index.
	DropIndex
	// RenameIndex renames the index Index to NewIndex.
	RenameIndex
)

// Index is an index of a table.
type Index struct {
	Name    string
	Columns []string
	Unique  bool
	Primary bool
	// NullableColumns are the columns of Columns that hold NULL; a unique
	// index lets any number of rows have NULL in them.
	NullableColumns []string
}

// SchemaChange is one database-neutral schema change. A target dialect
// spells it in its own DDL.
type SchemaChange struct {
	Kind      ChangeKind
	Schema    string
	Table     string
	NewSchema string
	NewTable  string
	Columns   []Column
	Indexes   []Index
	Column    string
	NewColumn string
	Index     string
	NewIndex  string
	// Constraint tells that DropIndex drops the constraint named Index,
	// such as a primary key, rather than a plain index.
	Constraint bool
	// TypeName is the type of Column in the target, for SetNullable.
	TypeName string
	// Default is the text of the value existing rows take for AddColumn;
	// nil leaves them NULL.
	Default *string
}
