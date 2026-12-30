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

// TiBridge CE contributions by TenSafe.

// Package sqltarget writes TiCDC row changes into a SQL database that is not
// MySQL compatible, such as PostgreSQL. Everything database specific is
// behind Dialect; this package owns table planning, value binding, the
// transaction writer, DDL verification and the ddl_ts recovery table.
//
// The target schema is owned by the operator: a DDL does not run on the
// target. The sink stops at every DDL until the target tables match the new
// upstream schema (or the operator acknowledges the DDL), then continues.
package sqltarget

import (
	"context"
	"database/sql"
	"net/url"

	"github.com/pingcap/ticdc/pkg/ir"
)

// Querier is a *sql.DB or a *sql.Tx.
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// TargetColumn is a column of a target table as the target catalog has it.
type TargetColumn struct {
	// Name is the name in the catalog, exactly.
	Name string
	// Type is the logical type of the column.
	Type ir.Type
	// TypeName is the native type, for messages.
	TypeName string
	// Collation, CodePage and CollationVersion describe character storage when
	// the target catalog provides it. CodePage is for non-Unicode SQL types.
	Collation        string `json:",omitempty"`
	CodePage         int    `json:",omitempty"`
	CollationVersion int    `json:",omitempty"`
	Nullable         bool
	// HasDefault tells that an insert may leave the column out.
	HasDefault bool
	// Generated marks a column the target computes.
	Generated bool
	// Identity marks a target-managed identity column.
	Identity bool
	// IdentityByDefault allows explicit PostgreSQL identity values without
	// overriding ALWAYS. Keep older snapshot shape digests unchanged.
	IdentityByDefault bool `json:"-"`
	// HexBytes marks a text column that holds binary values (Type) as
	// lowercase hex: a key of a YashanDB target, which indexes no binary
	// column.
	HexBytes bool
}

// TargetIndex is an index of a target table.
type TargetIndex struct {
	Name string
	// Columns are offsets in TargetTable.Columns; nil for an index on
	// expressions.
	Columns []int
	Unique  bool
	Primary bool
	// Disabled marks an existing index whose keys the database does not enforce.
	Disabled bool `json:",omitempty"`
	// Constraint names the constraint the index backs, if any.
	Constraint string
}

// TargetTable is a target table as the target catalog has it.
type TargetTable struct {
	// Schema and Name are the names in the catalog, exactly.
	Schema  string
	Name    string
	Columns []TargetColumn
	// UniqueKeys are the column offsets of every unique key an upsert can
	// name as its conflict target.
	UniqueKeys [][]int
	// Indexes are all indexes of the table.
	Indexes []TargetIndex
	// VerifyWrite checks that the catalog used to prepare a batch is still
	// valid and holds the required DDL locks until the write transaction ends.
	// Dialects without a transactional catalog guard leave it nil.
	VerifyWrite func(context.Context, *sql.Tx) error
}

// RowBatcher is a Dialect whose driver runs a statement of one row for many
// rows in one call, an array bind: the writer then writes the rows of a
// batch with the statement of one row and the argument of BatchArg.
type RowBatcher interface {
	// BatchArg is the argument that binds rows, the arguments of each,
	// or false when the rows go as multi-row statements.
	BatchArg(rows [][]any) (any, bool)
}

// Dialect is everything the sink needs to know about one target database.
type Dialect interface {
	// Name is the name of the database, for messages.
	Name() string
	// Open connects to the target. Query parameters TiCDC consumed are
	// already removed from uri.
	Open(ctx context.Context, uri *url.URL, cfg *Config) (*sql.DB, error)

	QuoteIdent(name string) string
	// Placeholder is the bind parameter with 1-based index i.
	Placeholder(i int) string
	// MaxParams is the most bind parameters one statement takes.
	MaxParams() int
	// MaxRows is the most rows one statement writes.
	MaxRows() int

	// LoadSchema returns the catalog name of a schema, or "" when there is
	// none; name matching follows LoadTable.
	LoadSchema(ctx context.Context, q Querier, schema string) (string, error)
	// LoadTable reads a table. It matches names exactly first and then
	// case-insensitively; it returns nil when there is no such table.
	LoadTable(ctx context.Context, q Querier, schema, table string) (*TargetTable, error)
	// IsEmpty reports whether a table has no rows.
	IsEmpty(ctx context.Context, q Querier, t *TargetTable) (bool, error)

	// Bind turns a canonical value of a source column into a driver
	// argument for a target column.
	Bind(src ir.Type, v ir.Value, dst *TargetColumn) (any, error)

	// UpsertSQL inserts rows rows of columns cols, replacing the row that
	// has the same values in the key columns.
	UpsertSQL(t *TargetTable, cols []int, key []int, rows int) string
	// DeleteSQL deletes rows rows by the values of the key columns.
	DeleteSQL(t *TargetTable, key []int, rows int) string

	// BootstrapSQL creates the bookkeeping tables, idempotently.
	BootstrapSQL() []string
	// DDLTsTable and AckTable describe the bookkeeping tables, whose
	// columns are named as in ddlts.go.
	DDLTsTable() *TargetTable
	AckTable() *TargetTable

	// IsRetryable tells whether a failed statement may succeed when the
	// transaction runs again.
	IsRetryable(err error) bool
	// IsDuplicateKey tells whether a statement failed on a unique key.
	IsDuplicateKey(err error) bool

	// FoldName is the form of a name the sink creates an object under: the
	// one the target folds unquoted names to, so that they need no quotes.
	FoldName(name string) string
	// MaxIdentLen is the longest identifier, in bytes.
	MaxIdentLen() int
	// ColumnType is the type a created column of logical type t gets: one
	// that holds every value of t.
	ColumnType(t ir.Type) string
	// SchemaIsUser tells that a schema is a database user, which outlives
	// a dropped upstream database: dropping it drops its tables.
	SchemaIsUser() bool
	// AlterTypeKeepsIndexes tells that a column's type changes with the
	// indexes on it in place; otherwise they are dropped first and created
	// again after.
	AlterTypeKeepsIndexes() bool
	// SchemaChangeSQL spells a schema change. All statements of one DDL run
	// in one transaction where the target allows it.
	SchemaChangeSQL(c ir.SchemaChange) []string
}
