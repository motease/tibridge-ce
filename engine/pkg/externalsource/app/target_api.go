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

package app

import (
	"context"
	"database/sql"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/ir"
)

// TargetSQL spells the statements an extension, such as a View applier, runs
// on the target for its own bookkeeping and reads. For a MySQL compatible
// target the spellings are the ones the extensions always used.
type TargetSQL interface {
	// MySQL reports a MySQL compatible target.
	MySQL() bool
	QuoteName(name string) string
	Quote(schema, table string) string
	// Rebind turns the ? parameters of a query into the target's.
	Rebind(query string) string
	CreateSchema(schema string) string
	// CreateTableIfMissing creates a table from its definition, the text
	// after its name, unless it exists.
	CreateTableIfMissing(table, definition string) string
	// FirstRows limits a SELECT query to its first n rows.
	FirstRows(query string, n int) string
	// Name names the target database in messages.
	Name() string
}

type targetAPI struct {
	t targetSQL
	o *Options
}

// TargetSQL returns the spellings of the target of the sink URI.
func (o *Options) TargetSQL() TargetSQL {
	return targetAPI{t: o.target(), o: o}
}

func (a targetAPI) MySQL() bool { return a.t.mysql() }

// QuoteName quotes a name as the target reads it unquoted: an extension
// names tables and columns as their sources do, in lower case, and Oracle
// keeps unquoted names in upper case, as the tables it creates there.
func (a targetAPI) QuoteName(name string) string {
	if t, ok := a.t.(sqlTarget); ok {
		return t.dialect.QuoteIdent(a.fold(name))
	}
	return common.QuoteName(name)
}

func (a targetAPI) Quote(schema, table string) string {
	return a.t.quote(a.fold(schema), a.fold(table))
}

func (a targetAPI) fold(name string) string {
	if t, ok := a.t.(sqlTarget); ok && t.kind == targetOracle {
		return t.dialect.FoldName(name)
	}
	return name
}
func (a targetAPI) Rebind(query string) string        { return a.t.rebind(query) }
func (a targetAPI) CreateSchema(schema string) string { return a.t.createSchema(schema) }
func (a targetAPI) CreateTableIfMissing(table, definition string) string {
	return a.t.createTableIfMissing(table, definition)
}
func (a targetAPI) Name() string { return a.o.targetName() }

func (a targetAPI) FirstRows(query string, n int) string {
	if t, ok := a.t.(sqlTarget); ok {
		switch t.kind {
		case targetTSQL:
			return "SELECT TOP (" + strconv.Itoa(n) + ")" + strings.TrimPrefix(query, "SELECT")
		case targetOracle:
			return "SELECT * FROM (" + query + ") WHERE ROWNUM <= " + strconv.Itoa(n)
		}
	}
	return query + " LIMIT " + strconv.Itoa(n)
}

// TargetPrimaryKey returns the lower-case columns of the primary key of a
// target table that is not MySQL compatible, from its catalog, and which
// of them are numbers.
func TargetPrimaryKey(ctx context.Context, o *Options, db *sql.DB, schema, table string) ([]string, []bool, error) {
	t, ok := o.target().(sqlTarget)
	if !ok {
		return nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("MySQL targets read INFORMATION_SCHEMA")
	}
	tbl, err := t.dialect.LoadTable(ctx, db, schema, table)
	if err != nil {
		return nil, nil, err
	}
	if tbl == nil {
		return nil, nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(schema+"."+table, viewTargetMissing)
	}
	for _, idx := range tbl.Indexes {
		if !idx.Primary {
			continue
		}
		keys := make([]string, len(idx.Columns))
		numeric := make([]bool, len(idx.Columns))
		for i, c := range idx.Columns {
			keys[i] = strings.ToLower(tbl.Columns[c].Name)
			switch tbl.Columns[c].Type.Kind {
			case ir.KindInt, ir.KindDecimal, ir.KindFloat32, ir.KindFloat64:
				numeric[i] = true
			}
		}
		return keys, numeric, nil
	}
	return nil, nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(schema+"."+table, viewTargetWithoutKey)
}

// The reasons a View target table without a primary key is refused. A task
// creates its missing target tables only when it starts without a
// checkpoint: one dropped or renamed later lost the rows it had, and
// created again empty, it would stay without them.
const (
	viewTargetMissing = "the target table does not exist: target tables are created only when a task starts " +
		"without a checkpoint, and one dropped or renamed since then lost its rows; resynchronize the task " +
		"to copy the View again, or restore the table"
	viewTargetWithoutKey = "a View target table needs a primary key equal to the View key, and this one has none, " +
		"as a table created by hand or by another tool has; drop it and resynchronize the task, or give it that " +
		"primary key"
)

// ViewTargetWithoutKey is the error of a MySQL compatible View target
// table whose primary key was not found: it may not exist
// (viewTargetMissing) or have none (viewTargetWithoutKey).
func ViewTargetWithoutKey(ctx context.Context, db *sql.DB, schema, table string) error {
	var tables int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`,
		schema, table).Scan(&tables); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if tables == 0 {
		return errors.ErrExternalSourceTargetTable.GenWithStackByArgs(schema+"."+table, viewTargetMissing)
	}
	return errors.ErrExternalSourceTargetTable.GenWithStackByArgs(schema+"."+table, viewTargetWithoutKey)
}
