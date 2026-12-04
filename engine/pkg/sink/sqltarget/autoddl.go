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

package sqltarget

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"go.uber.org/zap"
)

// autoDDL makes the target follow upstream DDLs. It does not translate the
// DDL text: it compares the upstream table after the DDL with the target
// catalog and changes the target until it holds the rows of the new table.
// The DDL text only tells intent the shapes cannot: which column or index
// was renamed or dropped. Every step reads the target first, so following
// a DDL again after a crash changes nothing.
//
// Names the sink creates are lower case, as PostgreSQL folds unquoted
// names; existing target objects keep their names.
type autoDDL struct {
	db             *sql.DB
	dialect        Dialect
	forceReplicate bool

	// mu serializes changes, between the DDL path and writers that meet a
	// table the target lacks.
	mu sync.Mutex
}

// follow changes the target for one DDL and returns the statements it ran.
func (a *autoDDL) follow(ctx context.Context, event *commonEvent.DDLEvent) ([]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var changes []ir.SchemaChange
	for _, e := range event.GetEvents() {
		c, err := a.plan(ctx, e)
		if err != nil {
			return nil, err
		}
		changes = append(changes, c...)
	}
	return a.apply(ctx, changes)
}

// followTable creates or completes the target table of ti, for rows of a
// table no DDL announced, such as one that existed when the changefeed
// started.
func (a *autoDDL) followTable(ctx context.Context, ti *common.TableInfo) ([]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	changes, err := a.planTable(ctx, ti, ddlIntent{})
	if err != nil {
		return nil, err
	}
	return a.apply(ctx, changes)
}

func (a *autoDDL) apply(ctx context.Context, changes []ir.SchemaChange) ([]string, error) {
	var stmts []string
	for _, c := range changes {
		stmts = append(stmts, a.dialect.SchemaChangeSQL(c)...)
	}
	if len(stmts) == 0 {
		return nil, nil
	}
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "follow DDL: begin")
	}
	for _, s := range stmts {
		if _, err := tx.ExecContext(ctx, s); err != nil {
			_ = tx.Rollback()
			return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "follow DDL: "+s)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "follow DDL: commit")
	}
	return stmts, nil
}

// lower is the form of a name in which names are compared.
func lower(name string) string {
	return strings.ToLower(name)
}

// fold is the form of a name the sink creates an object under: the one the
// target folds unquoted names to.
func (a *autoDDL) fold(name string) string {
	return a.dialect.FoldName(name)
}

// plan returns the changes one DDL needs on the target now.
func (a *autoDDL) plan(ctx context.Context, e *commonEvent.DDLEvent) ([]ir.SchemaChange, error) {
	schema, table := e.GetTargetSchemaName(), e.GetTargetTableName()
	switch classifyDDL(e.GetDDLType()) {
	case checkNone, checkAck:
		return nil, nil
	case checkSchemaCreated:
		name, err := a.dialect.LoadSchema(ctx, a.db, schema)
		if err != nil || name != "" {
			return nil, err
		}
		return []ir.SchemaChange{{Kind: ir.CreateSchema, Schema: a.fold(schema)}}, nil
	case checkSchemaDropped:
		name, err := a.dialect.LoadSchema(ctx, a.db, schema)
		if err != nil || name == "" {
			return nil, err
		}
		return []ir.SchemaChange{{Kind: ir.DropSchema, Schema: name}}, nil
	case checkDropped:
		t, err := a.dialect.LoadTable(ctx, a.db, schema, table)
		if err != nil || t == nil {
			return nil, err
		}
		return []ir.SchemaChange{{Kind: ir.DropTable, Schema: t.Schema, Table: t.Name}}, nil
	case checkRenamed:
		var changes []ir.SchemaChange
		oldSchema, oldTable := e.GetTargetExtraSchemaName(), e.GetTargetExtraTableName()
		if oldTable != "" {
			old, err := a.dialect.LoadTable(ctx, a.db, oldSchema, oldTable)
			if err != nil {
				return nil, err
			}
			cur, err := a.dialect.LoadTable(ctx, a.db, schema, table)
			if err != nil {
				return nil, err
			}
			if old != nil && cur == nil {
				newSchema, err := a.dialect.LoadSchema(ctx, a.db, schema)
				if err != nil {
					return nil, err
				}
				if newSchema == "" {
					newSchema = a.fold(schema)
					changes = append(changes, ir.SchemaChange{Kind: ir.CreateSchema, Schema: newSchema})
				}
				changes = append(changes, ir.SchemaChange{Kind: ir.RenameTable, Schema: old.Schema, Table: old.Name,
					NewSchema: newSchema, NewTable: a.fold(table)})
				// The rest is planned against the table as renamed.
				return append(changes, a.renamedTableChanges(old, newSchema, a.fold(table), e)...), nil
			}
		}
		more, err := a.planTable(ctx, e.TableInfo, parseIntent(e.GetDDLQuery()))
		return append(changes, more...), err
	case checkTruncated:
		changes, err := a.planTable(ctx, e.TableInfo, ddlIntent{})
		if err != nil {
			return nil, err
		}
		t, err := a.dialect.LoadTable(ctx, a.db, schema, table)
		if err != nil {
			return nil, err
		}
		tSchema, tName := a.fold(schema), a.fold(table)
		if t != nil {
			tSchema, tName = t.Schema, t.Name
		}
		return append(changes, ir.SchemaChange{Kind: ir.TruncateTable, Schema: tSchema, Table: tName}), nil
	default:
		return a.planTable(ctx, e.TableInfo, parseIntent(e.GetDDLQuery()))
	}
}

// renamedTableChanges plans the shape of a table renamed in the same
// transaction, before the catalog shows the new name.
func (a *autoDDL) renamedTableChanges(old *TargetTable, schema, table string, e *commonEvent.DDLEvent) []ir.SchemaChange {
	moved := *old
	moved.Schema, moved.Name = schema, table
	return a.alterTable(&moved, e.TableInfo, parseIntent(e.GetDDLQuery()))
}

// planTable returns the changes that make the target table of ti hold its
// rows: it creates a missing table, and alters an existing one.
func (a *autoDDL) planTable(ctx context.Context, ti *common.TableInfo, intent ddlIntent) ([]ir.SchemaChange, error) {
	if ti == nil || ti.IsView() || ti.IsSequence() || !ti.IsEligible(a.forceReplicate) {
		return nil, nil
	}
	schema, table := ti.GetTargetSchemaName(), ti.GetTargetTableName()
	t, err := a.dialect.LoadTable(ctx, a.db, schema, table)
	if err != nil {
		return nil, err
	}
	if t != nil {
		return a.alterTable(t, ti, intent), nil
	}
	var changes []ir.SchemaChange
	schemaName, err := a.dialect.LoadSchema(ctx, a.db, schema)
	if err != nil {
		return nil, err
	}
	if schemaName == "" {
		schemaName = a.fold(schema)
		changes = append(changes, ir.SchemaChange{Kind: ir.CreateSchema, Schema: schemaName})
	}
	src, _ := ir.FromTiDBTable(schema, table, ti.GetColumns(), ti.GetOrderedHandleKeyColumnIDs())
	cols := make([]ir.Column, len(src.Columns))
	for i, c := range src.Columns {
		c.Name = a.fold(c.Name)
		cols[i] = c
	}
	name := a.fold(table)
	indexes := a.upstreamIndexes(ti, name)
	for i := range indexes {
		for j, c := range indexes[i].Columns {
			indexes[i].Columns[j] = a.fold(c)
		}
		for j, c := range indexes[i].NullableColumns {
			indexes[i].NullableColumns[j] = a.fold(c)
		}
	}
	return append(changes, ir.SchemaChange{Kind: ir.CreateTable, Schema: schemaName, Table: name,
		Columns: cols, Indexes: indexes}), nil
}

// alterTable returns the changes that make the existing target table t
// hold the rows of ti.
func (a *autoDDL) alterTable(t *TargetTable, ti *common.TableInfo, intent ddlIntent) []ir.SchemaChange {
	if ti == nil || ti.IsView() || ti.IsSequence() || !ti.IsEligible(a.forceReplicate) {
		return nil
	}
	var changes []ir.SchemaChange
	add := func(c ir.SchemaChange) {
		c.Schema, c.Table = t.Schema, t.Name
		changes = append(changes, c)
	}
	// cols maps the lower-case name of every target column to its column,
	// as the planned changes leave it.
	cols := make(map[string]TargetColumn, len(t.Columns))
	for _, c := range t.Columns {
		cols[lower(c.Name)] = c
	}
	src, _ := ir.FromTiDBTable(ti.GetTargetSchemaName(), ti.GetTargetTableName(), ti.GetColumns(),
		ti.GetOrderedHandleKeyColumnIDs())
	upstream := make(map[string]bool, len(src.Columns))
	for _, c := range src.Columns {
		upstream[lower(c.Name)] = true
	}

	dropped := make(map[string]bool)
	drop := func(idx TargetIndex) {
		if dropped[idx.Name] {
			return
		}
		dropped[idx.Name] = true
		if idx.Constraint != "" {
			add(ir.SchemaChange{Kind: ir.DropIndex, Index: idx.Constraint, Constraint: true})
		} else {
			add(ir.SchemaChange{Kind: ir.DropIndex, Index: idx.Name})
		}
	}
	for _, r := range intent.renamedColumns {
		old, ok := cols[lower(r[0])]
		if _, taken := cols[lower(r[1])]; !ok || taken {
			continue
		}
		add(ir.SchemaChange{Kind: ir.RenameColumn, Column: old.Name, NewColumn: a.fold(r[1])})
		delete(cols, lower(r[0]))
		old.Name = a.fold(r[1])
		cols[lower(r[1])] = old
	}
	for _, name := range intent.droppedColumns {
		c, ok := cols[lower(name)]
		if !ok || upstream[lower(name)] {
			continue
		}
		add(ir.SchemaChange{Kind: ir.DropColumn, Column: c.Name})
		delete(cols, lower(name))
	}
	for _, c := range src.Columns {
		dst, ok := cols[lower(c.Name)]
		if !ok {
			col := c
			col.Name = a.fold(c.Name)
			change := ir.SchemaChange{Kind: ir.AddColumn, Columns: []ir.Column{col}}
			if info, ok := ti.GetColumnInfoByName(c.Name); ok {
				change.Default = originDefault(info)
				if change.Default == nil && !col.Nullable {
					// TiDB fills the rows a NOT NULL column without a
					// default is added to with the zero value; leave
					// the target column nullable rather than guess it.
					col.Nullable = true
					change.Columns[0] = col
				}
			}
			add(change)
			cols[lower(col.Name)] = TargetColumn{Name: col.Name, Type: col.Type, Nullable: col.Nullable}
			continue
		}
		if dst.Generated {
			continue
		}
		if ok, _ := ir.Assignable(c.Type, dst.Type); !ok {
			if !a.dialect.AlterTypeKeepsIndexes() {
				// The indexes come back with the upstream indexes below.
				for _, idx := range t.Indexes {
					for _, ic := range idx.Columns {
						if strings.EqualFold(t.Columns[ic].Name, dst.Name) {
							drop(idx)
						}
					}
				}
			}
			col := c
			col.Name = dst.Name
			add(ir.SchemaChange{Kind: ir.AlterColumnType, Columns: []ir.Column{col}})
		}
		if c.Nullable && !dst.Nullable {
			add(ir.SchemaChange{Kind: ir.SetNullable, Column: dst.Name, TypeName: dst.TypeName})
		}
	}
	for name, c := range cols {
		if !upstream[name] && !c.Nullable && !c.HasDefault && !c.Generated && !c.Identity {
			add(ir.SchemaChange{Kind: ir.SetNullable, Column: c.Name, TypeName: c.TypeName})
		}
	}

	// Indexes. Target indexes the sink created are named <table>_<index>.
	byName := make(map[string]TargetIndex, len(t.Indexes))
	for _, idx := range t.Indexes {
		byName[lower(idx.Name)] = idx
	}
	for _, r := range intent.renamedIndexes {
		from, to := lower(a.indexName(t.Name, r[0])), lower(a.indexName(t.Name, r[1]))
		if idx, ok := byName[from]; ok {
			if _, taken := byName[to]; !taken {
				add(ir.SchemaChange{Kind: ir.RenameIndex, Index: idx.Name, NewIndex: a.indexName(t.Name, r[1])})
				byName[to] = idx
				delete(byName, from)
			}
		}
	}
	for _, name := range intent.droppedIndexes {
		if idx, ok := byName[lower(a.indexName(t.Name, name))]; ok {
			drop(idx)
		}
	}
	colName := func(n string) string {
		if c, ok := cols[lower(n)]; ok {
			return c.Name
		}
		return a.fold(n)
	}
	present := func(want ir.Index) bool {
		for _, idx := range t.Indexes {
			if dropped[idx.Name] || len(idx.Columns) != len(want.Columns) || idx.Unique != (want.Unique || want.Primary) {
				continue
			}
			names := make([]string, len(idx.Columns))
			for i, c := range idx.Columns {
				names[i] = lower(t.Columns[c].Name)
			}
			if sameNames(names, want.Columns) {
				return true
			}
		}
		return false
	}
	wantPK := false
	for _, want := range a.upstreamIndexes(ti, t.Name) {
		wantPK = wantPK || want.Primary
		for i, c := range want.Columns {
			want.Columns[i] = lower(c)
		}
		if present(want) {
			continue
		}
		if want.Primary {
			for _, idx := range t.Indexes {
				if idx.Primary {
					drop(idx)
				}
			}
		}
		for i, c := range want.Columns {
			want.Columns[i] = colName(c)
		}
		for i, c := range want.NullableColumns {
			want.NullableColumns[i] = colName(c)
		}
		add(ir.SchemaChange{Kind: ir.AddIndex, Indexes: []ir.Index{want}})
	}
	if intent.droppedPrimaryKey && !wantPK {
		for _, idx := range t.Indexes {
			if idx.Primary {
				drop(idx)
			}
		}
	}
	return changes
}

// upstreamIndexes returns the indexes of ti the target should have: the
// primary key and every index on plain columns, a prefix index on the whole
// column.
func (a *autoDDL) upstreamIndexes(ti *common.TableInfo, table string) []ir.Index {
	var out []ir.Index
	if pk := ti.GetPrimaryKeyColumnNames(); len(pk) > 0 {
		out = append(out, ir.Index{Name: "primary", Columns: append([]string(nil), pk...), Unique: true, Primary: true})
	}
	for _, idx := range ti.GetIndices() {
		if idx.Primary || idx.State != model.StatePublic {
			continue
		}
		cols := make([]string, 0, len(idx.Columns))
		var nullable []string
		for _, ic := range idx.Columns {
			col, ok := ti.GetColumnInfoByName(ic.Name.O)
			if !ok || col.Hidden {
				cols = nil
				break
			}
			cols = append(cols, col.Name.O)
			if !mysql.HasNotNullFlag(col.GetFlag()) {
				nullable = append(nullable, col.Name.O)
			}
		}
		if len(cols) == 0 {
			continue
		}
		out = append(out, ir.Index{Name: a.indexName(table, idx.Name.O), Columns: cols, Unique: idx.Unique,
			NullableColumns: nullable})
	}
	return out
}

// indexName is the target name of an upstream index: index names are
// per schema in PostgreSQL, per table upstream.
func (a *autoDDL) indexName(table, index string) string {
	name := a.fold(table + "_" + index)
	if n := a.dialect.MaxIdentLen(); len(name) > n {
		name = name[:n]
	}
	return name
}

func sameNames(a, b []string) bool {
	x := append([]string(nil), a...)
	y := append([]string(nil), b...)
	sort.Strings(x)
	sort.Strings(y)
	return strings.Join(x, "\x00") == strings.Join(y, "\x00")
}

// originDefault returns the value the rows existing before an ADD COLUMN
// take, as text.
func originDefault(col *model.ColumnInfo) *string {
	v := col.GetOriginDefaultValue()
	if v == nil {
		return nil
	}
	s := fmt.Sprint(v)
	if col.GetType() == mysql.TypeBit {
		// The default of a BIT column is its bytes.
		var n uint64
		for _, b := range []byte(s) {
			n = n<<8 | uint64(b)
		}
		s = fmt.Sprint(n)
	}
	return &s
}

// ddlIntent is what the DDL text tells beyond the new table shape.
type ddlIntent struct {
	renamedColumns    [][2]string
	droppedColumns    []string
	renamedIndexes    [][2]string
	droppedIndexes    []string
	droppedPrimaryKey bool
}

func parseIntent(query string) ddlIntent {
	var intent ddlIntent
	stmt, err := parser.New().ParseOneStmt(query, "", "")
	if err != nil {
		log.Warn("SQL target cannot parse a DDL; following it by the table shape only",
			zap.String("query", query), zap.Error(err))
		return intent
	}
	switch s := stmt.(type) {
	case *ast.AlterTableStmt:
		for _, spec := range s.Specs {
			switch spec.Tp {
			case ast.AlterTableRenameColumn:
				intent.renamedColumns = append(intent.renamedColumns,
					[2]string{spec.OldColumnName.Name.O, spec.NewColumnName.Name.O})
			case ast.AlterTableChangeColumn:
				if spec.OldColumnName != nil && len(spec.NewColumns) > 0 &&
					!strings.EqualFold(spec.OldColumnName.Name.O, spec.NewColumns[0].Name.Name.O) {
					intent.renamedColumns = append(intent.renamedColumns,
						[2]string{spec.OldColumnName.Name.O, spec.NewColumns[0].Name.Name.O})
				}
			case ast.AlterTableDropColumn:
				intent.droppedColumns = append(intent.droppedColumns, spec.OldColumnName.Name.O)
			case ast.AlterTableDropIndex:
				intent.droppedIndexes = append(intent.droppedIndexes, spec.Name)
			case ast.AlterTableDropPrimaryKey:
				intent.droppedPrimaryKey = true
			case ast.AlterTableRenameIndex:
				intent.renamedIndexes = append(intent.renamedIndexes, [2]string{spec.FromKey.O, spec.ToKey.O})
			}
		}
	case *ast.DropIndexStmt:
		intent.droppedIndexes = append(intent.droppedIndexes, s.IndexName)
	}
	return intent
}

// CreateTable creates or completes the target table of ti, as the sink does
// when rows of a table no DDL announced arrive, and returns the statements
// it ran. External source appliers use it to create their target tables.
func CreateTable(ctx context.Context, d Dialect, db *sql.DB, ti *common.TableInfo) ([]string, error) {
	return (&autoDDL{db: db, dialect: d, forceReplicate: true}).followTable(ctx, ti)
}

// CreateTableFromIR creates the target table of a neutral table, schema
// included, unless it exists, and returns the statements it ran. Its names
// are used as they are; HandleKey becomes the primary key.
func CreateTableFromIR(ctx context.Context, d Dialect, db *sql.DB, t ir.Table) ([]string, error) {
	a := &autoDDL{db: db, dialect: d}
	a.mu.Lock()
	defer a.mu.Unlock()
	existing, err := d.LoadTable(ctx, db, t.Schema, t.Name)
	if err != nil || existing != nil {
		return nil, err
	}
	var changes []ir.SchemaChange
	schema, err := d.LoadSchema(ctx, db, t.Schema)
	if err != nil {
		return nil, err
	}
	if schema == "" {
		schema = t.Schema
		changes = append(changes, ir.SchemaChange{Kind: ir.CreateSchema, Schema: schema})
	}
	create := ir.SchemaChange{Kind: ir.CreateTable, Schema: schema, Table: t.Name, Columns: t.Columns}
	if len(t.HandleKey) > 0 {
		pk := ir.Index{Name: "primary", Primary: true, Unique: true}
		for _, k := range t.HandleKey {
			pk.Columns = append(pk.Columns, t.Columns[k].Name)
		}
		create.Indexes = []ir.Index{pk}
	}
	return a.apply(ctx, append(changes, create))
}

func (a *autoDDL) initialIndexNames(t *TargetTable, indexes []ir.Index) []string {
	names := make([]string, len(indexes))
	counts := make(map[string]int, len(indexes))
	for i, idx := range indexes {
		names[i] = a.indexName(t.Name, idx.Name)
		counts[names[i]]++
	}
	for i, idx := range indexes {
		full := a.fold(t.Name + "_" + idx.Name)
		legacy := names[i]
		if full == legacy || a.dialect.Name() != "Oracle" {
			continue
		}
		bounded := a.fold(initialddl.BoundedIndexName(full, a.dialect.MaxIdentLen()))
		if slices.ContainsFunc(t.Indexes, func(index TargetIndex) bool { return index.Name == bounded }) {
			names[i] = bounded
			continue
		}
		// Preserve an existing truncated name, including its usual conflict
		// check. If several source names shared it, only its owner may reuse it.
		idx.Name = legacy
		match, err := initialIndexMatches(t, idx)
		if match || err != nil && counts[legacy] == 1 {
			continue
		}
		names[i] = bounded
	}
	return names
}

// PrepareInitialIndexes completes multi-statement table creation after an
// interrupted DDL. Read the catalog again after execution: dialects may
// accept IF NOT EXISTS even when the name belongs to a different object.
func PrepareInitialIndexes(ctx context.Context, d Dialect, db *sql.DB, t *TargetTable, indexes []ir.Index) error {
	a := autoDDL{dialect: d, db: db}
	used := make(map[string]bool, len(indexes))
	names := a.initialIndexNames(t, indexes)
	for _, name := range names {
		if used[name] {
			return fmt.Errorf("mapped index names collide on %s", name)
		}
		used[name] = true
	}
	for i, idx := range indexes {
		idx.Name = names[i]

		ok, err := initialIndexMatches(t, idx)
		if err != nil {
			return err
		}
		if ok {
			continue
		}
		_, err = a.apply(ctx, []ir.SchemaChange{{Kind: ir.AddIndex, Schema: t.Schema, Table: t.Name, Indexes: []ir.Index{idx}}})
		if err != nil {
			return err
		}
		current, err := d.LoadTable(ctx, db, t.Schema, t.Name)
		if err != nil {
			return err
		}
		if current == nil {
			return fmt.Errorf("target %s disappeared during index preparation", t.Name)
		}
		t = current
		ok, err = initialIndexMatches(t, idx)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("target index %s missing after CREATE", idx.Name)
		}
	}
	return nil
}

func initialIndexMatches(table *TargetTable, idx ir.Index) (bool, error) {
	for _, current := range table.Indexes {
		if !strings.EqualFold(current.Name, idx.Name) {
			continue
		}
		if !current.Disabled && current.Unique == idx.Unique && len(current.Columns) == len(idx.Columns) {
			same := true
			for i, k := range current.Columns {
				same = same && strings.EqualFold(table.Columns[k].Name, idx.Columns[i])
			}
			if same {
				return true, nil
			}
		}
		return false, fmt.Errorf("target index %s exists with a different definition", idx.Name)
	}
	return false, nil
}
