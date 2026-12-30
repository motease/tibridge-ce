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

package externalsource

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"sync"

	dmysql "github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sqlname"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/meta/metabuild"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	_ "github.com/pingcap/tidb/pkg/planner/core"        // initializes expression evaluation for target column defaults
	_ "github.com/pingcap/tidb/pkg/types/parser_driver" // required to parse literals in CREATE TABLE
)

// TargetTable is the resolved target table used to build DMLEvents.
type TargetTable struct {
	Info *common.TableInfo
	// DispatcherID is stable per target table. The MySQL sink conflict
	// detector scopes row keys by dispatcher, so all changes of one table
	// must share it.
	DispatcherID common.DispatcherID
	// Target is the table in the catalog of a target that is not MySQL
	// compatible, which Info carries; nil for a MySQL compatible target.
	Target     *sqltarget.TargetTable
	Identities RowKeyIdentityStore
	// UTCText marks portable timestamp columns whose carrier includes +00:00.
	UTCText map[string]bool
	// offsets maps normalized column name -> offset in Info.GetColumns().
	offsets map[string]int
	// idOffsets maps column ID -> offset in Info.GetColumns().
	idOffsets       map[int64]int
	db              *sql.DB
	exchangeMu      sync.Mutex
	exchangeChecked map[string]bool
}

// ColumnOffset returns the chunk offset of a normalized column name.
func (t *TargetTable) ColumnOffset(normalizedName string) (int, bool) {
	off, ok := t.offsets[normalizedName]
	return off, ok
}

// StoresText checks the target catalog when present. A text carrier can
// represent a native target type such as an interval, which is not text.
func (t *TargetTable) StoresText(normalizedName string) bool {
	if t.Target != nil {
		for _, col := range t.Target.Columns {
			if !col.Generated && normalizeIdent(col.Name) == normalizedName {
				return col.Type.Kind == ir.KindString
			}
		}
		return false
	}
	off, ok := t.ColumnOffset(normalizedName)
	return ok && TextColumn(t.Info.GetColumns()[off])
}

// NewTargetTable wraps a TiDB table definition. The table must have a primary
// key or a NOT NULL unique key, because deletes and updates are applied by
// handle key and replayed idempotently.
func NewTargetTable(schema string, info *model.TableInfo) (*TargetTable, error) {
	wrapped := common.WrapTableInfo(schema, info)
	if len(wrapped.GetOrderedHandleKeyColumnIDs()) == 0 {
		return nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(schema+"."+info.Name.O,
			"no primary key or NOT NULL unique key; idempotent replay requires one")
	}
	offsets := make(map[string]int, len(wrapped.GetColumns()))
	idOffsets := make(map[int64]int, len(wrapped.GetColumns()))
	for i, col := range wrapped.GetColumns() {
		// External source mappings address columns by normalized name. Never
		// let a later quoted column silently replace an earlier row offset.
		name := normalizeIdent(col.Name.O)
		if prev, exists := offsets[name]; exists {
			return nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(schema+"."+info.Name.O,
				fmt.Sprintf("ambiguous target columns %q and %q after name normalization", wrapped.GetColumns()[prev].Name.O, col.Name.O))
		}
		offsets[name] = i
		idOffsets[col.ID] = i
	}
	return &TargetTable{
		Info:         wrapped,
		DispatcherID: common.NewDispatcherID(),
		offsets:      offsets,
		idOffsets:    idOffsets,
	}, nil
}

// TableInfoFromCreateSQL builds a TiDB table definition from a CREATE TABLE
// statement (the output of SHOW CREATE TABLE).
func TableInfoFromCreateSQL(createSQL string, tableID int64) (*model.TableInfo, error) {
	return TableInfoFromCreateSQLMode(createSQL, tableID, 0)
}

// TableInfoFromCreateSQLMode parses quoted identifiers and literals under
// the session mode of the connection that supplied SHOW CREATE TABLE.
func TableInfoFromCreateSQLMode(createSQL string, tableID int64, mode mysql.SQLMode) (*model.TableInfo, error) {
	info, _, err := ParseCreateTableSQLMode(createSQL, tableID, mode)
	return info, err
}

// ParseCreateTableSQLMode also returns the parsed declaration, which retains
// index-part directions that TiDB's TableInfo does not store.
func ParseCreateTableSQLMode(createSQL string, tableID int64, mode mysql.SQLMode) (*model.TableInfo, *ast.CreateTableStmt, error) {
	p := parser.New()
	p.SetSQLMode(mode)
	// TiDB's DEFAULT grammar treats the reserved UTC_TIMESTAMP token differently
	// from an ordinary function. Quote just that token in the metadata parser.
	hasUTC := strings.Contains(strings.ToLower(createSQL), ast.UTCTimestamp)
	if hasUTC {
		createSQL = quoteUTCDefault(createSQL, mode)
	}
	stmt, err := p.ParseOneStmt(createSQL, "", "")
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceTargetTable, err, "", "parse CREATE TABLE")
	}
	create, ok := stmt.(*ast.CreateTableStmt)
	if !ok {
		return nil, nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs("", fmt.Sprintf("statement is not CREATE TABLE: %T", stmt))
	}
	var mysqlDefaults map[string]string
	if hasUTC {
		mysqlDefaults = mysqlUTCDefaults(create)
	}
	if strings.Contains(strings.ToLower(createSQL), "concat") {
		if mysqlDefaults == nil {
			mysqlDefaults = make(map[string]string)
		}
		if err := mysqlLOBDefaults(create, mysqlDefaults, mode); err != nil {
			return nil, nil, err
		}
	}
	info, err := ddl.BuildTableInfoFromAST(metabuild.NewContext(), create)
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceTargetTable, err, create.Table.Name.O, "build table info")
	}
	info.ID = tableID
	for _, col := range info.Columns {
		if expr, ok := mysqlDefaults[col.Name.L]; ok {
			col.DefaultIsExpr = true
			if err := col.SetDefaultValue(expr); err != nil {
				return nil, nil, err
			}
			if err := col.SetOriginDefaultValue(expr); err != nil {
				return nil, nil, err
			}
		}
		col.State = model.StatePublic
	}
	for _, idx := range info.Indices {
		idx.State = model.StatePublic
	}
	info.State = model.StatePublic
	return info, create, nil
}

// TiDB's metadata builder rejects MySQL's CONCAT literal default. Build the
// column flags with an accepted expression, then restore the actual expression
// in the model. The SQL sent to the target is unchanged.
func mysqlLOBDefaults(create *ast.CreateTableStmt, defaults map[string]string, mode mysql.SQLMode) error {
	flags := format.RestoreStringSingleQuotes | format.RestoreKeyWordLowercase | format.RestoreNameBackQuotes
	if mode&mysql.ModeNoBackslashEscapes == 0 {
		flags |= format.RestoreStringEscapeBackslash
	}
	for _, col := range create.Cols {
		if col.Tp == nil {
			continue
		}
		switch col.Tp.GetType() {
		case mysql.TypeTinyBlob, mysql.TypeBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeJSON:
		default:
			continue
		}
		for _, opt := range col.Options {
			fn, ok := opt.Expr.(*ast.FuncCallExpr)
			if opt.Tp != ast.ColumnOptionDefaultValue || !ok || fn.Schema.O != "" || fn.FnName.L != ast.Concat || len(fn.Args) != 1 {
				continue
			}
			lit, ok := fn.Args[0].(ast.ValueExpr)
			if !ok {
				continue
			}
			if _, ok := lit.GetValue().(string); !ok {
				continue
			}
			var value strings.Builder
			if err := fn.Restore(format.NewRestoreCtx(flags, &value)); err != nil {
				return err
			}
			defaults[col.Name.Name.L] = value.String()
			fn.FnName = ast.NewCIStr(ast.UUID)
			fn.Args = nil
		}
	}
	return nil
}

func quoteUTCDefault(sql string, mode mysql.SQLMode) string {
	var b strings.Builder
	var prev, before string
	last := 0
	sqlname.WalkMySQLTokens(sql, mode, func(pos int, token string) {
		if strings.EqualFold(before, "default") && prev == "(" && strings.EqualFold(token, ast.UTCTimestamp) {
			b.WriteString(sql[last:pos])
			b.WriteString("`utc_timestamp`")
			last = pos + len(token)
		}
		before, prev = prev, token
	})
	if last == 0 {
		return sql
	}
	b.WriteString(sql[last:])
	return b.String()
}

// Build the temporal column flags using a supported clock, then attach the
// actual MySQL expression to the model for readback, resume and row capture.
func mysqlUTCDefaults(create *ast.CreateTableStmt) map[string]string {
	var defaults map[string]string
	for _, col := range create.Cols {
		if col.Tp == nil || col.Tp.GetType() != mysql.TypeDatetime && col.Tp.GetType() != mysql.TypeTimestamp {
			continue
		}
		for _, opt := range col.Options {
			fn, ok := opt.Expr.(*ast.FuncCallExpr)
			if opt.Tp != ast.ColumnOptionDefaultValue || !ok || fn.FnName.L != ast.UTCTimestamp || fn.Schema.O != "" {
				continue
			}
			var precision int64
			switch len(fn.Args) {
			case 0:
			case 1:
				lit, ok := fn.Args[0].(ast.ValueExpr)
				if !ok {
					continue
				}
				precision, ok = lit.GetValue().(int64)
				if !ok || precision < 0 || precision > 6 {
					continue
				}
			default:
				continue
			}
			if defaults == nil {
				defaults = make(map[string]string)
			}
			defaults[col.Name.Name.L] = "utc_timestamp(" + strconv.FormatInt(precision, 10) + ")"
			fn.FnName = ast.NewCIStr(ast.CurrentTimestamp)
			fn.Args = nil
			if fsp := col.Tp.GetDecimal(); fsp > 0 {
				fn.Args = []ast.ExprNode{ast.NewValueExpr(int64(fsp), "", "")}
			}
		}
	}
	return defaults
}

// CreateSQLSessionMode returns the lexical modes needed for SHOW CREATE.
func CreateSQLSessionMode(ctx context.Context, db sqltarget.Querier) (mysql.SQLMode, error) {
	var setting string
	if err := db.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(&setting); err != nil {
		return 0, err
	}
	return CreateSQLLexicalMode(setting), nil
}

// CreateSQLLexicalMode keeps the settings that affect CREATE TABLE tokens.
func CreateSQLLexicalMode(setting string) mysql.SQLMode {
	var mode mysql.SQLMode
	for _, part := range strings.Split(strings.ToUpper(setting), ",") {
		switch strings.TrimSpace(part) {
		case "ANSI", "ANSI_QUOTES":
			mode |= mysql.ModeANSIQuotes
		case "NO_BACKSLASH_ESCAPES":
			mode |= mysql.ModeNoBackslashEscapes
		}
	}
	return mode
}

// SchemaLoader discovers target table definitions from the target database
// and caches them. Target DDL is owned by the operator: after changing a
// target table, call Invalidate (the applier does so on schema drift errors
// before failing, so a restart picks up the new definition).
type SchemaLoader struct {
	db *sql.DB

	mu     sync.Mutex
	nextID int64
	tables map[string]*TargetTable
}

// NewSchemaLoader creates a loader over a target connection.
func NewSchemaLoader(db *sql.DB) *SchemaLoader {
	return &SchemaLoader{db: db, nextID: 1, tables: make(map[string]*TargetTable)}
}

// Get returns the cached or freshly loaded target table.
func (l *SchemaLoader) Get(ctx context.Context, schema, table string) (*TargetTable, error) {
	key := strings.ToLower(schema) + "." + strings.ToLower(table)
	l.mu.Lock()
	defer l.mu.Unlock()
	if t, ok := l.tables[key]; ok {
		return t, nil
	}
	conn, err := l.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	var name, createSQL string
	query := fmt.Sprintf("SHOW CREATE TABLE %s.%s", quoteIdent(schema), quoteIdent(table))
	if err := conn.QueryRowContext(ctx, query).Scan(&name, &createSQL); err != nil {
		var myErr *dmysql.MySQLError
		if errors.As(err, &myErr) && (myErr.Number == mysql.ErrNoSuchTable || myErr.Number == mysql.ErrBadDB) {
			return nil, errors.WrapError(errors.ErrExternalSourceTargetTable, err, schema+"."+table, "the target table does not exist")
		}
		// Anything else, such as a lost connection, is retried by a restart.
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	var mode mysql.SQLMode
	if strings.ContainsAny(createSQL, `\"`) {
		mode, err = CreateSQLSessionMode(ctx, conn)
		if err != nil {
			return nil, err
		}
	}
	info, err := TableInfoFromCreateSQLMode(createSQL, l.nextID, mode)
	if err != nil {
		return nil, err
	}
	target, err := NewTargetTable(schema, info)
	if err != nil {
		return nil, err
	}
	l.nextID++
	target.db = l.db
	l.tables[key] = target
	return target, nil
}

// Invalidate drops a cached table definition.
func (l *SchemaLoader) Invalidate(schema, table string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.tables, strings.ToLower(schema)+"."+strings.ToLower(table))
}

func quoteIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// TargetUniqueKeys returns the column names of the handle key and of every
// unique index of a target table.
func TargetUniqueKeys(t *TargetTable) [][]string {
	var keys [][]string
	var key []string
	for _, id := range t.Info.GetOrderedHandleKeyColumnIDs() {
		if col, ok := t.Info.GetColumnInfo(id); ok {
			key = append(key, col.Name.O)
		}
	}
	if len(key) != 0 {
		keys = append(keys, key)
	}
	for _, idx := range t.Info.GetIndices() {
		if !idx.Unique {
			continue
		}
		key = nil
		for _, c := range idx.Columns {
			key = append(key, c.Name.O)
		}
		keys = append(keys, key)
	}
	return keys
}
