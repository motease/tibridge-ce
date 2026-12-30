// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/pingcap/log"
	cdcerrors "github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/sqlserver"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"go.uber.org/zap"
)

// walkInitialStructures finishes independent objects in mapping order. A failed
// pass is terminal and must never start the snapshot with a partial schema.
func walkInitialStructures(ctx context.Context, tables []externalsource.TableRule, phase string, visit func(int, externalsource.TableRule) error) error {
	err := initialddl.Walk(ctx, len(tables), func(i int) string { return tables[i].Source }, func(i int) error {
		return visit(i, tables[i])
	}, initialddl.ProgressReporter(phase, len(tables)))
	if err != nil && ctx.Err() == nil {
		return cdcerrors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(err.Error())
	}
	return err
}

// Each source plans every mapped definition before applying any target DDL.
// A read-only preflight uses the identical plan and discards its actions.
type initialDDLPlan []func() error

func (p *initialDDLPlan) run(ctx context.Context, tables []externalsource.TableRule, checkOnly bool, plan func(int, externalsource.TableRule) error) error {
	if err := walkInitialStructures(ctx, tables, "plan", plan); err != nil || checkOnly {
		return err
	}
	if len(*p) != len(tables) {
		return fmt.Errorf("incomplete target table plan: %d actions for %d tables", len(*p), len(tables))
	}
	return walkInitialStructures(ctx, tables, "prepare", func(i int, _ externalsource.TableRule) error {
		return (*p)[i]()
	})
}

func (p *initialDDLPlan) add(apply func() error) error {
	if p == nil {
		return apply()
	}
	*p = append(*p, apply)
	return nil
}

// Resume-time source guards keep their original error classification. Only
// initial admission accumulates a terminal structure report.
func inspectStructures(ctx context.Context, rules []externalsource.TableRule, initial bool, operation string, inspect func(int, externalsource.TableRule) error) error {
	if initial {
		return walkInitialStructures(ctx, rules, operation, inspect)
	}
	for i, rule := range rules {
		if err := inspect(i, rule); err != nil {
			return err
		}
	}
	return nil
}

type initialShape struct {
	oracleIntegerDigits map[string]int
	oracleToTiDB        bool
	columns             []sqltarget.TargetColumn
	// Each entry is a complete unique constraint, in declared key order.
	unique         [][]string
	key            []string
	handles        [][]string
	tableComment   string
	nextAllocation uint64
	indexComments  map[string]string
	indexes        map[string][]string
	options        map[string]mysqlColumnOptions
}

type mysqlColumnOptions struct {
	comment, defaultValue                               string
	hasDefault, expression, decimal, identity, onUpdate bool
	unsigned                                            bool
}

func compareMySQLOptions(want, got initialShape, mssqlToTiDB bool) error {
	if want.tableComment != "" && want.tableComment != got.tableComment {
		return fmt.Errorf("table comment differs")
	}
	return compareMySQLColumnAndIndexOptions(want, got, mssqlToTiDB)
}

func compareMySQLColumnAndIndexOptions(want, got initialShape, mssqlToTiDB bool) error {
	for _, column := range want.columns {
		name := column.Name
		w := want.options[name]
		g := got.options[name]
		if w.identity != g.identity {
			return fmt.Errorf("column %s AUTO_INCREMENT differs", name)
		}
		if !w.sameDefault(g) {
			return fmt.Errorf("column %s default differs (expected %q, found %q)", name, w.defaultValue, g.defaultValue)
		}
		// Existing TiDB time columns may also refresh on local updates.
		allowTargetOnUpdate := mssqlToTiDB && w.hasDefault && !w.onUpdate &&
			(column.Type.Kind == ir.KindTimestamp || column.Type.Kind == ir.KindTimestampTZ)
		if w.onUpdate != g.onUpdate && !allowTargetOnUpdate {
			return fmt.Errorf("column %s ON UPDATE differs", name)
		}
		if w.comment != "" && w.comment != g.comment {
			return fmt.Errorf("column %s comment differs", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(want.indexes)) {
		def := want.indexes[name]
		comment := want.indexComments[name]
		if actual, exists := got.indexes[name]; exists {
			if !slices.Equal(actual, def) {
				return fmt.Errorf("index %s differs: expected %v, found %v", name, def, actual)
			}
			if comment != "" && got.indexComments[name] != comment {
				return fmt.Errorf("index %s comment differs", name)
			}
			continue
		}
		matched := false
		for alias, actual := range got.indexes {
			if slices.Equal(actual, def) && (comment == "" || got.indexComments[alias] == comment) {
				matched = true
				break
			}
		}
		if !matched {
			if comment != "" {
				return fmt.Errorf("missing index equivalent to %s: expected %v with comment %q", name, def, comment)
			}
			return fmt.Errorf("missing index equivalent to %s: expected %v", name, def)
		}
	}
	if comment := want.indexComments["primary"]; comment != "" && got.indexComments["primary"] != comment {
		return fmt.Errorf("index PRIMARY comment differs")
	}
	return nil
}

func (w mysqlColumnOptions) sameDefault(g mysqlColumnOptions) bool {
	if !w.hasDefault || !g.hasDefault {
		return w.hasDefault == g.hasDefault
	}
	if w.expression != g.expression {
		return false
	}
	if w.defaultValue == g.defaultValue {
		return true
	}
	if !w.expression {
		return w.decimal && g.decimal &&
			initialddl.ParseScalar(w.defaultValue).SameNumber(initialddl.ParseScalar(g.defaultValue))
	}
	// MySQL may keep an explicit zero swap flag or reformat a fixed UUID.
	want := initialddl.SourceFunction("MySQL", w.defaultValue)
	return want.Kind != initialddl.NativeExpression && want == initialddl.SourceFunction("MySQL", g.defaultValue)
}

func prepareMySQLAttributes(ctx context.Context, db *sql.DB, attrs *initialddl.Attributes, indexes []initialddl.Index, include func(string) bool) error {
	env, err := definitionEnvironment(ctx, db)
	if err != nil {
		return err
	}
	applyMySQLAttributes(env, attrs, indexes, include)
	return nil
}

func applyMySQLAttributes(env mysqlDefinitionEnvironment, attrs *initialddl.Attributes, indexes []initialddl.Index, include func(string) bool) {
	attrs.NoBackslashEscapes = externalsource.CreateSQLLexicalMode(env.mode)&mysql.ModeNoBackslashEscapes != 0
	attrs.MySQLDefaults = env.defaultSupport()
	attrs.IgnoreIndexDirection = attrs.MySQLDefaults == initialddl.TiDBDefaults || strings.HasPrefix(env.version, "5.")
	for name, col := range attrs.Columns {
		if !include(name) {
			continue
		}
		if g := col.Generator; g != nil {
			normalizeMySQLGenerator(attrs.Source, name, g)
		}
	}
	for i, idx := range indexes {
		indexes[i].Comment = attrs.IndexComments[idx.Name]
	}
}

// MySQL-compatible targets have a server-wide stride. Adapt a direct PG sequence
// or positive SQL Server IDENTITY, retaining the source's next usable boundary.
func normalizeMySQLGenerator(source, name string, g *initialddl.Generator) {
	if !g.SequenceDefault {
		step, err := strconv.ParseUint(g.Increment, 10, 64)
		seed, seedErr := strconv.ParseUint(g.Start, 10, 64)
		if g.Source != "IDENTITY" || err != nil || step <= 1 || seedErr != nil || seed == 0 || g.Cycle || g.Min != "" || g.Max != "" {
			return
		}
	}
	if g.Increment == "1" && !g.Cycle && g.Min == "" && g.Max == "" && !strings.HasPrefix(g.Start, "-") && g.Start != "0" {
		return
	}
	initialddl.Warn(source, fmt.Sprintf("列 %s 的 %s 转为单位步长 AUTO_INCREMENT，原步长 %s、边界和循环设置不再适用", name, g.Source, g.Increment))
	g.Increment, g.Min, g.Max, g.Cycle = "1", "", "", false
	if g.SequenceDefault {
		g.Start = "1"
		if strings.HasPrefix(g.Next, "-") || g.Next == "0" {
			g.Next = "1"
		}
	}
}

func mysqlInitialShape(ddl string, mode mysql.SQLMode, ignoreIndexDirection bool) (initialShape, error) {
	s := initialShape{handles: make([][]string, 0), options: map[string]mysqlColumnOptions{}, indexComments: map[string]string{}, indexes: map[string][]string{}}
	info, decl, err := externalsource.ParseCreateTableSQLMode(ddl, 1, mode)
	if err != nil {
		return s, err
	}
	// SHOW CREATE selects the active allocator on TiDB, including older
	// tables which share the row-ID allocator. The omitted base is 1.
	s.nextAllocation = max(uint64(info.AutoIncID), 1)
	s.tableComment = info.Comment
	for _, c := range info.Columns {
		name := c.Name.L
		if info.PKIsHandle && mysql.HasPriKeyFlag(c.GetFlag()) {
			s.key = []string{name}
			s.unique = append(s.unique, s.key)
			s.handles = append(s.handles, s.key)
		}
		if c.Hidden {
			continue
		}
		s.options[name] = mysqlColumnOptions{
			comment:      c.Comment,
			defaultValue: fmt.Sprint(c.GetDefaultValue()),
			hasDefault:   c.GetDefaultValue() != nil || c.DefaultIsExpr,
			expression:   c.DefaultIsExpr,
			decimal:      c.GetType() == mysql.TypeNewDecimal,
			unsigned:     mysql.HasUnsignedFlag(c.GetFlag()),
			identity:     mysql.HasAutoIncrementFlag(c.GetFlag()),
			onUpdate:     mysql.HasOnUpdateNowFlag(c.GetFlag()),
		}
		s.columns = append(s.columns, sqltarget.TargetColumn{Name: name, Type: ir.FromTiDB(&c.FieldType), TypeName: c.FieldType.String(), Collation: c.GetCollate(),
			Nullable: !mysql.HasNotNullFlag(c.GetFlag()), Generated: c.GeneratedExprString != "", Identity: mysql.HasAutoIncrementFlag(c.GetFlag()), HasDefault: c.GetDefaultValue() != nil || c.DefaultIsExpr})
	}
	declaredParts := make(map[string][]*ast.IndexPartSpecification)
	for _, constraint := range decl.Constraints {
		declaredParts[strings.ToLower(constraint.Name)] = constraint.Keys
	}
	for _, idx := range info.Indices {
		if idx.Comment != "" {
			s.indexComments[idx.Name.L] = idx.Comment
		}
		if !idx.Primary {
			def := []string{fmt.Sprintf("%s unique=%t invisible=%t", idx.Tp, idx.Unique, idx.Invisible)}
			parts := declaredParts[idx.Name.L]
			for i, part := range idx.Columns {
				col := info.Columns[part.Offset]
				member := fmt.Sprintf("%q", part.Name.L)
				if col.Hidden && col.IsGenerated() {
					member = "(" + col.GeneratedExprString + ")"
				}
				if part.Length > 0 {
					member += fmt.Sprintf("(%d)", part.Length)
				}
				if !ignoreIndexDirection && i < len(parts) && parts[i].Desc {
					member += " DESC"
				}
				def = append(def, member)
			}
			s.indexes[idx.Name.L] = def
		}
		if !idx.Primary && !idx.Unique {
			continue
		}
		var cols []string
		usable := true
		for _, c := range idx.Columns {
			col := info.Columns[c.Offset]
			usable = usable && !col.Hidden && !col.IsGenerated() && mysql.HasNotNullFlag(col.GetFlag()) && c.Length <= 0
			name := c.Name.L
			if c.Length > 0 {
				name = fmt.Sprintf("%s\x00%d", name, c.Length)
			}
			cols = append(cols, name)
		}
		if idx.Primary {
			s.key = cols
		}
		s.unique = append(s.unique, cols)
		if usable {
			s.handles = append(s.handles, cols)
		}
	}
	return s, nil
}

// Existing targets may have wider types, extra optional columns and ordinary
// indexes. Every target unique constraint must be justified: otherwise a
// valid source row can collide with an unrelated row on insert/upsert.
func validateInitialShape(want, got initialShape, mssqlToTiDB bool) error {
	byName := map[string]sqltarget.TargetColumn{}
	for _, c := range got.columns {
		name := strings.ToLower(c.Name)
		if prev, ok := byName[name]; ok {
			return fmt.Errorf("ambiguous target columns %s and %s", prev.Name, c.Name)
		}
		byName[name] = c
	}
	for _, c := range want.columns {
		name := strings.ToLower(c.Name)
		d, ok := byName[name]
		if !ok {
			return fmt.Errorf("missing mapped column %s", c.Name)
		}
		delete(byName, name)
		if d.Generated {
			return fmt.Errorf("mapped column %s is generated", c.Name)
		}
		if c.Nullable && !d.Nullable {
			return fmt.Errorf("column %s rejects source NULL values", c.Name)
		}
		if c.Collation != "" && d.Collation != "" && !strings.EqualFold(c.Collation, d.Collation) && got.uniqueColumn(name) {
			return fmt.Errorf("key column %s uses collation %s, expected %s", c.Name, d.Collation, c.Collation)
		}
		if c.TypeName == "" || c.TypeName != d.TypeName {
			// An Oracle NUMBER(p,0) mapped to INT / BIGINT is narrower
			// than that intermediate type. A precreated *signed* TiDB
			// DECIMAL(p,0) preserves exactly the original domain both ways.
			if p := want.oracleIntegerDigits[name]; want.oracleToTiDB && p > 0 &&
				c.Type.Kind == ir.KindInt && d.Type.Kind == ir.KindDecimal && !got.options[name].unsigned &&
				d.Type.Precision == p && d.Type.Scale == 0 {
				continue
			}
			// SQL Server commonly stores uint64 positions in DECIMAL(20,0).
			// The TiDB writer checks each actual value against the unsigned range.
			if mssqlToTiDB && c.Type.Kind == ir.KindDecimal && c.Type.Precision == 20 && c.Type.Scale == 0 &&
				d.Type.Kind == ir.KindInt && d.Type.Bits == 64 && d.Type.Unsigned {
				continue
			}
			if ok, why := ir.Assignable(c.Type, d.Type); !ok {
				if n := want.oracleIntegerDigits[name]; n >= 10 && c.Type.Kind == ir.KindInt && d.Type.Kind == ir.KindInt {
					limit := strings.Repeat("9", n)
					return fmt.Errorf("incompatible column %s: Oracle NUMBER(%d,0) allows -%s..%s, exceeding target %s. Use signed BIGINT", c.Name, n, limit, limit, d.TypeName)
				}
				return fmt.Errorf("incompatible column %s: %s", c.Name, why)
			}
		}
	}
	for _, d := range byName {
		if !d.Nullable && !d.Generated && !d.Identity && !d.HasDefault {
			return fmt.Errorf("unmapped required column %s has no default", d.Name)
		}
	}
	if len(want.key) == 0 {
		return fmt.Errorf("expected row key is empty")
	}
	handles := got.handles
	if handles == nil {
		handles = got.unique
	}
	matched := slices.ContainsFunc(handles, func(index []string) bool { return slices.Equal(want.key, index) })
	for _, index := range got.unique {
		proven := false
		for _, src := range want.unique {
			if len(src) > 0 && allKeyParts(src, index) {
				proven = true
				break
			}
		}
		if !proven {
			return fmt.Errorf("additional target unique constraint (%s) can reject source rows", strings.Join(index, ", "))
		}
	}
	if !matched {
		return fmt.Errorf("missing complete ordered primary or unique key (%s)", strings.Join(want.key, ", "))
	}
	return nil
}

func (s initialShape) uniqueColumn(name string) bool {
	for _, idx := range s.unique {
		for _, part := range idx {
			col, _, _ := strings.Cut(part, "\x00")
			if col == name {
				return true
			}
		}
	}
	return false
}

func allKeyParts(key, parts []string) bool {
	for _, col := range key {
		if !slices.Contains(parts, col) {
			return false
		}
	}
	return true
}

type mysqlInitialOptions struct {
	oracleIntegerDigits     map[string]int
	oracleToTiDB            bool
	mssqlToTiDB             bool
	fillMissingTableComment bool
}

func prepareInitialMySQL(ctx context.Context, ts targetSQL, db *sql.DB, r *externalsource.ResolvedRule, ddl string, allowCreate bool, attrs initialddl.Attributes, opts mysqlInitialOptions, partials ...pgPartialPlan) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var mode mysql.SQLMode
	if attrs.Columns != nil {
		mode, err = externalsource.CreateSQLSessionMode(ctx, conn)
		if err != nil {
			return err
		}
		if (mode&mysql.ModeNoBackslashEscapes != 0) != attrs.NoBackslashEscapes {
			return fmt.Errorf("target SQL literal mode changed during initial DDL preparation")
		}
	}
	var gen *initialddl.Generator
	if allowCreate {
		for source, c := range attrs.Columns {
			if c.Generator != nil && r.IncludesDDLColumn(source) {
				gen = c.Generator
				break
			}
		}
	}
	if gen != nil {
		var step, offset uint64
		if err := conn.QueryRowContext(ctx, "SELECT @@GLOBAL.auto_increment_increment,@@GLOBAL.auto_increment_offset").Scan(&step, &offset); err != nil {
			return err
		}
		if strconv.FormatUint(step, 10) != gen.Increment || step > 1 && strconv.FormatUint(offset, 10) != gen.Start {
			return fmt.Errorf("target %s.%s AUTO_INCREMENT settings (%d,%d) differ from source generator %s (seed %s, increment %s)", r.TargetSchema, r.TargetTable, step, offset, gen.Source, gen.Start, gen.Increment)
		}
	}
	want, err := mysqlInitialShape(ddl, mode, attrs.IgnoreIndexDirection)
	if err != nil {
		return err
	}
	want.oracleIntegerDigits = opts.oracleIntegerDigits
	want.oracleToTiDB = opts.oracleToTiDB
	exists, err := mysqlTableExists(ctx, conn, r)
	if err != nil {
		return err
	}
	if !exists {
		if !allowCreate {
			return fmt.Errorf("missing precreated target %s.%s", r.TargetSchema, r.TargetTable)
		}
		if err := createTargetTable(ctx, ts, conn, r, ddl); err != nil {
			return err
		}
	}
	table := ts.quote(r.TargetSchema, r.TargetTable)
	readShape := func() (initialShape, error) {
		var name, actual string
		if err := conn.QueryRowContext(ctx, "SHOW CREATE TABLE "+table).Scan(&name, &actual); err != nil {
			return initialShape{}, err
		}
		readMode := mode
		if attrs.Columns == nil && strings.ContainsAny(actual, `\"`) {
			var err error
			readMode, err = externalsource.CreateSQLSessionMode(ctx, conn)
			if err != nil {
				return initialShape{}, err
			}
		}
		return mysqlInitialShape(actual, readMode, attrs.IgnoreIndexDirection)
	}
	for _, p := range partials {
		p.validateUniqueShape(&want)
	}
	fillComment := exists && opts.fillMissingTableComment
	var got initialShape
	for {
		got, err = readShape()
		if err != nil {
			return err
		}
		if err := validateInitialShape(want, got, opts.mssqlToTiDB); err != nil {
			return fmt.Errorf("target %s.%s: %w", r.TargetSchema, r.TargetTable, err)
		}
		if !allowCreate || attrs.Columns == nil {
			break
		}
		if !fillComment || got.tableComment != "" || want.tableComment == "" {
			if err := compareMySQLOptions(want, got, opts.mssqlToTiDB); err != nil {
				return fmt.Errorf("target %s.%s: %w", r.TargetSchema, r.TargetTable, err)
			}
			break
		}
		if err := compareMySQLColumnAndIndexOptions(want, got, opts.mssqlToTiDB); err != nil {
			return fmt.Errorf("target %s.%s: %w", r.TargetSchema, r.TargetTable, err)
		}
		if _, err := conn.ExecContext(ctx, "ALTER TABLE "+table+" COMMENT="+initialddl.MySQLLiteral(want.tableComment, attrs.NoBackslashEscapes)); err != nil {
			return fmt.Errorf("set missing table comment on %s: %w", table, err)
		}
		fillComment = false // Verify the ALTER with the same readback as a new table.
	}
	if gen != nil && gen.Next != "" {
		floor, err := strconv.ParseUint(gen.Next, 10, 64)
		if err != nil || floor == 0 {
			return fmt.Errorf("invalid source AUTO_INCREMENT boundary %q", gen.Next)
		}
		if got.nextAllocation < floor {
			if _, err := conn.ExecContext(ctx, "ALTER TABLE "+ts.quote(r.TargetSchema, r.TargetTable)+" AUTO_INCREMENT="+strconv.FormatUint(floor, 10)); err != nil {
				return err
			}
			updated, err := readShape()
			if err != nil {
				return err
			}
			if updated.nextAllocation < floor {
				return fmt.Errorf("target %s.%s allocator remains at %d, expected at least %d", r.TargetSchema, r.TargetTable, updated.nextAllocation, floor)
			}
		}
	}
	for _, p := range partials {
		if allowCreate {
			if err := p.checkMySQLIndexWidths(r.Source, got); err != nil {
				return err
			}
		}
		if err := p.prepare(ctx, conn, allowCreate); err != nil {
			return fmt.Errorf("target %s.%s: %w", r.TargetSchema, r.TargetTable, err)
		}
	}
	if attrs.Source == "" {
		attrs.Source = r.Source
	}
	if !exists {
		log.Info("created a target table", zap.String("source", attrs.Source), zap.String("table", ts.quote(r.TargetSchema, r.TargetTable)), zap.String("ddl", ddl))
	} else {
		logInitialStructureReady(attrs.Source)
	}
	return nil
}

func prepareInitialPortable(plan *initialDDLPlan, ctx context.Context, ts targetSQL, db *sql.DB, rule *externalsource.ResolvedRule, sourceDB string, table ir.Table, indexes []initialddl.Index, attrs initialddl.Attributes, allowCreate bool, textWidths map[string]int, partials ...pgPartialPlan) error {
	d := ts.(sqlTarget).dialect
	name := rule.TargetSchema + "." + rule.TargetTable
	actual, err := d.LoadTable(ctx, db, rule.TargetSchema, rule.TargetTable)
	if err != nil {
		return err
	}
	if actual == nil && allowCreate {
		if err := checkOracleSQLServerNumericDDL(ts.(sqlTarget), sourceDB, rule.Source, table); err != nil {
			return err
		}
	}
	if attrs.Source == "" {
		attrs.Source = rule.Source
	}
	targetAttrs := initialddl.Attributes{Source: attrs.Source, Comment: attrs.Comment, PrimaryComment: attrs.PrimaryComment, Columns: map[string]initialddl.ColumnAttributes{}, IndexComments: map[string]string{}}
	for source, col := range attrs.Columns {
		if name, included := rule.DDLColumn(source, d.FoldName); included {
			targetAttrs.Columns[name] = col
		}
	}
	clauses := make(map[string]string)
	var unicodeCollation string
	if actual == nil && allowCreate && sourceDB == "Oracle" && d.Name() == "SQL Server" &&
		slices.ContainsFunc(table.Columns, func(c ir.Column) bool {
			return strings.HasPrefix(d.ColumnType(c.Type), "nvarchar(")
		}) {
		unicodeCollation, err = sqlserver.InitialUnicodeCollation(ctx, db)
		if err != nil {
			return fmt.Errorf("target %s: %w", name, err)
		}
	}
	generators := 0
	var missingDefaults []string
	for i, column := range table.Columns {
		a := targetAttrs.Columns[column.Name]
		typ := d.ColumnType(column.Type)
		if d.Name() == "Oracle" && column.Type.Kind == ir.KindString && a.Default == (initialddl.Default{Kind: initialddl.TextDefault}) {
			if slices.Contains(table.HandleKey, i) {
				return fmt.Errorf("target %s row key %s cannot store the %s empty string default as Oracle NULL", name, column.Name, sourceDB)
			}
			if strings.HasPrefix(typ, "VARCHAR2(") {
				if !attrs.AllowDefaultLoss || a.DefaultOnNull {
					missingDefaults = append(missingDefaults, fmt.Sprintf("%s (%s) 无法保留空字符串默认值 ''，Oracle 会将其转换为 NULL", column.Name, typ))
					continue
				}
				// Use the writer's check so an explicitly strict Oracle sink
				// rejects the lossy conversion before the first snapshot row.
				dst := sqltarget.TargetColumn{Name: column.Name, Type: column.Type, TypeName: typ, Nullable: true}
				if _, err := d.Bind(column.Type, ir.TextValue(""), &dst); err != nil {
					return fmt.Errorf("target %s column %s default: %w", name, column.Name, err)
				}
				// Use Oracle's representation for both omitted and explicit
				// empty strings. Readback must verify the same default and nullability.
				a.Default = initialddl.Default{Kind: initialddl.NullDefault}
				targetAttrs.Columns[column.Name] = a
				table.Columns[i].Nullable = true
				initialddl.Warn(attrs.Source, fmt.Sprintf("目标列 %s (%s) 将 %s 空字符串默认值映射为 NULL", column.Name, typ, sourceDB))
			}
		}
		if a.Generator != nil {
			if column.Nullable {
				return fmt.Errorf("target %s column %s permits explicit NULL in the source and cannot use an implicit allocator", name, column.Name)
			}
			generators++
			if generators > 1 && d.Name() == "SQL Server" {
				return fmt.Errorf("target %s permits only one IDENTITY column", name)
			}
		}
		clause, err := initialddl.PortableColumnClause(d.Name(), typ, a)
		if err != nil {
			if a.Generator != nil || a.OnUpdate.Kind != initialddl.NoDefault {
				return fmt.Errorf("target %s column %s: %w", name, column.Name, err)
			}
			missingDefaults = append(missingDefaults, fmt.Sprintf("%s (%s) 源默认值 %q（%v）", column.Name, typ, a.Default.Value, err))
			continue
		}
		if unicodeCollation != "" && strings.HasPrefix(typ, "nvarchar(") {
			clause = " COLLATE " + unicodeCollation + clause
		}
		if clause != "" {
			clauses[column.Name] = clause
		}
	}
	if len(missingDefaults) > 0 {
		return fmt.Errorf("目标表 %s 无法等价保留默认值：%s。请调整列映射或使用预置建表 SQL", name, strings.Join(missingDefaults, "、"))
	}
	var want initialShape
	for _, c := range table.Columns {
		want.columns = append(want.columns, sqltarget.TargetColumn{Name: c.Name, Type: c.Type, Nullable: c.Nullable})
	}
	for _, i := range table.HandleKey {
		want.key = append(want.key, strings.ToLower(table.Columns[i].Name))
	}
	want.unique = append(want.unique, want.key)
	var extra []ir.Index
	for _, idx := range indexes {
		x := ir.Index{Name: d.FoldName(idx.Name), Unique: !idx.NonUnique}
		why := "索引类型或表达式不支持转换"
		for i, col := range idx.Columns {
			dst, ignored := rule.TargetColumn(col)
			why = "缺少目标映射列 " + col
			if ignored {
				break
			}
			if i < len(idx.Prefix) && idx.Prefix[i] > 0 {
				why = "目标转换不支持前缀索引列 " + col
				break
			}
			if i < len(idx.Desc) && idx.Desc[i] {
				why = "目标转换不支持降序索引列 " + col
				break
			}
			at := slices.IndexFunc(table.Columns, func(c ir.Column) bool { return strings.EqualFold(c.Name, dst) })
			if at < 0 {
				break
			}
			col := table.Columns[at].Name
			x.Columns = append(x.Columns, col)
			if table.Columns[at].Nullable {
				x.NullableColumns = append(x.NullableColumns, col)
			}
		}
		if len(x.Columns) == 0 || len(x.Columns) != len(idx.Columns) {
			idx.WarnSkipped(attrs.Source, why)
			continue
		}
		lower := make([]string, len(x.Columns))
		for i, col := range x.Columns {
			lower[i] = strings.ToLower(col)
		}
		if slices.Equal(lower, want.key) {
			idx.WarnSkipped(attrs.Source, "已由目标主键覆盖，未单独创建同列索引")
			continue
		}
		if x.Unique {
			want.unique = append(want.unique, lower)
		}
		targetAttrs.IndexComments[x.Name] = attrs.IndexComments[idx.Name]
		extra = append(extra, x)
	}
	return plan.add(func() error {
		if actual == nil {
			if !allowCreate {
				return fmt.Errorf("missing precreated target %s", name)
			}
			createTable, err := widenOracleSQLServerText(ctx, db, table, textWidths, d, extra)
			if err != nil {
				return err
			}
			if err := ts.createIRTable(ctx, db, rule, createTable, clauses); err != nil {
				return err
			}
			actual, err = d.LoadTable(ctx, db, rule.TargetSchema, rule.TargetTable)
			if err != nil {
				return err
			}
			if actual == nil {
				return fmt.Errorf("target %s is missing after CREATE", name)
			}
			// Verify newly created columns against the width actually requested.
			for i := range want.columns {
				want.columns[i].Type = createTable.Columns[i].Type
			}
		}
		var got initialShape
		got.columns = actual.Columns
		names := func(offsets []int) []string {
			var result []string
			for _, i := range offsets {
				result = append(result, strings.ToLower(actual.Columns[i].Name))
			}
			return result
		}
		got.handles = make([][]string, 0, len(actual.UniqueKeys))
		for _, u := range actual.UniqueKeys {
			got.handles = append(got.handles, names(u))
		}
		for _, idx := range actual.Indexes {
			if idx.Unique && !idx.Disabled {
				if len(idx.Columns) == 0 && slices.ContainsFunc(partials, func(p pgPartialPlan) bool { return p.oracleVirtualIndex(idx.Name) }) {
					continue
				}
				got.unique = append(got.unique, names(idx.Columns))
			}
		}
		for _, p := range partials {
			p.validateUniqueShape(&want)
		}
		if err := validateInitialShape(want, got, false); err != nil {
			return fmt.Errorf("target %s: %w", name, err)
		}
		if allowCreate {
			// LoadTable can resolve an existing quoted identifier by an unambiguous
			// case-insensitive match. Bind attributes and index members to the
			// exact physical spelling used by the writer.
			physical := make(map[string]string, len(actual.Columns))
			for _, c := range actual.Columns {
				physical[strings.ToLower(c.Name)] = c.Name
			}
			mapped := make(map[string]initialddl.ColumnAttributes, len(targetAttrs.Columns))
			for name, col := range targetAttrs.Columns {
				mapped[physical[strings.ToLower(name)]] = col
			}
			targetAttrs.Columns = mapped
			for i, idx := range extra {
				for j, col := range idx.Columns {
					extra[i].Columns[j] = physical[strings.ToLower(col)]
				}
				for j, col := range idx.NullableColumns {
					extra[i].NullableColumns[j] = physical[strings.ToLower(col)]
				}
			}
			if err := sqltarget.PrepareInitialIndexes(ctx, d, db, actual, extra); err != nil {
				return err
			}
			if err := sqltarget.VerifyInitialDefaults(ctx, d, db, actual, targetAttrs); err != nil {
				return err
			}
			if err := sqltarget.PrepareInitialGenerators(ctx, d, db, actual, targetAttrs); err != nil {
				return err
			}
			if err := sqltarget.PrepareInitialComments(ctx, d, db, actual, extra, targetAttrs); err != nil {
				return err
			}
		}
		for _, p := range partials {
			p.schema, p.table = actual.Schema, actual.Name
			if err := p.prepare(ctx, db, allowCreate); err != nil {
				return fmt.Errorf("target %s: %w", name, err)
			}
			if allowCreate {
				if err := p.prepareComments(ctx, d, db, rule.Source); err != nil {
					return err
				}
			}
		}
		logInitialStructureReady(attrs.Source)
		return nil
	})
}

func logInitialStructureReady(source string) {
	log.Info("validated initial target structure", zap.String("source", source))
}

func preparePortableColumns(plan *initialDDLPlan, ctx context.Context, ts targetSQL, db *sql.DB, rule *externalsource.ResolvedRule, r externalsource.TableRule, database string, cols []sourceColumn, key []string, indexes []initialddl.Index, attrs initialddl.Attributes, allowCreate bool, partials ...pgPartialPlan) error {
	table, err := targetIRTable(ts.(sqlTarget).dialect.FoldName, rule, r, database, cols, key)
	if err != nil {
		return err
	}
	attrs.Source = r.Source
	widths := oracleSQLServerTextWidths(ts.(sqlTarget), database, rule, r, cols)
	return prepareInitialPortable(plan, ctx, ts, db, rule, database, table, indexes, attrs, allowCreate, widths, partials...)
}
