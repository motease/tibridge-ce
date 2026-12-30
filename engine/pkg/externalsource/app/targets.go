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

// TenSafe modified this file for TiBridge Community Edition.

package app

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"go.uber.org/zap"
)

// createTargetTables prepares mapped targets from the Oracle-family dictionary
// and checks existing definitions against the same source attributes.
func createTargetTables(ctx context.Context, target, oracle *sql.DB, pdb string,
	mapping *externalsource.MappingConfig, router *externalsource.Router, options *Options, refiner ExactNumberTargetColumnRefiner,
) (err error) {
	defer func() { err = oraclelogminer.ClassifyError(err) }()
	conn, err := oracle.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if pdb != "" {
		container := `"` + strings.ReplaceAll(strings.ToUpper(pdb), `"`, `""`) + `"`
		if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+container); err != nil {
			return err
		}
	}
	allowCreate := options.CreateTargetTables || !options.BaseTablesOnly
	ts := options.target()
	var charset, nationalCharset string
	if portable, ok := ts.(sqlTarget); allowCreate && ok && portable.kind == targetTSQL && options.Source != SourceYashan {
		charset, nationalCharset, err = oracleschema.DatabaseCharsets(ctx, conn)
		if err != nil {
			return fmt.Errorf("read Oracle character sets for SQL Server column widths: %w", err)
		}
	}
	oracleMajor := 0
	oracleSnapshot := options.Source == SourceWatermark && options.Watermark.Type == WatermarkOracle && options.BaseTablesOnly
	if allowCreate && (options.Source == SourceLogMiner || options.Source == SourceFingerprint || oracleSnapshot) {
		oracleMajor, err = oraclelogminer.ServerMajor(ctx, conn)
		if err != nil {
			return err
		}
		if oracleMajor == 0 {
			return fmt.Errorf("cannot determine Oracle version for initial DDL")
		}
	}
	if options.BaseTablesOnly && options.Source == SourceLogMiner {
		if err := walkInitialStructures(ctx, mapping.Tables, "inspect", func(_ int, r externalsource.TableRule) error {
			owner, table, err := oraclelogminer.SplitTable(r.Source)
			if err != nil {
				return err
			}
			return oracleschema.RequireBaseTable(ctx, conn, owner, table)
		}); err != nil {
			return err
		}
	}

	if batch, ok := refiner.(ExactNumberTargetColumnBatchRefiner); ok && len(mapping.Tables) != 0 {
		if err := batch.PrepareTargetColumns(ctx, options, oracle, mapping.Tables); err != nil {
			return err
		}
		defer batch.FinishTargetColumns()
	}
	oracleToMySQL := ts.mysql() && (options.Source == SourceLogMiner || options.Source == SourceFingerprint || oracleSnapshot)
	var targetEnv mysqlDefinitionEnvironment
	if oracleToMySQL {
		targetEnv, err = definitionEnvironment(ctx, target)
		if err != nil {
			return err
		}
	}
	var plan initialDDLPlan
	return plan.run(ctx, mapping.Tables, options.CheckDefaultsOnly, func(_ int, r externalsource.TableRule) error {
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		owner, table, err := oraclelogminer.SplitTable(r.Source)
		if err != nil {
			return err
		}
		describe := oracleschema.Describe
		if options.Source == SourceYashan {
			describe = oracleschema.DescribeYashan
		}
		cols, key, err := describe(ctx, conn, owner, table)
		if err != nil {
			return err
		}
		var integerDigits map[string]int
		if oracleToMySQL {
			// Only trust the declared domain, not a view refiner's inference.
			integerDigits = oracleIntegerDigits(rule, r, cols)
		}
		if refiner != nil {
			cols, err = refiner.RefineTargetColumns(ctx, options, oracle, r, cols)
			if err != nil {
				return err
			}
		}
		database, srcCols := "Oracle", oracleColumns(cols, charset, nationalCharset)
		if options.Source == SourceYashan {
			database, srcCols = "YashanDB", yashanColumns(cols)
		}
		if oracleMajor > 0 {
			initialddl.BeginReport(r.Source)
		}
		var keys []initialddl.Index
		if options.Source == SourceLogMiner {
			uniques, err := oracleschema.UniqueIndexes(ctx, conn, owner, table, cols)
			if err != nil {
				return err
			}
			for _, u := range uniques {
				if !u.Primary && (u.Partial || u.Unsafe != "") {
					initialddl.Index{Name: u.Name}.WarnSkipped(r.Source, u.Unsafe)
				}
				if !u.Primary && !u.Partial && u.Unsafe == "" {
					keys = append(keys, initialddl.Index{Name: u.Name, Columns: u.Columns})
				}
			}
			ordinary, err := initialddl.Read(ctx, conn, initialddl.OracleOrdinary, owner, table)
			if err != nil {
				return err
			}
			keys = append(keys, ordinary...)
		}
		var attrs initialddl.Attributes
		if oracleMajor > 0 {
			initialddl.ReportCatalogOmissions(ctx, conn, r.Source, initialddl.OracleOmissions, owner, table)
			initialddl.ReportOracleChecks(ctx, conn, r.Source, owner, table)
			attrs, err = initialddl.ReadOracleAttributes(ctx, conn, owner, table, oracleMajor, rule.IncludesDDLColumn)
			if err != nil {
				return err
			}
		}
		attrs.Source = r.Source
		attrs.AllowDefaultLoss = options.AllowDefaultLoss
		attrs.SelectKey(key, r.Key)
		if !ts.mysql() {
			if err := preparePortableColumns(&plan, ctx, ts, target, rule, r, database, srcCols, key, keys, attrs, allowCreate); err != nil {
				return err
			}
			return nil
		}
		if attrs.Columns != nil {
			applyMySQLAttributes(targetEnv, &attrs, keys, rule.IncludesDDLColumn)
		}
		ddl, err := createTableSQLWithIndexes(rule, r, database, srcCols, key, keys, attrs)
		if err != nil {
			return err
		}
		opts := mysqlInitialOptions{
			fillMissingTableComment: options.BaseTablesOnly && options.Source == SourceLogMiner &&
				options.CreateTargetTables && attrs.MySQLDefaults == initialddl.TiDBDefaults,
		}
		if oracleToMySQL {
			opts.oracleIntegerDigits = integerDigits
			opts.oracleToTiDB = targetEnv.defaultSupport() == initialddl.TiDBDefaults
		}
		return plan.add(func() error {
			return prepareInitialMySQL(ctx, options.target(), target, rule, ddl, allowCreate, attrs, opts)
		})
	})
}

// The default INT / BIGINT mapping widens NUMBER(p,0) through 18 digits.
// Retain the declared precision for precreated targets, never for overrides.
func oracleIntegerDigits(rule *externalsource.ResolvedRule, r externalsource.TableRule, cols []oracleschema.Column) map[string]int {
	overridden := make(map[string]bool, len(r.ColumnTypes))
	for name := range r.ColumnTypes {
		overridden[strings.ToUpper(strings.TrimSpace(name))] = true
	}
	digits := make(map[string]int)
	for _, c := range cols {
		if !strings.EqualFold(c.DataType, "NUMBER") || c.Scale != 0 || c.Precision < 1 || c.Precision > 18 || overridden[strings.ToUpper(c.Name)] {
			continue
		}
		if name, included := rule.DDLColumn(c.Name, strings.ToLower); included {
			digits[strings.ToLower(name)] = int(c.Precision)
		}
	}
	return digits
}

// ExactNumberTargetColumnRefiner lets an Oracle-compatible View extension
// recover output precision which the catalog omits from computed columns. It
// is called only while creating a new capture's missing target tables.
type ExactNumberTargetColumnRefiner interface {
	RefineTargetColumns(context.Context, *Options, *sql.DB, externalsource.TableRule,
		[]oracleschema.Column) ([]oracleschema.Column, error)
}

// ExactNumberTargetColumnBatchRefiner prepares the catalog results shared by
// missing target tables before their columns are refined one at a time.
type ExactNumberTargetColumnBatchRefiner interface {
	PrepareTargetColumns(context.Context, *Options, *sql.DB, []externalsource.TableRule) error
	FinishTargetColumns()
}

// targetExists reports whether the target table of rule exists.
func targetExists(ctx context.Context, t targetSQL, target *sql.DB, rule *externalsource.ResolvedRule) (bool, error) {
	if !t.mysql() {
		return t.tableExists(ctx, target, rule.TargetSchema, rule.TargetTable)
	}
	return mysqlTableExists(ctx, target, rule)
}

func mysqlTableExists(ctx context.Context, target sqltarget.Querier, rule *externalsource.ResolvedRule) (bool, error) {
	var tables int
	if err := target.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
		rule.TargetSchema, rule.TargetTable).Scan(&tables); err != nil {
		return false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return tables > 0, nil
}

// createTargetTable creates the target schema of rule when it is missing
// and runs ddl, the TiDB definition of the table. A target that is not MySQL
// compatible gets the table that holds the rows of that definition.
func createTargetTable(ctx context.Context, t targetSQL, target sqltarget.Querier, rule *externalsource.ResolvedRule, ddl string) error {
	if !t.mysql() {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"a TiDB definition cannot create a table in a target that is not MySQL compatible; use createIRTargetTable")
	}
	name := common.QuoteSchema(rule.TargetSchema, rule.TargetTable)
	for _, stmt := range []string{"CREATE DATABASE IF NOT EXISTS " + common.QuoteName(rule.TargetSchema), ddl} {
		if _, err := target.ExecContext(ctx, stmt); err != nil {
			var mysqlErr *mysql.MySQLError
			if errors.As(err, &mysqlErr) {
				// the statement itself is wrong, for example a bad type in column_types
				return errors.WrapError(errors.ErrExternalSourceTargetTable, err, name, "create it: "+stmt)
			}
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
	}
	return nil
}

// oracleColumns describes Oracle columns for createTableSQL and targetIRTable.
func oracleColumns(cols []oracleschema.Column, charset, nationalCharset string) []sourceColumn {
	out := oracleFamilyColumns(cols, oracleschema.TiDBType, oracleschema.IRType)
	for i, c := range cols {
		if c.CharLength <= 0 || c.DataLength <= 0 {
			continue
		}
		switch strings.ToUpper(c.DataType) {
		case "CHAR", "VARCHAR", "VARCHAR2":
			out[i].sqlServerTextWidth = oracleUTF16Width(c, charset)
		case "NCHAR", "NVARCHAR", "NVARCHAR2":
			out[i].sqlServerTextWidth = oracleUTF16Width(c, nationalCharset)
		}
	}
	return out
}

func oracleUTF16Width(c oracleschema.Column, charset string) int {
	switch strings.ToUpper(charset) {
	case "AL16UTF16", "AL16UTF16LE":
		// DATA_LENGTH is a byte ceiling in the same encoding as the target.
		return int(c.DataLength / 2)
	case "ZHS16GBK", "ZHT16BIG5", "US7ASCII":
		// These character sets use only BMP characters.
		return int(min(c.CharLength, c.DataLength))
	default:
		return int(min(2*c.CharLength, c.DataLength))
	}
}

// yashanColumns describes YashanDB columns for createTableSQL and
// targetIRTable.
func yashanColumns(cols []oracleschema.Column) []sourceColumn {
	return oracleFamilyColumns(cols, oracleschema.TiDBTypeYashan, oracleschema.IRTypeYashan)
}

func oracleFamilyColumns(cols []oracleschema.Column, tidbType func(oracleschema.Column) (string, bool),
	irType func(oracleschema.Column) (ir.Type, bool),
) []sourceColumn {
	src := make([]sourceColumn, len(cols))
	for i, c := range cols {
		src[i] = sourceColumn{
			Name: c.Name, Type: oracleschema.TypeText(c), Nullable: c.Nullable,
			tidb: func(bool) (string, bool) { return tidbType(c) },
			ir:   func() (ir.Type, bool) { return irType(c) },
		}
	}
	return src
}

// sourceColumn is a column of a source table that the applier creates a
// target table for.
type sourceColumn struct {
	Name string
	// Type is the source type, for messages.
	Type     string
	Nullable bool
	// tidb returns the TiDB type of the column, as a column of the target
	// primary key or not; false when the source type has none.
	tidb func(key bool) (string, bool)
	// keyType, set for a column whose values have no length limit, such as
	// PostgreSQL text, returns its type as a key column of n bytes.
	keyType func(n int) string
	// ir returns the logical type of the column, for a target that is not
	// MySQL compatible; false when the source type has none.
	ir func() (ir.Type, bool)
	// Bound in UTF-16 units for automatically created Oracle text columns.
	sqlServerTextWidth int
}

func oracleSQLServerTextWidths(target sqlTarget, database string, rule *externalsource.ResolvedRule,
	config externalsource.TableRule, cols []sourceColumn,
) map[string]int {
	if database != "Oracle" || target.kind != targetTSQL {
		return nil
	}
	explicit := make(map[string]bool, len(config.ColumnTypes))
	for source := range config.ColumnTypes {
		explicit[strings.ToUpper(strings.TrimSpace(source))] = true
	}
	widths := make(map[string]int)
	for _, c := range cols {
		if c.sqlServerTextWidth == 0 || explicit[strings.ToUpper(c.Name)] {
			continue
		}
		if targetName, included := rule.DDLColumn(c.Name, target.dialect.FoldName); included {
			widths[targetName] = c.sqlServerTextWidth
		}
	}
	return widths
}

// irTypeOf returns the logical type of a TiDB column type, such as one of
// column_types or a MySQL column type.
func irTypeOf(typ string) (ir.Type, bool) {
	info, err := externalsource.TableInfoFromCreateSQL("CREATE TABLE t (c "+typ+")", 1)
	if err != nil || len(info.Columns) != 1 {
		return ir.Type{}, false
	}
	t := ir.FromTiDB(&info.Columns[0].FieldType)
	return t, t.Kind != ir.KindUnknown
}

// targetIRTable returns the neutral target table of rule for the columns of
// a source database, by the rules of createTableSQL: the target names, the
// ignored columns, column_types (TiDB types) and the key. Explicit names
// keep the requested spelling; implicit names use the target dialect.
func targetIRTable(fold func(string) string, rule *externalsource.ResolvedRule, r externalsource.TableRule, database string,
	cols []sourceColumn, key []string,
) (ir.Table, error) {
	name := rule.TargetSchema + "." + rule.TargetTable
	invalid := func(reason string) error { return errors.ErrExternalSourceTargetTable.GenWithStackByArgs(name, reason) }
	types := make(map[string]string, len(r.ColumnTypes))
	for col, typ := range r.ColumnTypes {
		types[strings.ToUpper(strings.TrimSpace(col))] = strings.TrimSpace(typ)
	}
	if len(r.Key) > 0 {
		key = r.Key
	}
	key = keyOrRowKey(rule.Source, key, "")
	marker, err := exchangeTargetColumn(rule, cols)
	if err != nil {
		return ir.Table{}, err
	}
	t := ir.Table{Schema: rule.TargetSchema, Name: rule.TargetTable}
	index := map[string]int{}
	for _, c := range cols {
		targetName, included := rule.DDLColumn(c.Name, fold)
		if !included {
			continue
		}
		source := strings.ToUpper(c.Name)
		var (
			typ ir.Type
			ok  bool
		)
		if text, given := types[source]; given {
			delete(types, source)
			if typ, ok = irTypeOf(text); !ok {
				return ir.Table{}, invalid(fmt.Sprintf("column_types gives column %s the type %s, which is not a TiDB type", c.Name, text))
			}
		} else if c.ir == nil {
			return ir.Table{}, invalid("the " + database + " source has no logical types")
		} else if typ, ok = c.ir(); !ok {
			return ir.Table{}, invalid(fmt.Sprintf("column %s has %s type %s, which the applier does not replicate; ignore the column or give its type in column_types",
				c.Name, database, c.Type))
		}
		index[source] = len(t.Columns)
		t.Columns = append(t.Columns, ir.Column{Name: targetName, Type: typ, Nullable: c.Nullable})
	}
	if len(types) > 0 {
		unknown := make([]string, 0, len(types))
		for col := range types {
			unknown = append(unknown, col)
		}
		sort.Strings(unknown)
		return ir.Table{}, invalid(fmt.Sprintf("column_types names %s, not replicated columns of %s", strings.Join(unknown, ", "), rule.Source))
	}
	if externalsource.IsRowKey(key) {
		// the hidden key of the rows of an object without one
		index[strings.ToUpper(externalsource.RowKeyColumn)] = len(t.Columns)
		t.Columns = append(t.Columns, ir.Column{Name: fold(externalsource.RowKeyColumn), Type: ir.Type{Kind: ir.KindString, Length: 64}})
	}
	for _, k := range key {
		at, ok := index[strings.ToUpper(strings.TrimSpace(k))]
		if !ok {
			return ir.Table{}, invalid(fmt.Sprintf("key column %s is not a replicated column of %s", k, rule.Source))
		}
		t.Columns[at].Nullable = false
		t.HandleKey = append(t.HandleKey, at)
	}
	if marker != nil {
		marker.Name = fold(marker.Name)
		t.Columns = append(t.Columns, *marker)
	}
	names := make(map[string]bool, len(t.Columns))
	for _, c := range t.Columns {
		n := strings.ToLower(c.Name)
		if names[n] {
			return ir.Table{}, invalid("multiple columns map to target column " + c.Name)
		}
		names[n] = true
	}
	return t, nil
}

// exchangeTargetColumn adds the operation column to newly created targets.
// Existing targets are validated separately and are never altered here.
func exchangeTargetColumn(rule *externalsource.ResolvedRule, cols []sourceColumn) (*ir.Column, error) {
	x := rule.ExchangeType
	if x == nil {
		return nil, nil
	}
	invalid := func(reason string) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(rule.Source + ": " + reason)
	}
	for _, c := range cols {
		name, ignored := rule.TargetColumn(c.Name)
		if !ignored && strings.EqualFold(name, x.Column) {
			return nil, invalid("source column " + c.Name + " maps to exchange_type.column; rename or ignore the source column")
		}
	}
	length := 16
	for _, label := range []string{x.Values.Insert, x.Values.Update, x.Values.Delete, x.Values.History} {
		length = max(length, utf8.RuneCountInString(label))
	}
	return &ir.Column{Name: strings.ToLower(x.Column), Type: ir.Type{Kind: ir.KindString, Length: length}, Nullable: true}, nil
}

// createIRTargetTable creates the target table of rule from the source
// columns, for a target that is not MySQL compatible.
func createIRTargetTable(ctx context.Context, ts targetSQL, target *sql.DB, rule *externalsource.ResolvedRule,
	r externalsource.TableRule, database string, cols []sourceColumn, key []string,
) error {
	targetSQL := ts.(sqlTarget)
	t, err := targetIRTable(targetSQL.dialect.FoldName, rule, r, database, cols, key)
	if err != nil {
		return err
	}
	if err := checkOracleSQLServerNumericDDL(targetSQL, database, rule.Source, t); err != nil {
		return err
	}
	t, err = widenOracleSQLServerText(ctx, target, t, oracleSQLServerTextWidths(targetSQL, database, rule, r, cols), targetSQL.dialect, nil)
	if err != nil {
		return err
	}
	return ts.createIRTable(ctx, target, rule, t, nil)
}

// Check the mapped columns before generating CREATE TABLE, where the generic
// SQL Server renderer would otherwise substitute text for an inexact decimal.
func checkOracleSQLServerNumericDDL(target sqlTarget, sourceDB, source string, table ir.Table) error {
	if sourceDB != "Oracle" || target.kind != targetTSQL {
		return nil
	}
	var failures []string
	for _, column := range table.Columns {
		typ := column.Type
		if typ.Kind != ir.KindDecimal {
			continue
		}
		switch {
		case typ.Precision <= 0:
			failures = append(failures, fmt.Sprintf("%s (%s) has no fixed SQL Server DECIMAL mapping", column.Name, typ.SourceName))
		case typ.Precision > 38 || typ.Scale < 0 || typ.Scale > typ.Precision:
			failures = append(failures, fmt.Sprintf("%s requires DECIMAL(%d,%d), outside the SQL Server precision or scale range", column.Name, typ.Precision, typ.Scale))
		}
	}
	if len(failures) == 0 {
		return nil
	}
	return errors.ErrExternalSourceTargetTable.GenWithStackByArgs(source, strings.Join(failures, "; ")+
		"; explicitly choose a target type in column_types")
}

// maxKeyBytes is the TiDB limit on the length of a key (max-index-length).
const maxKeyBytes = 3072

// keyBytes returns the most bytes a value of TiDB type typ takes in a key, as
// TiDB counts them from the type: four for each utf8mb4 character.
func keyBytes(typ string) int {
	name, args, _ := strings.Cut(strings.ToUpper(strings.TrimSuffix(strings.TrimSpace(typ), ")")), "(")
	n, _ := strconv.Atoi(args)
	switch strings.TrimSpace(name) {
	case "CHAR", "VARCHAR":
		return 4 * n
	case "BINARY", "VARBINARY":
		return n
	case "DECIMAL":
		return 32
	}
	return 8
}

// keyOrRowKey returns the key of a source table, or, for a table without
// one, externalsource.RowKeyColumn: its target rows are keyed by a hash of
// each, and the applier finds the row a change is of by its content.
func keyOrRowKey(source string, key []string, reason string) []string {
	if len(key) > 0 {
		return key
	}
	if reason == "" {
		reason = "no primary key or unique key over NOT NULL columns"
	}
	log.Warn("the target of a source table with no key is keyed by a hash of each whole row: NULLs and duplicate rows are "+
		"kept, and a change applies to a row of its content; deletes and updates need full row images, and a table "+
		"changed while its snapshot is read is compared and repaired by sync-cmp --fix",
		zap.String("source", source), zap.String("reason", reason), zap.String("key", externalsource.RowKeyColumn))
	return []string{externalsource.RowKeyColumn}
}

// createTableSQLWithIndexes maps complete ordered source indexes into the same TiDB CREATE TABLE.
func createTableSQLWithIndexes(rule *externalsource.ResolvedRule, r externalsource.TableRule, database string, cols []sourceColumn,
	key []string, uniques []initialddl.Index, attrs initialddl.Attributes,
) (string, error) {
	name := rule.TargetSchema + "." + rule.TargetTable
	invalid := func(reason string) error { return errors.ErrExternalSourceTargetTable.GenWithStackByArgs(name, reason) }
	types := make(map[string]string, len(r.ColumnTypes))
	for col, typ := range r.ColumnTypes {
		types[strings.ToUpper(strings.TrimSpace(col))] = strings.TrimSpace(typ)
	}
	if len(r.Key) > 0 {
		key = r.Key
	}
	key = keyOrRowKey(rule.Source, key, "")
	marker, err := exchangeTargetColumn(rule, cols)
	if err != nil {
		return "", err
	}
	if externalsource.IsRowKey(key) {
		// the hidden key of the rows of an object without one
		cols = append(append([]sourceColumn(nil), cols...), sourceColumn{
			Name: externalsource.RowKeyColumn, Type: "row key",
			tidb: func(bool) (string, bool) { return externalsource.RowKeyType, true },
			ir:   func() (ir.Type, bool) { return ir.Type{Kind: ir.KindString, Length: 64}, true },
		})
	}
	isKey := make(map[string]bool, len(key))
	for _, k := range key {
		isKey[strings.ToUpper(strings.TrimSpace(k))] = true
	}
	var (
		columns []oracleschema.TargetColumn
		// index of the target column of a source column
		index = map[string]int{}
		// key columns without a length limit, by target column
		unlimited = map[int]func(int) string{}
	)
	for _, c := range cols {
		targetName, included := rule.DDLColumn(c.Name, strings.ToLower)
		if !included {
			continue
		}
		source := strings.ToUpper(c.Name)
		typ, ok := types[source]
		delete(types, source)
		if !ok {
			if typ, ok = c.tidb(isKey[source]); !ok {
				return "", invalid(fmt.Sprintf("column %s has %s type %s, which has no TiDB mapping; ignore the column or give its type in column_types",
					c.Name, database, c.Type))
			}
			if isKey[source] && c.keyType != nil {
				unlimited[len(columns)] = c.keyType
			}
		}
		index[source] = len(columns)
		columns = append(columns, oracleschema.TargetColumn{Name: targetName, Type: typ, NotNull: !c.Nullable, Attributes: attrs.Columns[c.Name]})
	}
	if len(types) > 0 {
		unknown := make([]string, 0, len(types))
		for col := range types {
			unknown = append(unknown, col)
		}
		sort.Strings(unknown)
		return "", invalid(fmt.Sprintf("column_types names %s, not replicated columns of %s", strings.Join(unknown, ", "), rule.Source))
	}
	targetKey := make([]string, len(key))
	for i, k := range key {
		at, ok := index[strings.ToUpper(strings.TrimSpace(k))]
		if !ok {
			return "", invalid(fmt.Sprintf("key column %s is not a replicated column of %s", k, rule.Source))
		}
		columns[at].NotNull = true
		targetKey[i] = columns[at].Name
	}
	// Key columns without a length limit share what the other key columns
	// leave of the key length limit.
	if len(unlimited) > 0 {
		left := maxKeyBytes
		for _, k := range key {
			if at := index[strings.ToUpper(strings.TrimSpace(k))]; unlimited[at] == nil {
				left -= keyBytes(columns[at].Type)
			}
		}
		n := left / len(unlimited)
		if n < 4 {
			return "", invalid(fmt.Sprintf("the key of %s does not fit in the TiDB key length limit of %d bytes; give the types of its columns in column_types",
				rule.Source, maxKeyBytes))
		}
		for at, keyType := range unlimited {
			columns[at].Type = keyType(n)
		}
	}
	targetUniques, err := mapInitialIndexes(r.Source, uniques, columns, index, targetKey)
	if err != nil {
		return "", invalid(err.Error())
	}
	if marker != nil {
		columns = append(columns, oracleschema.TargetColumn{Name: marker.Name, Type: fmt.Sprintf("VARCHAR(%d)", marker.Type.Length)})
	}
	return oracleschema.CreateTableWithAttributes(rule.TargetSchema, rule.TargetTable, columns, targetKey, targetUniques, attrs)
}

func mapInitialIndexes(source string, indexes []initialddl.Index, cols []oracleschema.TargetColumn, offsets map[string]int, primary []string) ([]initialddl.Index, error) {
	var out []initialddl.Index
	used := map[string]bool{"primary": true}
	for _, idx := range indexes {
		var names []string
		size := 0
		same := len(primary) == len(idx.Columns)
		for i, c := range idx.Columns {
			at, ok := offsets[strings.ToUpper(c)]
			if !ok {
				break
			}
			col := cols[at]
			names = append(names, col.Name)
			prefix := 0
			if i < len(idx.Prefix) && idx.Prefix[i] > 0 {
				prefix = idx.Prefix[i]
				same = false
			}
			size += mysqlIndexPartBytes(col.Type, prefix)
			if same && (!strings.EqualFold(primary[i], col.Name) || (i < len(idx.Desc) && idx.Desc[i])) {
				same = false
			}
		}
		switch {
		case len(idx.Columns) == 0:
			idx.WarnSkipped(source, "索引类型或表达式不支持转换")
			continue
		case len(names) != len(idx.Columns):
			idx.WarnSkipped(source, "缺少目标映射列 "+idx.Columns[len(names)])
			continue
		case size > maxKeyBytes:
			idx.WarnSkipped(source, fmt.Sprintf("目标索引键超过 %d 字节限制", maxKeyBytes))
			continue
		case same:
			idx.WarnSkipped(source, "已由目标主键覆盖，未单独创建同列索引")
			continue
		}
		n := []rune(strings.ToLower(idx.Name))
		idx.Name = string(n[:min(len(n), 64)])
		if used[idx.Name] {
			return nil, fmt.Errorf("duplicate mapped index name %s", idx.Name)
		}
		used[idx.Name] = true
		idx.Columns = names
		out = append(out, idx)
	}
	return out, nil
}

func mysqlIndexPartBytes(columnType string, prefix int) int {
	typ, _, _ := strings.Cut(strings.ToUpper(strings.TrimSpace(columnType)), " ")
	if prefix > 0 {
		if strings.Contains(typ, "BIN") || strings.Contains(typ, "BLOB") {
			return prefix
		}
		return 4 * prefix
	}
	if strings.Contains(typ, "BLOB") || strings.Contains(typ, "TEXT") || typ == "JSON" {
		return maxKeyBytes + 1
	}
	return keyBytes(typ)
}
