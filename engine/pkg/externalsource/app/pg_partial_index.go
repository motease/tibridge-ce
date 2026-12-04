// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

type pgIndexHelper struct{ name, expr string }
type pgPartialIndex struct {
	name    string
	columns []string
	desc    []bool
	helpers []pgIndexHelper
	unique  bool
	comment string
}
type pgPartialPlan struct {
	family, schema, table string
	indexes               []pgPartialIndex
	ignoreDesc            bool
	noBackslash           bool
}

func (p pgPartialPlan) quote(s string) string {
	switch p.family {
	case "SQL Server":
		return "[" + strings.ReplaceAll(s, "]", "]]") + "]"
	case "Oracle":
		return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
	default:
		return quotePartialIdent(s)
	}
}
func planPGPartialIndexes(ts targetSQL, rule *externalsource.ResolvedRule, cols []postgreslogical.Column, key []string, indexes []initialddl.Index, attrs initialddl.Attributes) (others []initialddl.Index, p pgPartialPlan, err error) {
	p = pgPartialPlan{family: "MySQL", schema: rule.TargetSchema, table: rule.TargetTable, ignoreDesc: attrs.IgnoreIndexDirection, noBackslash: attrs.NoBackslashEscapes}
	fold := strings.ToLower
	maxLen := 64
	if t, ok := ts.(sqlTarget); ok {
		p.family = t.dialect.Name()
		fold = t.dialect.FoldName
		maxLen = t.dialect.MaxIdentLen()
	}
	physical := map[string]pgPredicateColumn{}
	occupied := map[string]bool{}
	for _, c := range cols {
		if n, ok := rule.DDLColumn(c.Name, fold); ok {
			physical[c.Name] = pgPredicateColumn{p.quote(n), c}
			occupied[strings.ToLower(n)] = true
		}
	}
	for _, idx := range indexes {
		if idx.Predicate == "" || len(idx.Columns) == 0 {
			others = append(others, idx)
			continue
		}
		unique := !idx.NonUnique
		dest := fold(idx.Name)
		if p.family == "Oracle" {
			dest = fold(rule.TargetTable + "_" + idx.Name)
		}
		x := pgPartialIndex{name: fold(initialddl.BoundedIndexName(dest, maxLen)), unique: unique, desc: slices.Clone(idx.Desc), comment: attrs.IndexComments[idx.Name]}
		conditions := []string{}
		for _, col := range idx.Columns {
			n, ok := rule.DDLColumn(col, fold)
			if !ok {
				idx.WarnSkipped(rule.Source, "缺少目标映射列 "+col)
				break
			}
			x.columns = append(x.columns, n)
			c := physical[col]
			if unique && p.family != "MySQL" && c.source.Nullable {
				if p.family == "Oracle" && c.source.Category == 'S' {
					return nil, p, fmt.Errorf("index %s: Oracle cannot distinguish empty strings and NULL for nullable key %s", idx.Name, col)
				}
				conditions = append(conditions, c.name+" IS NOT NULL")
			}
		}
		if len(x.columns) != len(idx.Columns) {
			continue
		}
		if unique {
			predicate, err := pgIndexPredicate(idx.Predicate, p.family, physical)
			if err != nil {
				return nil, p, fmt.Errorf("index %s WHERE %s: %w", idx.Name, idx.Predicate, err)
			}
			condition := strings.Join(append([]string{predicate}, conditions...), " AND ")
			add := func(expr string) error {
				// Oracle does not permit two virtual columns with the same
				// expression. Indexes with identical conditions share this column.
				h := sha256.Sum256([]byte(expr))
				name := fold(fmt.Sprintf("tb_pi_%x", h[:9]))
				if occupied[strings.ToLower(name)] {
					return fmt.Errorf("partial index %s helper column %s collides with a mapped column", idx.Name, name)
				}
				x.helpers = append(x.helpers, pgIndexHelper{name, expr})
				x.columns = append(x.columns, name)
				return nil
			}
			// MySQL permits duplicate keys containing NULL. Oracle needs a non-NULL
			// marker even when all source key components are stored as empty strings.
			if p.family != "SQL Server" {
				if err := add("CASE WHEN " + condition + " THEN 1 ELSE NULL END"); err != nil {
					return nil, p, err
				}
			}
			// SQL Server and Oracle compare partially NULL composite keys. Give
			// each excluded row its own suffix using its complete NOT NULL row key.
			if p.family != "MySQL" {
				handle := key
				if len(handle) == 0 {
					handle = []string{externalsource.RowKeyColumn}
				}
				for _, k := range handle {
					n, ok := rule.DDLColumn(k, fold)
					if !ok {
						return nil, p, fmt.Errorf("index %s: missing row key %s", idx.Name, k)
					}
					if err := add("CASE WHEN " + condition + " THEN NULL ELSE " + p.quote(n) + " END"); err != nil {
						return nil, p, err
					}
				}
			}
		}
		p.indexes = append(p.indexes, x)
	}
	return others, p, nil
}

func (p *pgPartialPlan) checkMySQLIndexWidths(source string, shape initialShape) error {
	if len(p.indexes) == 0 {
		return nil
	}
	width := make(map[string]int, len(shape.columns))
	for _, c := range shape.columns {
		width[strings.ToLower(c.Name)] = mysqlIndexPartBytes(c.TypeName, 0)
	}
	var usable []pgPartialIndex
	for _, idx := range p.indexes {
		size := len(idx.helpers) // MySQL's membership column is a TINYINT.
		for _, c := range idx.columns[:len(idx.columns)-len(idx.helpers)] {
			size += width[strings.ToLower(c)]
		}
		if size > maxKeyBytes {
			if idx.unique {
				return fmt.Errorf("conditional unique index %s exceeds %d bytes on target", idx.name, maxKeyBytes)
			}
			initialddl.Index{Name: idx.name, NonUnique: true}.WarnSkipped(source, fmt.Sprintf("目标索引键超过 %d 字节限制", maxKeyBytes))
			continue
		}
		usable = append(usable, idx)
	}
	p.indexes = usable
	return nil
}

// A generated helper belongs to an index only after its expression and the
// ordered target key have been verified. Never treat it as a source row key.
func (p pgPartialPlan) validateUniqueShape(want *initialShape) {
	for _, i := range p.indexes {
		if i.unique {
			var cols []string
			for _, c := range i.columns {
				cols = append(cols, strings.ToLower(c))
			}
			want.unique = append(want.unique, cols)
		}
	}
}
func (p pgPartialPlan) oracleVirtualIndex(name string) bool {
	return p.family == "Oracle" && slices.ContainsFunc(p.indexes, func(i pgPartialIndex) bool { return i.unique && strings.EqualFold(i.name, name) })
}

type partialCatalogConn interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (p pgPartialPlan) helperDefinition(ctx context.Context, db partialCatalogConn, name string) (string, bool, error) {
	var query string
	switch p.family {
	case "SQL Server":
		query = "SELECT cc.definition FROM sys.columns c LEFT JOIN sys.computed_columns cc ON cc.object_id=c.object_id AND cc.column_id=c.column_id WHERE c.object_id=OBJECT_ID(QUOTENAME(@p1)+'.'+QUOTENAME(@p2)) AND c.name=@p3"
	case "Oracle":
		query = "SELECT DATA_DEFAULT, VIRTUAL_COLUMN FROM ALL_TAB_COLS WHERE OWNER=:1 AND TABLE_NAME=:2 AND COLUMN_NAME=:3"
	default:
		query = "SELECT GENERATION_EXPRESSION FROM information_schema.columns WHERE table_schema=? AND table_name=? AND column_name=?"
	}
	var definition sql.NullString
	args := []any{&definition}
	var virtual string
	if p.family == "Oracle" {
		args = append(args, &virtual)
	}
	err := db.QueryRowContext(ctx, query, p.schema, p.table, name).Scan(args...)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err == nil && p.family == "Oracle" && virtual != "YES" {
		return "", true, nil
	}
	// MySQL 8's information_schema escapes the delimiters of string
	// constants; the generated MySQL predicates use only hex digits in them.
	if p.family == "MySQL" {
		definition.String = strings.ReplaceAll(definition.String, `\'`, "'")
	}
	return definition.String, err == nil, err
}

var errPartialIndexDefinition = errors.New("different index definition")

func (p pgPartialPlan) matchIndex(ctx context.Context, db partialCatalogConn, idx pgPartialIndex) (bool, error) {
	var query string
	switch p.family {
	case "Oracle":
		query = `SELECT c.COLUMN_NAME, CASE WHEN i.UNIQUENESS='UNIQUE' THEN 1 ELSE 0 END,
 CASE WHEN c.DESCEND='DESC' THEN 1 ELSE 0 END, CASE WHEN i.STATUS='VALID' THEN 1 ELSE 0 END,e.COLUMN_EXPRESSION
 FROM ALL_INDEXES i JOIN ALL_IND_COLUMNS c ON c.INDEX_OWNER=i.OWNER AND c.INDEX_NAME=i.INDEX_NAME
 LEFT JOIN ALL_IND_EXPRESSIONS e ON e.INDEX_OWNER=c.INDEX_OWNER AND e.INDEX_NAME=c.INDEX_NAME AND e.COLUMN_POSITION=c.COLUMN_POSITION
 WHERE i.TABLE_OWNER=:1 AND i.TABLE_NAME=:2 AND i.INDEX_NAME=:3 ORDER BY c.COLUMN_POSITION`
	case "SQL Server":
		query = `SELECT c.name,i.is_unique,k.is_descending_key,
 CASE WHEN i.is_disabled=0 AND i.has_filter=0 AND i.type IN (1,2) THEN 1 ELSE 0 END
 FROM sys.indexes i JOIN sys.index_columns k ON k.object_id=i.object_id AND k.index_id=i.index_id
 JOIN sys.columns c ON c.object_id=k.object_id AND c.column_id=k.column_id
 WHERE i.object_id=OBJECT_ID(QUOTENAME(@p1)+'.'+QUOTENAME(@p2)) AND i.name=@p3 AND k.key_ordinal>0 ORDER BY k.key_ordinal`
	default:
		query = `SELECT COALESCE(COLUMN_NAME,''),NON_UNIQUE=0,COALESCE(COLLATION,'A')='D',
 SUB_PART IS NULL AND INDEX_TYPE='BTREE',INDEX_COMMENT FROM information_schema.statistics
 WHERE table_schema=? AND table_name=? AND index_name=? ORDER BY seq_in_index`
	}
	rows, err := db.QueryContext(ctx, query, p.schema, p.table, idx.name)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var col string
		var unique, desc, valid bool
		var comment string
		var oracleExpression sql.NullString
		fields := []any{&col, &unique, &desc, &valid}
		if p.family == "MySQL" {
			fields = append(fields, &comment)
		} else if p.family == "Oracle" {
			fields = append(fields, &oracleExpression)
		}
		if err := rows.Scan(fields...); err != nil {
			return false, err
		}
		if p.family == "MySQL" && idx.comment != "" && idx.comment != comment {
			return false, fmt.Errorf("index %s comment differs", idx.name)
		}
		// Oracle represents DESC on a plain column by a hidden expression
		// column. ALL_IND_EXPRESSIONS gives its original quoted identifier.
		if desc && n < len(idx.columns) && oracleExpression.String == p.quote(idx.columns[n]) {
			col = idx.columns[n]
		}
		if !valid || n >= len(idx.columns) || !strings.EqualFold(idx.columns[n], col) || unique != idx.unique || !p.ignoreDesc && desc != (n < len(idx.desc) && idx.desc[n]) {
			return false, fmt.Errorf("index %s: %w", idx.name, errPartialIndexDefinition)
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	if n != 0 && n != len(idx.columns) {
		return false, fmt.Errorf("index %s has %d key columns, expected %d: %w", idx.name, n, len(idx.columns), errPartialIndexDefinition)
	}
	return n != 0, nil
}

// Two partial access paths may become identical after dropping WHERE.
// Oracle permits only one ordinary index with that ordered column list.
func (p pgPartialPlan) oracleOrdinaryAlias(ctx context.Context, db partialCatalogConn, idx pgPartialIndex) (bool, error) {
	rows, err := db.QueryContext(ctx, `SELECT INDEX_NAME FROM ALL_INDEXES
 WHERE TABLE_OWNER=:1 AND TABLE_NAME=:2 AND UNIQUENESS='NONUNIQUE' AND STATUS='VALID'`, p.schema, p.table)
	if err != nil {
		return false, err
	}
	var candidates []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return false, err
		}
		candidates = append(candidates, name)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return false, err
	}
	for _, name := range candidates {
		idx.name = name
		ok, err := p.matchIndex(ctx, db, idx)
		if errors.Is(err, errPartialIndexDefinition) {
			continue
		}
		if err != nil || ok {
			return ok, err
		}
	}
	return false, nil
}

func (p pgPartialPlan) prepare(ctx context.Context, db partialCatalogConn, create bool) error {
	tbl := p.quote(p.schema) + "." + p.quote(p.table)
	for _, idx := range p.indexes {
		exists, err := p.matchIndex(ctx, db, idx)
		if err != nil {
			return err
		}
		if !create && !exists {
			continue
		}
		if !exists && !idx.unique && p.family == "Oracle" {
			exists, err = p.oracleOrdinaryAlias(ctx, db, idx)
			if err != nil {
				return err
			}
		}
		for _, h := range idx.helpers {
			def, found, err := p.helperDefinition(ctx, db, h.name)
			if err != nil {
				return err
			}
			if !found && create {
				col := p.quote(h.name)
				add := "ALTER TABLE " + tbl + " ADD " + col
				switch p.family {
				case "SQL Server":
					add += " AS (" + h.expr + ") PERSISTED"
				case "Oracle":
					add += " GENERATED ALWAYS AS (" + h.expr + ") VIRTUAL"
				default:
					add += " TINYINT GENERATED ALWAYS AS (" + h.expr + ") VIRTUAL COMMENT 'Conditional unique index membership'"
				}
				_, ddlErr := db.ExecContext(ctx, add)
				def, found, err = p.helperDefinition(ctx, db, h.name)
				if err != nil {
					return err
				}
				if !found && ddlErr != nil {
					return fmt.Errorf("index %s helper %s: %w", idx.name, h.name, ddlErr)
				}
			}
			if !found || !samePartialExpression(h.expr, def) {
				return fmt.Errorf("index %s: computed column %s differs: expected %s, found %s", idx.name, h.name, h.expr, def)
			}
		}
		if exists {
			continue
		}
		cols := make([]string, len(idx.columns))
		for i, n := range idx.columns {
			cols[i] = p.quote(n)
			if i < len(idx.desc) && idx.desc[i] && !p.ignoreDesc {
				cols[i] += " DESC"
			}
		}
		kind := "INDEX "
		if idx.unique {
			kind = "UNIQUE INDEX "
		}
		name := p.quote(idx.name)
		if p.family == "Oracle" {
			name = p.quote(p.schema) + "." + name
		}
		statement := "CREATE " + kind + name + " ON " + tbl + " (" + strings.Join(cols, ", ") + ")"
		if idx.comment != "" && p.family == "MySQL" {
			statement += " COMMENT " + initialddl.MySQLLiteral(idx.comment, p.noBackslash)
		}
		_, ddlErr := db.ExecContext(ctx, statement)
		ok, err := p.matchIndex(ctx, db, idx)
		if err != nil {
			return err
		}
		if !ok {
			if ddlErr != nil {
				return fmt.Errorf("create index %s: %w", idx.name, ddlErr)
			}
			return fmt.Errorf("target index %s missing after CREATE", idx.name)
		}
	}
	return nil
}

func (p pgPartialPlan) prepareComments(ctx context.Context, d sqltarget.Dialect, db *sql.DB, source string) error {
	for _, idx := range p.indexes {
		for _, h := range idx.helpers {
			if err := sqltarget.PrepareObjectComment(ctx, d, db, p.schema, p.table, "COLUMN", h.name, "Conditional unique index membership or excluded row identity"); err != nil {
				return err
			}
		}
		if idx.comment != "" {
			if p.family == "Oracle" {
				initialddl.Warn(source, "跳过索引注释 "+idx.name+"：Oracle 不支持普通索引注释")
				continue
			}
			if err := sqltarget.PrepareObjectComment(ctx, d, db, p.schema, p.table, "INDEX", idx.name, idx.comment); err != nil {
				return err
			}
		}
	}
	return nil
}
