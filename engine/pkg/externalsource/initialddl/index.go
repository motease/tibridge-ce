// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// Package initialddl holds the ordered secondary index definitions used during target preparation.
package initialddl

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// BoundedIndexName keeps a readable prefix and a stable suffix when the
// physical identifier exceeds the dialect's byte limit (at least 30 bytes).
func BoundedIndexName(name string, limit int) string {
	if len(name) <= limit {
		return name
	}
	digest := sha256.Sum256([]byte(name))
	suffix := fmt.Sprintf("_%x", digest[:6])
	prefix := name[:limit-len(suffix)]
	for !utf8.ValidString(prefix) {
		prefix = prefix[:len(prefix)-1]
	}
	return prefix + suffix
}

type Index struct {
	Predicate string // PostgreSQL partial index, as deparsed by pg_get_expr.
	Comment   string
	Name      string
	Columns   []string
	NonUnique bool
	Prefix    []int
	Desc      []bool
}

type Catalog interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// Each catalog returns whole indexes in key order. An unsupported member
// invalidates the entire index, including members already read.
func Read(ctx context.Context, db Catalog, query string, args ...any) ([]Index, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Index
	var last string
	var skip bool
	for rows.Next() {
		var name, column string
		var ordinary, descending, unsupported bool
		var prefix int
		if err := rows.Scan(&name, &column, &ordinary, &prefix, &descending, &unsupported); err != nil {
			return nil, err
		}
		if last != name || len(out) == 0 {
			out = append(out, Index{Name: name, NonUnique: ordinary})
			last = name
			skip = false
		}
		idx := &out[len(out)-1]
		if skip || unsupported || column == "" {
			idx.Columns = nil
			skip = true
			continue
		}
		idx.Columns = append(idx.Columns, column)
		idx.Prefix = append(idx.Prefix, prefix)
		idx.Desc = append(idx.Desc, descending)
	}
	return out, rows.Err()
}

func (idx Index) WarnSkipped(source, reason string) {
	kind := "普通索引"
	if !idx.NonUnique {
		kind = "唯一索引"
	}
	Warn(source, fmt.Sprintf("跳过%s %s：%s", kind, idx.Name, reason))
}

func (idx Index) Definition() string {
	quote := func(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }
	parts := make([]string, len(idx.Columns))
	for i, c := range idx.Columns {
		parts[i] = quote(c)
		if i < len(idx.Prefix) && idx.Prefix[i] > 0 {
			parts[i] += fmt.Sprintf("(%d)", idx.Prefix[i])
		}
		if i < len(idx.Desc) && idx.Desc[i] {
			parts[i] += " DESC"
		}
	}
	kind := "UNIQUE KEY"
	if idx.NonUnique {
		kind = "KEY"
	}
	return kind + " " + quote(idx.Name) + " (" + strings.Join(parts, ", ") + ")"
}

const MySQLIndexes = `SELECT INDEX_NAME, COALESCE(COLUMN_NAME,''), NON_UNIQUE, COALESCE(SUB_PART,0), COALESCE(COLLATION,'A')='D', INDEX_TYPE <> 'BTREE'
 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=?
 ORDER BY INDEX_NAME, SEQ_IN_INDEX`

const OracleOrdinary = `SELECT i.INDEX_NAME, c.COLUMN_NAME, 1, 0, CASE WHEN c.DESCEND='DESC' THEN 1 ELSE 0 END, 0
 FROM ALL_INDEXES i JOIN ALL_IND_COLUMNS c ON c.INDEX_OWNER=i.OWNER AND c.INDEX_NAME=i.INDEX_NAME
 WHERE i.TABLE_OWNER=:1 AND i.TABLE_NAME=:2 AND i.UNIQUENESS='NONUNIQUE' AND i.INDEX_TYPE='NORMAL'
 AND i.STATUS IN ('VALID','N/A')
 ORDER BY i.INDEX_NAME,c.COLUMN_POSITION`

const SQLServerOrdinary = `SELECT i.name, c.name, 1, 0, ic.is_descending_key, c.is_computed
 FROM sys.indexes i JOIN sys.index_columns ic ON i.object_id=ic.object_id AND i.index_id=ic.index_id
 JOIN sys.columns c ON c.object_id=ic.object_id AND c.column_id=ic.column_id
 WHERE i.object_id=@p1 AND i.type IN (1,2) AND i.is_unique=0 AND i.has_filter=0 AND i.is_disabled=0
 AND i.is_hypothetical=0 AND ic.key_ordinal>0 ORDER BY i.index_id,ic.key_ordinal`

// MySQLKeys separates the declared primary key from the secondary indexes.
// Catalog order is the key order even when the snapshot uses another index.
func MySQLKeys(indexes []Index, explicitKey bool) ([]string, []Index, error) {
	for i, idx := range indexes {
		if idx.Name != "PRIMARY" {
			continue
		}
		if !explicitKey && (len(idx.Columns) == 0 || slices.ContainsFunc(idx.Prefix, func(n int) bool { return n > 0 })) {
			return nil, nil, errors.New("prefix or expression primary key requires an explicit complete row key")
		}
		return idx.Columns, slices.Concat(indexes[:i], indexes[i+1:]), nil
	}
	return nil, indexes, nil
}
