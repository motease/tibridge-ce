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

package oracleschema

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// UniqueIndexes describes the primary key and the valid unique indexes of
// OWNER.TABLE, whose replicated columns are cols, in index name order, the
// primary key first. Unsafe tells why a TiDB unique key cannot hold one as
// Oracle does.
func UniqueIndexes(ctx context.Context, conn *sql.Conn, owner, table string, cols []Column) ([]externalsource.SourceUnique, error) {
	rows, err := conn.QueryContext(ctx, `SELECT i.INDEX_NAME, i.INDEX_TYPE,
       (SELECT COUNT(*) FROM ALL_CONSTRAINTS k WHERE k.OWNER = i.TABLE_OWNER AND k.TABLE_NAME = i.TABLE_NAME
          AND k.CONSTRAINT_TYPE = 'P' AND k.INDEX_NAME = i.INDEX_NAME), c.COLUMN_NAME
  FROM ALL_INDEXES i JOIN ALL_IND_COLUMNS c ON c.INDEX_OWNER = i.OWNER AND c.INDEX_NAME = i.INDEX_NAME
 WHERE i.TABLE_OWNER = :1 AND i.TABLE_NAME = :2 AND i.UNIQUENESS = 'UNIQUE' AND i.STATUS IN ('VALID', 'N/A')
 ORDER BY 3 DESC, i.INDEX_NAME, c.COLUMN_POSITION`, owner, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byName := make(map[string]Column, len(cols))
	for _, c := range cols {
		byName[c.Name] = c
	}
	var out []externalsource.SourceUnique
	for rows.Next() {
		var (
			name, typ, column string
			primary           int
		)
		if err := rows.Scan(&name, &typ, &primary, &column); err != nil {
			return nil, err
		}
		if len(out) == 0 || out[len(out)-1].Name != name {
			out = append(out, externalsource.SourceUnique{Name: name, Primary: primary != 0})
			if strings.HasPrefix(typ, "FUNCTION-BASED") {
				out[len(out)-1].Partial = true
				out[len(out)-1].Unsafe = "it is function-based, which a TiDB key over the columns is not"
			}
		}
		u := &out[len(out)-1]
		u.Columns = append(u.Columns, column)
		if u.Unsafe != "" {
			continue
		}
		c, ok := byName[column]
		switch t := strings.ToUpper(c.DataType); {
		case !ok:
			u.Unsafe = fmt.Sprintf("its column %s is not replicated", column)
		case strings.HasPrefix(t, "TIMESTAMP") && c.Scale > 6:
			u.Unsafe = fmt.Sprintf("its column %s is %s, whose digits below a microsecond TiDB does not keep", column, t)
		case t == "VARCHAR2" || t == "NVARCHAR2":
			u.Unsafe = fmt.Sprintf("its column %s is %s, whose trailing spaces Oracle compares and a TiDB key does not", column, t)
		}
	}
	return out, rows.Err()
}

// VirtualColumns lists the virtual columns of OWNER.TABLE, which are not
// replicated.
func VirtualColumns(ctx context.Context, conn *sql.Conn, owner, table string) ([]string, error) {
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME FROM ALL_TAB_COLS
 WHERE OWNER = :1 AND TABLE_NAME = :2 AND VIRTUAL_COLUMN = 'YES' AND HIDDEN_COLUMN = 'NO'
   AND NOT (`+xmlTypeColumns+`) ORDER BY COLUMN_ID`, owner, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
