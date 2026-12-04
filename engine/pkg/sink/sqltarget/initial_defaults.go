// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqltarget

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
)

// VerifyInitialDefaults reads defaults on all mapped columns in a single
// catalog query. Ignore extra target-owned columns.
func VerifyInitialDefaults(ctx context.Context, d Dialect, db *sql.DB, t *TargetTable, attrs initialddl.Attributes) error {
	want := map[string]initialddl.Default{}
	for _, physical := range t.Columns {
		col, mapped := attrs.Columns[physical.Name]
		if !mapped || col.Generator != nil {
			continue
		}
		if physical.Identity {
			return fmt.Errorf("target %s.%s column %s has an unexpected identity", t.Schema, t.Name, physical.Name)
		}
		if col.Default.Kind != initialddl.NoDefault || physical.HasDefault {
			want[physical.Name] = col.Default
		}
	}
	if len(want) == 0 {
		return nil
	}
	var query string
	var checkOnNull bool
	switch d.Name() {
	case "PostgreSQL":
		query = `SELECT a.attname,pg_get_expr(v.adbin,v.adrelid) FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid JOIN pg_namespace n ON n.oid=c.relnamespace LEFT JOIN pg_attrdef v ON v.adrelid=c.oid AND v.adnum=a.attnum WHERE n.nspname=$1 AND c.relname=$2 AND a.attnum>0 AND NOT a.attisdropped`
	case "SQL Server":
		query = `SELECT c.name,OBJECT_DEFINITION(c.default_object_id) FROM sys.columns c JOIN sys.tables t ON t.object_id=c.object_id JOIN sys.schemas s ON s.schema_id=t.schema_id WHERE s.name=@p1 AND t.name=@p2`
	case "Oracle":
		query = "SELECT COLUMN_NAME,DATA_DEFAULT FROM ALL_TAB_COLS WHERE OWNER=:1 AND TABLE_NAME=:2 AND HIDDEN_COLUMN='NO'"
		for _, a := range attrs.Columns {
			if a.DefaultOnNull {
				checkOnNull = true
				break
			}
		}
		if checkOnNull {
			query = strings.Replace(query, "COLUMN_NAME,DATA_DEFAULT", "COLUMN_NAME,DEFAULT_ON_NULL,DATA_DEFAULT", 1)
		}
	default:
		return fmt.Errorf("cannot verify %s defaults", d.Name())
	}
	rows, err := db.QueryContext(ctx, query, t.Schema, t.Name)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var expr sql.NullString
		var onNull sql.NullString
		fields := []any{&name}
		if checkOnNull {
			fields = append(fields, &onNull)
		}
		if err := rows.Scan(append(fields, &expr)...); err != nil {
			return err
		}
		expected, ok := want[name]
		if !ok {
			continue
		}
		delete(want, name)
		if checkOnNull && (onNull.String == "YES") != attrs.Columns[name].DefaultOnNull {
			return fmt.Errorf("target %s.%s column %s DEFAULT ON NULL differs", t.Schema, t.Name, name)
		}
		if !defaultMatches(d.Name(), expected, expr) {
			return fmt.Errorf("target %s.%s column %s default differs: expected %q, actual %q", t.Schema, t.Name, name, expected.Value, expr.String)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(want) != 0 {
		return fmt.Errorf("missing mapped columns with defaults in target catalog for %s.%s", t.Schema, t.Name)
	}
	return nil
}

func defaultMatches(target string, want initialddl.Default, expr sql.NullString) bool {
	if !expr.Valid {
		return want.Kind == initialddl.NullDefault || want.Kind == initialddl.NoDefault
	}
	s := strings.TrimSpace(expr.String)
	if initialddl.PortableFunctionMatches(target, want, s) {
		return true
	}
	got := initialddl.CatalogLiteral(target, want, s)
	if want.Kind == initialddl.NoDefault {
		return got.Kind == initialddl.NullDefault
	}
	if want.Kind == initialddl.BooleanDefault && got.Kind == initialddl.NumberDefault {
		return (want.Value == "true" && got.Value == "1") || (want.Value == "false" && got.Value == "0")
	}
	if want.Kind == initialddl.NumberDefault && got.Kind == initialddl.NumberDefault {
		w, ok := new(big.Rat).SetString(want.Value)
		g, valid := new(big.Rat).SetString(got.Value)
		return ok && valid && w.Cmp(g) == 0
	}
	return want == got
}
