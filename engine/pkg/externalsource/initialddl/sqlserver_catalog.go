// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"context"
	"database/sql"
)

const sqlServerAttributesSQL = `SELECT c.name,COALESCE(CONVERT(nvarchar(max),tp.value),N''),
COALESCE(CONVERT(nvarchar(max),cp.value),N''),OBJECT_DEFINITION(c.default_object_id),c.default_object_id,c.is_identity,
CONVERT(varchar(50),ic.seed_value),CONVERT(varchar(50),ic.increment_value),CONVERT(varchar(50),ic.last_value)
FROM sys.columns c
LEFT JOIN sys.extended_properties tp ON tp.class=1 AND tp.major_id=c.object_id AND tp.minor_id=0 AND tp.name=N'MS_Description'
LEFT JOIN sys.extended_properties cp ON cp.class=1 AND cp.major_id=c.object_id AND cp.minor_id=c.column_id AND cp.name=N'MS_Description'
LEFT JOIN sys.identity_columns ic ON ic.object_id=c.object_id AND ic.column_id=c.column_id
WHERE c.object_id=@p1 ORDER BY c.column_id`

func ReadSQLServerAttributes(ctx context.Context, db Catalog, objectID int64) (Attributes, error) {
	rows, err := db.QueryContext(ctx, sqlServerAttributesSQL, objectID)
	if err != nil {
		return Attributes{}, err
	}
	defer rows.Close()
	a := Attributes{Columns: map[string]ColumnAttributes{}, IndexComments: map[string]string{}}
	for rows.Next() {
		var name string
		var col ColumnAttributes
		var def, start, step, last sql.NullString
		var defaultID int64
		var identity bool
		if err := rows.Scan(&name, &a.Comment, &col.Comment, &def, &defaultID, &identity, &start, &step, &last); err != nil {
			return Attributes{}, err
		}
		if defaultID != 0 && !def.Valid || identity && (!start.Valid || !step.Valid) {
			col.Default = Default{NativeExpression, "SQL Server metadata is not visible; grant VIEW DEFINITION for column " + name}
			a.Columns[name] = col
			continue
		}
		if def.Valid {
			col.Default = ParseScalar(def.String)
			if col.Default.Kind == NativeExpression {
				col.Default = SourceFunction("SQL Server", def.String)
			}
		}
		if start.Valid {
			g := &Generator{Source: "IDENTITY", Start: start.String, Increment: step.String, Next: start.String}
			if last.Valid {
				g.Next, err = NextAllocation(last.String, step.String, true)
				if err != nil {
					return Attributes{}, err
				}
			}
			col.Generator = g
		}
		a.Columns[name] = col
	}
	if err := rows.Err(); err != nil {
		return Attributes{}, err
	}
	indices, err := db.QueryContext(ctx, `SELECT i.name,CONVERT(nvarchar(max),p.value),i.is_primary_key
FROM sys.indexes i JOIN sys.extended_properties p ON p.class=7 AND p.major_id=i.object_id AND p.minor_id=i.index_id
WHERE i.object_id=@p1 AND p.name=N'MS_Description' AND p.value IS NOT NULL`, objectID)
	if err != nil {
		return Attributes{}, err
	}
	defer indices.Close()
	for indices.Next() {
		var name, comment string
		var primary bool
		if err := indices.Scan(&name, &comment, &primary); err != nil {
			return Attributes{}, err
		}
		if primary {
			a.PrimaryComment = comment
		} else {
			a.IndexComments[name] = comment
		}
	}
	return a, indices.Err()
}
