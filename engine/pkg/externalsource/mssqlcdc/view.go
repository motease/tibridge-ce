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

package mssqlcdc

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

// Queryer runs queries on a *sql.DB, *sql.Conn or *sql.Tx.
type Queryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// ViewDefinition is the definition of a View as the server stores it, which
// a View applier requires it to keep.
func ViewDefinition(ctx context.Context, q Queryer, schema, name string) (_ string, err error) {
	defer func() { err = ClassifyError(err) }()
	var definition sql.NullString
	err = q.QueryRowContext(ctx, `SELECT sm.definition FROM sys.sql_modules sm
 JOIN sys.objects o ON o.object_id = sm.object_id
 JOIN sys.schemas s ON s.schema_id = o.schema_id
 WHERE o.type = 'V' AND s.name = @p1 AND o.name = @p2`, schema, name).Scan(&definition)
	if err == sql.ErrNoRows {
		return "", errSchema(fmt.Sprintf("View %s.%s does not exist or the capture user cannot see it", schema, name))
	}
	if err != nil {
		return "", err
	}
	if !definition.Valid || definition.String == "" {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("the definition of View %s.%s is hidden: it was created WITH ENCRYPTION, or the capture user "+
				"lacks the VIEW DEFINITION permission", schema, name))
	}
	return definition.String, nil
}

// suppliedPrefix starts the stand-in of SuppliedView.
const suppliedPrefix = "supplied definition; View modified and columns: "

// SuppliedView returns the stand-in of the definition of a View that the
// capture user cannot read, which the mapping supplies: without the VIEW
// DEFINITION permission sys.sql_modules hides the definition, while
// sys.objects shows when the View was last altered and sys.columns its
// columns. A View keeps it until it is altered, replaced or dropped
// (CheckViewDefinition).
func SuppliedView(ctx context.Context, q Queryer, schema, name string) (_ string, err error) {
	defer func() { err = ClassifyError(err) }()
	var stand sql.NullString
	err = q.QueryRowContext(ctx, `SELECT CONVERT(VARCHAR(30), o.modify_date, 126) + ';' + ISNULL((
 SELECT ',' + c.name + ' ' + TYPE_NAME(c.user_type_id) + '(' + CAST(c.max_length AS VARCHAR(10)) + ',' +
  CAST(c.precision AS VARCHAR(10)) + ',' + CAST(c.scale AS VARCHAR(10)) + ')' + CAST(c.is_nullable AS VARCHAR(1))
 FROM sys.columns c WHERE c.object_id = o.object_id ORDER BY c.column_id FOR XML PATH('')), '')
FROM sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id
WHERE o.type = 'V' AND s.name = @p1 AND o.name = @p2`, schema, name).Scan(&stand)
	if err == sql.ErrNoRows {
		return "", errSchema(fmt.Sprintf("View %s.%s does not exist or the capture user cannot see it", schema, name))
	}
	if err != nil {
		return "", err
	}
	return suppliedPrefix + stand.String, nil
}

// IsSuppliedView reports whether the definition a View must keep is the
// stand-in of SuppliedView.
func IsSuppliedView(definition string) bool {
	return strings.HasPrefix(definition, suppliedPrefix)
}

// CheckViewDefinition fails when the View no longer has the definition its
// rows must follow: it was replaced or dropped.
func CheckViewDefinition(ctx context.Context, q Queryer, schema, name, definition string) error {
	if IsSuppliedView(definition) {
		current, err := SuppliedView(ctx, q, schema, name)
		if err != nil {
			return err
		}
		if current != definition {
			return errSchema(fmt.Sprintf("View %s.%s was altered, replaced or dropped, and its target rows follow the "+
				"definition the mapping supplies; supply its new definition and delete the checkpoint to copy it again", schema, name))
		}
		return nil
	}
	current, err := ViewDefinition(ctx, q, schema, name)
	if err != nil {
		return err
	}
	if current != definition {
		return errSchema(fmt.Sprintf("View %s.%s was replaced or dropped; restore its definition and restart, "+
			"or delete the checkpoint to copy the new definition", schema, name))
	}
	return nil
}
