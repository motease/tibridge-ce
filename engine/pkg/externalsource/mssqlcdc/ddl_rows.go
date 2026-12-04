// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
package mssqlcdc

import (
	"context"
	"database/sql"
	"encoding/json"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
)

const ddlCaptureColumnsSQL = `SELECT cc.column_id,CONVERT(varbinary(256),cc.column_name),c.system_type_id,c.user_type_id,c.max_length,c.precision,c.scale,c.collation_name
 FROM cdc.captured_columns cc JOIN sys.columns c ON c.object_id=cc.object_id AND c.name=cc.column_name
 WHERE cc.object_id=@p1 ORDER BY cc.column_id`

func verifyDDLNativeLayout(ctx context.Context, tx *sql.Tx, capture ddlCaptureIdentity, catalog ddlTableCatalog) error {
	rows, err := tx.QueryContext(ctx, ddlCaptureColumnsSQL, capture.ObjectID)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "read original native CDC layout")
	}
	index := 0
	for rows.Next() {
		var id, typeID, userTypeID int
		var length, precision, scale int64
		var raw []byte
		var collation sql.NullString
		if err := rows.Scan(&id, &raw, &typeID, &userTypeID, &length, &precision, &scale, &collation); err != nil {
			rows.Close()
			return errors.WrapError(errors.ErrExternalSourceCapture, err, "scan original native CDC layout")
		}
		name, err := CommonNVarChar(raw)
		if err != nil {
			rows.Close()
			return err
		}
		if index >= len(catalog.Columns) {
			rows.Close()
			return errSchema("native CDC has extra historical columns")
		}
		original := catalog.Columns[index]
		expectedCollation := ""
		if original.Collation != nil {
			expectedCollation = *original.Collation
		}
		// CDC image columns may be nullable even for a nonnullable source column.
		if original.Ordinal != id || original.Name != name || original.TypeID != typeID || original.UserTypeID != userTypeID || original.MaxLength != length || original.Precision != precision || original.Scale != scale || expectedCollation != collation.String {
			rows.Close()
			return errSchema("native CDC physical column types differ from frozen historical layout")
		}
		index++
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "finish original native CDC layout")
	}
	if err := rows.Close(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "close original native CDC layout")
	}
	if index != len(catalog.Columns) {
		return errSchema("native CDC historical columns are missing")
	}
	return nil
}
func ddlScalarExpressions(table txnfile.TableSchema) []string {
	expressions := make([]string, 0, len(table.Columns))
	for _, column := range table.Columns {
		expression := quoteIdent(column.Name)
		switch column.Kind {
		case "text":
			expression = "CONVERT(varbinary(max)," + expression + ")"
		case "decimal":
			expression = "CONVERT(varchar(80)," + expression + ")"
		case "datetime":
			expression = "CONVERT(varchar(40)," + expression + ",121)"
		}
		expressions = append(expressions, expression)
	}
	return expressions
}
func decodeDDLScalars(table txnfile.TableSchema, values []any) ([]byte, []externalsource.Column, error) {
	if len(values) != len(table.Columns) {
		return nil, nil, errSchema("native row requires its whole frozen layout")
	}
	image := map[string]any{}
	for i, column := range table.Columns {
		value := values[i]
		if value == nil {
			image[column.Name] = nil
			continue
		}
		switch column.Kind {
		case "text":
			text, err := CommonNVarChar(value)
			if err != nil {
				return nil, nil, err
			}
			value = text
		case "decimal", "datetime":
			switch v := value.(type) {
			case string:
				value = v
			case []byte:
				if !utf8.Valid(v) {
					return nil, nil, errSchema("native DDL scalar text is invalid")
				}
				value = string(v)
			default:
				return nil, nil, errSchema("native DDL scalar was converted by the driver")
			}
		case "binary":
			if _, ok := value.([]byte); !ok {
				return nil, nil, errSchema("native DDL binary row is not raw bytes")
			}
		}
		image[column.Name] = value
	}
	encoded, err := json.Marshal(image)
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "encode native DDL original row")
	}
	columns, err := decodeDDLImage(encoded, table)
	if err != nil {
		return nil, nil, err
	}
	return encoded, columns, nil
}
