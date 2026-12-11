// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqlserver

import (
	"fmt"
	"regexp"
	"strings"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

var truncatedColumn = regexp.MustCompile(`(?i)\bin table '((?:[^']|'')+)', column '((?:[^']|'')+)'[.]`)
var rejectedNullColumn = regexp.MustCompile(`(?i)\binto column '((?:[^']|'')+)', table '((?:[^']|'')+)';`)

// ClassifyWriteError extracts a column and a safe error for deterministic
// rejections. The driver text can include the original row value.
func (d *Dialect) ClassifyWriteError(err error, target *sqltarget.TargetTable) (string, error) {
	var failure mssql.Error
	if !errors.As(err, &failure) {
		return "", nil
	}
	// A batch may end with a separate error after returning the truncation.
	if failure.Number != 2628 {
		for _, cause := range failure.All {
			if cause.Number == 2628 {
				failure = cause
				break
			}
		}
	}
	var message, table, column string
	switch failure.Number {
	case 2628:
		message = "String or binary data would be truncated."
		if match := truncatedColumn.FindStringSubmatch(failure.Message); match != nil {
			table, column = match[1], match[2]
		}
	case 515:
		message = "Cannot insert the value NULL into a NOT NULL column."
		if match := rejectedNullColumn.FindStringSubmatch(failure.Message); match != nil {
			column, table = match[1], match[2]
		}
	case 8152:
		message = "String or binary data would be truncated."
	default:
		return "", nil
	}
	safe := mssql.Error{Number: failure.Number, State: failure.State, Class: failure.Class,
		Message: fmt.Sprintf("SQL Server error %d: %s", failure.Number, message)}
	table = strings.ReplaceAll(table, "''", "'")
	column = strings.ReplaceAll(column, "''", "'")
	// Triggers may fail on a different database's identically named table.
	if target != nil && d.database != "" && strings.Count(table, ".") == 2 &&
		table == d.database+"."+target.Schema+"."+target.Name {
		for _, c := range target.Columns {
			if c.Name == column {
				return c.Name, safe
			}
		}
	}
	return "", safe
}
