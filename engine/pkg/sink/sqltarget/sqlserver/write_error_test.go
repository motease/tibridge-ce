// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqlserver

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

func TestClassifyWriteErrorChecksTheDatabaseAndRedactsRowValues(t *testing.T) {
	d := New()
	d.database = "db"
	const value = "synthetic-row-value"
	target := &sqltarget.TargetTable{Schema: "replica", Name: "text",
		Columns: []sqltarget.TargetColumn{{Name: "National Variable"}}}
	for _, tc := range []struct {
		number int32
		reason string
		column string
		stop   bool
	}{
		{2628, "String or binary data would be truncated in table 'db.replica.text', column 'National Variable'. Truncated value: '" + value + "'.", "National Variable", true},
		{515, "Cannot insert the value NULL into column 'National Variable', table 'db.replica.text'; column does not allow nulls.", "National Variable", true},
		{2628, "String or binary data would be truncated in table 'other_db.replica.text', column 'National Variable'.", "", true},
		{2628, "String or binary data would be truncated in table 'DB.replica.text', column 'National Variable'.", "", true},
		{2628, "String or binary data would be truncated in table 'replica.text', column 'National Variable'.", "", true},
		{2628, "String or binary data would be truncated in table 'db.replica.trigger_table', column 'National Variable'.", "", true},
		{2628, "String or binary data would be truncated in table 'db.replica.text', column 'unknown column'.", "", true},
		{8152, "String or binary data would be truncated.", "", true},
		{1205, "Deadlock victim", "", false},
	} {
		err := fmt.Errorf("execute statement: %w", mssql.Error{Number: tc.number, Message: tc.reason})
		column, safe := d.ClassifyWriteError(err, target)
		if column != tc.column || (safe != nil) != tc.stop {
			t.Errorf("%d: got (%q,%v), want (%q,%v)", tc.number, column, safe, tc.column, tc.stop)
		}
		if safe != nil {
			var cause mssql.Error
			if !errors.As(safe, &cause) || cause.Number != tc.number || strings.Contains(fmt.Sprintf("%+v", safe), value) {
				t.Errorf("%d: classification lost the driver code or exposed the payload: %v", tc.number, safe)
			}
		}
	}
	outer := mssql.Error{Number: 3621, Message: "statement terminated", All: []mssql.Error{{
		Number:  2628,
		Message: "in table 'db.replica.text', column 'National Variable'. Truncated value: '" + value + "'.",
	}}}
	for _, dialect := range []*Dialect{d, New()} {
		column, safe := dialect.ClassifyWriteError(outer, target)
		if (dialect == d && column != "National Variable") || (dialect != d && column != "") {
			t.Errorf("unexpected column attribution with database %q: %q", dialect.database, column)
		}
		var cause mssql.Error
		if !errors.As(safe, &cause) || cause.Number != 2628 || len(cause.All) != 0 || strings.Contains(cause.Message, value) {
			t.Errorf("batch did not get a sanitized truncation error: %v", safe)
		}
	}
}
