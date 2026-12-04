// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package watermark

import (
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
)

// PruneOracleBaseColumns applies a compiler-proven exclusion to every read of
// a View's base table, including full scans whose requested column list is nil.
// The caller must prove query lineage; capture identity and polling columns
// are checked again here before changing either public or dialect metadata.
func PruneOracleBaseColumns(c *Captured, ignored, bindings []string) error {
	if len(ignored) == 0 {
		return nil
	}
	t := c.Table
	ot, ok := t.impl.(*oracleTable)
	if !ok || t.View || t.RowKey || len(t.Key) == 0 {
		return fmt.Errorf("cannot prune columns of %s without a keyed Oracle base table", t.Source)
	}
	skip := make(map[string]bool, len(ignored))
	for _, name := range ignored {
		skip[strings.ToUpper(name)] = true
	}
	for _, required := range [][]string{t.Key, t.SnapshotKey, bindings, {c.Strategy.Column}} {
		for _, name := range required {
			if skip[strings.ToUpper(name)] {
				return fmt.Errorf("cannot prune required capture column %s.%s", t.Source, name)
			}
		}
	}
	var columns []Column
	var physical []oracleschema.Column
	for _, col := range t.Columns {
		if !skip[strings.ToUpper(col.Name)] {
			columns = append(columns, col)
		}
	}
	for _, col := range ot.cols {
		if !skip[strings.ToUpper(col.Name)] {
			physical = append(physical, col)
		}
	}
	copy := *ot
	copy.cols = physical
	t.Columns, t.impl = columns, &copy
	return nil
}
