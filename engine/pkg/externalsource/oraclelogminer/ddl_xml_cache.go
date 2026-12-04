// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"reflect"
	"slices"
)

const (
	ddlXMLCacheMaxBytes   = 1 << 20
	ddlXMLCacheMaxEntries = 64
)

// ddlXMLCache belongs to one bounded recovery/verification operation. Cache
// admission changes no input validation: the exact XML is the key, event byte
// and identity checks still run. Ordinary callers receive independent rows;
// private history builds may reuse read-only rows until freezing their output.
type ddlXMLCache struct {
	rows           map[string][]ddlXMLRow
	bytes          int
	privateHistory bool
}

func newDDLXMLCache() *ddlXMLCache {
	return &ddlXMLCache{rows: make(map[string][]ddlXMLRow)}
}

// newDDLHistoryXMLCache is confined to one history build. Parsed events never
// escape that operation: schema conversion copies scalar attributes and history
// append freezes every runtime table. Its cached rows are only read internally.
func newDDLHistoryXMLCache() *ddlXMLCache {
	c := newDDLXMLCache()
	c.privateHistory = true
	return c
}

func cloneDDLXMLRows(rows []ddlXMLRow) []ddlXMLRow {
	cloned := slices.Clone(rows)
	for i := range cloned {
		if cloned[i].Precision != nil {
			v := *cloned[i].Precision
			cloned[i].Precision = &v
		}
		if cloned[i].Scale != nil {
			v := *cloned[i].Scale
			cloned[i].Scale = &v
		}
	}
	return cloned
}

func (c *ddlXMLCache) decode(document string) ([]ddlXMLRow, error) {
	if c != nil {
		if rows, ok := c.rows[document]; ok {
			if c.privateHistory {
				return rows, nil
			}
			return cloneDDLXMLRows(rows), nil
		}
	}
	rows, err := ddlXMLRows(document)
	if err != nil || c == nil {
		return rows, err
	}
	// Charge the original XML, decoded strings, row structs, integer pointers
	// and entry overhead as an admission estimate, not an exact heap limit.
	// A separate entry cap bounds small-document map growth.
	size := 2*len(document) + len(rows)*(int(reflect.TypeOf(ddlXMLRow{}).Size())+16) + 64
	if len(c.rows) >= ddlXMLCacheMaxEntries || size > ddlXMLCacheMaxBytes-c.bytes {
		return rows, nil
	}
	if c.privateHistory {
		c.rows[document] = rows
	} else {
		c.rows[document] = cloneDDLXMLRows(rows)
	}
	c.bytes += size
	return rows, nil
}
