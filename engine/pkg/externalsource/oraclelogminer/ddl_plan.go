// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"bytes"
	"maps"
	"slices"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
)

type oracleDDLIdentity struct {
	object            uint64
	table             string
	columnID, segment int
}

func oracleDDLIdentities(event ddlProducerEvent) (map[string]oracleDDLIdentity, error) {
	out := map[string]oracleDDLIdentity{}
	for _, kind := range []string{"OBJECT", "INDEX", "COLUMN"} {
		rows, err := event.catalogRows(kind)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			var key string
			var value oracleDDLIdentity
			switch kind {
			case "OBJECT":
				key = "T:" + row.Owner + "." + row.ObjectName
				value.object = row.Object
			case "INDEX":
				key = "I:" + row.IndexOwner + "." + row.IndexName
				value = oracleDDLIdentity{object: row.IndexObject, table: row.TableOwner + "." + row.Table}
			case "COLUMN":
				// Internal columns can be created by a business ADD DEFAULT.
				// They remain in physical layouts, not in logical DDL identity.
				if row.Hidden == "YES" && row.UserGenerated == "NO" {
					continue
				}
				key = "C:" + row.Owner + "." + row.Table + ":" + row.Column
				value = oracleDDLIdentity{table: row.Owner + "." + row.Table, columnID: row.ColumnID, segment: row.Segment}
			}
			if prior, ok := out[key]; ok && (kind != "INDEX" || prior != value) {
				return nil, errSchema("Oracle frozen catalog repeats a native identity")
			}
			out[key] = value
		}
	}
	return out, nil
}

func oracleDDLIdentityChange(before, after ddlProducerEvent, op txnfile.SchemaOperation, indexOwner string) error {
	old, err := oracleDDLIdentities(before)
	if err != nil {
		return err
	}
	next, err := oracleDDLIdentities(after)
	if err != nil {
		return err
	}
	expected := maps.Clone(old)
	switch op.Kind {
	case "create-table":
		if _, ok := old["T:"+op.Table]; ok {
			return errSchema("Oracle CREATE reuses a prior table")
		}
		for key, value := range next {
			if key == "T:"+op.Table || value.table == op.Table {
				expected[key] = value
			}
		}
	case "drop-table":
		for key, value := range old {
			if key == "T:"+op.Table || value.table == op.Table {
				delete(expected, key)
			}
		}
	case "rename-table":
		value, ok := expected["T:"+op.Table]
		if !ok {
			return errSchema("Oracle RENAME lacks its original table identity")
		}
		delete(expected, "T:"+op.Table)
		expected["T:"+op.NewTable] = value
		for key, value := range old {
			if value.table == op.Table {
				value.table = op.NewTable
				if strings.HasPrefix(key, "C:") {
					delete(expected, key)
					key = "C:" + op.NewTable + strings.TrimPrefix(key, "C:"+op.Table)
				}
				expected[key] = value
			}
		}
	case "add-column":
		expected["C:"+op.Table+":"+op.Column] = next["C:"+op.Table+":"+op.Column]
	case "drop-column":
		delete(expected, "C:"+op.Table+":"+op.Column)
	case "rename-column":
		key := "C:" + op.Table + ":" + op.Column
		value, ok := expected[key]
		if !ok {
			return errSchema("Oracle column rename lacks its original segment")
		}
		delete(expected, key)
		expected["C:"+op.Table+":"+op.NewColumn] = value
	case "add-index":
		key := "I:" + indexOwner + "." + op.Index
		expected[key] = next[key]
	case "drop-index":
		delete(expected, "I:"+indexOwner+"."+op.Index)
	case "rename-index":
		key := "I:" + indexOwner + "." + op.Index
		value, ok := expected[key]
		if !ok {
			return errSchema("Oracle index rename lacks its original object")
		}
		delete(expected, key)
		expected["I:"+indexOwner+"."+op.NewIndex] = value
	}
	if !maps.Equal(expected, next) {
		return errSchema("Oracle DDL native identities differ beyond the declared operation")
	}
	return nil
}

// planOracleCommonDDL uses the first BEFORE event as the original user intent.
// Recursive CREATE UNIQUE INDEX events may only supply the new table's exact
// primary index. The complete immutable after catalog must match the plan.
func planOracleCommonDDL(events []ddlProducerEvent, afterEvent ddlProducerEvent, sourceID string, namespaces []string, charset, ncharset string) (before, after txnfile.Schema, operations []txnfile.SchemaOperation, err error) {
	if len(events) == 0 || len(events) > 2 {
		return before, after, nil, errSchema("Oracle DDL commit requires one root and at most one recursive primary index")
	}
	if events[0].Binding == "" || afterEvent.Binding != events[0].Binding {
		return before, after, nil, errSchema("Oracle DDL catalogs have different producer bindings")
	}
	before, err = commonOracleDDLSchema(events[0], sourceID, namespaces, charset, ncharset)
	if err != nil {
		return
	}
	after, err = commonOracleDDLSchema(afterEvent, sourceID, namespaces, charset, ncharset)
	if err != nil {
		return
	}
	intents := make([]oracleDDLIntent, len(events))
	for i, event := range events {
		parts := strings.Split(event.Event, ":")
		if event.ID == 0 || event.Binding != events[0].Binding || len(parts) != 5 || parts[0] != "BEFORE" || !oraclebidir.CommonIdentifier(parts[2]) || !slices.Contains(namespaces, parts[2]) || i > 0 && event.ID <= events[i-1].ID {
			err = errSchema("Oracle DDL requires ordered native BEFORE identities in scope")
			return
		}
		sql := strings.TrimSpace(strings.TrimSuffix(event.SQL, "\x00"))
		if i > 0 && strings.HasSuffix(strings.ToUpper(sql), " NOPARALLEL") {
			sql = strings.TrimSpace(sql[:len(sql)-len(" NOPARALLEL")])
		}
		intents[i], err = parseOracleDDLIntent(sql, parts[2])
		if err != nil {
			return
		}
		intent := intents[i]
		op := intent.operation
		expectedAction := strings.ToUpper(strings.Split(op.Kind, "-")[0])
		if expectedAction == "ADD" || expectedAction == "ALTER" || expectedAction == "RENAME" {
			expectedAction = "ALTER"
		}
		if op.Kind == "drop-column" {
			expectedAction = "ALTER"
		}
		if op.Kind == "add-index" {
			expectedAction = "CREATE"
		}
		if op.Kind == "create-table" {
			expectedAction = "CREATE"
		}
		objectType, objectName := "TABLE", strings.TrimPrefix(op.Table, parts[2]+".")
		if op.Index != "" {
			objectType, objectName = "INDEX", op.Index
			if intent.indexOwner != parts[2] {
				err = errSchema("Oracle DDL index owner differs from native event")
				return
			}
		}
		if parts[1] != expectedAction || parts[3] != objectName || parts[4] != objectType {
			err = errSchema("Oracle SQL intent differs from native DDL event identity")
			return
		}
	}
	root := intents[0]
	op := root.operation
	if root.unique {
		err = errSchema("Oracle standalone unique index has no common replay adapter")
		return
	}
	for _, recursive := range intents[1:] {
		r := recursive.operation
		if op.Kind != "create-table" || r.Kind != "add-index" || !recursive.unique || r.Table != op.Table {
			err = errSchema("Oracle DDL commit contains unsupported recursive intent")
			return
		}
		keys, e := afterEvent.catalogRows("KEY")
		if e != nil {
			err = e
			return
		}
		found := false
		for _, key := range keys {
			if key.ConstraintType == "P" && key.Owner+"."+key.Table == op.Table && key.IndexOwner == recursive.indexOwner && key.IndexName == r.Index {
				found = true
			}
		}
		tableAt := slices.IndexFunc(after.Tables, func(t txnfile.TableSchema) bool { return t.Name == op.Table })
		if tableAt < 0 || !slices.Equal(recursive.indexColumns, after.Tables[tableAt].PrimaryKey) {
			err = errSchema("Oracle recursive index columns differ from frozen primary key")
			return
		}
		if !found {
			err = errSchema("Oracle recursive unique index is not the frozen primary index")
			return
		}
	}
	if op.Kind == "drop-index" || op.Kind == "rename-index" {
		rows, e := events[0].catalogRows("INDEX")
		if e != nil {
			err = e
			return
		}
		for _, row := range rows {
			if row.IndexOwner == root.indexOwner && row.IndexName == op.Index {
				op.Table = row.TableOwner + "." + row.Table
			}
		}
	}
	at := slices.IndexFunc(after.Tables, func(t txnfile.TableSchema) bool { return t.Name == op.Table })
	switch op.Kind {
	case "create-table":
		if at < 0 || len(after.Tables[at].Indexes) != 0 {
			err = errSchema("Oracle CREATE requires one frozen table without additional indexes")
			return
		}
		definition := after.Tables[at]
		op.TableDefinition = &definition
	case "add-column", "alter-column":
		if at < 0 {
			err = errSchema("Oracle changed table is absent from frozen after catalog")
			return
		}
		col := slices.IndexFunc(after.Tables[at].Columns, func(c txnfile.ColumnSchema) bool { return c.Name == op.Column })
		if col < 0 {
			err = errSchema("Oracle changed column is absent from frozen after catalog")
			return
		}
		definition := after.Tables[at].Columns[col]
		op.Definition = &definition
	case "add-index":
		if at < 0 {
			err = errSchema("Oracle indexed table is absent from frozen after catalog")
			return
		}
		idx := slices.IndexFunc(after.Tables[at].Indexes, func(i txnfile.IndexSchema) bool { return i.Name == op.Index })
		if idx < 0 {
			err = errSchema("Oracle new index is absent from frozen after catalog")
			return
		}
		definition := after.Tables[at].Indexes[idx]
		if !slices.Equal(root.indexColumns, definition.Columns) {
			err = errSchema("Oracle index intent differs from frozen index columns")
			return
		}
		op.IndexDefinition = &definition
	}
	operations = []txnfile.SchemaOperation{op}
	evolved, e := txnfile.EvolveSchema(before, operations)
	if e != nil {
		err = e
		return
	}
	actual, e := txnfile.EncodeSchema(evolved)
	if e != nil {
		err = e
		return
	}
	wanted, e := txnfile.EncodeSchema(after)
	if e != nil {
		err = e
		return
	}
	if !bytes.Equal(actual, wanted) {
		err = errSchema("Oracle DDL intent does not account for the complete frozen catalog change")
		return
	}
	err = oracleDDLIdentityChange(events[0], afterEvent, op, root.indexOwner)
	return
}
