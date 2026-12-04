// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource/oracledatafile"
)

// ddlCatalogEpoch freezes the segment layout effective after one native DDL
// commit. SCN is required even when object/version do not change on RENAME.
type ddlCatalogEpoch struct {
	SCN    uint64
	Tables []ddlTableLayout
}

type ddlTableLayout struct {
	Owner, Name string
	Versions    map[uint64]uint64
	Columns     map[int]ddlColumnLayout
}

type ddlColumnLayout struct {
	Name, DataType string
	LOB, Skip      bool
	Default        *string
}

type ddlCatalogHistory struct {
	Charset, NCharset string
	Epochs            []ddlCatalogEpoch
	maxBytes          int
	encodedBytes      int
	values            *oracledatafile.ValueDecoder
}

func newDDLCatalogHistory(charset, ncharset string, maxBytes int) (*ddlCatalogHistory, error) {
	if maxBytes <= 0 {
		return nil, errUnsupported("Oracle DDL catalog requires a positive state budget")
	}
	values, err := oracledatafile.NewValueDecoder(charset, ncharset, nil)
	if err != nil {
		return nil, err
	}
	return &ddlCatalogHistory{Charset: charset, NCharset: ncharset, maxBytes: maxBytes, values: values}, nil
}

func freezeDDLTable(t *nodictTable) ddlTableLayout {
	out := ddlTableLayout{Owner: t.owner, Name: t.name, Versions: map[uint64]uint64{}, Columns: map[int]ddlColumnLayout{}}
	for obj, version := range t.versions {
		out.Versions[obj] = version
	}
	for seg, c := range t.cols {
		column := ddlColumnLayout{Name: c.name, DataType: c.dataType, LOB: c.lob, Skip: c.skip}
		if c.def != nil {
			value := *c.def
			column.Default = &value
		}
		out.Columns[seg] = column
	}
	return out
}

func (h *ddlCatalogHistory) append(scn uint64, tables []*nodictTable) error {
	if scn == 0 || len(h.Epochs) > 0 && scn <= h.Epochs[len(h.Epochs)-1].SCN {
		return errUnsupported("Oracle DDL catalog epochs must advance native commit SCN")
	}
	epoch := ddlCatalogEpoch{SCN: scn, Tables: make([]ddlTableLayout, 0, len(tables))}
	names, objects := map[string]bool{}, map[uint64]bool{}
	for _, table := range tables {
		if table == nil || strings.TrimSpace(table.owner) == "" || strings.TrimSpace(table.name) == "" || len(table.versions) == 0 || len(table.cols) == 0 {
			return errUnsupported("Oracle DDL catalog has an incomplete table layout")
		}
		name := table.owner + "." + table.name
		if names[name] {
			return errUnsupported("Oracle DDL catalog repeats a table name")
		}
		names[name] = true
		for obj := range table.versions {
			if obj == 0 || objects[obj] {
				return errUnsupported("Oracle DDL catalog repeats or omits an object identity")
			}
			objects[obj] = true
		}
		columnNames := map[string]bool{}
		for seg, column := range table.cols {
			if seg <= 0 || strings.TrimSpace(column.name) == "" || strings.TrimSpace(column.dataType) == "" || columnNames[column.name] || !column.skip && column.lob != oracledatafile.IsLOB(column.dataType) || !column.skip && !column.lob && !oracledatafile.Supported(column.dataType) {
				return errUnsupported("Oracle DDL catalog has an invalid segment column")
			}
			columnNames[column.name] = true
		}
		epoch.Tables = append(epoch.Tables, freezeDDLTable(table))
	}
	sort.Slice(epoch.Tables, func(i, j int) bool {
		return epoch.Tables[i].Owner+"."+epoch.Tables[i].Name < epoch.Tables[j].Owner+"."+epoch.Tables[j].Name
	})
	// Count the new epoch once instead of re-encoding the entire prefix on
	// every append. Restoring N epochs must not serialize O(N squared) data.
	data, err := json.Marshal(epoch)
	if err != nil {
		return err
	}
	size := h.encodedBytes + len(data) + 1 // comma between epochs
	if len(h.Epochs) == 0 {
		header, err := json.Marshal(h)
		if err != nil {
			return err
		}
		// Replace the initial null Epochs with [epoch].
		size = len(header) - len("null") + 2 + len(data)
	}
	if size > h.maxBytes {
		return errUnsupported("Oracle DDL catalog history exceeds state budget")
	}

	h.Epochs = append(h.Epochs, epoch)
	h.encodedBytes = size
	return nil
}

func thawDDLTable(table ddlTableLayout) *nodictTable {
	out := &nodictTable{owner: table.Owner, name: table.Name, versions: map[uint64]uint64{}, cols: map[int]nodictColumn{}}
	for obj, version := range table.Versions {
		out.versions[obj] = version
	}
	for seg, c := range table.Columns {
		column := nodictColumn{name: c.Name, dataType: c.DataType, lob: c.LOB, skip: c.Skip}
		if c.Default != nil {
			value := *c.Default
			column.def = &value
		}
		out.cols[seg] = column
	}
	return out
}

func (h *ddlCatalogHistory) objectAt(scn, obj uint64) (*nodictTable, error) {
	i := sort.Search(len(h.Epochs), func(i int) bool { return h.Epochs[i].SCN > scn }) - 1
	if i < 0 {
		return nil, errSchema("Oracle redo predates the frozen DDL catalog")
	}
	for _, table := range h.Epochs[i].Tables {
		if _, ok := table.Versions[obj]; ok {
			return thawDDLTable(table), nil
		}
	}
	return nil, errSchema("Oracle redo object is absent from its frozen DDL catalog")
}

func (h *ddlCatalogHistory) table(scn, obj, version uint64) (*nodictTable, error) {
	table, err := h.objectAt(scn, obj)
	if err != nil {
		return nil, err
	}
	if table.versions[obj] != version {
		return nil, errSchema("Oracle redo object version does not match its frozen DDL catalog")
	}
	return table, nil
}

// restoreDDLCatalogHistory validates all persisted epochs through the same
// append path. Catalog replacement cannot rewrite an already saved epoch.
func restoreDDLCatalogHistory(data []byte, maxBytes int) (*ddlCatalogHistory, error) {
	if len(data) > maxBytes {
		return nil, errUnsupported("Oracle DDL catalog history exceeds state budget")
	}
	var encoded ddlCatalogHistory
	if err := json.Unmarshal(data, &encoded); err != nil {
		return nil, err
	}
	h, err := newDDLCatalogHistory(encoded.Charset, encoded.NCharset, maxBytes)
	if err != nil {
		return nil, err
	}
	for _, epoch := range encoded.Epochs {
		tables := make([]*nodictTable, 0, len(epoch.Tables))
		for _, table := range epoch.Tables {
			tables = append(tables, thawDDLTable(table))
		}
		if err := h.append(epoch.SCN, tables); err != nil {
			return nil, err
		}
	}
	if len(h.Epochs) == 0 {
		return nil, errUnsupported("Oracle DDL catalog has no bootstrap epoch")
	}
	return h, nil
}

func (h *ddlCatalogHistory) extends(old *ddlCatalogHistory) bool {
	return h.Charset == old.Charset && h.NCharset == old.NCharset && len(h.Epochs) >= len(old.Epochs) && reflect.DeepEqual(h.Epochs[:len(old.Epochs)], old.Epochs)
}
