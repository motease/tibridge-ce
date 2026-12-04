// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
)

var (
	oracleDDLNotNull   = regexp.MustCompile(`^"([A-Za-z][A-Za-z0-9_]*)"\s+IS\s+NOT\s+NULL$`)
	oracleDDLDecimal   = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)$`)
	oracleDDLTimestamp = regexp.MustCompile(`^TIMESTAMP\(([0-9])\)$`)
)

func commonOracleDDLColumn(row ddlXMLRow, charset, ncharset string) (txnfile.ColumnSchema, error) {
	out := txnfile.ColumnSchema{Name: row.Column, NativeType: row.DataType, Nullable: row.Nullable == "Y"}
	if !oraclebidir.CommonIdentifier(row.Column) || row.ColumnID <= 0 || row.Segment <= 0 || row.Hidden != "NO" || row.Virtual != "NO" || row.TypeOwner != "" || row.Nullable != "Y" && row.Nullable != "N" {
		return out, errSchema("Oracle common DDL requires ordinary visible scalar segment columns")
	}
	switch row.DataType {
	case "NUMBER":
		if row.Precision == nil || row.Scale == nil || *row.Precision < 1 || *row.Precision > 38 || *row.Scale < 0 || *row.Scale > 30 || *row.Scale > *row.Precision {
			return out, errSchema("Oracle common DDL NUMBER requires exact bounded precision and scale")
		}
		out.Kind, out.Precision, out.Scale = "decimal", *row.Precision, *row.Scale
	case "VARCHAR2", "NVARCHAR2":
		if row.CharUsed != "C" || row.CharLength <= 0 {
			return out, errSchema("Oracle common DDL text requires bounded character semantics")
		}
		out.Kind, out.Length, out.Charset, out.Collation = "text", row.CharLength, charset, "BINARY"
		if row.DataType == "NVARCHAR2" {
			out.Charset = ncharset
		}
	case "RAW":
		out.Kind, out.Length = "binary", row.DataLength
	case "DATE":
		out.Kind, out.Scale = "datetime", 0
	default:
		match := oracleDDLTimestamp.FindStringSubmatch(row.DataType)
		if match == nil {
			return out, errSchema("unsupported Oracle common DDL scalar type")
		}
		scale, _ := strconv.ParseInt(match[1], 10, 64)
		out.Kind, out.Scale = "datetime", scale
	}
	if expr := strings.TrimSpace(row.Default); expr != "" && !strings.EqualFold(expr, "NULL") {
		p := redoParser{s: expr}
		value, null, err := p.value()
		p.space()
		if err != nil || !p.eof() || out.Kind == "decimal" && !oracleDDLDecimal.MatchString(expr) || out.Kind != "decimal" && out.Kind != "text" || out.Kind == "text" && !strings.HasPrefix(expr, "'") {
			return out, errSchema("Oracle common DDL default requires an exact scalar constant")
		}
		// Oracle treats an empty string as NULL.
		if !null && (value != "" || out.Kind != "text") {
			out.Default = &value
		}
	}
	return out, nil
}

// commonOracleDDLSchema reads only immutable producer XML. It never consults
// the live dictionary while translating a historical schema boundary.
func commonOracleDDLSchema(event ddlProducerEvent, sourceID string, namespaces []string, charset, ncharset string) (txnfile.Schema, error) {
	schema := txnfile.Schema{Version: 2, SourceKind: "oracle", SourceID: sourceID}
	scope := map[string]bool{}
	for _, name := range namespaces {
		if !oraclebidir.CommonIdentifier(name) || scope[name] {
			return schema, errSchema("invalid Oracle DDL namespace scope")
		}
		scope[name] = true
		schema.Namespaces = append(schema.Namespaces, txnfile.NamespaceSchema{Name: name, Charset: charset, Collation: "BINARY"})
	}
	if len(scope) == 0 || charset == "" || ncharset == "" {
		return schema, errSchema("Oracle DDL requires frozen namespace character sets")
	}
	rows := map[string][]ddlXMLRow{}
	for _, kind := range []string{"TABLE", "OBJECT", "COLUMN", "INDEX", "KEY", "TRIGGER"} {
		_, ok := event.Sections[kind]
		if !ok {
			return schema, errSchema("Oracle DDL lacks complete frozen catalog sections")
		}
		parsed, err := event.catalogRows(kind)
		if err != nil {
			return schema, err
		}
		rows[kind] = parsed
	}
	if len(rows["TRIGGER"]) != 0 {
		return schema, errSchema("Oracle common DDL does not support business triggers")
	}
	tables := map[string]*txnfile.TableSchema{}
	for _, row := range rows["TABLE"] {
		name := row.Owner + "." + row.Table
		if !scope[row.Owner] || !oraclebidir.CommonIdentifier(row.Table) || tables[name] != nil || row.Partitioned != "NO" || row.Temporary != "N" || row.IOT != "" || row.Nested != "NO" {
			return schema, errSchema("Oracle common DDL requires unique ordinary permanent heap tables")
		}
		tables[name] = &txnfile.TableSchema{Name: name}
	}
	native := map[string]uint64{}
	objects := map[uint64]bool{}
	for _, row := range rows["OBJECT"] {
		name := row.Owner + "." + row.ObjectName
		if tables[name] == nil || row.ObjectType != "TABLE" || row.Object == 0 || native[name] != 0 || objects[row.Object] {
			return schema, errSchema("Oracle common DDL has inconsistent native table identities")
		}
		native[name] = row.Object
		objects[row.Object] = true
	}
	columns := map[string][]ddlXMLRow{}
	for _, row := range rows["COLUMN"] {
		name := row.Owner + "." + row.Table
		if tables[name] == nil {
			return schema, errSchema("Oracle DDL column is outside the frozen table catalog")
		}
		// Keep physical columns in the native decoder, but exclude proven
		// system-generated hidden columns from the target business schema.
		// A user invisible column (or missing origin proof) must still fail.
		if row.Hidden == "YES" && row.UserGenerated == "NO" {
			continue
		}
		columns[name] = append(columns[name], row)
	}
	for name, table := range tables {
		if native[name] == 0 || len(columns[name]) == 0 {
			return schema, errSchema("Oracle DDL table has no native identity or columns")
		}
		sort.Slice(columns[name], func(i, j int) bool { return columns[name][i].ColumnID < columns[name][j].ColumnID })
		previous := 0
		for _, column := range columns[name] {
			if column.ColumnID <= previous {
				return schema, errSchema("Oracle DDL repeats a column ordinal")
			}
			previous = column.ColumnID
			converted, err := commonOracleDDLColumn(column, charset, ncharset)
			if err != nil {
				return schema, err
			}
			table.Columns = append(table.Columns, converted)
		}
	}
	primary := map[string]string{}
	keys := map[string][]ddlXMLRow{}
	keyNames := map[string]string{}
	for _, row := range rows["KEY"] {
		name := row.Owner + "." + row.Table
		if tables[name] == nil || row.Status != "ENABLED" || row.Validated != "VALIDATED" || row.Deferrable != "NOT DEFERRABLE" || row.Deferred != "IMMEDIATE" {
			return schema, errSchema("Oracle common DDL rejects foreign, disabled, deferred or out-of-scope constraints")
		}
		switch row.ConstraintType {
		case "C":
			match := oracleDDLNotNull.FindStringSubmatch(strings.TrimSpace(row.Condition))
			if match == nil {
				return schema, errSchema("Oracle common DDL supports only NOT NULL check constraints")
			}
			at := slices.IndexFunc(tables[name].Columns, func(c txnfile.ColumnSchema) bool { return c.Name == match[1] })
			if at < 0 || tables[name].Columns[at].Nullable {
				return schema, errSchema("Oracle NOT NULL constraint does not match its frozen column")
			}
		case "P":
			if row.IndexOwner != row.Owner || row.IndexName == "" || primary[name] != "" && primary[name] != row.IndexOwner+"."+row.IndexName || keyNames[name] != "" && keyNames[name] != row.ConstraintName {
				return schema, errSchema("Oracle DDL requires one ordinary primary key")
			}
			primary[name] = row.IndexOwner + "." + row.IndexName
			keyNames[name] = row.ConstraintName
			keys[name] = append(keys[name], row)
		default:
			return schema, errSchema("Oracle common DDL does not support additional unique or foreign constraints")
		}
	}
	for name, table := range tables {
		sort.Slice(keys[name], func(i, j int) bool { return keys[name][i].KeyPosition < keys[name][j].KeyPosition })
		for i, key := range keys[name] {
			if key.KeyPosition != i+1 {
				return schema, errSchema("Oracle DDL primary key positions are incomplete")
			}
			table.PrimaryKey = append(table.PrimaryKey, key.Column)
		}
		if len(table.PrimaryKey) == 0 {
			return schema, errSchema("Oracle common DDL requires a primary key")
		}
	}
	indexes := map[string][]ddlXMLRow{}
	indexTables := map[string]string{}
	for _, row := range rows["INDEX"] {
		name := row.TableOwner + "." + row.Table
		index := row.IndexOwner + "." + row.IndexName
		if tables[name] == nil || row.IndexOwner != row.TableOwner || !oraclebidir.CommonIdentifier(row.IndexName) || row.IndexObject == 0 || row.IndexType != "NORMAL" || row.Status != "VALID" || row.Visibility != "VISIBLE" || row.Descend != "ASC" || indexTables[index] != "" && indexTables[index] != name {
			return schema, errSchema("Oracle common DDL requires visible valid ordinary ascending indexes")
		}
		indexTables[index] = name
		indexes[index] = append(indexes[index], row)
	}
	seenPrimary := map[string]bool{}
	for name, indexRows := range indexes {
		sort.Slice(indexRows, func(i, j int) bool { return indexRows[i].IndexPosition < indexRows[j].IndexPosition })
		if objects[indexRows[0].IndexObject] {
			return schema, errSchema("Oracle DDL repeats a native object identity")
		}
		objects[indexRows[0].IndexObject] = true
		tableName := indexTables[name]
		table := tables[tableName]
		index := txnfile.IndexSchema{Name: indexRows[0].IndexName}
		for i, row := range indexRows {
			if row.IndexPosition != i+1 || row.IndexObject != indexRows[0].IndexObject || row.Unique != indexRows[0].Unique {
				return schema, errSchema("Oracle DDL index positions or identity are inconsistent")
			}
			index.Columns = append(index.Columns, row.Column)
		}
		if primary[tableName] == name {
			if seenPrimary[tableName] || indexRows[0].Unique != "UNIQUE" || !slices.Equal(index.Columns, table.PrimaryKey) {
				return schema, errSchema("Oracle primary index differs from its replay key")
			}
			seenPrimary[tableName] = true
		} else {
			if indexRows[0].Unique != "NONUNIQUE" {
				return schema, errSchema("Oracle common DDL does not support an additional unique index")
			}
			table.Indexes = append(table.Indexes, index)
		}
	}
	for name, table := range tables {
		if !seenPrimary[name] {
			return schema, errSchema("Oracle DDL primary index is missing")
		}
		schema.Tables = append(schema.Tables, *table)
	}
	encoded, err := txnfile.EncodeSchema(schema)
	if err != nil {
		return schema, err
	}
	return txnfile.DecodeSchema(encoded)
}
