// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"encoding/hex"
	"encoding/xml"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/oracledatafile"
)

type ddlProducerEntry struct {
	ID            uint64
	Ordinal       int
	Kind, Payload string
}

type ddlProducerEvent struct {
	ID                  uint64
	Binding, Event, SQL string
	Tables              []*nodictTable
	// The original sections also preserve common-schema attributes that the
	// segment decoder does not need (keys, indexes, constraints and lengths).
	Sections map[string]string
	decoded  map[string]ddlDecodedSection
}

// Parsed rows are private to this event and read-only. Match the original XML
// before reuse, so a replaced section still goes through the full decoder.
type ddlDecodedSection struct {
	document string
	rows     []ddlXMLRow
}

func (e ddlProducerEvent) catalogRows(kind string) ([]ddlXMLRow, error) {
	document := e.Sections[kind]
	if cached, ok := e.decoded[kind]; ok && cached.document == document {
		return cached.rows, nil
	}
	return ddlXMLRows(document)
}

type ddlXMLRow struct {
	Owner          string `xml:"OWNER"`
	Table          string `xml:"TABLE_NAME"`
	ObjectName     string `xml:"OBJECT_NAME"`
	ObjectType     string `xml:"OBJECT_TYPE"`
	Object         uint64 `xml:"OBJECT_ID"`
	Version        uint64 `xml:"OBJECT_VERSION"`
	Segment        int    `xml:"SEGMENT_COLUMN_ID"`
	Column         string `xml:"COLUMN_NAME"`
	DataType       string `xml:"DATA_TYPE"`
	Hidden         string `xml:"HIDDEN_COLUMN"`
	UserGenerated  string `xml:"USER_GENERATED"`
	Nullable       string `xml:"NULLABLE"`
	Default        string `xml:"DATA_DEFAULT"`
	DefaultHex     string `xml:"DATA_DEFAULT_HEX"`
	ColumnID       int    `xml:"COLUMN_ID"`
	Precision      *int64 `xml:"DATA_PRECISION"`
	Scale          *int64 `xml:"DATA_SCALE"`
	CharLength     int64  `xml:"CHAR_LENGTH"`
	DataLength     int64  `xml:"DATA_LENGTH"`
	CharUsed       string `xml:"CHAR_USED"`
	CharsetName    string `xml:"CHARACTER_SET_NAME"`
	TypeOwner      string `xml:"DATA_TYPE_OWNER"`
	Virtual        string `xml:"VIRTUAL_COLUMN"`
	Partitioned    string `xml:"PARTITIONED"`
	Temporary      string `xml:"TEMPORARY"`
	IOT            string `xml:"IOT_TYPE"`
	Nested         string `xml:"NESTED"`
	TableOwner     string `xml:"TABLE_OWNER"`
	IndexOwner     string `xml:"INDEX_OWNER"`
	IndexName      string `xml:"INDEX_NAME"`
	IndexType      string `xml:"INDEX_TYPE"`
	IndexObject    uint64 `xml:"INDEX_OBJECT_ID"`
	Unique         string `xml:"UNIQUENESS"`
	Status         string `xml:"STATUS"`
	Visibility     string `xml:"VISIBILITY"`
	IndexPosition  int    `xml:"COLUMN_POSITION"`
	Descend        string `xml:"DESCEND"`
	ConstraintName string `xml:"CONSTRAINT_NAME"`
	ConstraintType string `xml:"CONSTRAINT_TYPE"`
	Validated      string `xml:"VALIDATED"`
	Deferrable     string `xml:"DEFERRABLE"`
	Deferred       string `xml:"DEFERRED"`
	KeyPosition    int    `xml:"POSITION"`
	Condition      string `xml:"SEARCH_CONDITION"`
	ConditionHex   string `xml:"SEARCH_CONDITION_HEX"`
	Trigger        string `xml:"TRIGGER_NAME"`
}

func ddlXMLRows(document string) ([]ddlXMLRow, error) {
	if strings.TrimSpace(document) == "" {
		return nil, nil
	} // GETXML returns NULL for no rows.
	var rows struct {
		XMLName xml.Name    `xml:"ROWSET"`
		Rows    []ddlXMLRow `xml:"ROW"`
	}
	if err := xml.Unmarshal([]byte(document), &rows); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode Oracle DDL catalog XML")
	}
	for i := range rows.Rows {
		row := &rows.Rows[i]
		var err error
		if row.Default, err = decodeDDLLongHex(row.DefaultHex, row.Default); err != nil {
			return nil, err
		}
		if row.Condition, err = decodeDDLLongHex(row.ConditionHex, row.Condition); err != nil {
			return nil, err
		}
	}
	return rows.Rows, nil
}

func decodeDDLLongHex(encoded, plain string) (string, error) {
	if encoded == "" {
		return plain, nil
	}
	if plain != "" {
		return "", errSchema("Oracle catalog LONG has conflicting plain and hex values")
	}
	decoded, err := hex.DecodeString(encoded)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "decode Oracle catalog LONG UTF-8 hex")
	}
	if !utf8.Valid(decoded) {
		return "", errSchema("Oracle catalog LONG hex is not valid UTF-8")
	}
	return string(decoded), nil
}

func decodeDDLProducerEvent(entries []ddlProducerEntry, binding string, maxBytes, maxRows int) (ddlProducerEvent, error) {
	return decodeDDLProducerEventWithCache(entries, binding, maxBytes, maxRows, nil)
}

func decodeDDLProducerEventWithCache(entries []ddlProducerEntry, binding string, maxBytes, maxRows int, cache *ddlXMLCache) (ddlProducerEvent, error) {
	out := ddlProducerEvent{Sections: map[string]string{}, decoded: map[string]ddlDecodedSection{}}
	if len(entries) == 0 || maxBytes <= 0 || maxRows <= 0 || len(entries) > maxRows {
		return out, errUnsupported("Oracle DDL event exceeds row budget or is empty")
	}
	entries = append([]ddlProducerEntry(nil), entries...)
	sort.Slice(entries, func(i, j int) bool { return entries[i].Ordinal < entries[j].Ordinal })
	out.ID = entries[0].ID
	size := 0
	last := ""
	var fragments []string
	finished := map[string]bool{}
	allowed := map[string]bool{"BINDING": true, "EVENT": true, "SQL": true, "TABLE": true, "OBJECT": true, "COLUMN": true, "INDEX": true, "KEY": true, "TRIGGER": true, "END": true}
	for i, entry := range entries {
		if entry.ID == 0 || entry.ID != out.ID || entry.Ordinal != i+1 || !allowed[entry.Kind] || entry.Payload == "" {
			return out, errUnsupported("Oracle DDL catalog has invalid event fragments")
		}
		if entry.Kind != last {
			if finished[entry.Kind] {
				return out, errUnsupported("Oracle DDL catalog section is interrupted")
			}
			if last != "" {
				finished[last] = true
				out.Sections[last] = strings.Join(fragments, "")
				fragments = fragments[:0]
			}
			last = entry.Kind
		}
		if len(entry.Payload) > maxBytes-size {
			return out, errUnsupported("Oracle DDL catalog exceeds byte budget")
		}
		size += len(entry.Payload)
		fragments = append(fragments, entry.Payload)
	}
	out.Sections[last] = strings.Join(fragments, "")
	if entries[0].Kind != "BINDING" || last != "END" || out.Sections["END"] != "complete" || binding == "" || out.Sections["BINDING"] != binding || out.Sections["EVENT"] == "" || out.Sections["SQL"] == "" {
		return out, errUnsupported("Oracle DDL catalog is incomplete or has another binding")
	}
	for _, kind := range []string{"TABLE", "OBJECT", "COLUMN", "INDEX", "KEY", "TRIGGER"} {
		if out.Sections[kind] == "" {
			return out, errUnsupported("Oracle DDL catalog lacks a required section")
		}
		rows, err := cache.decode(out.Sections[kind])
		if err != nil {
			return out, err
		}
		out.decoded[kind] = ddlDecodedSection{document: out.Sections[kind], rows: rows}
	}
	out.Binding, out.Event, out.SQL = binding, out.Sections["EVENT"], out.Sections["SQL"]
	objects, err := out.catalogRows("OBJECT")
	if err != nil {
		return out, err
	}
	columns, err := out.catalogRows("COLUMN")
	if err != nil {
		return out, err
	}
	tables := map[string]*nodictTable{}
	for _, row := range objects {
		if row.ObjectType != "TABLE" {
			return out, errUnsupported("Oracle DDL catalog partitions require broader historical mapping")
		}
		name := row.Owner + "." + row.ObjectName
		if tables[name] != nil || row.Object == 0 {
			return out, errUnsupported("Oracle DDL catalog repeats a native table identity")
		}
		tables[name] = &nodictTable{owner: row.Owner, name: row.ObjectName, versions: map[uint64]uint64{row.Object: row.Version}, cols: map[int]nodictColumn{}}
	}
	for _, row := range columns {
		table := tables[row.Owner+"."+row.Table]
		if table == nil || row.Segment == 0 {
			continue
		}
		if _, exists := table.cols[row.Segment]; exists {
			return out, errUnsupported("Oracle DDL catalog repeats a segment column")
		}
		c := nodictColumn{name: row.Column, dataType: row.DataType, lob: oracledatafile.IsLOB(row.DataType), skip: row.Hidden == "YES"}
		if row.Nullable == "N" && !c.skip && !c.lob && strings.TrimSpace(row.Default) != "" {
			parser := redoParser{s: strings.TrimSpace(row.Default)}
			value, null, err := parser.value()
			parser.space()
			if err != nil || !parser.eof() {
				return out, errUnsupported("Oracle DDL catalog requires scalar constant defaults")
			}
			if !null {
				c.def = &value
			}
		}
		table.cols[row.Segment] = c
	}
	var names []string
	for name := range tables {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		out.Tables = append(out.Tables, tables[name])
	}
	return out, nil
}

// producerEntry reads one INSERT after the fixed producer table's ordinary
// no-dictionary layout has translated its native hex values.
func producerEntry(row minedRow) (ddlProducerEntry, error) {
	var out ddlProducerEntry
	statement, err := parseRedo(row.Redo)
	if err != nil {
		return out, err
	}
	if row.Op != opInsert || len(statement.values) != 4 {
		return out, errUnsupported("Oracle DDL producer requires four immutable insert columns")
	}
	values := map[string]string{}
	for _, column := range statement.values {
		if column.Null || values[column.Name] != "" {
			return out, errUnsupported("Oracle DDL producer has a null or repeated column")
		}
		values[column.Name] = column.Value
	}
	out.ID, err = strconv.ParseUint(values["EVENT_ID"], 10, 64)
	if err != nil {
		return out, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode Oracle DDL event identity")
	}
	out.Ordinal, err = strconv.Atoi(values["ENTRY_NO"])
	if err != nil {
		return out, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode Oracle DDL fragment ordinal")
	}
	out.Kind, out.Payload = values["KIND"], values["PAYLOAD"]
	return out, nil
}
