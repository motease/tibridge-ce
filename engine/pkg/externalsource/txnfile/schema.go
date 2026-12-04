// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package txnfile

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Schema is the shared, source-neutral scalar schema artifact. Values use UTF-8
// text, exact decimal text, or raw binary bytes regardless of the source DB.
// NativeType/charset retain source constraints for target compatibility checks.
// Version 1 deliberately rejects types without an exact end-to-end adapter.
type Schema struct {
	Version              int
	SourceKind, SourceID string
	Tables               []TableSchema
	Namespaces           []NamespaceSchema `json:",omitempty"`
}

// NamespaceSchema pins source defaults at the capture boundary. New table and
// column definitions are interpreted from the ordered source log, not a later
// live catalog which may already contain several further DDL changes.
type NamespaceSchema struct{ Name, Charset, Collation string }

type TableSchema struct {
	Charset, Collation string `json:",omitempty"`
	Name               string
	Columns            []ColumnSchema
	PrimaryKey         []string
	Indexes            []IndexSchema `json:",omitempty"`
}

type ColumnSchema struct {
	Name, Kind, NativeType string
	Precision, Scale       int64
	Length                 int64 // characters for text; bytes for binary
	Charset, Collation     string
	Nullable               bool
	// Optional exact integer constraints; omitted fields preserve old schema bytes.
	IntegerBits   uint8 `json:",omitempty"`
	Unsigned      bool  `json:",omitempty"`
	AutoIncrement bool  `json:",omitempty"`
	// Default is a canonical scalar literal, never SQL or an expression.
	Default *string `json:",omitempty"`
}

func (s Schema) validate() error {
	if s.Version != 1 && s.Version != 2 || !identity(s.SourceID) || s.Version == 1 && len(s.Tables) == 0 || s.SourceKind != "oracle" && s.SourceKind != "mysql" && s.SourceKind != "tidb" && s.SourceKind != "postgres" && s.SourceKind != "mssql" && s.SourceKind != "dameng" && s.SourceKind != "oceanbase" && s.SourceKind != "yashandb" {
		return invalid("unsupported common schema version, source identity or source kind")
	}
	if s.SourceKind == "dameng" && s.Version != 1 {
		return invalid("Dameng ordered DDL requires a verified native DDL capture adapter")
	}
	if s.SourceKind == "oceanbase" && s.Version != 1 {
		return invalid("OceanBase supports only fixed-schema capture")
	}
	if s.SourceKind == "yashandb" && s.Version != 1 {
		return invalid("YashanDB ordered DDL requires a verified native DDL capture adapter")
	}
	if s.Version == 1 && len(s.Namespaces) != 0 {
		return invalid("namespace metadata requires schema version two")
	}
	namespaces := map[string]bool{}
	for _, ns := range s.Namespaces {
		if !identity(ns.Name) || namespaces[ns.Name] || !utf8.ValidString(ns.Charset) || !utf8.ValidString(ns.Collation) {
			return invalid("invalid or duplicate source namespace")
		}
		namespaces[ns.Name] = true
	}
	tables := map[string]bool{}
	for _, table := range s.Tables {
		if !identity(table.Name) || tables[table.Name] || len(table.Columns) == 0 || len(table.PrimaryKey) == 0 {
			return invalid("common schema requires unique ordinary tables with primary keys")
		}
		if !utf8.ValidString(table.Charset) || !utf8.ValidString(table.Collation) || s.Version == 1 && (table.Charset != "" || table.Collation != "") {
			return invalid("source table defaults require schema version two")
		}
		if s.Version == 1 && len(table.Indexes) != 0 {
			return invalid("index metadata requires schema version two")
		}
		tables[table.Name] = true
		columns := map[string]ColumnSchema{}
		for _, c := range table.Columns {
			if !identity(c.Name) || !identity(c.NativeType) || !utf8.ValidString(c.Charset) || !utf8.ValidString(c.Collation) {
				return invalid("invalid common column metadata")
			}
			if _, exists := columns[c.Name]; exists {
				return invalid("duplicate common column")
			}
			switch c.Kind {
			case "decimal":
				if c.Precision <= 0 || c.Precision > 65 || c.Scale < 0 || c.Scale > 30 || c.Scale > c.Precision {
					return invalid("common decimal requires exact bounded precision and scale")
				}
			case "text", "binary":
				if c.Length <= 0 {
					return invalid("common text/binary requires explicit positive length")
				}
			case "datetime":
				if c.Scale < 0 || c.Scale > 9 {
					return invalid("common datetime fractional precision is invalid")
				}
			default:
				return invalid("unsupported common scalar type")
			}
			if !validIntegerSchema(c) {
				return invalid("invalid common integer or auto-increment metadata")
			}
			if c.Default != nil && (s.Version != 2 || !validColumnDefault(c)) {
				return invalid("scalar defaults require schema version two and valid text")
			}
			columns[c.Name] = c
		}
		keys := map[string]bool{}
		for _, key := range table.PrimaryKey {
			c, exists := columns[key]
			if !exists || c.Nullable || keys[key] {
				return invalid("invalid, duplicate or nullable common primary key")
			}
			keys[key] = true
		}
		indexes := map[string]bool{}
		for _, index := range table.Indexes {
			if !identity(index.Name) || indexes[index.Name] || len(index.Columns) == 0 {
				return invalid("invalid or duplicate common index")
			}
			indexes[index.Name] = true
			seen := map[string]bool{}
			for _, name := range index.Columns {
				if _, ok := columns[name]; !ok || seen[name] {
					return invalid("common index requires distinct existing columns")
				}
				seen[name] = true
			}
		}
	}
	return nil
}

// EncodeSchema canonicalizes table order without changing column/key order or
// caller-owned slices. Its digest is the schema reference in every record.
func EncodeSchema(s Schema) ([]byte, error) {
	if err := s.validate(); err != nil {
		return nil, err
	}
	s.Namespaces = append([]NamespaceSchema(nil), s.Namespaces...)
	sort.Slice(s.Namespaces, func(i, j int) bool { return s.Namespaces[i].Name < s.Namespaces[j].Name })
	s.Tables = append([]TableSchema(nil), s.Tables...)
	sort.Slice(s.Tables, func(i, j int) bool { return s.Tables[i].Name < s.Tables[j].Name })
	for i := range s.Tables {
		s.Tables[i].Indexes = append([]IndexSchema(nil), s.Tables[i].Indexes...)
		sort.Slice(s.Tables[i].Indexes, func(a, b int) bool { return s.Tables[i].Indexes[a].Name < s.Tables[i].Indexes[b].Name })
	}
	b, err := json.Marshal(s)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "encode common source schema")
	}
	if len(b) > schemaLimit {
		return nil, invalid("common source schema exceeds artifact budget")
	}
	return b, nil
}

func DecodeSchema(b []byte) (Schema, error) {
	var s Schema
	if len(b) > schemaLimit {
		return s, invalid("common source schema exceeds artifact budget")
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&s); err != nil {
		return s, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode common source schema")
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return s, invalid("trailing common source schema")
	}
	return s, s.validate()
}

// normalize converts source-native binary encoding to the ONE common byte
// representation. Source row/column slices are never modified. Replay calls it
// with native=false to validate already normalized file contents.
func (s Schema) normalize(txn externalsource.Txn, native bool) (externalsource.Txn, error) {
	tables := map[string]TableSchema{}
	for _, table := range s.Tables {
		tables[table.Name] = table
	}
	txn.Rows = append([]externalsource.RowChange(nil), txn.Rows...)
	for i := range txn.Rows {
		row := &txn.Rows[i]
		table, exists := tables[row.SourceTable]
		if !exists || txn.Snapshot && row.Op != externalsource.OpInsert {
			return txn, invalid("transaction contains an unknown table or non-insert snapshot row")
		}
		if row.RowKeyGroup {
			return txn, invalid("common scalar rows require ordinary database keys")
		}
		columns := map[string]ColumnSchema{}
		keys := map[string]bool{}
		for _, c := range table.Columns {
			columns[c.Name] = c
		}
		for _, k := range table.PrimaryKey {
			keys[k] = true
		}
		for image, cols := range []*[]externalsource.Column{&row.Before, &row.After} {
			required := image == 0 && row.Op != externalsource.OpInsert || image == 1 && row.Op != externalsource.OpDelete
			if required && len(*cols) != len(columns) || !required && len(*cols) != 0 {
				return txn, invalid("common transaction requires complete before/after images")
			}
			*cols = append([]externalsource.Column(nil), (*cols)...)
			seen := map[string]bool{}
			for j := range *cols {
				c := &(*cols)[j]
				def, ok := columns[c.Name]
				if !ok || seen[c.Name] || c.Bits || c.Null && (c.Value != "" || !def.Nullable) || !native && c.Key != keys[c.Name] {
					return txn, invalid("invalid common column image")
				}
				seen[c.Name], c.Key = true, keys[c.Name]
				if def.IntegerBits != 0 && !c.Null && !validNumericValue(c.Value, def) {
					return txn, invalid("common numeric image exceeds exact precision, scale or integer range")
				}
				if def.Kind == "binary" {
					if !native && !c.Raw && !c.Null {
						return txn, invalid("common binary image must hold bytes")
					}
					if native && (s.SourceKind == "oracle" || s.SourceKind == "dameng") && !c.Raw && !c.Null {
						b, err := hex.DecodeString(c.Value)
						if err != nil {
							return txn, errors.WrapError(errors.ErrExternalSourceFeed, err, "normalize native LogMiner binary image")
						}
						c.Value = string(b)
					}
					if native && s.SourceKind == "yashandb" && !c.Raw && !c.Null {
						b, err := base64.StdEncoding.DecodeString(c.Value)
						if err != nil {
							return txn, errors.WrapError(errors.ErrExternalSourceFeed, err, "normalize native YStream binary image")
						}
						c.Value = string(b)
					}
					c.Raw = true
				} else if c.Raw || !utf8.ValidString(c.Value) {
					return txn, invalid("common nonbinary image requires valid UTF-8 text")
				}
				if native && s.SourceKind == "yashandb" && def.Kind == "datetime" && !c.Null {
					// The driver prints an offset even for a native TIMESTAMP
					// without time zone. Preserve its wall clock, not an instant.
					v, err := time.Parse("2006-01-02 15:04:05.999999999 -07:00", c.Value)
					if err != nil {
						return txn, errors.WrapError(errors.ErrExternalSourceFeed, err, "normalize native YashanDB timestamp image")
					}
					c.Value = v.Format("2006-01-02 15:04:05.000000000")
				}
			}
		}
	}
	return txn, nil
}
