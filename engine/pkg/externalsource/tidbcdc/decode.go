// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// Package tidbcdc consumes TiCDC canal-json storage files as whole source
// transactions. The global storage checkpoint, rather than a table's last file,
// closes a transaction that may span several tables and an origin ledger.
package tidbcdc

import (
	"encoding/json"
	"reflect"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Column describes the exact source image expected from the producer.
type Column struct {
	Name string
	Type string
	Key  bool
	// Precision and Scale match TiCDC's schema file representation. Their
	// emptiness for a type is meaningful (for example DATETIME has no precision).
	Precision, Scale string
	Nullable         bool
}

// Table is a preflight-checked source table, including its complete columns.
type Table struct {
	Name    string
	Columns []Column
}

type message struct {
	Database  string               `json:"database"`
	Table     string               `json:"table"`
	PKNames   []string             `json:"pkNames"`
	IsDDL     bool                 `json:"isDdl"`
	Type      string               `json:"type"`
	SQL       string               `json:"sql"`
	MySQLType map[string]string    `json:"mysqlType"`
	Data      []map[string]*string `json:"data"`
	Old       []map[string]*string `json:"old"`
	TiDB      struct {
		CommitTS uint64 `json:"commitTs"`
		StartTS  uint64 `json:"startTs"`
	} `json:"_tidb"`
}

func invalid(s string) error {
	return errors.ErrExternalSourceFeed.GenWithStackByArgs("TiDB CDC: " + s)
}

func parseMessage(raw []byte) (message, error) {
	var m message
	if err := json.Unmarshal(raw, &m); err != nil {
		return m, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode TiDB canal-json record")
	}
	if m.IsDDL || m.SQL != "" || m.TiDB.CommitTS == 0 || m.TiDB.StartTS == 0 || m.TiDB.StartTS >= m.TiDB.CommitTS || len(m.Data) == 0 {
		return m, invalid("DDL, missing commitTs/startTs or incomplete DML record")
	}
	return m, nil
}

func decode(m message, table Table) ([]externalsource.RowChange, error) {
	if m.Database+"."+m.Table != table.Name {
		return nil, invalid("record table differs from its storage path")
	}
	var keys []string
	for _, c := range table.Columns {
		if c.Key {
			keys = append(keys, c.Name)
		}
		if strings.ToLower(m.MySQLType[c.Name]) != strings.ToLower(c.Type) {
			return nil, invalid("record column type changed: " + table.Name + "." + c.Name)
		}
	}
	if !reflect.DeepEqual(keys, m.PKNames) || len(m.MySQLType) != len(table.Columns) {
		return nil, invalid("record primary key or column set changed")
	}
	image := func(data map[string]*string) ([]externalsource.Column, error) {
		if len(data) != len(table.Columns) {
			return nil, invalid("incomplete row image: " + table.Name)
		}
		cols := make([]externalsource.Column, 0, len(table.Columns))
		for _, c := range table.Columns {
			v, found := data[c.Name]
			if !found || (c.Key || !c.Nullable) && v == nil {
				return nil, invalid("missing column or NULL key: " + c.Name)
			}
			col := externalsource.Column{Name: c.Name, Key: c.Key, Null: v == nil}
			if v != nil {
				col.Value = *v
				if strings.EqualFold(c.Type, "varbinary") {
					// Canal's binary JSON uses ISO-8859-1 codepoints, not UTF-8
					// bytes. Preserve every byte, including NUL and 0xff.
					b := make([]byte, 0, len(*v))
					for _, r := range *v {
						if r > 255 {
							return nil, invalid("invalid canal binary codepoint")
						}
						b = append(b, byte(r))
					}
					col.Value, col.Raw = string(b), true
				}
			}
			cols = append(cols, col)
		}
		return cols, nil
	}
	var rows []externalsource.RowChange
	if m.Type == "UPDATE" && len(m.Old) != len(m.Data) {
		return nil, invalid("UPDATE lacks old values; enable output-old-value")
	}
	for i, data := range m.Data {
		cols, err := image(data)
		if err != nil {
			return nil, err
		}
		row := externalsource.RowChange{SourceTable: table.Name}
		switch m.Type {
		case "INSERT":
			row.Op, row.After = externalsource.OpInsert, cols
		case "DELETE":
			row.Op, row.Before = externalsource.OpDelete, cols
		case "UPDATE":
			before := make(map[string]*string, len(data))
			for k, v := range data {
				before[k] = v
			}
			// Canal stores only changed columns in old, even when the
			// producer's source event contains a full old row.
			for k, v := range m.Old[i] {
				if _, exists := before[k]; !exists {
					return nil, invalid("unknown column in UPDATE old image")
				}
				before[k] = v
			}
			row.Op, row.After = externalsource.OpUpdate, cols
			if row.Before, err = image(before); err != nil {
				return nil, err
			}
		default:
			return nil, invalid("unsupported canal record type: " + m.Type)
		}
		rows = append(rows, row)
	}
	return rows, nil
}
