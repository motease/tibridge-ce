// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// gtidChunk holds only snapshot rows unaffected by commits in (low, high].
// The owner must apply whole CDC transactions through high before these rows,
// and prevent later CDC/checkpoints from overtaking publication. It is not a
// durable snapshot coordinator. Integer, exact decimal, physical binary and
// restricted utf8mb4_0900_bin VARCHAR primary keys are proved; other text
// collations and keyless identities need separate treatment.
type gtidChunk struct {
	window *gtidReadWindow
	source string
	keys   []Column
	rows   map[string]externalsource.RowChange
	order  []string
	failed error
	taken  bool
}

func newGTIDChunk(table *Table, window *gtidReadWindow, rows []externalsource.RowChange, budget int) (*gtidChunk, error) {
	if table == nil || table.View || len(table.Key) == 0 || window == nil || budget <= 0 {
		return nil, errUnsupported("GTID chunk requires a base table, primary key, window and positive byte budget")
	}
	c := &gtidChunk{window: &gtidReadWindow{low: window.low.Clone(), high: window.high.Clone(), seen: window.seen.Clone()}, source: table.source(), rows: make(map[string]externalsource.RowChange)}
	if err := ValidateReadOnlyTableKey(table); err != nil {
		return nil, err
	}
	for _, index := range table.Key {
		c.keys = append(c.keys, table.Columns[index])
	}
	used := 0
	for _, row := range rows {
		if row.SourceTable != c.source || row.Op != externalsource.OpInsert || len(row.Before) != 0 {
			return nil, errUnsupported("GTID chunk requires snapshot insert images of its own table")
		}
		if len(row.After) != len(table.Columns) {
			return nil, errUnsupported("GTID chunk requires complete snapshot row images")
		}
		for i, col := range table.Columns {
			if row.After[i].Name != col.Name {
				return nil, errUnsupported("GTID chunk snapshot columns differ from their schema")
			}
		}
		key, err := c.keyWithinBudget(row.After, int64(budget-used)-256)
		if err != nil {
			return nil, err
		}
		if _, exists := c.rows[key]; exists {
			return nil, errUnsupported("GTID chunk contains duplicate snapshot primary keys")
		}
		// Bound retained values plus column/key/map overhead. Avoid arithmetic
		// overflow and copying a row once the admission budget is exhausted.
		cost := 256 + len(key)
		if cost > budget-used {
			return nil, errUnsupported("GTID snapshot chunk exceeds byte budget")
		}
		used += cost
		for _, col := range row.After {
			cost = 128 + len(col.Name) + len(col.Value)
			if cost > budget-used {
				return nil, errUnsupported("GTID snapshot chunk exceeds byte budget")
			}
			used += cost
		}
		row.After = append([]externalsource.Column(nil), row.After...)
		c.rows[key], c.order = row, append(c.order, key)
	}
	return c, nil
}

func (c *gtidChunk) key(values []externalsource.Column) (string, error) {
	return c.keyWithinBudget(values, int64(^uint64(0)>>1))
}

func (c *gtidChunk) keyWithinBudget(values []externalsource.Column, budget int64) (string, error) {
	parts := make([]string, len(c.keys))
	used := int64(len(parts) - 1) // Separators; integer encoding stays unchanged.
	for i, key := range c.keys {
		found := false
		binary := key.DataType == "binary" || key.DataType == "varbinary"
		text := key.DataType == "varchar"
		for _, value := range values {
			if value.Name != key.Name {
				continue
			}
			if found || value.Null {
				return "", errUnsupported("GTID chunk has duplicate or NULL primary key values")
			}
			found = true
			if binary {
				width, err := readOnlyBinaryKeyWidth(key)
				if err != nil {
					return "", err
				}
				if len(value.Value) > width || key.DataType == "binary" && len(value.Value) != width {
					return "", errUnsupported("GTID chunk binary key image differs from its physical width")
				}
				parts[i] = value.Value
			} else if text {
				if value.Raw || value.Bits {
					return "", errUnsupported("GTID chunk text key image is not ordinary UTF-8 text")
				}
				if err := ValidateReadOnlyTextKeyValue(key, value.Value); err != nil {
					return "", err
				}
				parts[i] = value.Value
			} else if key.DataType == "decimal" {
				value, err := readOnlyDecimalKeyValue(key, value.Value)
				if err != nil {
					return "", err
				}
				parts[i] = "d" + value
			} else if key.unsigned() {
				n, err := strconv.ParseUint(value.Value, 10, 64)
				if err != nil {
					return "", errUnsupported("GTID chunk has an invalid unsigned integer key")
				}
				parts[i] = strconv.FormatUint(n, 10)
			} else {
				n, err := strconv.ParseInt(value.Value, 10, 64)
				if err != nil {
					return "", errUnsupported("GTID chunk has an invalid integer key")
				}
				parts[i] = strconv.FormatInt(n, 10)
			}
		}
		if !found {
			return "", errUnsupported("GTID chunk row image is missing a primary key column")
		}
		cost := int64(len(parts[i]))
		if binary || text {
			cost = 1 + 2*cost
		}
		if cost > budget-used {
			return "", errUnsupported("GTID chunk primary key exceeds byte budget")
		}
		used += cost
	}
	// Check the entire encoded identity before allocating any hex expansion.
	// Distinct prefixes and comma-free hex preserve text/binary byte identity
	// without changing existing integer, decimal or binary encodings.
	for i, key := range c.keys {
		if key.DataType == "binary" || key.DataType == "varbinary" {
			parts[i] = "x" + hex.EncodeToString([]byte(parts[i]))
		} else if key.DataType == "varchar" {
			parts[i] = "t" + hex.EncodeToString([]byte(parts[i]))
		}
	}
	return strings.Join(parts, ","), nil
}

func (c *gtidChunk) observe(txn *externalsource.Txn) (err error) {
	if c.failed != nil {
		return c.failed
	}
	if c.taken {
		return errUnsupported("GTID chunk was already consumed")
	}
	defer func() {
		if err != nil {
			c.failed = err
		}
	}()
	inside, err := c.window.observe(txn)
	if err != nil || !inside {
		return err
	}
	for _, row := range txn.Rows {
		if row.SourceTable != c.source {
			continue
		}
		var images [][]externalsource.Column
		switch row.Op {
		case externalsource.OpInsert:
			images = [][]externalsource.Column{row.After}
		case externalsource.OpDelete:
			images = [][]externalsource.Column{row.Before}
		case externalsource.OpUpdate:
			images = [][]externalsource.Column{row.Before, row.After}
		default:
			return errUnsupported("GTID chunk received an unsupported row operation")
		}
		for _, image := range images {
			key, err := c.key(image)
			if err != nil {
				return err
			}
			delete(c.rows, key)
		}
	}
	return nil
}

func (c *gtidChunk) take() ([]externalsource.RowChange, error) {
	if c.failed != nil {
		return nil, c.failed
	}
	if c.taken || !c.window.complete() {
		return nil, errUnsupported("GTID chunk is already consumed or has incomplete transaction coverage")
	}
	rows := make([]externalsource.RowChange, 0, len(c.rows))
	for _, key := range c.order {
		if row, ok := c.rows[key]; ok {
			rows = append(rows, row)
		}
	}
	c.taken, c.rows, c.order = true, nil, nil
	return rows, nil
}
