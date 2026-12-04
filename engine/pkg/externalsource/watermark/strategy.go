// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package watermark

import (
	"fmt"
	"strings"
)

// Kind is how the changes of a table are detected.
type Kind string

const (
	// KindTimestamp reads the rows whose last-modified column grew: inserts
	// and updates, as long as the writers set the column.
	KindTimestamp Kind = "timestamp"
	// KindIdentity reads the rows whose increasing column grew: inserts
	// only, updates of existing rows are not seen.
	KindIdentity Kind = "identity"
	// KindFull reads the whole table every Config.WholeReadInterval and
	// applies the rows that differ from the last read, and deletes the rows
	// that vanished; only for small tables.
	KindFull Kind = "full"
	// KindNone copies the table once, in the snapshot, and then leaves it.
	KindNone Kind = "none"
)

// MarkType is the type class of a watermark column.
type MarkType int

const (
	// MarkOther cannot be a watermark.
	MarkOther MarkType = iota
	// MarkTime is a date or a timestamp.
	MarkTime
	// MarkNumber is an integer or decimal number.
	MarkNumber
	// MarkRowVersion is a SQL Server rowversion, which the server increases
	// on every insert and update of a row.
	MarkRowVersion
	// MarkVersion is the hidden version of the rows a database keeps
	// (Table.Version): ORA_ROWSCN of Oracle, the commit SCN of the block of
	// the row, and xmin of PostgreSQL, the transaction that wrote the row.
	// It has no index: every window reads the whole table, every
	// Config.VersionInterval. Its largest value is where no transaction can
	// still commit below, which the dialect tells without reading a row.
	MarkVersion
)

// timestampHints are column name fragments that conventionally mark a last
// modified time, the most specific first (jync CursorStrategy).
var timestampHints = []string{
	"UPDATE_TIME", "UPDATED_AT", "UPDATETIME", "UPDATED_TIME",
	"LAST_MODIFIED", "LASTMODIFIED", "LAST_UPDATE", "LAST_UPDATED",
	"MODIFY_TIME", "MODIFIED_AT", "MODIFIED_TIME", "GMT_MODIFIED",
	"ROW_VERSION", "ROWVERSION", "SYS_UPDATE_TIME", "DATA_CHANGE_TIME",
}

// createTimeHints mark a creation time, which catches inserts but never
// updates.
var createTimeHints = []string{
	"CREATE_TIME", "CREATED_AT", "CREATETIME", "CREATED_TIME",
	"GMT_CREATE", "INSERT_TIME", "ADD_TIME",
}

// Strategy is how a table is captured after its snapshot.
type Strategy struct {
	Kind Kind
	// Column is the watermark column of KindTimestamp and KindIdentity.
	Column string
	Type   MarkType
	// Reason explains the choice in the log.
	Reason string
}

func (s Strategy) String() string {
	if s.Column != "" {
		return fmt.Sprintf("%s(%s)", s.Kind, s.Column)
	}
	return string(s.Kind)
}

// Resolve chooses the strategy of a table, most reliable first, as jync
// does: the configured column, a last-modified column, the hidden row
// version of a large table (Table.Version), a creation time column, a single
// numeric key column, a whole read of a small table, and otherwise nothing
// after the snapshot. rows is the number of rows, or -1
// when unknown. A rowversion column of SQL Server counts as a last-modified
// column whatever its name.
func Resolve(t *Table, configured string, rows, fullMaxRows int64) (Strategy, error) {
	if configured = strings.TrimSpace(configured); configured != "" {
		if t.Version != "" && strings.EqualFold(configured, t.Version) {
			return Strategy{Kind: KindTimestamp, Column: t.Version, Type: MarkVersion,
				Reason: "configured hidden row version: every window reads the whole table"}, nil
		}
		c := t.Column(configured)
		if c == nil {
			return Strategy{}, fmt.Errorf("watermark column %s of %s does not exist", configured, t.Source)
		}
		switch c.Mark {
		case MarkTime, MarkRowVersion:
			return Strategy{Kind: KindTimestamp, Column: c.Name, Type: c.Mark, Reason: "configured"}, nil
		case MarkNumber:
			return Strategy{
				Kind: KindIdentity, Column: c.Name, Type: c.Mark,
				Reason: "configured number column: updates of existing rows are not detected",
			}, nil
		}
		return Strategy{}, fmt.Errorf("watermark column %s of %s is of type %s, neither a time nor a number",
			configured, t.Source, c.Type)
	}
	for _, c := range t.Columns {
		if c.Mark == MarkRowVersion {
			return Strategy{Kind: KindTimestamp, Column: c.Name, Type: c.Mark, Reason: "rowversion column"}, nil
		}
	}
	if c := findByHints(t, timestampHints); c != nil {
		return Strategy{Kind: KindTimestamp, Column: c.Name, Type: c.Mark, Reason: "last-modified column by name"}, nil
	}
	if t.Version != "" && (rows < 0 || rows > fullMaxRows) {
		// before the columns that miss updates: a large table has no
		// whole read that finds them
		return Strategy{Kind: KindTimestamp, Column: t.Version, Type: MarkVersion, Reason: fmt.Sprintf(
			"no last-modified column and row count unknown or above %d: the hidden row version %s, every window reads the whole table",
			fullMaxRows, t.Version)}, nil
	}
	if c := findByHints(t, createTimeHints); c != nil {
		return Strategy{
			Kind: KindIdentity, Column: c.Name, Type: c.Mark,
			Reason: "creation time column by name: updates of existing rows are not detected",
		}, nil
	}
	if len(t.Key) == 1 {
		if c := t.Column(t.Key[0]); c != nil && c.Mark == MarkNumber {
			return Strategy{
				Kind: KindIdentity, Column: c.Name, Type: c.Mark,
				Reason: "single numeric key column: updates of existing rows are not detected",
			}, nil
		}
	}
	if rows >= 0 && rows <= fullMaxRows {
		return Strategy{Kind: KindFull, Reason: fmt.Sprintf("no watermark column; its %d rows are read whole now and then", rows)}, nil
	}
	if rows < 0 {
		return Strategy{Kind: KindNone, Reason: "no watermark column and row count unknown: only the snapshot copies it; name a watermark column in the mapping"}, nil
	}
	return Strategy{Kind: KindNone, Reason: fmt.Sprintf(
		"no watermark column and more than %d rows: only the snapshot copies it; name a watermark column in the mapping",
		fullMaxRows)}, nil
}

// findByHints returns the first time column whose name contains a hint,
// trying the hints in order so that the most specific convention wins.
func findByHints(t *Table, hints []string) *Column {
	for _, hint := range hints {
		for i := range t.Columns {
			c := &t.Columns[i]
			if c.Mark != MarkTime {
				continue
			}
			if strings.Contains(strings.ReplaceAll(strings.ToUpper(c.Name), "-", "_"), hint) {
				return c
			}
		}
	}
	return nil
}
