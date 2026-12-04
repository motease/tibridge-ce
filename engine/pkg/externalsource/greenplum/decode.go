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

package greenplum

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pglogrepl"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
)

// PostgreSQL type OIDs whose text Normalize changes.
const (
	oidBool        = 16
	oidBytea       = 17
	oidDate        = 1082
	oidTimestamp   = 1114
	oidTimestamptz = 1184
)

// typeOIDs are the types of the names test_decoding prints (format_type
// without modifiers) whose values Normalize changes.
var typeOIDs = map[string]uint32{
	"boolean":                     oidBool,
	"bytea":                       oidBytea,
	"date":                        oidDate,
	"timestamp without time zone": oidTimestamp,
	"timestamp with time zone":    oidTimestamptz,
}

// field is one column of a tuple test_decoding prints.
type field struct {
	name, typ, value string
	null             bool
	// toast marks a TOASTed value an update did not change, which
	// test_decoding leaves out.
	toast bool
}

// change is one row change test_decoding prints:
//
//	table public.orders: INSERT: id[integer]:1 note[text]:'it''s'
//	table public.orders: UPDATE: old-key: id[integer]:1 new-tuple: id[integer]:2 note[text]:null
//	table public.orders: DELETE: id[integer]:2
type change struct {
	schema, table string
	op            string
	// old is the old key, or the whole old row under REPLICA IDENTITY
	// FULL, of an update or a delete; noTuple marks a delete or an update
	// without one, of a table without a replica identity.
	old, new []field
	hasOld   bool
	noTuple  bool
}

// parseChange parses the text of a row change after "table ".
func parseChange(s string) (*change, error) {
	c := &change{}
	var err error
	if c.schema, s, err = parseIdent(s); err != nil {
		return nil, err
	}
	if !strings.HasPrefix(s, ".") {
		return nil, fmt.Errorf("no table name")
	}
	if c.table, s, err = parseIdent(s[1:]); err != nil {
		return nil, err
	}
	s, ok := strings.CutPrefix(s, ": ")
	if !ok {
		return nil, fmt.Errorf("no operation")
	}
	i := strings.IndexByte(s, ':')
	if i < 0 {
		return nil, fmt.Errorf("no operation")
	}
	c.op, s = s[:i], s[i+1:]
	if s == " (no-tuple-data)" {
		c.noTuple = true
		return c, nil
	}
	switch c.op {
	case "INSERT":
		c.new, _, err = parseTuple(s)
	case "DELETE":
		c.old, _, err = parseTuple(s)
		c.hasOld = true
	case "UPDATE":
		if rest, ok := strings.CutPrefix(s, " old-key:"); ok {
			c.hasOld = true
			if c.old, rest, err = parseTuple(rest); err != nil {
				return nil, err
			}
			if s, ok = strings.CutPrefix(rest, " new-tuple:"); !ok {
				return nil, fmt.Errorf("no new tuple after the old key")
			}
		}
		if s == " (no-tuple-data)" {
			c.noTuple = true
			return c, nil
		}
		c.new, _, err = parseTuple(s)
	case "TRUNCATE":
		// PostgreSQL 11 and later; Greenplum 6 decodes no TRUNCATE
	default:
		return nil, fmt.Errorf("unknown operation %q", c.op)
	}
	if err != nil {
		return nil, err
	}
	return c, nil
}

// parseIdent parses an identifier as quote_identifier prints it.
func parseIdent(s string) (string, string, error) {
	if !strings.HasPrefix(s, `"`) {
		end := strings.IndexAny(s, ".:[")
		if end <= 0 {
			return "", "", fmt.Errorf("no identifier at %q", truncate(s))
		}
		return s[:end], s[end:], nil
	}
	var b strings.Builder
	for i := 1; i < len(s); i++ {
		if s[i] != '"' {
			b.WriteByte(s[i])
			continue
		}
		if i+1 < len(s) && s[i+1] == '"' {
			b.WriteByte('"')
			i++
			continue
		}
		return b.String(), s[i+1:], nil
	}
	return "", "", fmt.Errorf("unterminated identifier at %q", truncate(s))
}

// parseTuple parses " name[type]:value ..." up to the end of s or to the
// " new-tuple:" of an update, which it returns with the rest.
func parseTuple(s string) ([]field, string, error) {
	var fields []field
	for len(s) > 0 {
		if strings.HasPrefix(s, " new-tuple:") {
			return fields, s, nil
		}
		if s[0] != ' ' {
			return nil, "", fmt.Errorf("no column at %q", truncate(s))
		}
		s = s[1:]
		var f field
		var err error
		if f.name, s, err = parseIdent(s); err != nil {
			return nil, "", err
		}
		if !strings.HasPrefix(s, "[") {
			return nil, "", fmt.Errorf("no type of column %s", f.name)
		}
		end := strings.Index(s, "]:")
		if end < 0 {
			return nil, "", fmt.Errorf("no value of column %s", f.name)
		}
		f.typ, s = s[1:end], s[end+2:]
		switch {
		case hasWord(s, "null"):
			f.null, s = true, s[len("null"):]
		case hasWord(s, "unchanged-toast-datum"):
			f.toast, s = true, s[len("unchanged-toast-datum"):]
		case strings.HasPrefix(s, "'"):
			if f.value, s, err = parseQuoted(s); err != nil {
				return nil, "", fmt.Errorf("column %s: %w", f.name, err)
			}
		case strings.HasPrefix(s, "B'"):
			// bit strings print as B'0101'
			if f.value, s, err = parseQuoted(s[1:]); err != nil {
				return nil, "", fmt.Errorf("column %s: %w", f.name, err)
			}
		default:
			// numbers and booleans print bare
			end := strings.IndexByte(s, ' ')
			if end < 0 {
				end = len(s)
			}
			f.value, s = s[:end], s[end:]
		}
		fields = append(fields, f)
	}
	return fields, "", nil
}

// hasWord reports whether s starts with word, followed by a space or the
// end.
func hasWord(s, word string) bool {
	return strings.HasPrefix(s, word) && (len(s) == len(word) || s[len(word)] == ' ')
}

// parseQuoted parses a literal quoted in single quotes, in which a quote is
// doubled.
func parseQuoted(s string) (string, string, error) {
	var b strings.Builder
	for i := 1; i < len(s); i++ {
		if s[i] != '\'' {
			b.WriteByte(s[i])
			continue
		}
		if i+1 < len(s) && s[i+1] == '\'' {
			b.WriteByte('\'')
			i++
			continue
		}
		return b.String(), s[i+1:], nil
	}
	return "", "", fmt.Errorf("unterminated literal")
}

func truncate(s string) string {
	if len(s) > 64 {
		return s[:64] + "..."
	}
	return s
}

// tableResolver finds the captured table of a relation that decoding names,
// nil for one that is not captured.
type tableResolver interface {
	lookup(ctx context.Context, schema, name string) (*Table, error)
}

// decoder assembles the transactions that test_decoding prints for one
// segment. test_decoding prints a transaction as a whole when it commits,
// in commit order, and every relation in the database: those not captured
// are skipped.
type decoder struct {
	segment  int
	resolver tableResolver
	// replicated: this segment reads the tables DISTRIBUTED REPLICATED,
	// of which every segment holds the same rows.
	replicated bool
	// names caches resolver by schema and name.
	names map[[2]string]*Table
	open  bool
	xid   string
	rows  []externalsource.RowChange
}

func newDecoder(segment int, resolver tableResolver, replicated bool) *decoder {
	return &decoder{segment: segment, resolver: resolver, replicated: replicated, names: make(map[[2]string]*Table)}
}

// committed is a transaction a segment committed.
type committed struct {
	rows []externalsource.RowChange
	// end is the end of its commit record, the position confirmed once it
	// is applied.
	end        pglogrepl.LSN
	xid        string
	commitTime string
}

// add consumes one message, which starts at lsn, and returns the
// transaction a COMMIT completes, with no rows when it changed no captured
// table.
func (d *decoder) add(ctx context.Context, msg string, lsn pglogrepl.LSN) (*committed, error) {
	switch {
	case strings.HasPrefix(msg, "BEGIN"):
		if d.open {
			return nil, errUnsupported(fmt.Sprintf("segment %d: %q inside transaction %s", d.segment, msg, d.xid))
		}
		d.open, d.xid, d.rows = true, strings.TrimSpace(strings.TrimPrefix(msg, "BEGIN")), nil
	case strings.HasPrefix(msg, "COMMIT"):
		if !d.open {
			return nil, errUnsupported(fmt.Sprintf("segment %d: %q outside a transaction", d.segment, msg))
		}
		c := &committed{rows: d.rows, end: lsn, xid: d.xid}
		// COMMIT 1234 (at 2026-10-06 08:00:00.123456+00)
		if i := strings.Index(msg, " (at "); i >= 0 && strings.HasSuffix(msg, ")") {
			c.commitTime = msg[i+5 : len(msg)-1]
		}
		d.open, d.rows = false, nil
		return c, nil
	case strings.HasPrefix(msg, "table "):
		if !d.open {
			return nil, errUnsupported(fmt.Sprintf("segment %d: a change outside a transaction: %s", d.segment, truncate(msg)))
		}
		return nil, d.change(ctx, msg[len("table "):])
	}
	// logical decoding messages carry nothing to apply
	return nil, nil
}

// change adds a row change.
func (d *decoder) change(ctx context.Context, msg string) error {
	schema, rest, err := parseIdent(msg)
	if err == nil && strings.HasPrefix(rest, ".") {
		var name string
		if name, _, err = parseIdent(rest[1:]); err == nil {
			t, err := d.table(ctx, schema, name)
			if err != nil || t == nil || t.Replicated && !d.replicated {
				return err
			}
			c, err := parseChange(msg)
			if err != nil {
				return errUnsupported(fmt.Sprintf("segment %d: decode %s: %v", d.segment, truncate(msg), err))
			}
			return d.row(t, c)
		}
	}
	return errUnsupported(fmt.Sprintf("segment %d: decode %s: %v", d.segment, truncate(msg), err))
}

func (d *decoder) table(ctx context.Context, schema, name string) (*Table, error) {
	key := [2]string{schema, name}
	if t, ok := d.names[key]; ok {
		return t, nil
	}
	t, err := d.resolver.lookup(ctx, schema, name)
	if err != nil {
		return nil, err
	}
	d.names[key] = t
	return t, nil
}

// row converts a change of t.
func (d *decoder) row(t *Table, c *change) error {
	switch c.op {
	case "TRUNCATE":
		return errSchema(fmt.Sprintf("TRUNCATE of %s.%s: its target rows are stale, "+
			"delete the checkpoint and restart to take a new snapshot", c.schema, c.table))
	case "INSERT":
		if c.noTuple {
			return errUnsupported(fmt.Sprintf("an insert into %s carries no row", t.Source))
		}
		after, err := d.columns(t, c.new, nil)
		if err != nil {
			return err
		}
		d.rows = append(d.rows, externalsource.RowChange{SourceTable: t.Source, Op: externalsource.OpInsert, After: after})
	case "UPDATE":
		if c.noTuple {
			return errUnsupported(fmt.Sprintf("an update of %s carries no row", t.Source))
		}
		var before []externalsource.Column
		if c.hasOld {
			var err error
			if before, err = d.columns(t, c.old, nil); err != nil {
				return err
			}
		}
		after, err := d.columns(t, c.new, before)
		if err != nil {
			return err
		}
		d.rows = append(d.rows, externalsource.RowChange{SourceTable: t.Source, Op: externalsource.OpUpdate, Before: before, After: after})
	case "DELETE":
		if c.noTuple {
			return errUnsupported(fmt.Sprintf("a delete on %s carries no old row; give the table a primary key, "+
				"or set REPLICA IDENTITY FULL", t.Source))
		}
		before, err := d.columns(t, c.old, nil)
		if err != nil {
			return err
		}
		d.rows = append(d.rows, externalsource.RowChange{SourceTable: t.Source, Op: externalsource.OpDelete, Before: before})
	}
	return nil
}

// columns converts the fields of a tuple. A TOASTed value an update did not
// change is taken from before when it has it, and left out otherwise, which
// fails the update unless its old row is whole (REPLICA IDENTITY FULL).
func (d *decoder) columns(t *Table, fields []field, before []externalsource.Column) ([]externalsource.Column, error) {
	cols := make([]externalsource.Column, 0, len(fields))
	for _, f := range fields {
		col := externalsource.Column{Name: f.name, Key: t.isKey(f.name)}
		switch {
		case f.null:
			col.Null = true
		case f.toast:
			v, ok := findColumn(before, f.name)
			if !ok {
				continue
			}
			col.Value, col.Null = v.Value, v.Null
		default:
			v, err := normalize(t, f)
			if err != nil {
				return nil, errors.WrapError(errors.ErrExternalSourceConvertValue, err, fmt.Sprintf("%s.%s", t.Source, f.name))
			}
			col.Value = v
		}
		cols = append(cols, col)
	}
	return cols, nil
}

// normalize converts a value test_decoding printed to the text the target
// converter reads, as postgreslogical.Normalize does the text output.
func normalize(t *Table, f field) (string, error) {
	oid, ok := typeOIDs[f.typ]
	if !ok {
		// a domain prints under its own name; the catalog has its base
		oid = t.columnOIDs[f.name]
	}
	value := f.value
	if oid == oidBool {
		switch value {
		case "true":
			value = "t"
		case "false":
			value = "f"
		}
	}
	return postgreslogical.Normalize(oid, value)
}

func findColumn(cols []externalsource.Column, name string) (externalsource.Column, bool) {
	for _, c := range cols {
		if c.Name == name {
			return c, true
		}
	}
	return externalsource.Column{}, false
}

func errUnsupported(msg string) error { return errors.ErrExternalSourceFeed.GenWithStackByArgs(msg) }
func errSchema(msg string) error      { return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(msg) }

// lsnString formats an LSN for a source commit ID.
func lsnString(segment int, lsn pglogrepl.LSN) string {
	return "seg" + strconv.Itoa(segment) + ":" + lsn.String()
}
