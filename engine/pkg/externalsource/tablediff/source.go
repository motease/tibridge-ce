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

package tablediff

import (
	"context"
	"database/sql"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/tidb/pkg/types"
)

// Source is the source database of a comparison, such as PostgreSQL.
type Source interface {
	// Name names the source database in messages and fix files.
	Name() string
	// BinaryEncoding is the encoding of binary values in the text that
	// sessions read, as the applier's converter reads it.
	BinaryEncoding() externalsource.BinaryEncoding
	// CheckKey fails for a column that cannot be a key column of the
	// comparison: sessions must read rows in the binary order of the target
	// key and select rows by key values.
	CheckKey(c Column) error
	// Open opens a session. A worker keeps its session, and closes it after
	// a failed call, which may have left it broken.
	Open(ctx context.Context) (Session, error)
	// Permanent reports whether a failed session call fails the same way on
	// a new session, such as for a missing object or privilege.
	Permanent(err error) bool
}

// Session reads a source database. One worker uses it at a time.
type Session interface {
	// Describe returns a mapped source table with the columns that the
	// applier replicates, in table order; nil when the table does not exist.
	Describe(ctx context.Context, source string) (*Table, error)
	// Split returns the text of the leading key column of every rows-th row
	// of t in key order, or none when t cannot be read by key ranges.
	Split(ctx context.Context, t *Table, rows int) ([]sql.NullString, error)
	// Read reads the rows of t that q selects in key order, and passes the
	// text of t.Columns to fn, in the formats the applier's snapshot reads.
	Read(ctx context.Context, t *Table, q Query, fn func([]sql.NullString) error) error
	// Close closes the session.
	Close()
}

// Gate is the point of the log of a source database a session reads a
// table keyed by row hash as of: a log-based capture that takes the table
// over skips its changes up to it (externalsource.RowKeyGates), by the name
// it captures the table by.
type Gate struct {
	Table, Value string
}

// GatedSession is a Session that can read a table keyed by row hash as of a
// point of the log of its database.
type GatedSession interface {
	// BeginGated begins on the session a snapshot that reads t as of the
	// gate it returns; end ends the snapshot. A database that cannot read so
	// returns an error.
	BeginGated(ctx context.Context, t *Table) (g Gate, end func(), err error)
}

// Column is a column of a source table.
type Column struct {
	Name string
	// Type is the source type, for messages.
	Type string
	// LargeObject marks a column that holds OIDs of large objects, whose
	// contents the applier replicates and the source reads.
	LargeObject bool
	// CutsTime marks a time column whose values Read passes with fraction
	// digits below a microsecond, which TiDB does not keep and the applier
	// cuts: the comparison cuts them as well, and counts the values that
	// lost digits (Result.Cut).
	CutsTime bool
	// RejectTimePrecisionLoss keeps comparison from treating a truncated
	// target time as equal when this source rejects the conversion.
	RejectTimePrecisionLoss bool
	// Offset marks a time column whose values Read passes with their UTC
	// offset ("2006-01-02 15:04:05.1234567 +05:45"), which the applier
	// writes as the time in its time zone without the offset: the
	// comparison converts them as well, and counts the values whose offset
	// differs from that of the time zone then (Result.Offsets).
	Offset bool
	// UTC marks timestamp values read as a UTC wall clock without an offset.
	UTC bool
	// Bits marks a BIT column whose values Read passes as their big endian
	// bytes (externalsource.Column.Bits).
	Bits bool
	// Info is what the source keeps about the column to read it.
	Info any
}

// Table is a compared table as its source reads it.
type Table struct {
	// Source is the mapping source.
	Source string
	// Columns are the compared columns, in the order of the values that
	// Read passes.
	Columns []Column
	// Key holds the offsets in Columns of the key columns, in key order.
	Key []int
	// ExactNumbers converts the source values as the applier does when it
	// stops on a number that TiDB would round
	// (externalsource.Converter.ExactNumbers), unless the mapping sets
	// exact_numbers.
	ExactNumbers bool
	// Unordered compares a table as a key-indexed set instead of merging two
	// database-ordered streams. Sources use it for objects such as Views that
	// cannot be split and whose text-key collation may differ from TiDB.
	Unordered bool
	// Info is what the source keeps about the table to read it.
	Info any
	// Structure, when set, lists how the target table differs from the
	// structure of the source table, such as the unique keys it lacks;
	// targetColumn names the target column of a source column, false when
	// the mapping ignores it, and targetUniques are the columns of the
	// unique keys of the target (Result.Structure).
	Structure func(targetColumn func(string) (string, bool), targetUniques [][]string) []string
}

// Query selects rows of a table by key: the rows of Keys when it is set,
// otherwise the rows whose leading key column is at least Lo and below Hi,
// each when set. The values are datums of the target key columns.
type Query struct {
	Lo, Hi *types.Datum
	Keys   [][]types.Datum
	// Range, with Lo and Hi, also bounds another column (Options.Ranges).
	Range   *Bound
	Filters []ColumnFilter
}

// Bound selects the rows whose column Col is from Lo up to Hi, both
// included; nil is open. Col need not be read, as by a scan of the keys.
type Bound struct {
	Col    Column
	Lo, Hi *types.Datum
}

// Bounds returns the bounds of b as SQL operators and values.
func (b *Bound) Bounds() []struct {
	Op string
	D  *types.Datum
} {
	return []struct {
		Op string
		D  *types.Datum
	}{{" >= ", b.Lo}, {" <= ", b.Hi}}
}
