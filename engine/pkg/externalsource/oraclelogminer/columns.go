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

package oraclelogminer

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	go_ora "github.com/sijms/go-ora/v2"
	"github.com/sijms/go-ora/v2/network"
	"go.uber.org/zap"
)

// DefaultLOBMaxBytes bounds a LOB value by default: well below the 6 MiB
// txn-entry-size-limit of TiDB, which bounds a whole row.
const DefaultLOBMaxBytes = 4 << 20

// lobFetchBytes bounds the LOB values of the rows one round trip fetches:
// go-ora reads LOB values with their rows, a whole fetch at a time.
const lobFetchBytes = 64 << 20

// LOBFetchRows is how many rows a query that reads LOB values of at most
// maxLOB bytes fetches per round trip, at most rows: 16 at the default
// limit. 0 is DefaultLOBMaxBytes.
func LOBFetchRows(maxLOB int64, rows int) int {
	if maxLOB <= 0 {
		maxLOB = DefaultLOBMaxBytes
	}
	n := int(max(1, min(int64(rows), lobFetchBytes/maxLOB)))
	if n == 25 {
		// go-ora sizes a fetch of 25 rows, its default, by itself
		n = 24
	}
	return n
}

// ViewLOBFetchRows accounts for multiple character LOBs, whose SQL length
// guard is in characters while the driver allocates UTF-8 bytes.
func ViewLOBFetchRows(maxLOB int64, columns, rows int) int {
	if maxLOB <= 0 {
		maxLOB = DefaultLOBMaxBytes
	}
	columns = max(1, columns)
	if maxLOB >= lobFetchBytes/4/int64(columns) {
		return 1
	}
	return LOBFetchRows(maxLOB*4*int64(columns), rows)
}

// LOBsAfterRows reports whether go-ora must read the LOB values from the
// Oracle server of db after their rows, with the connection option
// "LOB FETCH" POST, a round trip per value. go-ora reads them with their rows
// by default, a BLOB as LONG RAW, and cannot decode that from Oracle 11g
// ("TTC error: received code 2 during response reading"), after which the
// session is out of step. A server that does not tell its version is taken
// for a later one.
func LOBsAfterRows(ctx context.Context, db *sql.DB) (bool, error) {
	var (
		version string
		oe      *network.OracleError
	)
	err := db.QueryRowContext(ctx, "SELECT VERSION FROM PRODUCT_COMPONENT_VERSION WHERE PRODUCT LIKE 'Oracle%'").Scan(&version)
	switch {
	case errors.Is(err, sql.ErrNoRows) || errors.As(err, &oe):
		log.Warn("oracle server version is unknown, sessions read LOB values with their rows as from Oracle 12c",
			zap.Error(err))
		return false, nil
	case err != nil:
		return false, err
	}
	major, err := strconv.Atoi(strings.SplitN(version, ".", 2)[0])
	return err == nil && major < 12, nil
}

type lobKind int

const (
	notLOB lobKind = iota
	characterLOB
	binaryLOB
	bfileLOB
	longText
)

func lobKindOf(dataType string) lobKind {
	switch strings.ToUpper(strings.TrimSpace(dataType)) {
	case "CLOB", "NCLOB", "XMLTYPE", "SYS.XMLTYPE":
		return characterLOB
	case "BLOB":
		return binaryLOB
	case "BFILE":
		return bfileLOB
	case "LONG":
		return longText
	default:
		return notLOB
	}
}

// IsLOB reports whether an Oracle column type is a LOB that the capture reads:
// XMLTYPE is serialized as a CLOB; LONG is fetched as text and checked by byte length.
func IsLOB(dataType string) bool { return lobKindOf(dataType) != notLOB }

// RowReader reads columns of an Oracle table or View as the capture writes
// them: a column as the text of SelectExpr, a LOB as its value. A LOB is
// selected with its length, which tells an empty LOB from NULL, which the
// driver reads alike, and keeps a value over the limit from being read at all.
// A RowReader is not safe for concurrent use.
type RowReader struct {
	names []string
	kinds []lobKind
	items []string
	// Dameng reads LOBs directly: DBMS_LOB.GETLENGTH fails on AS OF SCN rows.
	directLOB bool
	// maxLOB bounds a LOB value, in bytes.
	maxLOB int64
	vals   []sql.NullString
	// bfiles holds the BFILE locators, by their column index (bfileAt).
	bfiles []go_ora.BFile
	// bfileAt maps a column index to its bfiles index, -1 for other columns.
	bfileAt []int
	dest    []any
}

// NewRowReader reads the columns names of the Oracle types dataTypes. maxLOB
// bounds a LOB value in bytes; 0 is DefaultLOBMaxBytes.
func NewRowReader(names, dataTypes []string, maxLOB int64) (*RowReader, error) {
	return newRowReader(names, dataTypes, maxLOB, false)
}

// NewDamengRowReader reads historical Dameng LOB values without calling
// DBMS_LOB.GETLENGTH, which does not accept AS OF SCN LOB locators.
func NewDamengRowReader(names, dataTypes []string, maxLOB int64) (*RowReader, error) {
	return newRowReader(names, dataTypes, maxLOB, true)
}

func newRowReader(names, dataTypes []string, maxLOB int64, dameng bool) (*RowReader, error) {
	if maxLOB <= 0 {
		maxLOB = DefaultLOBMaxBytes
	}
	r := &RowReader{names: names, maxLOB: maxLOB, directLOB: dameng, bfileAt: make([]int, len(names))}
	for i := range r.bfileAt {
		r.bfileAt[i] = -1
	}
	for i, name := range names {
		kind := lobKindOf(dataTypes[i])
		r.kinds = append(r.kinds, kind)
		switch kind {
		case notLOB, longText:
			expr, err := selectExpr(name, dataTypes[i], dameng)
			if err != nil {
				return nil, err
			}
			r.items = append(r.items, expr)
		case bfileLOB:
			expr, err := selectExpr(name, dataTypes[i], dameng)
			if err != nil {
				return nil, err
			}
			r.items = append(r.items, expr)
			r.bfileAt[i] = len(r.bfiles)
			r.bfiles = append(r.bfiles, go_ora.BFile{})
		default:
			if dameng {
				r.items = append(r.items, quoteOracle(name))
				continue
			}
			// A character LOB has at least as many bytes as characters, so the
			// length in characters already keeps some values over the limit
			// from being read; the bytes of the others are checked once read.
			q := quoteOracle(name)
			if isXMLType(dataTypes[i]) {
				q = "XMLSERIALIZE(CONTENT " + q + " AS CLOB)"
			}
			r.items = append(r.items, "DBMS_LOB.GETLENGTH("+q+")",
				fmt.Sprintf("CASE WHEN DBMS_LOB.GETLENGTH(%s) <= %d THEN %s END", q, maxLOB, q))
		}
	}
	r.vals = make([]sql.NullString, len(r.items))
	r.dest = make([]any, len(r.items))
	for i := range r.vals {
		r.dest[i] = &r.vals[i]
	}
	// A BFILE scans as its go_ora.BFile locator, not a string.
	item := 0
	for i, kind := range r.kinds {
		switch kind {
		case notLOB, bfileLOB, longText:
			if b := r.bfileAt[i]; b >= 0 {
				r.dest[item] = &r.bfiles[b]
			}
			item++
		default:
			if dameng {
				item++
			} else {
				item += 2
			}
		}
	}
	return r, nil
}

// Clone returns a reader of the same columns with buffers of its own, for a
// session that scans rows at the same time as r.
func (r *RowReader) Clone() *RowReader {
	c := *r
	c.vals = make([]sql.NullString, len(r.items))
	c.bfiles = make([]go_ora.BFile, len(r.bfiles))
	c.dest = make([]any, len(r.items))
	for i := range c.vals {
		c.dest[i] = &c.vals[i]
	}
	// re-point the BFILE destinations at the clone's own buffers
	item := 0
	for i, kind := range c.kinds {
		switch kind {
		case notLOB, bfileLOB, longText:
			if b := c.bfileAt[i]; b >= 0 {
				c.dest[item] = &c.bfiles[b]
			}
			item++
		default:
			if c.directLOB {
				item++
			} else {
				item += 2
			}
		}
	}
	return &c
}

// SelectList is the select list of the columns.
func (r *RowReader) SelectList() string { return strings.Join(r.items, ", ") }

// Items is the number of select items; the columns are read from the first
// ones of a row.
func (r *RowReader) Items() int { return len(r.items) }

// Names are the column names.
func (r *RowReader) Names() []string { return r.names }

// HasLOB reports whether a column is a LOB.
func (r *RowReader) HasLOB() bool {
	for _, k := range r.kinds {
		if k != notLOB {
			return true
		}
	}
	return false
}

// Scan reads the current row of rows, whose first select items are those of
// SelectList, followed by extra, the destinations of any further items. A
// BLOB value holds its bytes as they are (Column.Raw). A LOB over the limit is
// an ErrExternalSourceConvertValue error.
func (r *RowReader) Scan(rows *sql.Rows, extra ...any) ([]externalsource.Column, error) {
	dest := r.dest
	if len(extra) != 0 {
		dest = append(append(make([]any, 0, len(dest)+len(extra)), dest...), extra...)
	}
	if err := rows.Scan(dest...); err != nil {
		return nil, err
	}
	return r.columns()
}

func (r *RowReader) columns() ([]externalsource.Column, error) {
	defer clear(r.vals) // Returned strings own their references; do not pin the previous row in the scanner.
	cols := make([]externalsource.Column, len(r.names))
	item := 0
	for i, name := range r.names {
		switch r.kinds[i] {
		case notLOB:
			v := r.vals[item]
			cols[i] = externalsource.Column{Name: name, Value: v.String, Null: !v.Valid}
			item++
			continue
		case bfileLOB:
			// A BFILE is read as its locator: the directory and file name.
			b := r.bfiles[r.bfileAt[i]]
			if b.Valid {
				cols[i] = externalsource.Column{Name: name, Value: b.GetDirName() + "/" + b.GetFileName()}
			} else {
				cols[i] = externalsource.Column{Name: name, Null: true}
			}
			item++
			continue
		}
		if r.directLOB || r.kinds[i] == longText {
			v := r.vals[item]
			item++
			if v.Valid && int64(len(v.String)) > r.maxLOB {
				return nil, r.tooLarge(name, fmt.Sprintf("%d bytes", len(v.String)))
			}
			cols[i] = externalsource.Column{Name: name, Value: v.String, Null: !v.Valid, Raw: r.kinds[i] == binaryLOB}
			continue
		}
		length, value := r.vals[item], r.vals[item+1]
		item += 2
		if !length.Valid {
			cols[i] = externalsource.Column{Name: name, Null: true}
			continue
		}
		n, err := strconv.ParseInt(length.String, 10, 64)
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceConvertValue, err,
				fmt.Sprintf("column %s: LOB length %q", name, length.String))
		}
		binary := r.kinds[i] == binaryLOB
		switch {
		case n > r.maxLOB:
			unit := "characters"
			if binary {
				unit = "bytes"
			}
			return nil, r.tooLarge(name, fmt.Sprintf("%d %s", n, unit))
		case !value.Valid && n != 0:
			return nil, errors.ErrExternalSourceConvertValue.GenWithStackByArgs(
				fmt.Sprintf("column %s: a LOB of length %d was read as NULL", name, n))
		case int64(len(value.String)) > r.maxLOB:
			return nil, r.tooLarge(name, fmt.Sprintf("%d bytes", len(value.String)))
		}
		// An empty LOB is read as NULL; its length is 0.
		cols[i] = externalsource.Column{Name: name, Value: value.String, Raw: binary}
	}
	return cols, nil
}

func (r *RowReader) tooLarge(name, size string) error {
	return errors.ErrExternalSourceConvertValue.GenWithStackByArgs(fmt.Sprintf(
		"column %s holds a LOB of %s, over the limit of %d bytes (--lob-max-bytes); "+
			"raise the limit, with the txn-entry-size-limit of TiDB, or ignore the column", name, size, r.maxLOB))
}

// valueBytes is the size of the values of a row, for byte budgets.
func valueBytes(cols []externalsource.Column) int64 {
	var n int64
	for _, c := range cols {
		n += int64(len(c.Value))
	}
	return n
}
