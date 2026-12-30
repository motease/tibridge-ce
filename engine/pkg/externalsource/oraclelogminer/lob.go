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
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/sijms/go-ora/v2/network"
	"go.uber.org/zap"
)

// LOB values are not in the row images of LogMiner: supplemental logging of
// all columns leaves them out, an insert writes EMPTY_CLOB(), and the values
// follow as updates of the LOBs kept in the row, or as LOB operations. The
// capture uses the redo only to learn which rows a transaction touched.

// lobMode is how the capture passes on the changes of a table with LOB
// columns.
type lobMode int

const (
	// lobSkip leaves the LOB operations out: nobody reads the LOB columns.
	lobSkip lobMode = iota
	// lobNotify turns a LOB change into an update of its row that names the
	// LOB column, for a consumer that reads the rows itself.
	lobNotify
	// lobRead reads every row a transaction touched again, as of its
	// commit SCN.
	lobRead
	// numberRead reads the rows a transaction touched again as lobRead does,
	// when the redo writes a value of one of the numbers columns in
	// scientific notation, which the LogMiner of Oracle 10g and 11g rounds.
	numberRead
)

// lobReadBatch bounds the keys read by one query, whose rows can hold
// several LOBs of up to --lob-max-bytes each.
const lobReadBatch = 16

// DefaultLOBTxnMaxBytes bounds by default the values read again for one
// transaction, which the capture holds in memory until it is applied.
const DefaultLOBTxnMaxBytes = 256 << 20

// DefaultLOBLookback is how long the checkpoint keeps the start of an open
// transaction by default, when LOB changes are captured.
const DefaultLOBLookback = time.Hour

// lobTable is a tracked table with LOB columns.
type lobTable struct {
	name string // OWNER.TABLE
	mode lobMode
	// lobs are the LOB columns, as the dictionary names them.
	lobs         map[string]bool
	xmlColumns   []string
	hasXML       bool
	hasLong      bool
	hasZonedTime bool
	// For lobRead: reader reads the replicated columns, and key are the
	// indexes of the key columns among them.
	reader   *RowReader
	key      []int
	keyTypes []string
	// imageNames and imageExprs select the columns of the images LogMiner
	// writes for its LOB changes, all but the LOB columns, when a row is
	// read by ROWID (readByRowID).
	imageNames []string
	imageExprs []string
	// For numberRead: numbers are the columns whose values the redo can
	// round, and unread tells why the rows cannot be read again, when
	// reader is nil.
	numbers map[string]bool
	unread  string
}

// hasKey reports whether an image, when there is one, holds the key the rows
// of a table read at commit are read by.
func (lt *lobTable) hasKey(image []externalsource.Column) bool {
	if lt.mode != lobRead || image == nil {
		return true
	}
	names := lt.reader.Names()
	for _, k := range lt.key {
		found := false
		for _, c := range image {
			found = found || (c.Name == names[k] && !c.Null)
		}
		if !found {
			return false
		}
	}
	return true
}

// strip removes the LOB columns from the images of a statement and returns
// those it writes.
func (lt *lobTable) strip(st *redoStatement) []string {
	written := st.lobs
	keep := func(cols []externalsource.Column, collect bool) []externalsource.Column {
		out := cols[:0]
		for _, c := range cols {
			if !lt.lobs[c.Name] {
				out = append(out, c)
			} else if collect {
				written = append(written, c.Name)
			}
		}
		return out
	}
	st.values = keep(st.values, true)
	st.set = keep(st.set, true)
	st.where = keep(st.where, false)
	st.lobs = nil
	return written
}

// undoesLOB reports whether a rollback record only restores LOB columns, as
// the undo of a LOB operation does:
//
//	update "APP"."T" set "DOC" = EMPTY_CLOB() ;
func (lt *lobTable) undoesLOB(redo string) bool {
	p := &redoParser{s: redo}
	if !p.keywords("update") {
		return false
	}
	if _, err := p.tableName(); err != nil || !p.keywords("set") {
		return false
	}
	cols, lobs, err := p.assignments()
	if err != nil || len(cols)+len(lobs) == 0 {
		return false
	}
	for _, c := range cols {
		if !lt.lobs[c.Name] {
			return false
		}
	}
	for _, c := range lobs {
		if !lt.lobs[c] {
			return false
		}
	}
	return true
}

// describeLOBTables finds the tracked tables with LOB columns and how their
// changes are passed on. conn is a session in the container of the tables.
func describeLOBTables(ctx context.Context, conn *sql.Conn, cfg *Config) (map[string]*lobTable, error) {
	tracked := make(map[string]bool, len(cfg.Tables))
	var owners []string
	for _, t := range cfg.Tables {
		owner, table, err := SplitTable(t)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(owners, owner) {
			owners = append(owners, owner)
		}
		tracked[owner+"."+table] = true
	}
	skip := make(map[string]bool, len(cfg.IgnoreLOB))
	for _, t := range cfg.IgnoreLOB {
		skip[strings.ToUpper(t)] = true
	}
	tables := make(map[string]*lobTable)
	for _, owner := range owners {
		rows, err := conn.QueryContext(ctx, `SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLS
 WHERE OWNER = :1 AND (DATA_TYPE IN ('CLOB', 'NCLOB', 'BLOB', 'XMLTYPE', 'SYS.XMLTYPE', 'BFILE', 'UROWID', 'LONG')
   OR DATA_TYPE LIKE 'TIMESTAMP%TIME ZONE')
   AND `+oracleschema.ReplicatedColumnsSQL, owner)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var table, column, typ string
			if err := rows.Scan(&table, &column, &typ); err != nil {
				rows.Close()
				return nil, err
			}
			name := owner + "." + table
			if !tracked[strings.ToUpper(name)] {
				continue
			}
			isLong := typ == "LONG"
			isXML := isXMLType(typ)
			isZonedTime := !cfg.Dameng && (oracleschema.PreserveZonedTimestamp(typ) || oracleschema.UTCZonedTimestamp(typ))
			if strings.HasPrefix(typ, "TIMESTAMP") && !isZonedTime {
				continue
			}
			if isXML && cfg.Dameng {
				continue
			}
			if isLong || isZonedTime {
				key := strings.ToUpper(name)
				if cfg.Dameng || skip[key] || slices.Contains(cfg.IgnoreColumns[key], strings.ToUpper(column)) {
					continue
				}
				if cfg.NoDictionary || !cfg.ReadLOB || cfg.Flashback == FlashbackOff {
					rows.Close()
					return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(name + "." + column +
						": " + typ + " capture requires the online dictionary and commit-SCN row reads")
				}
			}
			lt, ok := tables[strings.ToUpper(name)]
			if !ok {
				lt = &lobTable{name: name, lobs: map[string]bool{}, mode: lobNotify}
				tables[strings.ToUpper(name)] = lt
			}
			lt.lobs[column] = true
			lt.hasLong = lt.hasLong || isLong
			lt.hasZonedTime = lt.hasZonedTime || isZonedTime
			if isXML {
				lt.xmlColumns = append(lt.xmlColumns, column)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	for key, lt := range tables {
		ignored := cfg.IgnoreColumns[key]
		for _, col := range lt.xmlColumns {
			if skip[key] || slices.Contains(ignored, strings.ToUpper(col)) {
				continue
			}
			if cfg.ReadLOB && cfg.Flashback == FlashbackOff {
				return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(key + "." + col +
					": XMLTYPE capture requires commit-SCN row reads")
			}
			proof, err := ProbeXMLColumnForCapture(ctx, conn, key, col, cfg.NoDictionary)
			if err != nil {
				return nil, err
			}
			if !proof.Supported {
				return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(key + "." + col + ": " + proof.Reason)
			}
			lt.hasXML = true
		}
		allIgnored := len(lt.xmlColumns) == len(lt.lobs) && !lt.hasXML
		switch {
		case skip[key] || allIgnored:
			lt.mode = lobSkip
		case cfg.ReadLOB:
			lt.mode = lobRead
			if err := lt.describeRead(ctx, conn, cfg.IgnoreColumns[key], cfg.LOBMaxBytes, cfg.Dameng); err != nil {
				return nil, err
			}
		}
	}
	return tables, nil
}

// describeRead prepares reading the rows of the table by key; ignored lists
// the columns nobody reads, in upper case.
func (lt *lobTable) describeRead(ctx context.Context, conn *sql.Conn, ignored []string, maxLOB int64, dameng bool) error {
	owner, table, _ := strings.Cut(lt.name, ".")
	cols, key, err := oracleschema.Describe(ctx, conn, owner, table)
	if err != nil {
		return err
	}
	if len(key) == 0 {
		what := "LOB columns"
		if lt.hasLong {
			what = "a LONG column"
		} else if lt.hasZonedTime {
			what = "time zone columns that require reading at commit"
		} else if lt.mode == numberRead {
			what = "NUMBER columns whose long values the redo rounds"
		} else if len(lt.lobs) == 0 {
			what = "TIMESTAMP columns whose fractional seconds the redo loses"
		}
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"%s has %s but no primary key or unique key over NOT NULL columns: "+
				"the capture reads the rows that change again by key", lt.name, what))
	}
	skip := make(map[string]bool, len(ignored))
	for _, c := range ignored {
		skip[strings.ToUpper(c)] = true
	}
	var names, types []string
	for _, c := range cols {
		if !skip[strings.ToUpper(c.Name)] {
			names = append(names, c.Name)
			types = append(types, c.DataType)
		}
	}
	for _, k := range key {
		at := -1
		for i, n := range names {
			if n == k {
				at = i
			}
		}
		if at < 0 {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"%s: key column %s is ignored, but the capture reads the rows that change by key", lt.name, k))
		}
		if _, ok := keyOperand(types[at], 1); !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"%s: key column %s has type %s, by which the capture cannot read the rows that change", lt.name, k, types[at]))
		}
		lt.key = append(lt.key, at)
		lt.keyTypes = append(lt.keyTypes, types[at])
	}
	if dameng {
		lt.reader, err = NewDamengRowReader(names, types, maxLOB)
	} else {
		lt.reader, err = NewRowReader(names, types, maxLOB)
	}
	if err != nil {
		return errUndecodable(fmt.Sprintf("%s: %v", lt.name, err))
	}
	return nil
}

// keyOperand returns the Oracle expression of the bind variable :n that holds
// a key value of the Oracle type as SQL_REDO writes it. CHAR values compare
// blank padded, as Oracle compares CHAR columns.
func keyOperand(dataType string, n int) (string, bool) {
	p := ":" + strconv.Itoa(n)
	switch t := strings.ToUpper(dataType); {
	case t == "NUMBER" || t == "FLOAT" || t == "INTEGER" || t == "INT" || t == "BIGINT" ||
		t == "SMALLINT" || t == "TINYINT" || t == "DECIMAL" || t == "NUMERIC":
		return "TO_NUMBER(" + p + ")", true
	case t == "VARCHAR2" || t == "NVARCHAR2" || t == "VARCHAR" || t == "NVARCHAR":
		return p, true
	case t == "CHAR":
		return "CAST(" + p + " AS CHAR(2000))", true
	case t == "NCHAR":
		return "CAST(" + p + " AS NCHAR(1000))", true
	case t == "DATE":
		return "TO_DATE(" + p + ", 'YYYY-MM-DD HH24:MI:SS')", true
	case strings.HasPrefix(t, "TIMESTAMP") && !strings.HasSuffix(t, "TIME ZONE"):
		return "TO_TIMESTAMP(" + p + ", 'YYYY-MM-DD HH24:MI:SS.FF')", true
	case t == "RAW":
		return "HEXTORAW(" + p + ")", true
	default:
		return "", false
	}
}

// canonicalKey returns a text that equals for equal values of the type: the
// same key comes as SQL_REDO writes it and as SelectExpr reads it.
func canonicalKey(dataType, value string) string {
	switch t := strings.ToUpper(dataType); {
	case t == "NUMBER" || t == "FLOAT" || t == "INTEGER" || t == "INT" || t == "BIGINT" ||
		t == "SMALLINT" || t == "TINYINT" || t == "DECIMAL" || t == "NUMERIC":
		if r, ok := new(big.Rat).SetString(strings.TrimSpace(value)); ok {
			return r.RatString()
		}
	case t == "CHAR" || t == "NCHAR":
		return strings.TrimRight(value, " ")
	case strings.HasPrefix(t, "TIMESTAMP"):
		if dot := strings.LastIndexByte(value, '.'); dot >= 0 {
			return strings.TrimRight(strings.TrimRight(value, "0"), ".")
		}
	case t == "RAW":
		return strings.ToUpper(value)
	}
	return value
}

// lobReader reads the rows that transactions touched in tables with LOB
// columns again, as of their commit SCN.
type lobReader struct {
	// fusion forbids a precision read from falling forward when UNDO expires.
	fusion  bool
	conn    *sql.Conn
	tables  map[string]*lobTable
	catalog string
	dameng  bool
	// maxTxn bounds the values read for one transaction.
	maxTxn int64
	// latest holds the tables read as they are now, when no longer as of a
	// commit SCN, which are logged once.
	latest map[string]bool
	// asOf tells whether rows are read as of their commit SCN at all.
	asOf *asOf
}

// lobRowID is a row of a table with LOB columns, by its ROWID.
type lobRowID struct {
	table string // OWNER.TABLE, in upper case
	rowID string
}

// physicalRowID reports whether a change names its row: LogMiner writes
// AAAAAAAAAAAAAAAAAA, or a ROWID without the data object, for the rows of
// inserts and LOB operations, and a ROWID without the block (block 0 is the
// header of the file) for changes of no row.
func physicalRowID(rowID string) bool {
	return len(rowID) == 18 && !strings.HasPrefix(rowID, "AAAAAA") && rowID[9:15] != "AAAAAA"
}

// describeImage prepares reading the columns of the images of the LOB changes
// of the table: all but the LOB columns, as LogMiner writes them.
func (lt *lobTable) describeImage(ctx context.Context, conn *sql.Conn) error {
	if lt.imageExprs != nil {
		return nil
	}
	owner, table, _ := strings.Cut(lt.name, ".")
	cols, _, err := oracleschema.Describe(ctx, conn, owner, table)
	if err != nil {
		return err
	}
	var names, exprs []string
	for _, c := range cols {
		if lt.lobs[c.Name] {
			continue
		}
		expr, err := SelectExpr(c.Name, c.DataType)
		if err != nil {
			// a column of a type the capture cannot read is left out; a
			// key column never is
			continue
		}
		names, exprs = append(names, c.Name), append(exprs, expr)
	}
	lt.imageNames, lt.imageExprs = names, exprs
	return nil
}

// readByRowID returns an update of each row, found by ROWID as of scn, of the
// changes that LogMiner cannot decode even from the start of their
// transaction: its images hold the columns as found, and it names the LOB
// columns as changed. A row gone at scn needs none: the change that removed
// it names its key. conn is a session in the container of the tables. Where
// a does not read as of scn, the rows are read as they are now.
func readByRowID(ctx context.Context, conn *sql.Conn, tables map[string]*lobTable, catalog string, scn uint64,
	a *asOf, rows []lobRowID,
) ([]externalsource.RowChange, error) {
	var out []externalsource.RowChange
	seen := make(map[lobRowID]bool, len(rows))
	for _, r := range rows {
		if seen[r] {
			continue
		}
		seen[r] = true
		lt := tables[r.table]
		if err := lt.describeImage(ctx, conn); err != nil {
			return nil, err
		}
		vals := make([]sql.NullString, len(lt.imageExprs))
		dest := make([]any, len(vals))
		for i := range vals {
			dest[i] = &vals[i]
		}
		owner, table, _ := strings.Cut(lt.name, ".")
		read := func(asOf bool) error {
			if !asOf {
				return conn.QueryRowContext(ctx, fmt.Sprintf("SELECT %s FROM %s.%s WHERE ROWID = CHARTOROWID(:1)",
					strings.Join(lt.imageExprs, ", "), quoteOracle(owner), quoteOracle(table)), r.rowID).Scan(dest...)
			}
			return conn.QueryRowContext(ctx, fmt.Sprintf("SELECT %s FROM %s.%s AS OF SCN :1 WHERE ROWID = CHARTOROWID(:2)",
				strings.Join(lt.imageExprs, ", "), quoteOracle(owner), quoteOracle(table)), scn, r.rowID).Scan(dest...)
		}
		fixedSCN := lt.hasLong || lt.hasXML || lt.hasZonedTime
		asOf := fixedSCN || !a.current()
		err := read(asOf)
		if err != nil && asOf && !fixedSCN && a.refuse(err, lt.name) {
			err = read(false)
		}
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, errors.Annotatef(readBackError(err, lt.name, scn), "ROWID %s", r.rowID)
		}
		image := make([]externalsource.Column, len(vals))
		for i, v := range vals {
			image[i] = externalsource.Column{Name: lt.imageNames[i], Value: v.String, Null: !v.Valid}
		}
		lobs := make([]string, 0, len(lt.lobs))
		for c := range lt.lobs {
			lobs = append(lobs, c)
		}
		slices.Sort(lobs)
		out = append(out, externalsource.RowChange{
			SourceTable: catalog + r.table, Op: externalsource.OpUpdate, Before: image, After: image, LOBs: lobs,
		})
	}
	return out, nil
}

// complete replaces the after images of tables read at commit with the state
// at the commit SCN of every row the transaction touched. It retains the
// first before image of an existing row so consumers can detect membership
// changes in filtered Views. The redo tells which rows changed, so undone
// changes, LOB operations and key updates need no special read query.
func (lr *lobReader) complete(ctx context.Context, txn *externalsource.Txn) error {
	if len(lr.tables) == 0 {
		return nil
	}
	var (
		out   []externalsource.RowChange
		done  = map[string]bool{}
		reads = map[string]bool{}
		bytes int64
		scn   = txn.CommitSeq >> ordinalBits
	)
	for _, row := range txn.Rows {
		name := strings.TrimPrefix(row.SourceTable, lr.catalog)
		lt := lr.tables[name]
		if lt == nil {
			out = append(out, row)
			continue
		}
		read, ok := reads[name]
		if !ok {
			var err error
			if read, err = lt.readsAtCommit(txn.Rows, row.SourceTable); err != nil {
				return errors.Annotatef(err, "transaction committed at SCN %d", scn)
			}
			reads[name] = read
		}
		if !read {
			out = append(out, row)
			continue
		}
		if done[name] {
			continue
		}
		done[name] = true
		rows, n, err := lr.read(ctx, lt, scn, txn.Rows, row.SourceTable, lr.maxTxn-bytes)
		if err != nil {
			return errors.Annotatef(err, "transaction committed at SCN %d", scn)
		}
		bytes += n
		out = append(out, rows...)
	}
	txn.Rows = out
	return nil
}

// readsAtCommit reports whether the rows of source that rows touch are read
// again at commit: always for lobRead, and for numberRead when the redo
// writes a value of one of the numbers columns in scientific notation. A
// table that cannot be read again, or whose key holds such a value, cannot
// take that value.
func (lt *lobTable) readsAtCommit(rows []externalsource.RowChange, source string) (bool, error) {
	if lt.mode != lobRead && lt.mode != numberRead {
		return false, nil
	}
	rounded := false
	for _, row := range rows {
		if row.SourceTable != source || len(lt.numbers) == 0 {
			continue
		}
		for _, image := range [][]externalsource.Column{row.Before, row.After} {
			for _, c := range image {
				if !lt.roundedNumber(c) {
					continue
				}
				what := fmt.Sprintf("the LogMiner of Oracle 10g and 11g writes the value of %s.%s rounded, as %s", lt.name, c.Name, c.Value)
				if lt.reader == nil {
					return false, errUndecodable(what + ", and the row cannot be read again: " + lt.unread)
				}
				for _, k := range lt.key {
					if lt.reader.Names()[k] == c.Name {
						return false, errUndecodable(what + ", and the column is in the key the row is read again by")
					}
				}
				rounded = true
			}
		}
	}
	return lt.mode == lobRead || rounded, nil
}

// roundedNumber reports whether the redo may have rounded the value of a
// column (numberRead).
func (lt *lobTable) roundedNumber(c externalsource.Column) bool {
	return !c.Null && lt.numbers[c.Name] && strings.ContainsAny(c.Value, "Ee")
}

// exactBefore leaves the numbers the redo may have rounded out of a before
// image: a delete needs the key alone, and an update takes the columns its
// before image lacks from its after image, read at commit.
func (lt *lobTable) exactBefore(image []externalsource.Column) []externalsource.Column {
	if !slices.ContainsFunc(image, lt.roundedNumber) {
		return image
	}
	out := make([]externalsource.Column, 0, len(image))
	for _, c := range image {
		if !lt.roundedNumber(c) {
			out = append(out, c)
		}
	}
	return out
}

type touchedKey struct {
	values []string
	// before is the first image of a row that existed when the transaction
	// started. Keeping it lets ViewCDC detect a row that leaves a filtered
	// View when the commit read replaces its after image.
	before []externalsource.Column
}

// read reads the rows of the table that rows touched, as of scn, with at most
// budget bytes of values.
func (lr *lobReader) read(ctx context.Context, lt *lobTable, scn uint64, rows []externalsource.RowChange, source string,
	budget int64,
) ([]externalsource.RowChange, int64, error) {
	order, keys, err := lt.touched(rows, source)
	if err != nil {
		return nil, 0, err
	}
	found := make(map[string][]externalsource.Column, len(order))
	// Every key is read, also that of a row the redo shows deleted or moved
	// away by its last change: LogMiner leaves out the undo of a rollback to
	// a savepoint when it mines from an SCN between the change and its undo,
	// as a window that starts there does, and the row is back at commit.
	want := order
	size := lobReadBatch
	if len(lt.lobs) == 0 {
		size = fractionReadBatch
	}
	if lt.hasLong {
		// A checked LONG may still hold several MiB. Bound each read to one
		// key and apply the transaction limit after each row.
		size = 1
	}
	var total int64
	for start := 0; start < len(want); start += size {
		batch := want[start:min(start+size, len(want))]
		n, err := lr.readBatch(ctx, lt, scn, batch, keys, found)
		if err != nil {
			return nil, 0, err
		}
		if len(lt.lobs) == 0 {
			// The rows of a table without LOB columns take no more memory
			// than the images of the redo the transaction holds.
			continue
		}
		if total += n; total > budget {
			return nil, 0, errors.ErrExternalSourceConvertValue.GenWithStackByArgs(fmt.Sprintf(
				"the rows the transaction changed in %s hold more than %d bytes of values (--lob-txn-max-bytes)",
				lt.name, lr.maxTxn))
		}
	}
	return lt.changes(order, keys, found, source), total, nil
}

// touched returns the keys of the rows of source that rows touch, in the
// order they are first touched.
func (lt *lobTable) touched(rows []externalsource.RowChange, source string) ([]string, map[string]*touchedKey, error) {
	var (
		order []string
		keys  = map[string]*touchedKey{}
		names = lt.reader.Names()
	)
	touch := func(image []externalsource.Column, before bool) error {
		if len(image) == 0 {
			return nil
		}
		values := make([]string, len(lt.key))
		canonical := make([]string, len(lt.key))
		for i, k := range lt.key {
			found := false
			for _, c := range image {
				if c.Name == names[k] && !c.Null {
					values[i], found = c.Value, true
				}
			}
			if !found {
				have := make([]string, 0, len(image))
				for _, c := range image {
					have = append(have, c.Name)
				}
				return errUndecodable(fmt.Sprintf("a change of %s lacks the key column %s, it has %s: "+
					"add supplemental log data of all columns to the table", lt.name, names[k], strings.Join(have, ", ")))
			}
			canonical[i] = canonicalKey(lt.keyTypes[i], values[i])
		}
		id := strings.Join(canonical, "\x00")
		k, ok := keys[id]
		if !ok {
			k = &touchedKey{values: values}
			keys[id] = k
			order = append(order, id)
			if before {
				k.before = image
			}
		}
		return nil
	}
	for _, r := range rows {
		if r.SourceTable != source {
			continue
		}
		if err := touch(r.Before, true); err != nil {
			return nil, nil, err
		}
		if r.Op != externalsource.OpDelete {
			if err := touch(r.After, false); err != nil {
				return nil, nil, err
			}
		}
	}
	return order, keys, nil
}

// changes returns the net change from the transaction's first before image to
// the state read at commit. In particular, an update keeps its before image:
// filtered Views need it to delete a row that no longer passes their WHERE.
func (lt *lobTable) changes(order []string, keys map[string]*touchedKey, found map[string][]externalsource.Column,
	source string,
) []externalsource.RowChange {
	out := make([]externalsource.RowChange, 0, len(order))
	for _, id := range order {
		key := keys[id]
		before := key.before
		if before != nil {
			before = lt.exactBefore(before)
		}
		if cols, ok := found[id]; ok {
			if key.before != nil {
				out = append(out, externalsource.RowChange{
					SourceTable: source, Op: externalsource.OpUpdate, Before: before, After: cols,
				})
			} else {
				out = append(out, externalsource.RowChange{SourceTable: source, Op: externalsource.OpInsert, After: cols})
			}
		} else if key.before != nil {
			out = append(out, externalsource.RowChange{SourceTable: source, Op: externalsource.OpDelete, Before: before})
		}
	}
	return out
}

func (lr *lobReader) readBatch(ctx context.Context, lt *lobTable, scn uint64, batch []string,
	keys map[string]*touchedKey, found map[string][]externalsource.Column,
) (int64, error) {
	fixedSCN := lt.hasLong || lt.hasXML || lt.hasZonedTime
	asOf := fixedSCN || !lr.asOf.current()
	n, err := lr.queryBatch(ctx, lt, scn, asOf, batch, keys, found)
	if err != nil && asOf && !fixedSCN && (lr.asOf.refuse(err, lt.name) || lr.later(err, lt, scn)) {
		for _, id := range batch {
			delete(found, id)
		}
		n, err = lr.queryBatch(ctx, lt, scn, false, batch, keys, found)
	}
	if err != nil {
		if errors.ErrExternalSourceConvertValue.Equal(err) {
			return 0, errors.Annotatef(err, "%s at SCN %d", lt.name, scn)
		}
		return 0, lr.readBackError(err, lt.name, scn)
	}
	return n, nil
}

// later reports whether the rows of a table that is read again only for the
// fractional seconds the redo loses are read as they are now, after err
// told that they can no longer be read as of scn: every later change of its
// rows is read again too, so that the target still catches up with the
// source.
func (lr *lobReader) later(err error, lt *lobTable, scn uint64) bool {
	if lr.fusion || len(lt.lobs) != 0 || !historyGone(err) {
		return false
	}
	if !lr.latest[lt.name] {
		if lr.latest == nil {
			lr.latest = map[string]bool{}
		}
		lr.latest[lt.name] = true
		log.Warn("oracle logminer cannot read the rows of a table as of a commit SCN, "+
			"reads them as they are now, the target catches up with the source once the capture does",
			zap.String("table", lt.name), zap.Uint64("commitSCN", scn), zap.Error(err))
	}
	return true
}

// queryBatch reads the rows of a batch of keys into found, as of scn, or as
// they are now.
func (lr *lobReader) queryBatch(ctx context.Context, lt *lobTable, scn uint64, asOf bool, batch []string,
	keys map[string]*touchedKey, found map[string][]externalsource.Column,
) (int64, error) {
	names := lt.reader.Names()
	cols := make([]string, len(lt.key))
	for i, k := range lt.key {
		cols[i] = quoteOracle(names[k])
	}
	var (
		flashback string
		args      []any
	)
	if asOf {
		flashback, args = snapshotSCN(scn, lr.dameng)
		flashback = " AS OF SCN " + flashback
	}
	tuples := make([]string, len(batch))
	for i, id := range batch {
		operands := make([]string, len(lt.key))
		for j, v := range keys[id].values {
			args = append(args, v)
			operands[j], _ = keyOperand(lt.keyTypes[j], len(args))
		}
		tuples[i] = tuple(operands)
	}
	owner, table, _ := strings.Cut(lt.name, ".")
	from := fmt.Sprintf("%s.%s%s WHERE %s IN (%s)",
		quoteOracle(owner), quoteOracle(table), flashback, tuple(cols), strings.Join(tuples, ", "))
	if err := lt.reader.checkLong(ctx, lr.conn, from, args...); err != nil {
		return 0, err
	}
	q := "SELECT " + lt.reader.SelectList() + " FROM " + from
	rows, err := lr.conn.QueryContext(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var total int64
	for rows.Next() {
		values, err := lt.reader.Scan(rows)
		if err != nil {
			return 0, err
		}
		canonical := make([]string, len(lt.key))
		for i, k := range lt.key {
			canonical[i] = canonicalKey(lt.keyTypes[i], values[k].Value)
		}
		found[strings.Join(canonical, "\x00")] = values
		total += valueBytes(values)
	}
	return total, rows.Err()
}

func (lr *lobReader) readBackError(err error, table string, scn uint64) error {
	if lr.dameng && strings.Contains(err.Error(), "-9801") {
		return &SnapshotTooOld{err: errors.ErrExternalSourceFeed.GenWithStackByArgs(fmt.Sprintf(
			"Dameng flashback version of %s at commit SCN %d has expired; increase UNDO_RETENTION beyond archive and capture lag, then resnapshot", table, scn))}
	}
	return readBackError(err, table, scn)
}

func tuple(parts []string) string {
	if len(parts) == 1 {
		return parts[0]
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// readBackError stops the capture when the rows can no longer be read as of
// the commit SCN, instead of reading a later state; other errors, such as a
// lost connection, are retried from the checkpoint.
func readBackError(err error, table string, scn uint64) error {
	var oe *network.OracleError
	if !errors.As(err, &oe) {
		return err
	}
	switch oe.ErrCode {
	case 1555, 22924:
		return &SnapshotTooOld{err: errors.ErrExternalSourceFeed.GenWithStackByArgs(fmt.Sprintf(
			"the rows of %s can no longer be read as of the commit SCN %d, their undo or LOB history is gone (%s): "+
				"keep it longer (UNDO_RETENTION, and RETENTION MIN or PCTVERSION of the LOB storage), "+
				"then delete the checkpoint to take a new snapshot", table, scn, oracleMessage(oe)))}
	case 1466, 8181:
		return &SnapshotTooOld{err: errors.ErrExternalSourceFeed.GenWithStackByArgs(fmt.Sprintf(
			"the rows of %s cannot be read as of the commit SCN %d (%s): delete the checkpoint to take a new snapshot",
			table, scn, oracleMessage(oe)))}
	}
	return err
}

func oracleMessage(oe *network.OracleError) string {
	return strings.Join(strings.Fields(oe.ErrMsg), " ")
}
