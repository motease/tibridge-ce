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
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/oracledatafile"
	"go.uber.org/zap"
)

// Without a dictionary (Config.NoDictionary) LogMiner names no table, column
// or value: a change of a table reads
//
//	insert into "UNKNOWN"."OBJ# 20487"("COL 1","COL 2") values (HEXTORAW('c102'),HEXTORAW('61'));
//
// where OBJ# is the object of the table, or of its partition, COL n the
// segment column of the definition the change was written with (DATA_OBJV#,
// SYS.OBJ$.SPARE2), and the values the bytes the row stores. It is how
// LogMiner runs on a database open read only, as an Active Data Guard standby
// is: the online dictionary needs a writable database there (ORA-01300).
//
// The capture reads the definitions of the tracked tables, and rewrites each
// change as LogMiner writes it with the online dictionary, in the session NLS
// formats, so that it is assembled as usual. LOB values are read at commit, as
// with the dictionary; LOB operations, whose rows LogMiner cannot name
// without it, are read by ROWID.

// nodictColumn is a column of a table that its changes hold.
type nodictColumn struct {
	name     string
	dataType string
	lob      bool
	// skip leaves the column out of the rewritten change: a hidden column,
	// or any explicitly ignored column, including supported LOBs.
	skip bool
	// def is the value of a NOT NULL column with a default, in the session
	// formats: a change that leaves the column out, or writes it NULL in its
	// conditions, is of a row older than the column, which Oracle 11g added
	// without storing it in the rows; an update writes it NULL among the
	// columns it sets, which it leaves as they are. Other columns a change
	// leaves out are NULL, at the end of the row.
	def *string
}

// nodictTable is the definition of a tracked table that its changes were
// written with.
type nodictTable struct {
	owner, name string
	// versions are the definition versions (DATA_OBJV#) of the objects of the
	// table and its partitions when it was described.
	versions map[uint64]uint64
	// cols are the columns by SEGMENT_COLUMN_ID.
	cols map[int]nodictColumn
}

// nodictDict holds the definitions of the tracked tables, by object.
type nodictDict struct {
	// fixed contains attested control objects whose immutable layout is outside business schema history.
	fixed   map[uint64]*nodictTable
	history *ddlCatalogHistory
	// bootstrapFrom permits snapshot-layout projection only within the original
	// ready artifact restart range. Physical object/version checks still apply.
	bootstrapFrom uint64
	tables        map[string]*nodictTable // OWNER.TABLE
	objects       map[uint64]*nodictTable // OBJ# of a table or partition
	values        *oracledatafile.ValueDecoder
	ignored       map[string]map[string]bool
	// describe reads the definition of a table again, from the dictionary of
	// now; listObjects lists the objects of the tables and their partitions now.
	// nil in tests.
	describe    func(owner, table string) (*nodictTable, error)
	listObjects func() (map[string]map[uint64]bool, error)
}

// loadNoDictionary describes the tracked tables. conn is a session in their
// container; the capture user needs SELECT on SYS.OBJ$ (SELECT ANY
// DICTIONARY) for the definition versions.
func loadNoDictionary(ctx context.Context, conn *sql.Conn, cfg *Config) (*nodictDict, error) {
	var charset, ncharset string
	err := eachRow(ctx, conn, `SELECT PARAMETER, VALUE FROM NLS_DATABASE_PARAMETERS
 WHERE PARAMETER IN ('NLS_CHARACTERSET', 'NLS_NCHAR_CHARACTERSET')`, nil, func(rows *sql.Rows) error {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return err
		}
		if name == "NLS_CHARACTERSET" {
			charset = value
		} else {
			ncharset = value
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	values, err := oracledatafile.NewValueDecoder(charset, ncharset, nil)
	if err != nil {
		return nil, errUndecodable(fmt.Sprintf("LogMiner without a dictionary: %v", err))
	}
	d := &nodictDict{
		tables: map[string]*nodictTable{}, objects: map[uint64]*nodictTable{}, values: values,
		ignored: map[string]map[string]bool{},
	}
	for table, cols := range cfg.IgnoreColumns {
		set := map[string]bool{}
		for _, c := range cols {
			set[strings.ToUpper(c)] = true
		}
		d.ignored[strings.ToUpper(table)] = set
	}
	d.describe = func(owner, table string) (*nodictTable, error) {
		return describeNoDictTable(ctx, conn, owner, table, d.ignored[owner+"."+table])
	}
	owners := map[string]bool{}
	for _, t := range cfg.Tables {
		if owner, _, err := SplitTable(t); err == nil {
			owners[owner] = true
		}
	}
	d.listObjects = func() (map[string]map[uint64]bool, error) {
		return listNoDictObjects(ctx, conn, owners)
	}
	for _, t := range cfg.Tables {
		owner, table, err := SplitTable(t)
		if err != nil {
			return nil, err
		}
		nt, err := d.describe(owner, table)
		if err != nil {
			return nil, err
		}
		d.add(nt)
	}
	log.Info("oracle logminer mines without a dictionary and decodes the changes itself",
		zap.Int("tables", len(d.tables)), zap.Int("objects", len(d.objects)),
		zap.String("charset", charset), zap.String("ncharset", ncharset))
	return d, nil
}

func (d *nodictDict) add(t *nodictTable) {
	if old := d.tables[t.owner+"."+t.name]; old != nil {
		for obj := range old.versions {
			delete(d.objects, obj)
		}
	}
	d.tables[t.owner+"."+t.name] = t
	for obj := range t.versions {
		d.objects[obj] = t
	}
}

// noDictObjectName is the TABLE_NAME of the changes of object obj that
// LogMiner mines without a dictionary.
func noDictObjectName(obj uint64) string {
	return "OBJ# " + strconv.FormatUint(obj, 10)
}

// objectIDs returns the objects whose changes the capture mines.
func (d *nodictDict) objectIDs() []uint64 {
	ids := make([]uint64, 0, len(d.objects))
	for obj := range d.objects {
		ids = append(ids, obj)
	}
	return ids
}

// describeNoDictTable reads the objects, definition versions and segment
// columns of a table.
func describeNoDictTable(ctx context.Context, conn *sql.Conn, owner, table string, ignored map[string]bool) (*nodictTable, error) {
	t := &nodictTable{owner: owner, name: table, versions: map[uint64]uint64{}, cols: map[int]nodictColumn{}}
	// The changes of a partition carry the definition version of its table:
	// SYS.OBJ$ holds 65535 for a partition.
	var tableVersion uint64
	var partitions []uint64
	err := eachRow(ctx, conn, `SELECT o.OBJECT_ID, NVL(x.SPARE2, 0), o.OBJECT_TYPE FROM ALL_OBJECTS o JOIN SYS.OBJ$ x ON x.OBJ# = o.OBJECT_ID
 WHERE o.OWNER = :1 AND o.OBJECT_NAME = :2 AND o.OBJECT_TYPE IN ('TABLE', 'TABLE PARTITION', 'TABLE SUBPARTITION')`,
		[]any{owner, table}, func(rows *sql.Rows) error {
			var obj, version uint64
			var typ string
			if err := rows.Scan(&obj, &version, &typ); err != nil {
				return err
			}
			if typ == "TABLE" {
				tableVersion = version
				t.versions[obj] = version
			} else {
				partitions = append(partitions, obj)
			}
			return nil
		})
	for _, obj := range partitions {
		t.versions[obj] = tableVersion
	}
	if err != nil {
		if strings.Contains(err.Error(), "ORA-00942") || strings.Contains(err.Error(), "ORA-01031") {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"LogMiner without a dictionary reads the definition versions of the tables in SYS.OBJ$: "+
					"grant SELECT ANY DICTIONARY to the capture user (%v)", err))
		}
		return nil, err
	}
	if len(t.versions) == 0 {
		return nil, errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(fmt.Sprintf("table %s.%s", owner, table))
	}
	var unsupported []string
	defaults := map[int]string{}
	err = eachRow(ctx, conn, `SELECT SEGMENT_COLUMN_ID, COLUMN_NAME, DATA_TYPE, HIDDEN_COLUMN, NULLABLE, DATA_DEFAULT FROM ALL_TAB_COLS
 WHERE OWNER = :1 AND TABLE_NAME = :2 AND SEGMENT_COLUMN_ID IS NOT NULL`, []any{owner, table}, func(rows *sql.Rows) error {
		var (
			seg            int
			name, dataType string
			hidden, null   sql.NullString
			def            sql.NullString
		)
		if err := rows.Scan(&seg, &name, &dataType, &hidden, &null, &def); err != nil {
			return err
		}
		c := nodictColumn{name: name, dataType: dataType, lob: oracledatafile.IsLOB(dataType)}
		if d := strings.TrimSpace(def.String); null.String == "N" && !c.lob && d != "" && !strings.EqualFold(d, "NULL") {
			defaults[seg] = d
		}
		switch {
		case hidden.String == "YES" || ignored[strings.ToUpper(name)]:
			c.skip = true
		case !c.lob && !oracledatafile.Supported(dataType):
			unsupported = append(unsupported, name+" "+dataType)
		}
		t.cols[seg] = c
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(unsupported) > 0 {
		return nil, errUndecodable(fmt.Sprintf("LogMiner without a dictionary cannot decode the columns %s of %s.%s; "+
			"ignore them (ignore_columns) or capture the table from a writable database",
			strings.Join(unsupported, ", "), owner, table))
	}
	for seg, d := range defaults {
		c := t.cols[seg]
		if c.skip {
			continue
		}
		expr, err := selectExpr("C", c.dataType, false)
		if err != nil {
			return nil, err
		}
		var v sql.NullString
		if err := conn.QueryRowContext(ctx, "SELECT "+expr+" FROM (SELECT "+d+` "C" FROM DUAL)`).Scan(&v); err != nil {
			return nil, errUndecodable(fmt.Sprintf("LogMiner without a dictionary: the default of %s.%s.%s (%s) cannot be evaluated: %v",
				owner, table, c.name, d, err))
		}
		if v.Valid {
			c.def = &v.String
			t.cols[seg] = c
		}
	}
	return t, nil
}

// translate rewrites a change of a tracked table that LogMiner wrote without
// a dictionary as it writes it with the online dictionary. A change written
// with another definition of its table than the one described is marked a
// mismatch, as the online dictionary marks it; a later definition is read
// first. Rows of other objects, and DDL, are left as they are.
func (d *nodictDict) translate(r *minedRow) error {
	// Lock/internal records carry ROWID and object identity, not column bytes.
	// Their DATA_OBJV# need not name a row-image definition.
	if r.DataObj != 0 && (r.Op == opInternal || r.Op == opSelectUpdate) {
		if table := d.fixed[r.DataObj]; table != nil {
			r.Owner, r.Table = table.owner, table.name
			return nil
		}
		if d.history != nil {
			table, err := d.history.objectAt(d.catalogSCN(r.SCN), r.DataObj)
			if err != nil {
				return err
			}
			r.Owner, r.Table = table.owner, table.name
			return nil
		}
	}
	if table := d.fixed[r.DataObj]; table != nil && r.Op != opDDL {
		if version, ok := table.versions[r.DataObj]; !ok || version != r.DataObjV {
			return errSchema("Oracle fixed control object version changed")
		}
		frozen := *d
		frozen.fixed = nil
		frozen.history = nil
		frozen.describe = nil
		frozen.objects = map[uint64]*nodictTable{r.DataObj: table}
		if d.history != nil {
			frozen.values = d.history.values
		}
		return frozen.translate(r)
	}
	if d.history != nil && r.Op != opDDL && r.DataObj != 0 {
		table, err := d.history.table(d.catalogSCN(r.SCN), r.DataObj, r.DataObjV)
		if err != nil {
			return err
		}
		frozen := *d
		frozen.history = nil
		frozen.describe = nil
		frozen.objects = map[uint64]*nodictTable{r.DataObj: table}
		frozen.values = d.history.values
		return frozen.translate(r)
	}
	if r.DataObj == 0 && (r.Op == opUnsupported || r.Op == opXMLBegin || r.Op == opXMLWrite || r.Op == opXMLEnd) {
		// LogMiner names the object of a change it cannot decode in
		// TABLE_NAME only: it is passed on as a change of its table that
		// was not decoded.
		for obj, t := range d.objects {
			if strings.TrimSpace(r.Table) == noDictObjectName(obj) {
				r.Owner, r.Table = t.owner, t.name
				break
			}
		}
		return nil
	}
	if r.DataObj == 0 || r.Op == opDDL {
		return nil
	}
	t := d.objects[r.DataObj]
	if t == nil {
		return nil
	}
	// Without a dictionary LogMiner marks every change a dictionary
	// mismatch (STATUS 2); the definition version tells.
	r.Mismatch = false
	if version := t.versions[r.DataObj]; r.DataObjV != version {
		if r.DataObjV > version && d.describe != nil {
			// The table changed after it was described, as a DDL that the
			// capture passed on harmless does.
			nt, err := d.describe(t.owner, t.name)
			if err != nil {
				return err
			}
			log.Info("oracle logminer reads the definition of a table again for its changes without a dictionary",
				zap.String("table", t.owner+"."+t.name), zap.Uint64("scn", r.SCN),
				zap.Uint64("version", r.DataObjV), zap.Uint64("described", version))
			d.add(nt)
			t = nt
		}
		if r.DataObjV != t.versions[r.DataObj] {
			r.Owner, r.Table, r.Mismatch = t.owner, t.name, true
			return nil
		}
	}
	r.Owner, r.Table = t.owner, t.name
	switch r.Op {
	case opInsert, opUpdate, opDelete:
	default:
		// LOB operations name no row without a dictionary; their rows
		// are read by ROWID (assembler.lobOperation).
		return nil
	}
	if strings.TrimSpace(r.Redo) == "" {
		return nil
	}
	redo, err := d.rewrite(t, r.Redo)
	if err != nil {
		return errUndecodable(fmt.Sprintf("%s.%s at SCN %d, mined without a dictionary: %v", t.owner, t.name, r.SCN, err))
	}
	r.Redo = redo
	return nil
}

// rewrite rewrites the SQL_REDO of a row change. The undo of a rollback to a
// savepoint is an update without a where clause.
func (d *nodictDict) rewrite(t *nodictTable, redo string) (string, error) {
	p := &redoParser{s: redo}
	var b strings.Builder
	table := quoteOracle(t.owner) + "." + quoteOracle(t.name)
	switch {
	case p.keywords("insert", "into"):
		if _, err := p.tableName(); err != nil {
			return "", err
		}
		cols, err := d.columnList(p)
		if err != nil {
			return "", err
		}
		if !p.keywords("values") {
			return "", p.errorf("expected values")
		}
		vals, err := d.valueList(p, cols, t)
		if err != nil {
			return "", err
		}
		var names, values []string
		listed := map[int]bool{}
		for _, n := range cols {
			listed[n] = true
		}
		for _, n := range t.segments() {
			if c := t.cols[n]; !listed[n] && !c.skip {
				names, values = append(names, quoteOracle(c.name)), append(values, c.absent())
			}
		}
		for i, n := range cols {
			c, ok := t.cols[n]
			if !ok {
				return "", fmt.Errorf("the table has no segment column %d", n)
			}
			if c.skip {
				continue
			}
			v, err := d.render(c, vals[i])
			if err != nil {
				return "", err
			}
			names, values = append(names, quoteOracle(c.name)), append(values, v)
		}
		fmt.Fprintf(&b, "insert into %s(%s) values (%s);", table, strings.Join(names, ","), strings.Join(values, ","))
	case p.keywords("update"):
		if _, err := p.tableName(); err != nil {
			return "", err
		}
		if !p.keywords("set") {
			return "", p.errorf("expected set")
		}
		set, _, _, err := d.pairs(p, t, ",", false)
		if err != nil {
			return "", err
		}
		var where []string
		if p.keywords("where") {
			var seen map[int]bool
			var byRowID bool
			if where, seen, byRowID, err = d.pairs(p, t, "and", true); err != nil {
				return "", err
			}
			if !byRowID {
				where = append(where, t.absentConditions(seen)...)
			}
		}
		if len(set) == 0 {
			// It set only columns that it leaves as they are: it sets a
			// column to the value it holds.
			for _, c := range where {
				if !strings.HasPrefix(c, "ROWID") && !strings.HasSuffix(c, " IS NULL") {
					set = append(set, c)
					break
				}
			}
			if len(set) == 0 {
				return "", fmt.Errorf("an update that sets no column")
			}
		}
		fmt.Fprintf(&b, "update %s set %s", table, strings.Join(set, ", "))
		if len(where) > 0 {
			fmt.Fprintf(&b, " where %s", strings.Join(where, " and "))
		}
		b.WriteString(";")
	case p.keywords("delete", "from"):
		if _, err := p.tableName(); err != nil {
			return "", err
		}
		if !p.keywords("where") {
			return "", p.errorf("expected where")
		}
		where, seen, byRowID, err := d.pairs(p, t, "and", true)
		if err != nil {
			return "", err
		}
		if !byRowID {
			where = append(where, t.absentConditions(seen)...)
		}
		fmt.Fprintf(&b, "delete from %s where %s;", table, strings.Join(where, " and "))
	default:
		return "", p.errorf("unsupported statement")
	}
	p.space()
	if p.peek() == ';' {
		p.pos++
	}
	p.space()
	if !p.eof() {
		return "", p.errorf("unexpected trailing text")
	}
	return b.String(), nil
}

// rawValue is a value as LogMiner writes it without a dictionary.
type rawValue struct {
	null  bool
	bytes []byte
}

var rawHexDigit = func() [256]bool {
	var valid [256]bool
	for _, c := range []byte("0123456789abcdefABCDEF") {
		valid[c] = true
	}
	return valid
}()

// segmentColumn parses "COL n".
func segmentColumn(name string) (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(name, "COL ")))
	if err != nil || !strings.HasPrefix(name, "COL ") || n <= 0 {
		return 0, fmt.Errorf("unexpected column %q", name)
	}
	return n, nil
}

func (d *nodictDict) columnList(p *redoParser) ([]int, error) {
	if err := p.expect('('); err != nil {
		return nil, err
	}
	var cols []int
	for {
		name, err := p.identifier()
		if err != nil {
			return nil, err
		}
		n, err := segmentColumn(name)
		if err != nil {
			return nil, err
		}
		cols = append(cols, n)
		p.space()
		if p.peek() != ',' {
			break
		}
		p.pos++
	}
	return cols, p.expect(')')
}

func (d *nodictDict) valueList(p *redoParser, columns []int, table *nodictTable) ([]rawValue, error) {
	n := len(columns)
	if err := p.expect('('); err != nil {
		return nil, err
	}
	vals := make([]rawValue, 0, n)
	for {
		keep := true
		if len(vals) < n {
			c := table.cols[columns[len(vals)]]
			keep = !c.skip && !c.lob
		}
		v, err := rawValueOf(p, keep)
		if err != nil {
			return nil, err
		}
		vals = append(vals, v)
		p.space()
		if p.peek() != ',' {
			break
		}
		p.pos++
	}
	if len(vals) != n {
		return nil, p.errorf("%d columns, %d values", n, len(vals))
	}
	return vals, p.expect(')')
}

// rawValueOf parses NULL or HEXTORAW('...'). Excluded values and LOB
// locators still have their complete syntax checked, without allocating a
// copy of the hexadecimal text and decoded bytes that nobody will use.
func rawValueOf(p *redoParser, materialize bool) (rawValue, error) {
	p.space()
	start := p.pos
	for !p.eof() && isWordByte(p.s[p.pos]) {
		p.pos++
	}
	word := strings.ToUpper(p.s[start:p.pos])
	switch word {
	case "NULL":
		return rawValue{null: true}, nil
	case "HEXTORAW":
		if err := p.expect('('); err != nil {
			return rawValue{}, err
		}
		p.space()
		if p.peek() != '\'' {
			return rawValue{}, p.errorf("HEXTORAW: expected a string argument")
		}
		if !materialize {
			p.pos++
			n := strings.IndexByte(p.s[p.pos:], '\'')
			if n < 0 || n%2 != 0 {
				return rawValue{}, p.errorf("HEXTORAW: incomplete hexadecimal string")
			}
			digits := p.s[p.pos : p.pos+n]
			for i := 0; i < len(digits); i++ {
				if !rawHexDigit[digits[i]] {
					return rawValue{}, p.errorf("HEXTORAW: invalid hexadecimal digit")
				}
			}
			p.pos += n + 1
			return rawValue{}, p.expect(')')
		}
		s, err := p.stringLiteral()
		if err != nil {
			return rawValue{}, err
		}
		b, err := hex.DecodeString(s)
		if err != nil {
			return rawValue{}, p.errorf("HEXTORAW: %v", err)
		}
		return rawValue{bytes: b}, p.expect(')')
	}
	return rawValue{}, p.errorf("unexpected value")
}

// pairs parses the assignments of a set clause, or the conditions of a where
// clause, and renders them with the names and values of the table.
func (d *nodictDict) pairs(p *redoParser, t *nodictTable, sep string, where bool) (out []string, seen map[int]bool, byRowID bool, err error) {
	seen = map[int]bool{}
	for {
		// The undo of a change names its row by ROWID, as with the
		// dictionary.
		if where && p.keywords("ROWID") {
			if err := p.expect('='); err != nil {
				return nil, nil, false, err
			}
			p.space()
			if p.peek() != '\'' {
				return nil, nil, false, p.errorf("ROWID: expected a string literal")
			}
			rowID, err := p.stringLiteral()
			if err != nil {
				return nil, nil, false, err
			}
			byRowID = true
			out = append(out, "ROWID = '"+rowID+"'")
			if !p.keywords("and") {
				break
			}
			continue
		}
		name, err := p.identifier()
		if err != nil {
			return nil, nil, false, err
		}
		n, err := segmentColumn(name)
		if err != nil {
			return nil, nil, false, err
		}
		seen[n] = true
		c, ok := t.cols[n]
		if !ok {
			return nil, nil, false, fmt.Errorf("the table has no segment column %d", n)
		}
		var v rawValue
		if where && p.keywords("IS", "NULL") {
			v.null = true
		} else {
			p.space()
			if err := p.expect('='); err != nil {
				return nil, nil, false, err
			}
			if v, err = rawValueOf(p, !c.skip && !c.lob); err != nil {
				return nil, nil, false, err
			}
		}
		// The online dictionary leaves LOB columns out of the conditions,
		// which without it hold their locators.
		if !c.skip && !(where && c.lob) && !(!where && v.null && c.def != nil) {
			switch {
			case where && v.null && c.def != nil:
				out = append(out, quoteOracle(c.name)+" = "+c.absent())
			case where && v.null:
				out = append(out, quoteOracle(c.name)+" IS NULL")
			default:
				r, err := d.render(c, v)
				if err != nil {
					return nil, nil, false, err
				}
				out = append(out, quoteOracle(c.name)+" = "+r)
			}
		}
		if sep == "," {
			p.space()
			if p.peek() != ',' {
				break
			}
			p.pos++
		} else if !p.keywords("and") {
			break
		}
	}
	return out, seen, byRowID, nil
}

// segments returns the segment columns of the table in order.
func (t *nodictTable) segments() []int {
	segs := make([]int, 0, len(t.cols))
	for n := range t.cols {
		segs = append(segs, n)
	}
	slices.Sort(segs)
	return segs
}

// absent renders the value of a column that a change leaves out.
func (c nodictColumn) absent() string {
	if c.def != nil {
		return "'" + strings.ReplaceAll(*c.def, "'", "''") + "'"
	}
	return "NULL"
}

// absentConditions completes the conditions of a change, which name every
// column with ALL COLUMNS supplemental logging, with the columns it leaves
// out; LOB columns are never in conditions.
func (t *nodictTable) absentConditions(seen map[int]bool) []string {
	var out []string
	for _, n := range t.segments() {
		c := t.cols[n]
		if seen[n] || c.skip || c.lob {
			continue
		}
		if c.def != nil {
			out = append(out, quoteOracle(c.name)+" = "+c.absent())
		} else {
			out = append(out, quoteOracle(c.name)+" IS NULL")
		}
	}
	return out
}

// render writes a value as the online dictionary does: text in quotes, a RAW
// with HEXTORAW, a LOB as the empty LOB its value replaces, an empty value of
// another type as NULL.
func (d *nodictDict) render(c nodictColumn, v rawValue) (string, error) {
	switch {
	case v.null:
		return c.absent(), nil
	case c.lob:
		if strings.EqualFold(c.dataType, "BLOB") {
			return "EMPTY_BLOB()", nil
		}
		return "EMPTY_CLOB()", nil
	case len(v.bytes) == 0:
		return "NULL", nil
	case strings.EqualFold(c.dataType, "RAW"):
		return "HEXTORAW('" + hex.EncodeToString(v.bytes) + "')", nil
	}
	s, err := d.values.Decode(c.dataType, v.bytes)
	if err != nil {
		return "", fmt.Errorf("column %s: %v", c.name, err)
	}
	return "'" + strings.ReplaceAll(s, "'", "''") + "'", nil
}

// prepareNoDictionary describes the tracked tables for mining without a
// dictionary, and tells whether the database is a physical standby.
func (m *miner) prepareNoDictionary(ctx context.Context) error {
	if !m.cfg.NoDictionary {
		return nil
	}
	var role sql.NullString
	if err := m.conn.QueryRowContext(ctx, "SELECT DATABASE_ROLE FROM V$DATABASE").Scan(&role); err != nil {
		return err
	}
	m.standby = role.String == "PHYSICAL STANDBY"
	// The continuous session needs the online dictionary.
	m.noStream = true
	if m.dictConn == nil {
		conn, err := m.cfg.DB.Conn(ctx)
		if err != nil {
			return err
		}
		if m.cfg.PDB != "" {
			if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+quoteOracle(strings.ToUpper(m.cfg.PDB))); err != nil {
				conn.Close()
				return err
			}
		}
		if err := SetSessionFormats(ctx, conn); err != nil {
			conn.Close()
			return err
		}
		m.dictConn = conn
	}
	d, err := loadNoDictionary(ctx, m.dictConn, &m.cfg)
	if err != nil {
		return err
	}
	m.nodict = d
	if m.standby {
		log.Info("oracle logminer mines the archived logs of a physical standby", zap.Int("redoThreads", m.threads))
	}
	return nil
}

// objects returns the objects whose changes are mined without a dictionary,
// nil with the dictionary.
func (m *miner) objects() []uint64 {
	if m.nodict == nil {
		return nil
	}
	return m.nodict.objectIDs()
}

// standbySCN is the current SCN of a physical standby, for mining its
// archived logs: below the end of the last archived log of every enabled
// thread of the primary, the SCN the standby applied, and, but without
// flashback, the latest SCN it reads as of (standbyFlashbackSCN), as the rows
// read again at commit and the Views are. Zero, while a thread has no archived log,
// means wait. A thread whose instance is idle archives late: the primary
// bounds that with ARCHIVE_LAG_TARGET.
func (m *miner) standbySCN(ctx context.Context) (uint64, error) {
	var (
		threads, archived int
		end, applied      sql.NullInt64
	)
	// (Oracle 11.2.0.1 refuses a scalar subquery beside the aggregates: ORA-00937)
	err := m.conn.QueryRowContext(ctx, `SELECT COUNT(*), COUNT(a.NEXT_CHANGE#), MIN(a.NEXT_CHANGE#) - 1, MIN(d.CURRENT_SCN)
  FROM V$THREAD t
  CROSS JOIN (SELECT CURRENT_SCN FROM V$DATABASE) d
  LEFT JOIN (SELECT THREAD#, MAX(NEXT_CHANGE#) NEXT_CHANGE# FROM V$ARCHIVED_LOG
              WHERE STANDBY_DEST = 'NO' AND RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE)
              GROUP BY THREAD#) a ON a.THREAD# = t.THREAD#
 WHERE t.ENABLED <> 'DISABLED'`).Scan(&threads, &archived, &end, &applied)
	if err != nil {
		return 0, err
	}
	if threads == 0 || archived != threads || !end.Valid || !applied.Valid {
		return 0, nil
	}
	scn := uint64(min(end.Int64, applied.Int64))
	// the archives bound it, as the standby applies on
	m.cfg.StandbyStall.Observe(scn, time.Now())
	if m.cfg.Flashback == FlashbackOff {
		return scn, nil
	}
	// and the SCN it reads as of at the latest, which lags some minutes
	return standbyFlashbackSCN(ctx, m.conn, scn)
}

// standbyThreads takes the threads of the primary that a physical standby
// lists as open: on the standby they are closed, but their redo goes on in
// archived logs to come.
func standbyThreads(threads []redoThread) []redoThread {
	out := make([]redoThread, len(threads))
	for i, t := range threads {
		t.Open = true
		out[i] = t
	}
	return out
}

// rowIDDigits are the digits of an extended ROWID, six of the data object,
// three of the file, six of the block and three of the row.
const rowIDDigits = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"

// withDataObject completes a ROWID that names its row without the data
// object, as the LOB locator of a change mined without a dictionary does,
// with the data object dataObj.
func withDataObject(rowID string, dataObj uint64) string {
	if len(rowID) != 18 || dataObj == 0 || !strings.HasPrefix(rowID, "AAAAAA") || strings.Trim(rowID[6:], "A") == "" {
		return rowID
	}
	var obj [6]byte
	for i := 5; i >= 0; i-- {
		obj[i] = rowIDDigits[dataObj%64]
		dataObj /= 64
	}
	return string(obj[:]) + rowID[6:]
}

// lockedRow remembers a row of a table with LOB columns that a transaction
// locked or changed, as LogMiner mines it without a dictionary.
func (a *assembler) lockedRow(r minedRow) {
	table := strings.ToUpper(r.Owner + "." + strings.TrimSpace(r.Table))
	if lob := a.lobs[table]; lob == nil || lob.mode == lobSkip {
		return
	}
	if _, ok := a.tracked[table]; !ok {
		return
	}
	rowID := withDataObject(r.RowID, r.DataObjD)
	if !physicalRowID(rowID) {
		return
	}
	l := lobRowID{table: table, rowID: rowID}
	if slices.Contains(a.locks[r.XID], l) {
		return
	}
	if a.locks == nil {
		a.locks = map[string][]lobRowID{}
	}
	a.locks[r.XID] = append(a.locks[r.XID], l)
}

// listNoDictObjects lists the objects of the tables, and of their partitions,
// of the owners, by OWNER.TABLE.
func listNoDictObjects(ctx context.Context, conn *sql.Conn, owners map[string]bool) (map[string]map[uint64]bool, error) {
	out := map[string]map[uint64]bool{}
	for owner := range owners {
		err := eachRow(ctx, conn, `SELECT OBJECT_NAME, OBJECT_ID FROM ALL_OBJECTS
 WHERE OWNER = :1 AND OBJECT_TYPE IN ('TABLE', 'TABLE PARTITION', 'TABLE SUBPARTITION')`, []any{owner}, func(rows *sql.Rows) error {
			var (
				name string
				obj  uint64
			)
			if err := rows.Scan(&name, &obj); err != nil {
				return err
			}
			key := owner + "." + name
			if out[key] == nil {
				out[key] = map[uint64]bool{}
			}
			out[key][obj] = true
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// refresh describes again the tables that have objects the capture does not
// mine yet, as a partition added since: the dictionary is ahead of the redo
// mined, so a partition is described before its first change is mined. It
// reports whether the objects mined changed.
func (d *nodictDict) refresh() (bool, error) {
	if d.listObjects == nil {
		return false, nil
	}
	now, err := d.listObjects()
	if err != nil {
		return false, err
	}
	changed := false
	for name, t := range d.tables {
		for obj := range now[name] {
			if _, ok := t.versions[obj]; ok {
				continue
			}
			nt, err := d.describe(t.owner, t.name)
			if err != nil {
				return false, err
			}
			log.Info("oracle logminer mines the changes of new objects of a table without a dictionary, as a new partition",
				zap.String("table", name), zap.Int("objects", len(nt.versions)))
			d.add(nt)
			changed = true
			break
		}
	}
	return changed, nil
}

// refreshObjects mines the changes of the partitions added to the tables
// since they were described, without a dictionary.
func (m *miner) refreshObjects(ctx context.Context) error {
	if m.nodict == nil {
		return nil
	}
	changed, err := m.nodict.refresh()
	if err != nil || !changed {
		return err
	}
	m.query, m.args, err = contentsQuery(m.cfg.PDB, m.cfg.Tables, m.cfg.Views, m.queryStarts, "", m.objects())
	if err == nil && m.cfg.Fusion {
		m.query = fusionQuery(m.query)
	}
	return err
}

// catalogSCN projects an open transaction's pre-snapshot row into the frozen
// snapshot layout. Oracle holds DML table locks until commit, preventing DDL
// from changing that table across this transaction. Covered commits can contain
// obsolete layouts; their deferred failures must still be discarded at commit.
func (d *nodictDict) catalogSCN(scn uint64) uint64 {
	if d.bootstrapFrom != 0 && scn >= d.bootstrapFrom && d.history != nil && len(d.history.Epochs) > 0 && scn < d.history.Epochs[0].SCN {
		return d.history.Epochs[0].SCN
	}
	return scn
}
