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
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"sync"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"go.uber.org/zap"
)

// Oracle reads Oracle tables, or Dameng tables when Dameng is set, as the
// LogMiner snapshots copy them (oraclelogminer.RowReader), from the database
// of the sessions of DB: an Oracle service is the PDB of the tables.
type Oracle struct {
	DB *sql.DB
	// Plain, when set, reads the columns without LOBs: DB fetches few rows
	// per round trip, as a row may hold LOB values, and Plain many.
	Plain  *sql.DB
	Dameng bool
	// LOBMaxBytes bounds a LOB value.
	LOBMaxBytes int64
	// ReleaseBeforeCallback drains and closes a read before handing its rows
	// to the consumer. Shared View callbacks may need another source session;
	// holding the scan's permit meanwhile can exhaust the whole shared budget.
	ReleaseBeforeCallback bool

	// scn is the expression of the current SCN the user may read, found
	// once (versionHigh).
	scnMu sync.Mutex
	scn   string
}

// oracleVersion is the hidden version of the rows of an Oracle table: the
// SCN of the commit that last changed the block of the row, or the row
// itself in a table created with ROWDEPENDENCIES. It is an upper bound
// that never falls, so a later write never hides below it.
const oracleVersion = "ORA_ROWSCN"

// scnExprs read the current SCN, the first the user may read: a transaction
// that commits later commits above it. The last one, an SCN of a minute
// ago, is for a user without SELECT_CATALOG_ROLE or EXECUTE on
// DBMS_FLASHBACK.
var scnExprs = []string{
	"(SELECT CURRENT_SCN FROM V$DATABASE)",
	"DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER",
	"TIMESTAMP_TO_SCN(SYSTIMESTAMP - INTERVAL '60' SECOND)",
}

// VersionExpr is ORA_ROWSCN, which the windows compare.
func (o *Oracle) VersionExpr(*Table) string { return oracleVersion }

// versionHigh is the expression of the SCN no transaction can still commit
// at or below, the largest watermark of a hidden version.
func (o *Oracle) versionHigh(ctx context.Context) (string, error) {
	o.scnMu.Lock()
	defer o.scnMu.Unlock()
	if o.scn != "" {
		return o.scn, nil
	}
	var firstErr error
	for _, expr := range scnExprs {
		var v sql.NullString
		err := o.DB.QueryRowContext(ctx, "SELECT TO_CHAR("+expr+") FROM DUAL").Scan(&v)
		if err == nil && v.Valid {
			o.scn = expr
			log.Info("watermark capture reads the current SCN for the hidden row versions", zap.String("expr", expr))
			return expr, nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	return "", fmt.Errorf("read the current SCN for ORA_ROWSCN: %w", firstErr)
}

var _ Dialect = (*Oracle)(nil)

type oracleTable struct {
	owner, name string
	cols        []oracleschema.Column
}

func (o *Oracle) Describe(ctx context.Context, source string, key []string) (*Table, error) {
	owner, name, err := oraclelogminer.SplitTable(source)
	if err != nil {
		return nil, err
	}
	conn, err := o.DB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	cols, pk, err := oracleschema.Describe(ctx, conn, owner, name)
	if err != nil {
		return nil, err
	}
	t := &Table{Source: owner + "." + name, impl: &oracleTable{owner: owner, name: name, cols: cols}}
	var views int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM ALL_VIEWS WHERE OWNER = :1 AND VIEW_NAME = :2",
		owner, name).Scan(&views); err != nil {
		return nil, err
	}
	t.View = views > 0
	if !t.View && !o.Dameng {
		t.Version = oracleVersion
	}
	for _, c := range cols {
		t.Columns = append(t.Columns, Column{Name: c.Name, Type: c.DataType, Mark: o.markType(c.DataType)})
	}
	t.Key = key
	if len(t.Key) == 0 {
		t.Key = pk
	}
	return t, nil
}

func (o *Oracle) markType(dataType string) MarkType {
	t := strings.ToUpper(dataType)
	switch {
	case o.Dameng && strings.Contains(t, "TIME ZONE"):
		// read in UTC by Oracle functions only
		return MarkOther
	case t == "DATE", t == "DATETIME", strings.HasPrefix(t, "DATETIME("), strings.HasPrefix(t, "TIMESTAMP"):
		return MarkTime
	case t == "NUMBER", t == "INTEGER", t == "INT", t == "BIGINT", t == "SMALLINT", t == "TINYINT",
		t == "DECIMAL", t == "NUMERIC", t == "DEC", t == "BYTE":
		return MarkNumber
	}
	return MarkOther
}

func (o *Oracle) table(t *Table) *oracleTable { return t.impl.(*oracleTable) }

func (o *Oracle) from(t *Table) string {
	ot := o.table(t)
	return o.Quote(ot.owner) + "." + o.Quote(ot.name)
}

func (o *Oracle) Quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// OpenSince reads the oldest transaction that made changes, in the clock of
// the operating system of the server, as SYSTIMESTAMP gives it, or in UTC
// for a column with a time zone. It needs SELECT on V_$TRANSACTION; Dameng
// is left to the safety lag.
func (o *Oracle) OpenSince(ctx context.Context, t *Table, s Strategy) (string, error) {
	if o.Dameng {
		return "", nil
	}
	expr := "TO_CHAR(MIN(START_DATE), 'YYYY-MM-DD HH24:MI:SS')"
	if o.zoned(t, s) {
		expr = "TO_CHAR(SYS_EXTRACT_UTC(FROM_TZ(CAST(MIN(START_DATE) AS TIMESTAMP), TO_CHAR(SYSTIMESTAMP, 'TZH:TZM'))), " +
			"'YYYY-MM-DD HH24:MI:SS')"
	}
	var v sql.NullString
	err := o.DB.QueryRowContext(ctx, "SELECT "+expr+" FROM V$TRANSACTION").Scan(&v)
	return v.String, err
}

func (o *Oracle) Count(ctx context.Context, t *Table, limit int64) (int64, error) {
	var n int64
	err := o.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM (SELECT 1 FROM "+o.from(t)+" WHERE ROWNUM <= "+
		strconv.FormatInt(limit+1, 10)+")").Scan(&n)
	return n, err
}

func (o *Oracle) dataType(t *Table, s Strategy) string {
	for _, c := range o.table(t).cols {
		if c.Name == s.Column {
			return strings.ToUpper(c.DataType)
		}
	}
	return ""
}

func (o *Oracle) zoned(t *Table, s Strategy) bool {
	return strings.Contains(o.dataType(t, s), "TIME ZONE")
}

// dateOnly reports a Dameng DATE, which has no time of day.
func (o *Oracle) dateOnly(t *Table, s Strategy) bool { return o.Dameng && o.dataType(t, s) == "DATE" }

func (o *Oracle) timeFormat() string {
	if o.Dameng {
		return "YYYY-MM-DD HH24:MI:SS.FF6"
	}
	return "YYYY-MM-DD HH24:MI:SS.FF9"
}

// markExpr is the watermark text of inner, the watermark column or its MAX.
func (o *Oracle) markExpr(t *Table, s Strategy, inner string) string {
	if s.Type != MarkTime {
		if o.Dameng {
			return "TO_CHAR(" + inner + ")"
		}
		return "TO_CHAR(" + inner + ", 'TM9', 'NLS_NUMERIC_CHARACTERS=''.,''')"
	}
	if o.zoned(t, s) {
		inner = "SYS_EXTRACT_UTC(" + inner + ")"
	}
	return "TO_CHAR(CAST(" + inner + " AS TIMESTAMP(" + strconv.Itoa(o.MarkDigits(t, s)) + ")), '" + o.timeFormat() + "')"
}

func (o *Oracle) Max(ctx context.Context, t *Table, s Strategy) (string, error) {
	query := "SELECT " + o.markExpr(t, s, "MAX("+o.Quote(s.Column)+")") + " FROM " + o.from(t)
	if s.Type == MarkVersion {
		high, err := o.versionHigh(ctx)
		if err != nil {
			return "", err
		}
		query = "SELECT TO_CHAR(" + high + ") FROM DUAL"
	}
	var v sql.NullString
	err := o.DB.QueryRowContext(ctx, query).Scan(&v)
	return strings.TrimSpace(v.String), err
}

// Clock reads the clock of the server as the watermark text of a time
// column: SYSTIMESTAMP, in UTC for a column with a time zone, as the
// operating system of the server tells it otherwise (OpenClock).
func (o *Oracle) Clock(ctx context.Context, t *Table, s Strategy) (string, error) {
	var v sql.NullString
	err := o.DB.QueryRowContext(ctx, "SELECT "+o.markExpr(t, s, "SYSTIMESTAMP")+" FROM DUAL").Scan(&v)
	return strings.TrimSpace(v.String), err
}

func (o *Oracle) MarkParam(t *Table, s Strategy, n int) string {
	p := ":" + strconv.Itoa(n)
	if s.Type != MarkTime {
		return "TO_NUMBER(" + p + ")"
	}
	switch {
	case o.dateOnly(t, s):
		return "TO_DATE(SUBSTR(" + p + ", 1, 10), 'YYYY-MM-DD')"
	case o.dataType(t, s) == "DATE":
		// a DATE compared with a TIMESTAMP would be converted, which keeps
		// its index from being used; a DATE has whole seconds
		return "TO_DATE(SUBSTR(" + p + ", 1, 19), 'YYYY-MM-DD HH24:MI:SS')"
	case o.zoned(t, s):
		return "FROM_TZ(TO_TIMESTAMP(" + p + ", '" + o.timeFormat() + "'), 'UTC')"
	}
	return "TO_TIMESTAMP(" + p + ", '" + o.timeFormat() + "')"
}

func (o *Oracle) MarkDigits(*Table, Strategy) int {
	if o.Dameng {
		return 6
	}
	return 9
}

// MaxAll reads one end of the index of each watermark column: every branch
// of the UNION ALL is an INDEX FULL SCAN (MIN/MAX).
func (o *Oracle) MaxAll(ctx context.Context, tables []*Table, strategies []Strategy) ([]string, error) {
	high := ""
	for _, s := range strategies {
		if s.Type == MarkVersion {
			var err error
			if high, err = o.versionHigh(ctx); err != nil {
				return nil, err
			}
			break
		}
	}
	return unionMax(len(tables), func(i int) string {
		if strategies[i].Type == MarkVersion {
			return "SELECT " + strconv.Itoa(i) + " I, TO_CHAR(" + high + ") M FROM DUAL"
		}
		return "SELECT " + strconv.Itoa(i) + " I, " + o.markExpr(tables[i], strategies[i], "MAX("+o.Quote(strategies[i].Column)+")") +
			" M FROM " + o.from(tables[i])
	}, func(query string) (map[int]string, error) { return queryIndexed(ctx, o.DB, query) })
}

// OpenClock: the clock of the server operating system, or UTC for a column
// with a time zone; Dameng cannot tell its open transactions.
func (o *Oracle) OpenClock(t *Table, s Strategy) string {
	switch {
	case o.Dameng:
		return ""
	case o.zoned(t, s):
		return "utc"
	}
	return "local"
}

// KeyParam converts a key value with an explicit format, as the session
// NLS settings may differ: a time from its text, a binary value from hex,
// and a CHAR to a CHAR of its length, compared with blanks padded.
func (o *Oracle) KeyParam(t *Table, column string, n int) string {
	p := ":" + strconv.Itoa(n)
	for _, c := range o.table(t).cols {
		if c.Name != column {
			continue
		}
		typ := strings.ToUpper(c.DataType)
		switch {
		case typ == "DATE" && o.Dameng:
			return "TO_DATE(SUBSTR(" + p + ", 1, 10), 'YYYY-MM-DD')"
		case typ == "DATE":
			return "TO_DATE(SUBSTR(" + p + ", 1, 19), 'YYYY-MM-DD HH24:MI:SS')"
		case strings.HasPrefix(typ, "TIMESTAMP"), strings.HasPrefix(typ, "DATETIME"):
			return "TO_TIMESTAMP(" + p + ", 'YYYY-MM-DD HH24:MI:SS.FF')"
		case typ == "RAW", typ == "BINARY", typ == "VARBINARY":
			return "HEXTORAW(" + p + ")"
		case typ == "CHAR", typ == "NCHAR":
			return "CAST(" + p + " AS " + typ + "(" + strconv.FormatInt(max(c.CharLength, 1), 10) + "))"
		case o.markType(c.DataType) == MarkNumber:
			return "TO_NUMBER(" + p + ")"
		}
	}
	return p
}

func (o *Oracle) CountWhere(ctx context.Context, t *Table, where string, args []string) (int64, error) {
	params := make([]any, len(args))
	for i, a := range args {
		params[i] = a
	}
	var n int64
	err := o.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+o.from(t)+" WHERE "+where, params...).Scan(&n)
	return n, err
}

func (o *Oracle) Index(ctx context.Context, t *Table, column string) (string, error) {
	ot := o.table(t)
	var name sql.NullString
	if t.View {
		err := o.DB.QueryRowContext(ctx, `SELECT MIN(c.TABLE_OWNER || '.' || c.TABLE_NAME || '.' || c.INDEX_NAME)
  FROM ALL_DEPENDENCIES d JOIN ALL_IND_COLUMNS c ON c.TABLE_OWNER = d.REFERENCED_OWNER AND c.TABLE_NAME = d.REFERENCED_NAME
 WHERE d.OWNER = :1 AND d.NAME = :2 AND d.TYPE = 'VIEW' AND d.REFERENCED_TYPE = 'TABLE'
   AND c.COLUMN_NAME = :3 AND c.COLUMN_POSITION = 1`, ot.owner, ot.name, column).Scan(&name)
		return name.String, err
	}
	err := o.DB.QueryRowContext(ctx, `SELECT MIN(INDEX_NAME) FROM ALL_IND_COLUMNS
 WHERE TABLE_OWNER = :1 AND TABLE_NAME = :2 AND COLUMN_NAME = :3 AND COLUMN_POSITION = 1`, ot.owner, ot.name, column).Scan(&name)
	return name.String, err
}

func (o *Oracle) Read(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args []string,
	fn func([]externalsource.Column, string) error,
) error {
	return o.read(ctx, t, columns, mark, where, args, nil, fn)
}

func (o *Oracle) ReadOrdered(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args, order []string,
	fn func([]externalsource.Column, string) error,
) error {
	return o.read(ctx, t, columns, mark, where, args, order, fn)
}

func (o *Oracle) read(ctx context.Context, t *Table, columns []string, mark *Strategy, where string, args, order []string,
	fn func([]externalsource.Column, string) error,
) error {
	ot := o.table(t)
	var names, types []string
	db := o.DB
	if o.Plain != nil {
		db = o.Plain
	}
	for _, c := range ot.cols {
		if wanted(columns, c.Name) {
			names, types = append(names, c.Name), append(types, c.DataType)
			if oraclelogminer.IsLOB(c.DataType) {
				db = o.DB
			}
		}
	}
	newReader := oraclelogminer.NewRowReader
	if o.Dameng {
		newReader = oraclelogminer.NewDamengRowReader
	}
	reader, err := newReader(names, types, o.LOBMaxBytes)
	if err != nil {
		return fmt.Errorf("read %s: %w", t.Source, err)
	}
	list := reader.SelectList()
	if mark != nil {
		list += ", " + o.markExpr(t, *mark, markColumn(o, t, *mark))
	}
	from := o.from(t) + " W"
	if where != "" {
		if t.MarkIndex != "" {
			// The cursor of the windows is shared, and its plan made for
			// the binds it first saw: a full scan for a large window must
			// not read the small ones.
			sep := " "
			if o.Dameng {
				sep = ", "
			}
			list = "/*+ INDEX(W" + sep + o.Quote(t.MarkIndex) + ") */ " + list
		}
		from += " WHERE " + where
	}
	if len(order) > 0 {
		quoted := make([]string, len(order))
		for i, column := range order {
			quoted[i] = o.Quote(column)
		}
		from += " ORDER BY " + strings.Join(quoted, ", ")
	}
	params := make([]any, len(args))
	for i, a := range args {
		params[i] = a
	}
	rows, closeRows, err := reader.QueryRows(ctx, db, "SELECT "+list+" FROM "+from, from, false, params...)
	if err != nil {
		return err
	}
	defer closeRows()
	var buffered *oracleReadBuffer
	consume := fn
	if o.ReleaseBeforeCallback {
		buffered = &oracleReadBuffer{}
		defer buffered.close()
		consume = buffered.append
	}
	var (
		markValue sql.NullString
		extra     []any
	)
	if mark != nil {
		extra = append(extra, &markValue)
	}
	for rows.Next() {
		// a stop does not wait for the rows, and the reads of their LOBs,
		// still to come
		if err := ctx.Err(); err != nil {
			return err
		}
		cols, err := reader.Scan(rows, extra...)
		if err != nil {
			return err
		}
		if err := consume(cols, strings.TrimSpace(markValue.String)); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	closeRows()
	if buffered != nil {
		return buffered.replay(ctx, fn)
	}
	return nil
}

func (o *Oracle) Classify(err error) error { return oraclelogminer.ClassifyError(err) }

func (o *Oracle) Close() error {
	if o.Plain != nil {
		_ = o.Plain.Close()
	}
	return o.DB.Close()
}

// KeyBounds returns the smallest and the largest key, each a probe of an
// end of the key index.
func (o *Oracle) KeyBounds(ctx context.Context, t *Table) (string, string, error) {
	col := o.Quote(t.Key[0])
	from := " FROM " + o.from(t) + ")"
	format := ", 'TM9')"
	if o.Dameng {
		format = ")"
	}
	var lo, hi sql.NullString
	err := o.DB.QueryRowContext(ctx, "SELECT TO_CHAR((SELECT MIN("+col+")"+from+format+", TO_CHAR((SELECT MAX("+col+")"+from+format+
		" FROM DUAL").Scan(&lo, &hi)
	return lo.String, hi.String, err
}

// KeySums sums the keys by range in one scan of the key index.
func (o *Oracle) KeySums(ctx context.Context, t *Table, base, width string, lo, hi *big.Int) ([]tablediff.KeySum, error) {
	k := o.Quote(t.Key[0])
	bucket := "FLOOR((" + k + " - " + base + ") / " + width + ")"
	format := ", 'TM9')"
	if o.Dameng {
		bucket = "CAST(" + bucket + " AS BIGINT)"
		format = ")"
	}
	rows, err := o.DB.QueryContext(ctx, fmt.Sprintf("SELECT %s, COUNT(*), TO_CHAR(SUM(%s)%s, TO_CHAR(SUM(MOD(%s, %d) * MOD(%s, %d))%s "+
		"FROM %s%s GROUP BY %s", bucket, k, format, k, tablediff.KeyMixPrime1, k, tablediff.KeyMixPrime2, format,
		o.from(t), tablediff.KeyRangeWhere(k, lo, hi), bucket))
	if err != nil {
		return nil, err
	}
	return tablediff.ScanKeySums(rows)
}

// DuplicateKeys counts the key values more than one row holds.
func (o *Oracle) DuplicateKeys(ctx context.Context, t *Table) (int64, error) {
	keys := make([]string, len(t.Key))
	for i, k := range t.Key {
		keys[i] = o.Quote(k)
	}
	q := "SELECT COUNT(*) FROM (SELECT 1 FROM " + o.from(t) + " GROUP BY " + strings.Join(keys, ", ") + " HAVING COUNT(*) > 1)"
	var n int64
	err := o.DB.QueryRowContext(ctx, q).Scan(&n)
	return n, err
}
