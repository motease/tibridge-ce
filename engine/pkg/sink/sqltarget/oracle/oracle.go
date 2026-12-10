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

// Package oracle is the Oracle dialect of the SQL target sink. Its
// statements run on Oracle 11g and later. A schema is a user, which the
// operator creates; the sink creates and changes tables in it.
//
// The package also holds the Dameng (DM8) dialect, which speaks the same
// SQL in its Oracle compatible mode (COMPATIBLE_MODE 2): MERGE, ROWNUM,
// PL/SQL blocks, the ALL_ dictionary views, ” as NULL and a DATE with a
// time of day. It differs in its driver and error codes, its type names,
// and schemas that are not users.
//
// The YashanDB dialect speaks it too, with ? bind markers, positive error
// codes, its own session formats and type names, and its pure-Go driver,
// which binds LOB values of any size as text or bytes.
// TenSafe modified this file for TiBridge Community Edition.

package oracle

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/damengdriver"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	go_ora "github.com/sijms/go-ora/v2"
	"github.com/sijms/go-ora/v2/network"
)

const (
	maxParams = 65535
	// maxRows bounds the rows of the UNION ALL a MERGE reads them from.
	maxRows       = 500
	yashanMaxRows = 256

	ddlTsTable = "TIDB_CDC_DDL_TS"
	ackTable   = "TIDB_CDC_DDL_ACK"
)

// sessionSQL fixes the text forms in which values are bound and read, and
// orders and compares text by its bytes. Dameng takes the first four;
// it compares text by the bytes of its character set.
var sessionSQL = []string{
	"ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'",
	"ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF'",
	"ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF TZH:TZM'",
	"ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'",
	"ALTER SESSION SET NLS_SORT = BINARY",
	"ALTER SESSION SET NLS_COMP = BINARY",
}

// yashanSessionSQL are sessionSQL in the parameters of YashanDB, which
// orders and compares text by its bytes.
var yashanSessionSQL = []string{
	"ALTER SESSION SET DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'",
	"ALTER SESSION SET TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF'",
	"ALTER SESSION SET TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF TZH:TZM'",
	"ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'",
}

// SessionSQL returns the statements that set up a session for the text
// forms the dialect binds, for a script of statements.
func (d *Dialect) SessionSQL() []string {
	switch {
	case d.yas:
		return append([]string(nil), yashanSessionSQL...)
	case d.dm:
		return append([]string(nil), sessionSQL[:4]...)
	}
	return append([]string(nil), sessionSQL...)
}

// Dialect is the Oracle dialect. Oracle has a session time zone but binds
// text, so the dialect writes instants with the offset of the sink time
// zone, as for SQL Server.
type Dialect struct {
	loc *time.Location
	// user owns the bookkeeping tables: the user of the sink URI.
	user string
	// dm marks the Dameng dialect, yas the YashanDB one.
	dm, yas bool
	codes   *errorCodes
	strict  bool
}

// New returns an Oracle dialect.
func New() *Dialect {
	return &Dialect{loc: time.UTC, codes: &oracleCodes}
}

// NewStrict requires readable identity metadata, targets without identity
// columns and Oracle VARCHAR/RAW inputs that distinguish non-NULL values from
// SQL NULL.
func NewStrict() *Dialect {
	d := New()
	d.strict = true
	return d
}

// NewDameng returns a Dameng dialect.
func NewDameng() *Dialect {
	return &Dialect{loc: time.UTC, dm: true, codes: &damengCodes}
}

// NewYashan returns a YashanDB dialect.
func NewYashan() *Dialect {
	return &Dialect{loc: time.UTC, yas: true, codes: &yashanCodes}
}

// IsDameng reports the Dameng dialect.
func (d *Dialect) IsDameng() bool { return d.dm }

// IsYashan reports the YashanDB dialect.
func (d *Dialect) IsYashan() bool { return d.yas }

var _ sqltarget.Dialect = (*Dialect)(nil)

// Name implements sqltarget.Dialect.
func (d *Dialect) Name() string {
	switch {
	case d.dm:
		return "Dameng"
	case d.yas:
		return "YashanDB"
	}
	return "Oracle"
}

// connector runs the session statements on every new connection.
type connector struct {
	driver.Connector
	session []string
}

func (c connector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	exec, ok := conn.(driver.ExecerContext)
	if !ok {
		_ = conn.Close()
		return nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs("the driver cannot run session statements")
	}
	for _, stmt := range c.session {
		if _, err := exec.ExecContext(ctx, stmt, nil); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	return conn, nil
}

// Open implements sqltarget.Dialect. The URI is the go-ora one, such as
// oracle://user:pass@host:1521/SERVICE, for Dameng the go-dm one, such as
// dm://user:pass@host:5236, and for YashanDB the go-yashandb one, such as
// yashandb://user:pass@host:1688, with an URL-encoded password.
func (d *Dialect) Open(ctx context.Context, uri *url.URL, cfg *sqltarget.Config) (*sql.DB, error) {
	d.loc = cfg.TimeZone
	d.user = strings.ToUpper(uri.User.Username())
	if cfg.OracleStrict && !d.dm && !d.yas {
		d.strict = true
	}
	var conn driver.Connector
	if d.yas {
		if openYashanConnector == nil {
			return nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs("the YashanDB target driver is unavailable in this build")
		}
		var err error
		if conn, err = openYashanConnector(uri); err != nil {
			return nil, err
		}
	} else if d.dm {
		if !damengdriver.Available() {
			return nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs(damengdriver.UnavailableMessage)
		}
		// go-dm takes the password as written, without URL decoding.
		password, _ := uri.User.Password()
		dsn := "dm://" + uri.User.Username() + ":" + password + "@" + uri.Host
		if uri.RawQuery != "" {
			dsn += "?" + uri.RawQuery
		}
		var err error
		if conn, err = damengdriver.OpenConnector(dsn); err != nil {
			return nil, errors.WrapError(errors.ErrSQLTargetInvalidConfig, err, "Dameng URI")
		}
	} else {
		u := *uri
		u.Scheme = "oracle"
		conn = go_ora.NewConnector(u.String())
	}
	db := sql.OpenDB(connector{Connector: conn, session: d.SessionSQL()})
	db.SetMaxOpenConns(cfg.WorkerCount + 2)
	db.SetMaxIdleConns(cfg.WorkerCount + 2)
	db.SetConnMaxIdleTime(5 * time.Minute)
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "connect to "+d.Name())
	}
	return db, nil
}

// Full builds register the driver; table and type mappings stay shared.
var (
	openYashanConnector func(*url.URL) (driver.Connector, error)
	yashanErrorCode     func(error) (int, bool)
)

// yashanBatch is the argument of the rows that a YashanDB statement of one
// row binds as an array.
type yashanBatch [][]any

// BatchArg implements sqltarget.RowBatcher: YashanDB binds rows as arrays.
func (d *Dialect) BatchArg(rows [][]any) (any, bool) {
	if !d.yas {
		return nil, false
	}
	return yashanBatch(rows), true
}

// QuoteIdent implements sqltarget.Dialect.
func (*Dialect) QuoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// Placeholder implements sqltarget.Dialect. YashanDB binds ? markers in
// their order.
func (d *Dialect) Placeholder(i int) string {
	if d.yas {
		return "?"
	}
	return ":" + strconv.Itoa(i)
}

// MaxParams implements sqltarget.Dialect.
func (*Dialect) MaxParams() int { return maxParams }

// MaxRows implements sqltarget.Dialect. YashanDB parses a UNION ALL of
// 2000 rows beyond the stack of its worker thread.
func (d *Dialect) MaxRows() int {
	if d.yas {
		return yashanMaxRows
	}
	return maxRows
}

// MaxIdentLen implements sqltarget.Dialect: Oracle 12.1 and earlier.
func (d *Dialect) MaxIdentLen() int {
	switch {
	case d.dm:
		return 128
	case d.yas:
		return 64
	}
	return 30
}

// FoldName implements sqltarget.Dialect: upper case.
func (*Dialect) FoldName(name string) string { return strings.ToUpper(name) }

// SchemaIsUser implements sqltarget.Dialect. A Dameng schema is not.
func (d *Dialect) SchemaIsUser() bool { return !d.dm }

// AlterTypeKeepsIndexes implements sqltarget.Dialect.
func (*Dialect) AlterTypeKeepsIndexes() bool { return true }

func (d *Dialect) qualified(t *sqltarget.TargetTable) string {
	return d.QuoteIdent(t.Schema) + "." + d.QuoteIdent(t.Name)
}

// UpsertSQL implements sqltarget.Dialect with MERGE.
func (d *Dialect) UpsertSQL(t *sqltarget.TargetTable, cols []int, key []int, rows int) string {
	var b strings.Builder
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = d.QuoteIdent(t.Columns[c].Name)
	}
	b.WriteString("MERGE INTO " + d.qualified(t) + " T USING (")
	n := 1
	for r := 0; r < rows; r++ {
		if r > 0 {
			b.WriteString(" UNION ALL ")
		}
		b.WriteString("SELECT ")
		for i, c := range cols {
			if i > 0 {
				b.WriteString(", ")
			}
			// Typed in every row: the rows of a UNION ALL must agree.
			b.WriteString(d.TypedBind(&t.Columns[c], d.Placeholder(n)))
			if r == 0 {
				b.WriteString(" " + names[i])
			}
			n++
		}
		b.WriteString(" FROM DUAL")
	}
	b.WriteString(") S ON (")
	isKey := make(map[int]bool, len(key))
	for i, k := range key {
		if i > 0 {
			b.WriteString(" AND ")
		}
		name := d.QuoteIdent(t.Columns[k].Name)
		b.WriteString("T." + name + " = S." + name)
		isKey[k] = true
	}
	b.WriteString(")")
	var sets []string
	for _, c := range cols {
		if !isKey[c] {
			name := d.QuoteIdent(t.Columns[c].Name)
			sets = append(sets, "T."+name+" = S."+name)
		}
	}
	if len(sets) > 0 {
		b.WriteString(" WHEN MATCHED THEN UPDATE SET " + strings.Join(sets, ", "))
	}
	src := make([]string, len(names))
	for i, n := range names {
		src[i] = "S." + n
	}
	b.WriteString(" WHEN NOT MATCHED THEN INSERT (" + strings.Join(names, ", ") + ") VALUES (" +
		strings.Join(src, ", ") + ")")
	return b.String()
}

// TypedBind converts a bind variable to the type of its column, as the
// rows of a MERGE need and as Dameng needs to keep the digits of a number
// bound as text. Dameng's TO_CLOB and TO_BLOB cut a LOB to a VARCHAR, so
// it casts LOBs.
func (d *Dialect) TypedBind(c *sqltarget.TargetColumn, bind string) string {
	if d.yas && strings.HasSuffix(c.TypeName, " WITH LOCAL TIME ZONE") {
		// It reads the text of a local time zone time without an offset.
		zoned := strings.TrimSuffix(c.TypeName, " WITH LOCAL TIME ZONE") + " WITH TIME ZONE"
		return "CAST(CAST(" + bind + " AS " + zoned + ") AS " + c.TypeName + ")"
	}
	switch c.TypeName {
	case "", "LONG", "LONG RAW":
		return bind
	case "CLOB", "NCLOB", "TEXT", "LONGVARCHAR":
		if d.dm || d.yas {
			return "CAST(" + bind + " AS CLOB)"
		}
		return "TO_CLOB(" + bind + ")"
	case "BLOB", "IMAGE", "LONGVARBINARY":
		if d.dm || d.yas {
			return "CAST(" + bind + " AS BLOB)"
		}
		return "TO_BLOB(" + bind + ")"
	}
	return "CAST(" + bind + " AS " + c.TypeName + ")"
}

// DeleteSQL implements sqltarget.Dialect.
func (d *Dialect) DeleteSQL(t *sqltarget.TargetTable, key []int, rows int) string {
	var b strings.Builder
	b.WriteString("DELETE FROM " + d.qualified(t) + " WHERE ")
	if len(key) > 1 {
		b.WriteString("(")
	}
	for i, k := range key {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(d.QuoteIdent(t.Columns[k].Name))
	}
	if len(key) > 1 {
		b.WriteString(")")
	}
	b.WriteString(" IN (")
	n := 1
	for r := 0; r < rows; r++ {
		if r > 0 {
			b.WriteString(", ")
		}
		if len(key) > 1 {
			b.WriteString("(")
		}
		for i := range key {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(d.Placeholder(n))
			n++
		}
		if len(key) > 1 {
			b.WriteString(")")
		}
	}
	b.WriteString(")")
	return b.String()
}

// tolerate runs stmt in PL/SQL and ignores the errors of codes, which mean
// that what it does is done: Oracle has no IF NOT EXISTS. A zero code is a
// case the database does not fail on.
func (d *Dialect) tolerate(stmt string, codes ...int) string {
	var conds []string
	for _, c := range codes {
		if c != 0 {
			// SQLCODE is negative but on YashanDB.
			if !d.yas {
				c = -c
			}
			conds = append(conds, strconv.Itoa(c))
		}
	}
	if len(conds) == 0 {
		return stmt
	}
	return "BEGIN EXECUTE IMMEDIATE '" + strings.ReplaceAll(stmt, "'", "''") +
		"'; EXCEPTION WHEN OTHERS THEN IF SQLCODE NOT IN (" + strings.Join(conds, ", ") +
		") THEN RAISE; END IF; END;"
}

// errorCodes are the error codes, without their sign, that the DDL
// tolerates and the writer handles.
type errorCodes struct {
	tableExists, indexExists, noTable, noSchema, noIndex, noIndexToRename, noConstraint int
	columnExists, noColumnToDrop, noColumnToRename, renamedColumnExists                 int
	alreadyNull, onePrimaryKey, columnsIndexed, duplicateKey                            int
	// appError is the number of the errors a block raises: -20001 and
	// 20001 on YashanDB, whose numbers of RAISE_APPLICATION_ERROR are
	// between 50000 and 99999.
	appError  int
	retryable []int
}

var oracleCodes = errorCodes{
	tableExists: 955, indexExists: 955, noTable: 942, noIndex: 1418, noIndexToRename: 1418, noConstraint: 2443,
	columnExists: 1430, noColumnToDrop: 904, noColumnToRename: 904, renamedColumnExists: 957,
	alreadyNull: 1451, onePrimaryKey: 2260, columnsIndexed: 1408, duplicateKey: 1, appError: 20001,
	retryable: []int{
		60,        // deadlock
		8177,      // cannot serialize
		54, 30006, // resource busy
		3113, 3114, 3135, 12170, // connection lost or timed out
		12514, 12528, 12537, 12541, 12547, 12560, 12571,
		1033, 1034, 1089, 25408, // shutdown or startup
	},
}

// damengCodes are probed on DM8; making a column nullable that is does not
// fail there.
var damengCodes = errorCodes{
	tableExists: 2124, indexExists: 2140, noTable: 2106, noSchema: 2103, noIndex: 2139, noIndexToRename: 2108, noConstraint: 2109,
	columnExists: 2116, noColumnToDrop: 2111, noColumnToRename: 2115, renamedColumnExists: 2116,
	onePrimaryKey: 2864, columnsIndexed: 3236, duplicateKey: 6602, appError: 20001,
	retryable: []int{
		6403,       // deadlock
		6407,       // lock wait timeout
		6001, 6060, // go-dm: communication error, connection closed
		20000, 20001, // go-dm: connection switched
	},
}

// yashanCodes are probed on YashanDB 23.4. A dropped or renamed index that
// does not exist is a missing table or View there.
var yashanCodes = errorCodes{
	tableExists: 2013, indexExists: 2013, noTable: 2012, noSchema: 2010, noIndex: 2012, noIndexToRename: 2012,
	noConstraint: 2187, columnExists: 2038, noColumnToDrop: 2081, noColumnToRename: 2081, renamedColumnExists: 2176,
	alreadyNull: 2284, onePrimaryKey: 2057, columnsIndexed: 2043, duplicateKey: 2030, appError: 50001,
	retryable: []int{
		2023, // deadlock
		2024, // lock wait timeout
	},
}

// BootstrapSQL implements sqltarget.Dialect. The bookkeeping tables are in
// the schema of the user of the sink URI, with the column names the other
// dialects use.
func (d *Dialect) BootstrapSQL() []string {
	ddlTs := d.QuoteIdent(d.user) + "." + d.QuoteIdent(ddlTsTable)
	ack := d.QuoteIdent(d.user) + "." + d.QuoteIdent(ackTable)
	return []string{
		d.tolerate("CREATE TABLE "+ddlTs+` (
	"ticdc_cluster_id" VARCHAR2(128) NOT NULL,
	"changefeed" VARCHAR2(128) NOT NULL,
	"table_id" NUMBER(19) NOT NULL,
	"ddl_ts" NUMBER(20) NOT NULL,
	"finished" NUMBER(1) NOT NULL,
	"is_syncpoint" NUMBER(1) NOT NULL,
	PRIMARY KEY ("ticdc_cluster_id", "changefeed", "table_id"))`, d.codes.tableExists),
		d.tolerate("CREATE TABLE "+ack+` (
	"ticdc_cluster_id" VARCHAR2(128) NOT NULL,
	"changefeed" VARCHAR2(128) NOT NULL,
	"ddl_ts" NUMBER(20) NOT NULL,
	"acked_at" TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
	PRIMARY KEY ("ticdc_cluster_id", "changefeed", "ddl_ts"))`, d.codes.tableExists),
	}
}

// DDLTsTable implements sqltarget.Dialect.
func (d *Dialect) DDLTsTable() *sqltarget.TargetTable {
	return &sqltarget.TargetTable{
		Schema: d.user,
		Name:   ddlTsTable,
		Columns: []sqltarget.TargetColumn{
			{Name: "ticdc_cluster_id"}, {Name: "changefeed"}, {Name: "table_id"},
			{Name: "ddl_ts"}, {Name: "finished"}, {Name: "is_syncpoint"},
		},
		UniqueKeys: [][]int{{0, 1, 2}},
	}
}

// AckTable implements sqltarget.Dialect.
func (d *Dialect) AckTable() *sqltarget.TargetTable {
	return &sqltarget.TargetTable{
		Schema:     d.user,
		Name:       ackTable,
		Columns:    []sqltarget.TargetColumn{{Name: "ticdc_cluster_id"}, {Name: "changefeed"}, {Name: "ddl_ts"}},
		UniqueKeys: [][]int{{0, 1, 2}},
	}
}

// errorCode returns the code of a database error, without its sign.
func errorCode(err error) (int, bool) {
	var oe *network.OracleError
	if errors.As(err, &oe) {
		return oe.ErrCode, true
	}
	if yashanErrorCode != nil {
		if code, ok := yashanErrorCode(err); ok {
			return code, true
		}
	}
	if code, ok := damengdriver.ErrorCode(err); ok {
		if code < 0 {
			code = -code
		}
		return code, true
	}
	return 0, false
}

// IsRetryable implements sqltarget.Dialect.
func (d *Dialect) IsRetryable(err error) bool {
	if code, ok := errorCode(err); ok {
		for _, c := range d.codes.retryable {
			if code == c {
				return true
			}
		}
		return false
	}
	var netErr net.Error
	return errors.As(err, &netErr) || errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// IsDuplicateKey implements sqltarget.Dialect.
func (d *Dialect) IsDuplicateKey(err error) bool {
	code, ok := errorCode(err)
	return ok && code == d.codes.duplicateKey
}

// lobInline bounds the values of LOB columns that Oracle takes as text or
// RAW binds: a bound LOB costs two round trips more, one to create it and
// one to write it. 2000 bytes stay within the 4000 bytes of a VARCHAR2 in
// SQL after any character set conversion, and within a RAW.
const lobInline = 2000

// Bind implements sqltarget.Dialect. Values go as text, which Oracle
// converts by the session formats, except binary values. Oracle reads an
// empty string as NULL. Long values of LOB columns go as LOBs: a text or
// binary bind holds 32767 bytes at most.
func (d *Dialect) Bind(src ir.Type, v ir.Value, dst *sqltarget.TargetColumn) (any, error) {
	out, err := d.bind(src, v, dst)
	if err != nil || out == nil {
		return out, err
	}
	switch dst.TypeName {
	case "CLOB", "NCLOB":
		if s, ok := out.(string); ok {
			if d.yas {
				// go-yashandb binds text of any length.
				return s, nil
			}
			if d.dm {
				return damengdriver.Clob(s)
			}
			if len(s) <= lobInline {
				return s, nil
			}
			return go_ora.Clob{String: s, Valid: true}, nil
		}
	case "BLOB":
		if b, ok := out.([]byte); ok {
			if d.yas {
				return b, nil
			}
			if d.dm {
				return damengdriver.Blob(b)
			}
			if len(b) <= lobInline {
				return b, nil
			}
			return go_ora.Blob{Data: b}, nil
		}
	}
	return out, nil
}

// BindText is Bind without LOBs: the text or bytes of a value, for a
// literal of a script.
func (d *Dialect) BindText(src ir.Type, v ir.Value, dst *sqltarget.TargetColumn) (any, error) {
	return d.bind(src, v, dst)
}

// RejectsNonNullEmpty reports whether strict binding rejects a non-NULL,
// zero-length value for dst.
func (d *Dialect) RejectsNonNullEmpty(dst *sqltarget.TargetColumn) bool {
	return rejectsNonNullEmpty(d.strict, dst.TypeName)
}

// ValidateNonNullEmpty checks a known non-NULL, zero-length value for dst.
// The same check is used by the Oracle binder and strict comparison.
func (d *Dialect) ValidateNonNullEmpty(dst *sqltarget.TargetColumn) error {
	if d.RejectsNonNullEmpty(dst) {
		return errors.ErrSQLTargetConvertValue.GenWithStackByArgs(
			"Oracle target cannot preserve an empty non-NULL value in column " + dst.Name)
	}
	return nil
}

func (d *Dialect) bind(src ir.Type, v ir.Value, dst *sqltarget.TargetColumn) (any, error) {
	if v.Null {
		return nil, nil
	}
	empty := v.Binary && len(v.Bytes) == 0 || !v.Binary && v.Text == ""
	if empty {
		if err := d.ValidateNonNullEmpty(dst); err != nil {
			return nil, err
		}
	}
	if dst.HexBytes {
		bytesColumn := *dst
		bytesColumn.HexBytes = false
		out, err := d.bind(src, v, &bytesColumn)
		b, ok := out.([]byte)
		if err != nil || !ok {
			return out, err
		}
		if len(b) == 0 {
			if !dst.Nullable {
				return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs(fmt.Sprintf(
					"%s holds column %s as hex text, whose empty string is NULL, which the column does not take",
					d.Name(), dst.Name))
			}
			return nil, nil
		}
		return hex.EncodeToString(b), nil
	}
	// YashanDB keeps empty binary values, but not empty text.
	emptyBytesNull := !d.yas
	if empty && !dst.Nullable && (dst.Type.Kind == ir.KindString || dst.Type.Kind == ir.KindBytes && emptyBytesNull) {
		return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs(fmt.Sprintf(
			"%s stores an empty string as NULL, which column %s does not take", d.Name(), dst.Name))
	}
	if dst.Type.Kind == ir.KindBytes {
		if v.Binary {
			return v.Bytes, nil
		}
		if src.Kind == ir.KindBit {
			n, err := strconv.ParseUint(v.Text, 10, 64)
			if err != nil {
				return nil, errors.WrapError(errors.ErrSQLTargetConvertValue, err, "bit value "+v.Text)
			}
			size := max(1, min((src.Length+7)/8, 8))
			out := make([]byte, size)
			for i := size - 1; i >= 0; i-- {
				out[i] = byte(n)
				n >>= 8
			}
			return out, nil
		}
		return []byte(v.Text), nil
	}
	s := v.Text
	if v.Binary {
		if !utf8.Valid(v.Bytes) {
			return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs(
				fmt.Sprintf("binary value is not UTF-8 text for %s", dst.TypeName))
		}
		s = string(v.Bytes)
	}
	switch dst.Type.Kind {
	case ir.KindDate, ir.KindTimestamp, ir.KindTimestampTZ:
		if len(s) >= 10 && s[4] == '-' && s[7] == '-' && (s[0:4] == "0000" || s[5:7] == "00" || s[8:10] == "00") {
			return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs(
				fmt.Sprintf("zero date %q has no %s value", s, d.Name()))
		}
		if dst.Type.Kind == ir.KindTimestampTZ {
			if t, err := time.ParseInLocation("2006-01-02 15:04:05.999999999", s, d.loc); err == nil {
				if d.dm || d.yas {
					// Dameng reads the offset as fractional seconds
					// when the seconds have none, YashanDB fails on it.
					return t.Format("2006-01-02 15:04:05.000000000 -07:00"), nil
				}
				return t.Format("2006-01-02 15:04:05.999999999 -07:00"), nil
			}
			if d.dm || d.yas {
				// The same for a time with its offset.
				if t, err := time.Parse("2006-01-02 15:04:05.999999999 -07:00", s); err == nil {
					return t.Format("2006-01-02 15:04:05.000000000 -07:00"), nil
				}
			}
		}
	case ir.KindFloat32, ir.KindFloat64:
		if d.dm {
			// Dameng parses the text of a double one unit in the last
			// place off for some values: it is bound as a number.
			if f, err := strconv.ParseFloat(s, 64); err == nil {
				return f, nil
			}
		}
	}
	switch dst.Type.Kind {
	case ir.KindDecimal, ir.KindInt, ir.KindFloat32, ir.KindFloat64:
		if src.Kind == ir.KindBool || dst.Type.Kind == ir.KindDecimal && dst.Type.Precision == 1 {
			switch strings.ToLower(s) {
			case "true", "t":
				return "1", nil
			case "false", "f":
				return "0", nil
			}
		}
	}
	if !d.dm && !d.yas && dst.TypeName == "NUMBER" {
		if err := checkNumberPrecision(s); err != nil {
			value := s
			if len(value) > 100 {
				value = value[:100] + "..."
			}
			return nil, errors.ErrExternalSourcePrecisionLoss.GenWithStackByArgs(fmt.Sprintf(
				"column %s: cannot write value %q exactly as Oracle NUMBER (%s); manual confirmation required before changing the target mapping",
				dst.Name, value, err))
		}
	}
	return s, nil
}
