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

// TiBridge CE contributions by TenSafe.

// Package sqlserver is the SQL Server dialect of the SQL target sink. Its
// statements run on SQL Server 2008 and later.
package sqlserver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

const (
	// maxParams stays below the 2100 parameters of a request.
	maxParams = 2000
	// maxRows is the most rows of a table value constructor.
	maxRows = 1000

	ackTable = "ddl_manual_ack"
)

// Dialect is the SQL Server dialect. SQL Server has no session time zone:
// the dialect writes instants with the offset of the sink time zone.
type Dialect struct {
	loc      *time.Location
	database string
	// legacy is SQL Server before 2014, which compiles a statement of
	// many rows slowly.
	legacy bool
}

// New returns a SQL Server dialect.
func New() *Dialect {
	return &Dialect{loc: time.UTC}
}

var _ sqltarget.Dialect = (*Dialect)(nil)

// Name implements sqltarget.Dialect.
func (*Dialect) Name() string { return "SQL Server" }

// Open implements sqltarget.Dialect. The URI is the go-mssqldb one, such as
// sqlserver://user:pass@host:1433?database=db; mssql:// is the same.
func (d *Dialect) Open(ctx context.Context, uri *url.URL, cfg *sqltarget.Config) (*sql.DB, error) {
	d.loc = cfg.TimeZone
	u := *uri
	u.Scheme = "sqlserver"
	q := u.Query()
	if q.Get("app name") == "" {
		q.Set("app name", "ticdc")
	}
	if q.Get("dial timeout") == "" {
		q.Set("dial timeout", "10")
	}
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlserver", u.String())
	if err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetInvalidConfig, err, "parse SQL Server URI")
	}
	db.SetMaxOpenConns(cfg.WorkerCount + 2)
	db.SetMaxIdleConns(cfg.WorkerCount + 2)
	db.SetConnMaxIdleTime(5 * time.Minute)
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "connect to SQL Server")
	}
	var version string
	if err := db.QueryRowContext(pingCtx, "SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)), DB_NAME()").Scan(&version, &d.database); err != nil {
		_ = db.Close()
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "identify the SQL Server database and version")
	}
	if major, err := strconv.Atoi(strings.SplitN(version, ".", 2)[0]); err == nil && major < 12 {
		d.legacy = true
	}
	return db, nil
}

// QuoteIdent implements sqltarget.Dialect.
func (*Dialect) QuoteIdent(name string) string {
	return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
}

// Placeholder implements sqltarget.Dialect.
func (*Dialect) Placeholder(i int) string { return "@p" + strconv.Itoa(i) }

// MaxParams implements sqltarget.Dialect.
func (*Dialect) MaxParams() int { return maxParams }

// MaxRows implements sqltarget.Dialect. SQL Server before 2014 takes
// seconds to compile a statement of a few hundred rows.
func (d *Dialect) MaxRows() int {
	if d.legacy {
		return legacyMaxRows
	}
	return maxRows
}

// legacyMaxRows keeps a statement that SQL Server 2008 compiles within
// about 0.1 s.
const legacyMaxRows = 50

// MaxIdentLen implements sqltarget.Dialect.
func (*Dialect) MaxIdentLen() int { return 128 }

func (d *Dialect) qualified(t *sqltarget.TargetTable) string {
	return d.QuoteIdent(t.Schema) + "." + d.QuoteIdent(t.Name)
}

// nstring is an N” literal.
func nstring(s string) string {
	return "N'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// keyValue is a bound value in the type of its column: SQL Server converts
// it explicitly, and the column's index serves a comparison with it.
func (d *Dialect) keyValue(c *sqltarget.TargetColumn, value string) string {
	return d.ValueExpr(c, value)
}

// ValueExpr converts a bind variable of a value that Bind returns to the
// type of its column: binary values go as hex text, which is varchar first:
// SQL Server 2008 and 2012 drop the connection of a statement that converts
// nvarchar(max) parameters of more than one row to binary(n) or
// varbinary(n).
func (d *Dialect) ValueExpr(c *sqltarget.TargetColumn, value string) string {
	if c.TypeName == "" {
		return value
	}
	if c.Type.Kind == ir.KindBytes {
		return "CONVERT(" + c.TypeName + ", CAST(" + value + " AS varchar(max)), 2)"
	}
	if c.Type.Kind == ir.KindString && collationIdentifier.MatchString(c.Collation) {
		// Apply the destination code page to the Unicode argument before a
		// varchar conversion can narrow it using the database default.
		value += " COLLATE " + c.Collation
	}
	return "CAST(" + value + " AS " + c.TypeName + ")"
}

// UpsertSQL implements sqltarget.Dialect: the rows update the rows of
// their keys, and the others are inserted, from one table value
// constructor of typed binds. The target table is only sought by key
// (FORCESEEK, LOOP JOIN): SQL Server otherwise sometimes scans it for every
// batch, the inner side of a join with the batch, for seconds while it
// holds the locks of the batch. Row locks without HOLDLOCK: range and page
// locks would make the workers wait for one another on rows of other keys;
// a key is never written by two at once, and a duplicate key that a replay
// meets is replaced (IsDuplicateKey).
func (d *Dialect) UpsertSQL(t *sqltarget.TargetTable, cols []int, key []int, rows int) string {
	tbl := d.qualified(t)
	identity := false
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = d.QuoteIdent(t.Columns[c].Name)
		identity = identity || t.Columns[c].Identity
	}
	var v strings.Builder
	v.WriteString("(VALUES ")
	n := 1
	for r := 0; r < rows; r++ {
		if r > 0 {
			v.WriteString(", ")
		}
		v.WriteString("(")
		for i, c := range cols {
			if i > 0 {
				v.WriteString(", ")
			}
			// Typed in every row: the rows of a table value constructor
			// otherwise take the type of their values, which NULLs and text
			// parameters make nvarchar.
			v.WriteString(d.keyValue(&t.Columns[c], d.Placeholder(n)))
			n++
		}
		v.WriteString(")")
	}
	v.WriteString(") AS S (" + strings.Join(names, ", ") + ")")
	isKey := make(map[int]bool, len(key))
	conds := make([]string, len(key))
	for i, k := range key {
		name := d.QuoteIdent(t.Columns[k].Name)
		conds[i] = "T." + name + " = S." + name
		isKey[k] = true
	}
	on := strings.Join(conds, " AND ")
	var sets []string
	var nonKeyIdentity string
	for _, c := range cols {
		if !isKey[c] && t.Columns[c].Identity {
			nonKeyIdentity = d.QuoteIdent(t.Columns[c].Name)
			continue
		}
		if !isKey[c] {
			name := d.QuoteIdent(t.Columns[c].Name)
			sets = append(sets, "T."+name+" = S."+name)
		}
	}
	src := make([]string, len(names))
	for i, name := range names {
		src[i] = "S." + name
	}
	var b strings.Builder
	if identity {
		b.WriteString("SET IDENTITY_INSERT " + tbl + " ON; BEGIN TRY ")
		if nonKeyIdentity != "" {
			// SQL Server cannot update an identity column. Detect an actual
			// change before updating other columns, including on replay.
			b.WriteString("IF EXISTS (SELECT 1 FROM " + tbl + " AS T WITH (UPDLOCK, ROWLOCK) JOIN " + v.String() + " ON " + on +
				" WHERE T." + nonKeyIdentity + " <> S." + nonKeyIdentity + " OR S." + nonKeyIdentity + " IS NULL) THROW 51000, N'Mapped identity value changed for an existing row', 1; ")
		}
	}
	if len(sets) > 0 {
		b.WriteString("UPDATE T SET " + strings.Join(sets, ", ") + " FROM " + tbl + " AS T WITH (ROWLOCK, FORCESEEK) JOIN " +
			v.String() + " ON " + on + " OPTION (LOOP JOIN); ")
	}
	b.WriteString("INSERT INTO " + tbl + " (" + strings.Join(names, ", ") + ") SELECT " + strings.Join(src, ", ") +
		" FROM " + v.String() + " WHERE NOT EXISTS (SELECT 1 FROM " + tbl + " AS T WITH (ROWLOCK, FORCESEEK) WHERE " + on +
		") OPTION (LOOP JOIN);")
	if identity {
		b.WriteString(" END TRY BEGIN CATCH SET IDENTITY_INSERT " + tbl + " OFF; THROW; END CATCH; SET IDENTITY_INSERT " + tbl + " OFF;")
	}
	return b.String()
}

// DeleteSQL implements sqltarget.Dialect: the rows of the keys of a table
// value constructor. A key of an unfiltered unique index is only sought, as
// in UpsertSQL: an IN list or ORs of keys are sometimes scanned, and the
// scan waits for the locks of the rows of other workers.
func (d *Dialect) DeleteSQL(t *sqltarget.TargetTable, key []int, rows int) string {
	names := make([]string, len(key))
	conds := make([]string, len(key))
	for i, k := range key {
		names[i] = d.QuoteIdent(t.Columns[k].Name)
		conds[i] = "T." + names[i] + " = S." + names[i]
	}
	var b strings.Builder
	b.WriteString("DELETE T FROM " + d.qualified(t) + " AS T WITH (ROWLOCK")
	seek := seekable(t, key)
	if seek {
		b.WriteString(", FORCESEEK")
	}
	b.WriteString(") JOIN (VALUES ")
	n := 1
	for r := 0; r < rows; r++ {
		if r > 0 {
			b.WriteString(", ")
		}
		b.WriteString("(")
		for i, k := range key {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(d.keyValue(&t.Columns[k], d.Placeholder(n)))
			n++
		}
		b.WriteString(")")
	}
	b.WriteString(") AS S (" + strings.Join(names, ", ") + ") ON " + strings.Join(conds, " AND "))
	if seek {
		b.WriteString(" OPTION (LOOP JOIN)")
	}
	return b.String()
}

// seekable reports whether key has the columns of an unfiltered unique
// index, which FORCESEEK can seek: a filtered one does not cover every key.
func seekable(t *sqltarget.TargetTable, key []int) bool {
	for _, uk := range t.UniqueKeys {
		if len(uk) != len(key) {
			continue
		}
		all := true
		for _, c := range uk {
			if !slices.Contains(key, c) {
				all = false
				break
			}
		}
		if all {
			return true
		}
	}
	return false
}

// BootstrapSQL implements sqltarget.Dialect.
func (d *Dialect) BootstrapSQL() []string {
	schema := filter.TiCDCSystemSchema
	ddlTs := d.QuoteIdent(schema) + "." + d.QuoteIdent(filter.DDLTsTable)
	ack := d.QuoteIdent(schema) + "." + d.QuoteIdent(ackTable)
	return []string{
		"IF SCHEMA_ID(" + nstring(schema) + ") IS NULL EXEC(" + nstring("CREATE SCHEMA "+d.QuoteIdent(schema)) + ")",
		"IF OBJECT_ID(" + nstring(ddlTs) + ", N'U') IS NULL CREATE TABLE " + ddlTs + ` (
	ticdc_cluster_id nvarchar(128) NOT NULL,
	changefeed nvarchar(128) NOT NULL,
	table_id bigint NOT NULL,
	ddl_ts bigint NOT NULL,
	finished bit NOT NULL,
	is_syncpoint bit NOT NULL,
	PRIMARY KEY (ticdc_cluster_id, changefeed, table_id))`,
		"IF OBJECT_ID(" + nstring(ack) + ", N'U') IS NULL CREATE TABLE " + ack + ` (
	ticdc_cluster_id nvarchar(128) NOT NULL,
	changefeed nvarchar(128) NOT NULL,
	ddl_ts bigint NOT NULL,
	acked_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
	PRIMARY KEY (ticdc_cluster_id, changefeed, ddl_ts))`,
	}
}

// DDLTsTable implements sqltarget.Dialect.
func (*Dialect) DDLTsTable() *sqltarget.TargetTable {
	return &sqltarget.TargetTable{
		Schema: filter.TiCDCSystemSchema,
		Name:   filter.DDLTsTable,
		Columns: []sqltarget.TargetColumn{
			{Name: "ticdc_cluster_id", TypeName: "nvarchar(128)"}, {Name: "changefeed", TypeName: "nvarchar(128)"},
			{Name: "table_id", TypeName: "bigint"}, {Name: "ddl_ts", TypeName: "bigint"},
			{Name: "finished", TypeName: "bit"}, {Name: "is_syncpoint", TypeName: "bit"},
		},
		UniqueKeys: [][]int{{0, 1, 2}},
	}
}

// AckTable implements sqltarget.Dialect.
func (*Dialect) AckTable() *sqltarget.TargetTable {
	return &sqltarget.TargetTable{
		Schema: filter.TiCDCSystemSchema,
		Name:   ackTable,
		Columns: []sqltarget.TargetColumn{
			{Name: "ticdc_cluster_id", TypeName: "nvarchar(128)"}, {Name: "changefeed", TypeName: "nvarchar(128)"},
			{Name: "ddl_ts", TypeName: "bigint"},
		},
		UniqueKeys: [][]int{{0, 1, 2}},
	}
}

// IsRetryable implements sqltarget.Dialect.
func (*Dialect) IsRetryable(err error) bool {
	var me mssql.Error
	if errors.As(err, &me) {
		switch me.Number {
		case 1205, // deadlock victim
			1222,              // lock request time out
			-2,                // timeout
			233, 10053, 10054, // connection broken
			10060, 10061, 64, // connection failures
			40501, 40613, 49918, // service busy or unavailable
			4060: // database unavailable
			return true
		}
		return false
	}
	var netErr net.Error
	return errors.As(err, &netErr) || errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// IsDuplicateKey implements sqltarget.Dialect.
func (*Dialect) IsDuplicateKey(err error) bool {
	var me mssql.Error
	return errors.As(err, &me) && (me.Number == 2627 || me.Number == 2601)
}

// Bind implements sqltarget.Dialect. Values go as text of nvarchar(max),
// which SQL Server converts to the column type, binary values as hex text,
// booleans as bits, and NULL as a NULL of nvarchar(4000): the parameters of
// a statement keep their declarations from batch to batch, so SQL Server
// compiles a statement once instead of for every batch, as it did with the
// declarations of the lengths of the values.
func (d *Dialect) Bind(src ir.Type, v ir.Value, dst *sqltarget.TargetColumn) (any, error) {
	out, err := d.bind(src, v, dst)
	if err != nil {
		return nil, err
	}
	switch out := out.(type) {
	case nil:
		return sql.NullString{}, nil
	case string:
		return mssql.NVarCharMax(out), nil
	case []byte:
		return mssql.NVarCharMax(hex.EncodeToString(out)), nil
	}
	return out, nil
}

// BindText is Bind with the values as Go values: text as strings and
// binary values as bytes, for a literal of a script.
func (d *Dialect) BindText(src ir.Type, v ir.Value, dst *sqltarget.TargetColumn) (any, error) {
	return d.bind(src, v, dst)
}

func (d *Dialect) bind(src ir.Type, v ir.Value, dst *sqltarget.TargetColumn) (any, error) {
	if v.Null {
		return nil, nil
	}
	switch dst.Type.Kind {
	case ir.KindBool:
		if v.Binary {
			return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs("binary value for a bit column")
		}
		switch strings.ToLower(v.Text) {
		case "0", "false", "f":
			return false, nil
		case "1", "true", "t":
			return true, nil
		}
		if _, err := strconv.ParseInt(v.Text, 10, 64); err == nil {
			return true, nil
		}
		return v.Text, nil
	case ir.KindBytes:
		data := v.Bytes
		switch {
		case v.Binary:
			if data == nil {
				data = []byte{}
			}
		case src.Kind == ir.KindBit:
			var err error
			data, err = bitBytes(v.Text, src.Length)
			if err != nil {
				return nil, err
			}
		default:
			data = []byte(v.Text)
		}
		if problem := binaryWidthProblem(len(data), dst.Type.Length, dst.Type.Fixed); problem != "" {
			return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs(problem + " for " + dst.TypeName)
		}
		return data, nil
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
	case ir.KindString:
		baseType, _, _ := strings.Cut(dst.TypeName, "(")
		if problem := textWidthProblem(s, baseType, dst.Type.Length, dst.Collation, dst.CodePage, dst.CollationVersion); problem != "" {
			if problem == supplementaryCharacterProblem {
				return nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs(
					fmt.Sprintf("%s for %s (collation %s); use a collation that supports supplementary characters",
						problem, dst.TypeName, dst.Collation))
			}
			return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs(problem + " for " + dst.TypeName)
		}
	case ir.KindDate, ir.KindTimestamp, ir.KindTimestampTZ:
		if zeroDate(s) {
			return nil, errors.ErrSQLTargetConvertValue.GenWithStackByArgs(
				fmt.Sprintf("zero date %q has no SQL Server value", s))
		}
		if dst.Type.Kind == ir.KindTimestampTZ {
			return d.withOffset(s), nil
		}
	}
	return s, nil
}

// withOffset gives a wall-clock time of the sink time zone its offset.
func (d *Dialect) withOffset(s string) string {
	t, err := time.ParseInLocation("2006-01-02 15:04:05.999999999", s, d.loc)
	if err != nil {
		// Not a plain wall clock, such as a text that has its offset.
		return s
	}
	return t.Format("2006-01-02 15:04:05.9999999 -07:00")
}

func zeroDate(s string) bool {
	if len(s) < 10 || s[4] != '-' || s[7] != '-' {
		return false
	}
	return s[0:4] == "0000" || s[5:7] == "00" || s[8:10] == "00"
}

func bitBytes(text string, width int) ([]byte, error) {
	n, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetConvertValue, err, "bit value "+text)
	}
	size := (width + 7) / 8
	if size <= 0 || size > 8 {
		size = 8
	}
	out := make([]byte, size)
	for i := size - 1; i >= 0; i-- {
		out[i] = byte(n)
		n >>= 8
	}
	return out, nil
}
