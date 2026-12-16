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

// TenSafe modified this file for TiBridge Community Edition.

package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	dmysql "github.com/go-sql-driver/mysql"
	"github.com/pingcap/log"
	mysqlsink "github.com/pingcap/ticdc/downstreamadapter/sink/mysql"
	sqltargetsink "github.com/pingcap/ticdc/downstreamadapter/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/mysql"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/oracle"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/zap"
)

// targetSQL spells the statements the appliers run on their target for
// their own bookkeeping, such as state tables in the checkpoint schema. The
// MySQL spelling is the one the appliers always used.
type targetSQL interface {
	// mysql reports a MySQL compatible target, written by the MySQL sink.
	mysql() bool
	quote(schema, table string) string
	// rebind turns the ? parameters of a query into the target's.
	rebind(query string) string
	createSchema(schema string) string
	// uint64Type is a column type for an unsigned 64-bit number.
	uint64Type() string
	// longTextType is a column type for a long text.
	longTextType() string
	// updatedAtColumn defines a column holding the time of the last write.
	updatedAtColumn() string
	// tableExists and createTable serve the targets that are not MySQL
	// compatible; MySQL keeps its own statements in targets.go.
	tableExists(ctx context.Context, db *sql.DB, schema, table string) (bool, error)
	// catalogName returns the names a table has in the target: a target
	// that folds names may hold a mapped table under other letter case.
	catalogName(ctx context.Context, db *sql.DB, schema, table string) (string, string, error)
	// insertIgnore turns "INSERT INTO ..." into an insert that skips a row
	// whose key exists.
	insertIgnore(insert string) string
	renameTable(schema, from, to string) string
	// maxNameLen bounds the length of a table name, in characters.
	maxNameLen() int
	// firstRow selects 1 from the first row of a table.
	firstRow(table string) string
	// createTableIfMissing creates a table from its definition, the text
	// after the table name, unless it exists.
	createTableIfMissing(table, definition string) string
	// columnNames lists the columns of a table, and addColumn adds one
	// whose TiDB type is typ and whose existing rows hold the TiDB literal
	// fill; they serve the targets that are not MySQL compatible.
	columnNames(ctx context.Context, db *sql.DB, schema, table string) ([]string, error)
	addColumn(ctx context.Context, db *sql.DB, schema, table, column string, typ ir.Type, nullable bool, fill *string) ([]string, error)
	// createIRTable creates a neutral table, for the targets that are not
	// MySQL compatible.
	createIRTable(ctx context.Context, db *sql.DB, rule *externalsource.ResolvedRule, t ir.Table, clauses map[string]string) error
}

type mysqlTarget struct{}

func (mysqlTarget) mysql() bool                       { return true }
func (mysqlTarget) quote(schema, table string) string { return common.QuoteSchema(schema, table) }
func (mysqlTarget) rebind(query string) string        { return query }
func (mysqlTarget) createSchema(schema string) string {
	return "CREATE DATABASE IF NOT EXISTS " + common.QuoteName(schema)
}
func (mysqlTarget) uint64Type() string   { return "BIGINT UNSIGNED" }
func (mysqlTarget) longTextType() string { return "LONGTEXT" }
func (mysqlTarget) updatedAtColumn() string {
	return "updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"
}

func (mysqlTarget) catalogName(_ context.Context, _ *sql.DB, schema, table string) (string, string, error) {
	return schema, table, nil
}

func (mysqlTarget) insertIgnore(insert string) string {
	return "INSERT IGNORE" + strings.TrimPrefix(insert, "INSERT")
}

func (mysqlTarget) renameTable(schema, from, to string) string {
	return "RENAME TABLE " + common.QuoteSchema(schema, from) + " TO " + common.QuoteSchema(schema, to)
}

func (mysqlTarget) maxNameLen() int { return 64 }

func (mysqlTarget) firstRow(table string) string { return "SELECT 1 FROM " + table + " LIMIT 1" }

func (mysqlTarget) createTableIfMissing(table, definition string) string {
	return "CREATE TABLE IF NOT EXISTS " + table + definition
}

func (mysqlTarget) columnNames(context.Context, *sql.DB, string, string) ([]string, error) {
	return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("MySQL targets query INFORMATION_SCHEMA")
}

func (mysqlTarget) addColumn(context.Context, *sql.DB, string, string, string, ir.Type, bool, *string) ([]string, error) {
	return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("MySQL targets run ALTER TABLE themselves")
}

func (mysqlTarget) tableExists(context.Context, *sql.DB, string, string) (bool, error) {
	return false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("MySQL targets use targetExists")
}

func (mysqlTarget) createIRTable(context.Context, *sql.DB, *externalsource.ResolvedRule, ir.Table, map[string]string) error {
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("MySQL targets use createTargetTable")
}

type targetKind int

const (
	targetPostgres targetKind = iota
	targetTSQL
	targetOracle
)

// sqlTarget spells statements for a target that is not MySQL compatible:
// PostgreSQL, SQL Server (T-SQL) or Oracle.
type sqlTarget struct {
	kind    targetKind
	dialect sqltarget.Dialect
}

func (sqlTarget) mysql() bool { return false }
func (t sqlTarget) quote(schema, table string) string {
	return t.dialect.QuoteIdent(schema) + "." + t.dialect.QuoteIdent(t.stateTable(table))
}

// stateTable shortens the name of a state table of the appliers that is
// longer than the target allows, as in Oracle 12.1 and earlier:
// external_source_view_definitions is es_view_definitions there.
func (t sqlTarget) stateTable(name string) string {
	if len(name) > t.dialect.MaxIdentLen() && strings.HasPrefix(strings.ToLower(name), "external_source_") {
		prefix := "es"
		if name[0] == 'E' {
			prefix = "ES"
		}
		return prefix + name[len("external_source"):]
	}
	return name
}

func (t sqlTarget) rebind(query string) string {
	var b strings.Builder
	n := 0
	inString := false
	for i := 0; i < len(query); i++ {
		c := query[i]
		switch {
		case c == '\'':
			inString = !inString
		case c == '?' && !inString:
			n++
			b.WriteString(t.dialect.Placeholder(n))
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

func (t sqlTarget) createSchema(schema string) string {
	switch t.kind {
	case targetTSQL:
		return "IF SCHEMA_ID(" + tsqlString(schema) + ") IS NULL EXEC(" +
			tsqlString("CREATE SCHEMA "+t.dialect.QuoteIdent(schema)) + ")"
	case targetOracle:
		// A schema is a user, which the operator creates: this checks it.
		return t.dialect.SchemaChangeSQL(ir.SchemaChange{Kind: ir.CreateSchema, Schema: t.dialect.FoldName(schema)})[0]
	}
	return "CREATE SCHEMA IF NOT EXISTS " + t.dialect.QuoteIdent(schema)
}

func (t sqlTarget) uint64Type() string {
	switch t.kind {
	case targetTSQL:
		return "DECIMAL(20,0)"
	case targetOracle:
		return "NUMBER(20)"
	}
	return "NUMERIC(20)"
}

func (t sqlTarget) longTextType() string {
	switch t.kind {
	case targetTSQL:
		return "NVARCHAR(MAX)"
	case targetOracle:
		return "CLOB"
	}
	return "TEXT"
}

func (t sqlTarget) updatedAtColumn() string {
	switch t.kind {
	case targetTSQL:
		return "updated_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME()"
	case targetOracle:
		return "updated_at TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL"
	}
	return "updated_at TIMESTAMPTZ NOT NULL DEFAULT now()"
}

func (t sqlTarget) firstRow(table string) string {
	switch t.kind {
	case targetTSQL:
		return "SELECT TOP 1 1 FROM " + table
	case targetOracle:
		return "SELECT 1 FROM " + table + " WHERE ROWNUM = 1"
	}
	return "SELECT 1 FROM " + table + " LIMIT 1"
}

func (t sqlTarget) createTableIfMissing(table, definition string) string {
	switch t.kind {
	case targetTSQL:
		return "IF OBJECT_ID(" + tsqlString(table) + ", N'U') IS NULL CREATE TABLE " + table + definition
	case targetOracle:
		// ORA-00955, Dameng -2124 or YashanDB 2013: the name is used.
		return "BEGIN EXECUTE IMMEDIATE '" + strings.ReplaceAll("CREATE TABLE "+table+definition, "'", "''") +
			"'; EXCEPTION WHEN OTHERS THEN IF SQLCODE NOT IN (-955, -2124, 2013) THEN RAISE; END IF; END;"
	}
	return "CREATE TABLE IF NOT EXISTS " + table + definition
}

// notNullEmpty makes a text column that defaults to the empty string; Oracle
// stores an empty string as NULL, so there it is nullable.
func notNullEmpty(t targetSQL) string {
	if st, ok := t.(sqlTarget); ok && st.kind == targetOracle {
		return ""
	}
	return " NOT NULL DEFAULT ''"
}

// tsqlString is a T-SQL N'...' literal of s.
func tsqlString(s string) string {
	return "N'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func (t sqlTarget) catalogName(ctx context.Context, db *sql.DB, schema, table string) (string, string, error) {
	tbl, err := t.dialect.LoadTable(ctx, db, schema, table)
	if err != nil || tbl == nil {
		return schema, table, err
	}
	return tbl.Schema, tbl.Name, nil
}

func (t sqlTarget) insertIgnore(insert string) string {
	switch t.kind {
	case targetTSQL:
		// A duplicate key fails the insert; anything else fails the batch.
		return "BEGIN TRY " + insert + " END TRY BEGIN CATCH IF ERROR_NUMBER() NOT IN (2627, 2601) " +
			"BEGIN DECLARE @m nvarchar(4000) = ERROR_MESSAGE(); RAISERROR(@m, 16, 1) END END CATCH"
	case targetOracle:
		return "BEGIN " + insert + "; EXCEPTION WHEN DUP_VAL_ON_INDEX THEN NULL; END;"
	}
	return insert + " ON CONFLICT DO NOTHING"
}

func (t sqlTarget) renameTable(schema, from, to string) string {
	if t.kind == targetTSQL {
		return "EXEC sp_rename " + tsqlString(t.quote(schema, from)) + ", " + tsqlString(to)
	}
	return "ALTER TABLE " + t.quote(schema, from) + " RENAME TO " + t.dialect.QuoteIdent(to)
}

// maxNameLen leaves room below the 63 bytes of a PostgreSQL identifier for
// names that are not ASCII; Oracle 12.1 and earlier take 30 bytes, Dameng
// 128.
func (t sqlTarget) maxNameLen() int {
	switch t.kind {
	case targetTSQL:
		return 128
	case targetOracle:
		return t.dialect.MaxIdentLen()
	}
	return 63
}

func (t sqlTarget) columnNames(ctx context.Context, db *sql.DB, schema, table string) ([]string, error) {
	tbl, err := t.dialect.LoadTable(ctx, db, schema, table)
	if err != nil {
		return nil, err
	}
	if tbl == nil {
		return nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(schema+"."+table, "the target table does not exist")
	}
	names := make([]string, len(tbl.Columns))
	for i, c := range tbl.Columns {
		names[i] = c.Name
	}
	return names, nil
}

// addColumn adds a column of a logical type; fill, a TiDB literal, is the
// value of the existing rows, which the TiDB parser evaluates.
func (t sqlTarget) addColumn(ctx context.Context, db *sql.DB, schema, table, column string, typ ir.Type,
	nullable bool, fill *string,
) ([]string, error) {
	change := ir.SchemaChange{
		Kind: ir.AddColumn, Schema: schema, Table: table,
		Columns: []ir.Column{{Name: t.dialect.FoldName(column), Type: typ, Nullable: nullable}},
	}
	if fill != nil {
		info, err := externalsource.TableInfoFromCreateSQL("CREATE TABLE t (c VARCHAR(16383) DEFAULT "+*fill+")", 1)
		if err != nil {
			return nil, err
		}
		if v := info.Columns[0].GetDefaultValue(); v != nil {
			s := fmt.Sprint(v)
			change.Default = &s
		}
	}
	if tbl, err := t.dialect.LoadTable(ctx, db, schema, table); err != nil {
		return nil, err
	} else if tbl != nil {
		change.Schema, change.Table = tbl.Schema, tbl.Name
	}
	stmts := t.dialect.SchemaChangeSQL(change)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceTargetTable, err, schema+"."+table, "add a column")
	}
	for _, s := range stmts {
		if _, err := tx.ExecContext(ctx, s); err != nil {
			_ = tx.Rollback()
			return nil, errors.WrapError(errors.ErrExternalSourceTargetTable, err, schema+"."+table, "add a column: "+s)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceTargetTable, err, schema+"."+table, "add a column")
	}
	return stmts, nil
}

func (t sqlTarget) tableExists(ctx context.Context, db *sql.DB, schema, table string) (bool, error) {
	tbl, err := t.dialect.LoadTable(ctx, db, schema, table)
	return tbl != nil, err
}

// createIRTable creates the table of the logical types the source mapped
// its columns to: source types reach the target without TiDB types.
func (t sqlTarget) createIRTable(ctx context.Context, db *sql.DB, rule *externalsource.ResolvedRule, table ir.Table, clauses map[string]string) error {
	dialect, err := sqltarget.WithInitialColumnClauses(t.dialect, clauses)
	if err != nil {
		return err
	}
	if dialect.Name() == "PostgreSQL" {
		dialect = postgresRowKeyDDL{Dialect: dialect}
	}
	stmts, err := sqltarget.CreateTableFromIR(ctx, dialect, db, table)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceTargetTable, err, rule.TargetSchema+"."+rule.TargetTable, "create it")
	}
	log.Info("created a "+t.dialect.Name()+" target table", zap.String("source", rule.Source),
		zap.String("table", table.Schema+"."+table.Name), zap.Strings("statements", stmts))
	return nil
}

func sinkScheme(sinkURI string) string {
	u, err := url.Parse(sinkURI)
	if err != nil {
		return ""
	}
	return config.GetScheme(u)
}

// target returns how statements for the target of the sink URI are spelled.
func (o *Options) target() targetSQL {
	uri, err := url.Parse(o.SinkURI)
	if err != nil {
		return mysqlTarget{}
	}
	scheme := config.GetScheme(uri)
	if d, ok := sqltargetsink.DialectOf(scheme); ok {
		kind := targetPostgres
		switch scheme {
		case config.SQLServerScheme, config.MSSQLScheme:
			kind = targetTSQL
		case config.OracleScheme:
			if strict, _ := config.OracleStrictMode(uri); strict {
				d = oracle.NewStrict()
			}
			kind = targetOracle
		case config.DamengScheme, config.DamengAliasScheme, config.YashanScheme, config.YashanAliasScheme:
			// Dameng speaks Oracle in its Oracle compatible mode.
			kind = targetOracle
		}
		return sqlTarget{dialect: d, kind: kind}
	}
	return mysqlTarget{}
}

// openTarget connects to the target for schema discovery and bookkeeping.
func openTarget(ctx context.Context, o *Options) (*sql.DB, error) {
	d, ok := sqltargetsink.DialectOf(sinkScheme(o.SinkURI))
	if !ok {
		dsn := o.TargetDSN
		if o.OracleBidirectional.Enabled {
			cfg, err := dmysql.ParseDSN(dsn)
			if err != nil {
				return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "parse bidirectional target DSN")
			}
			cfg.ClientFoundRows = true
			dsn = cfg.FormatDSN()
		}
		db, err := sql.Open("mysql", dsn)
		if err != nil {
			return nil, errors.WrapError(errors.ErrMySQLConnectionError, err)
		}
		mysql.ConfigureDBConnLifetimes(db)
		if err := db.PingContext(ctx); err != nil {
			db.Close()
			return nil, errors.WrapError(errors.ErrMySQLConnectionError, err)
		}
		return db, nil
	}
	u, err := url.Parse(o.SinkURI)
	if err != nil {
		return nil, errors.WrapError(errors.ErrSinkURIInvalid, util.MaskSensitiveDataInURLError(err), "<redacted>")
	}
	cfg, driverURI, err := sqltarget.NewConfig(u, o.ApplierName, sqltarget.Options{WallClockTimeZone: true})
	if err != nil {
		return nil, err
	}
	// The pool serves the checkpoint loop, schema discovery and the
	// sources' state tables; the sink has its own.
	cfg.WorkerCount = 2
	return d.Open(ctx, driverURI, cfg)
}

// newCheckpointStore creates the checkpoint store in the target.
func newCheckpointStore(ctx context.Context, o *Options, db *sql.DB) (externalsource.TargetCheckpointStore, error) {
	sourceID := o.SourceID
	switch t := o.target().(type) {
	case mysqlTarget:
		return externalsource.NewSQLCheckpointStore(ctx, db, o.CheckpointSchema, o.CheckpointTable, o.ApplierName, sourceID)
	case sqlTarget:
		switch t.kind {
		case targetTSQL:
			return externalsource.NewMSSQLCheckpointStore(ctx, db, o.CheckpointSchema, o.CheckpointTable, o.ApplierName, sourceID)
		case targetOracle:
			return externalsource.NewOracleCheckpointStore(ctx, db, t.createSchema(o.CheckpointSchema),
				o.CheckpointSchema, o.CheckpointTable, o.ApplierName, sourceID, t.dialect.Placeholder)
		}
	}
	return externalsource.NewPostgresCheckpointStore(ctx, db, o.CheckpointSchema, o.CheckpointTable, o.ApplierName, sourceID)
}

// ViewClock keeps when a View pipeline last read again the Views that read
// the clock (--view-clock-refresh), in a row of the checkpoint table beside
// the checkpoint of the applier, so that a restart does not put their next
// read off. A nil ViewClock keeps nothing.
type ViewClock struct {
	store externalsource.CheckpointStore
	// resumed is the time of the run the applier resumes, zero for a new
	// capture, whose snapshot reads every View.
	resumed time.Time
	// slices keeps when the slices of the rows the clock moves were last
	// read again (SaveSlices), slicesResumed that time in the run resumed.
	slices        externalsource.CheckpointStore
	slicesResumed time.Time
}

// OpenViewClock opens the ViewClock of the applier of o in the target db.
// It is nil, and the pipeline reads the Views again only clockEvery after
// it starts, when the target cannot keep it.
func OpenViewClock(ctx context.Context, o *Options, db *sql.DB) *ViewClock {
	c, err := openViewClock(ctx, o, db)
	if err != nil {
		log.Warn("view applier cannot read when it last read the Views that read the clock; "+
			"it reads them again --view-clock-refresh after it starts", zap.Error(err))
		return nil
	}
	return c
}

func openViewClock(ctx context.Context, o *Options, db *sql.DB) (*ViewClock, error) {
	applier, err := newCheckpointStore(ctx, o, db)
	if err != nil {
		return nil, err
	}
	_, resumed, err := applier.Load(ctx)
	if err != nil {
		return nil, err
	}
	clock := *o
	clock.ApplierName = o.ApplierName + ".clock"
	c := &ViewClock{}
	if c.store, err = newCheckpointStore(ctx, &clock, db); err != nil || !resumed {
		return c, err
	}
	ckpt, found, err := c.store.Load(ctx)
	if err != nil {
		return c, err
	}
	if found {
		c.resumed = time.Unix(0, int64(ckpt.CommitSeq))
	}
	slices := *o
	slices.ApplierName = o.ApplierName + ".clock-slices"
	if c.slices, err = newCheckpointStore(ctx, &slices, db); err != nil {
		// the slices are read again a View read whole after
		c.slices = nil
		return c, nil
	}
	if ckpt, found, err := c.slices.Load(ctx); err == nil && found {
		c.slicesResumed = time.Unix(0, int64(ckpt.CommitSeq))
	}
	return c, nil
}

// NewViewClock is the ViewClock that keeps its time in store and resumes the
// run of resumed.
func NewViewClock(store externalsource.CheckpointStore, resumed time.Time) *ViewClock {
	return &ViewClock{store: store, resumed: resumed}
}

// WithSlices keeps when the slices of the rows the clock moves were last read
// again in store as well, and resumes the time of resumed.
func (c *ViewClock) WithSlices(store externalsource.CheckpointStore, resumed time.Time) *ViewClock {
	c.slices, c.slicesResumed = store, resumed
	return c
}

// Start is when a View that reads the clock was last read, as the pipeline
// first sees it at now: in the run it resumes, or now, by its snapshot.
func (c *ViewClock) Start(now time.Time) time.Time {
	if c == nil || c.resumed.IsZero() {
		return now
	}
	return c.resumed
}

// StartSlices is when the slices of the rows the clock moves were last read
// again, as the pipeline first sees it at now: in the run it resumes, else
// when the Views were last read (Start).
func (c *ViewClock) StartSlices(now time.Time) time.Time {
	start := c.Start(now)
	if c == nil || c.resumed.IsZero() || c.slicesResumed.Before(start) {
		return start
	}
	return c.slicesResumed
}

// SaveSlices records the earliest of the times the slices of the rows the
// clock moves were last read again.
func (c *ViewClock) SaveSlices(ctx context.Context, times ...time.Time) {
	if c == nil || c.slices == nil {
		return
	}
	saveEarliest(ctx, c.slices, "view-clock-slices", times)
}

// Save records the earliest of the times the Views that read the clock were
// last read.
func (c *ViewClock) Save(ctx context.Context, times ...time.Time) {
	if c == nil {
		return
	}
	saveEarliest(ctx, c.store, "view-clock", times)
}

func saveEarliest(ctx context.Context, store externalsource.CheckpointStore, file string, times []time.Time) {
	var at time.Time
	for _, t := range times {
		if !t.IsZero() && (at.IsZero() || t.Before(at)) {
			at = t
		}
	}
	if at.IsZero() {
		return
	}
	err := store.Save(ctx, externalsource.Checkpoint{
		Position:  externalsource.Position{File: file, Offset: uint64(at.Unix())},
		CommitSeq: uint64(at.UnixNano()),
	})
	if err != nil {
		log.Warn("view applier cannot record when it read the Views that read the clock; "+
			"a restart reads them again only --view-clock-refresh after it starts", zap.Error(err))
	}
}

// newTableSource returns the target tables as the Builder sees them.
func newTableSource(o *Options, db *sql.DB) externalsource.TableSource {
	var source externalsource.TableSource = externalsource.NewSchemaLoader(db)
	if d, ok := sqltargetsink.DialectOf(sinkScheme(o.SinkURI)); ok {
		tables := externalsource.NewSQLTargetTables(d, db)
		tables.Validate = o.postgresTargetTypes.validate
		tables.UTCColumns = o.oracleUTCColumns
		source = tables
	}
	return &identityTableSource{o: o, source: source}
}

// checkSQLTargetOptions refuses what an applier cannot do yet on a target
// that is not MySQL compatible. The target schema is the operator's there:
// the applier neither creates nor alters target tables.
func checkSQLTargetOptions(o *Options) error {
	u, err := url.Parse(o.SinkURI)
	if err != nil {
		return errors.WrapError(errors.ErrSinkURIInvalid, util.MaskSensitiveDataInURLError(err), "<redacted>")
	}
	if _, err := config.OracleStrictMode(u); err != nil {
		return err
	}
	t := o.target()
	if t.mysql() {
		return nil
	}
	if o.Source == SourceGreenplum {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the Greenplum source currently requires a MySQL compatible target")
	}
	if st, ok := t.(sqlTarget); ok && st.kind == targetOracle {
		// An Oracle schema is a user, named in upper case unless quoted.
		o.CheckpointSchema = st.dialect.FoldName(o.CheckpointSchema)
	}
	switch {
	case o.TargetDSN != "":
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"--target-dsn is for MySQL compatible targets; a " + o.targetName() + " target is reached through --sink-uri")
	}
	return nil
}

// pipelineSink is the SQL sink lifecycle used by an external source.
type pipelineSink interface {
	externalsource.DMLSink
	Run(context.Context) error
	Close()
}

// newSink constructs only SQL sinks. Importing the general sink factory also
// initializes unused MQ and cloud storage backends in every task process.
func newSink(ctx context.Context, o *Options, cfg *config.ChangefeedConfig, id common.ChangeFeedID) (pipelineSink, error) {
	u, err := url.Parse(cfg.SinkURI)
	if err != nil {
		return nil, errors.WrapError(errors.ErrSinkURIInvalid, util.MaskSensitiveDataInURLError(err), "<redacted>")
	}
	if _, err := config.OracleStrictMode(u); err != nil {
		return nil, err
	}
	if o.target().mysql() {
		switch config.GetScheme(u) {
		case config.MySQLScheme, config.MySQLSSLScheme, config.TiDBScheme, config.TiDBSSLScheme:
			if !o.Postgres.OrderedCommit {
				return mysqlsink.New(ctx, id, cfg, u, common.DefaultKeyspaceID)
			}
			mapping, err := os.ReadFile(o.MappingFile)
			if err != nil {
				return nil, err
			}
			identity := strings.Join([]string{o.SourceID, o.ApplierName, o.Postgres.Address, o.Postgres.Database, o.Postgres.Slot, string(mapping)}, "\x00")
			digest := sha256.Sum256([]byte(identity))
			s, err := mysqlsink.New(ctx, id, cfg, u, common.DefaultKeyspaceID)
			if err != nil {
				return nil, err
			}
			ordered, err := s.Ordered(ctx, o.CheckpointSchema, hex.EncodeToString(digest[:]))
			if err != nil {
				s.Close()
				return nil, err
			}
			return ordered, nil
		default:
			return nil, errors.ErrSinkURIInvalid.GenWithStackByArgs(util.MaskSensitiveDataInURIForError(cfg.SinkURI))
		}
	}
	return sqltargetsink.NewWithOptions(ctx, id, u, common.DefaultKeyspaceID, sqltarget.Options{CarrierIsTarget: true, WallClockTimeZone: true, ValidateTarget: o.postgresTargetTypes.validate})
}

// targetName names the target database in messages.
func (o *Options) targetName() string {
	if t, ok := o.target().(sqlTarget); ok {
		return t.dialect.Name()
	}
	return "TiDB"
}

// skipAhead saves the checkpoint of a pipeline that stopped to skip ahead
// (externalsource.SkipAhead) and returns the externalsource.Restart that
// starts it again there; a failure to save it fails the pipeline.
func skipAhead(ctx context.Context, o *Options, skip *externalsource.SkipAhead) error {
	db, err := openTarget(ctx, o)
	if err != nil {
		return err
	}
	defer db.Close()
	store, err := newCheckpointStore(ctx, o, db)
	if err != nil {
		return err
	}
	if err := store.Save(ctx, skip.Checkpoint); err != nil {
		return err
	}
	log.Info("external source capture skips ahead", zap.String("applier", o.ApplierName),
		zap.Stringer("position", skip.Checkpoint.Position), zap.Uint64("commitSeq", skip.Checkpoint.CommitSeq),
		zap.String("reason", skip.Reason))
	return &externalsource.Restart{Reason: "the capture skipped ahead"}
}

// ViewProgress keeps where each View of a View pipeline last caught up with
// its source (--view-catchup-*), in a row of the checkpoint table beside the
// checkpoint of the applier: a restart replays from that checkpoint, which
// the slowest View holds back, and a View leaves out the changes its target
// held since. A nil ViewProgress keeps nothing.
type ViewProgress struct {
	o  *Options
	db *sql.DB
	// resumed holds when the applier resumes a run, whose targets the
	// catch-ups wrote; a new capture snapshots every View.
	resumed bool
}

// OpenViewProgress opens the ViewProgress of the applier of o in the target
// db; nil when the target cannot keep it.
func OpenViewProgress(ctx context.Context, o *Options, db *sql.DB) *ViewProgress {
	applier, err := newCheckpointStore(ctx, o, db)
	if err == nil {
		var resumed bool
		if _, resumed, err = applier.Load(ctx); err == nil {
			return &ViewProgress{o: o, db: db, resumed: resumed}
		}
	}
	log.Warn("view applier cannot keep where its Views caught up with the source; a restart refreshes their changes again",
		zap.Error(err))
	return nil
}

func (p *ViewProgress) store(ctx context.Context, view string) (externalsource.TargetCheckpointStore, error) {
	return p.storeOf(ctx, "catchup", view)
}

func (p *ViewProgress) storeOf(ctx context.Context, kind, view string) (externalsource.TargetCheckpointStore, error) {
	o := *p.o
	o.ApplierName = p.o.ApplierName + "." + kind + "." + view
	if len(o.ApplierName) > 128 {
		sum := sha256.Sum256([]byte(view))
		o.ApplierName = p.o.ApplierName + "." + kind + "." + hex.EncodeToString(sum[:8])
	}
	return newCheckpointStore(ctx, &o, p.db)
}

// catchUpCostFile marks the row of how long the last catch-up of a View read
// the source (SaveCost).
const catchUpCostFile = "view-catchup-cost"

// SaveCost records how long the last catch-up of view read the source, and
// whether it read by ranges: a restart weighs a catch-up of the View against
// the capture as the run before it did, and reads the View the way that
// finished.
func (p *ViewProgress) SaveCost(ctx context.Context, view string, cost time.Duration, ranges bool) error {
	if p == nil {
		return nil
	}
	store, err := p.storeOf(ctx, "cost", view)
	if err != nil {
		return err
	}
	how := "whole"
	if ranges {
		how = "ranges"
	}
	// the latest save wins
	return store.Save(ctx, externalsource.Checkpoint{Position: externalsource.Position{
		File:   catchUpCostFile,
		Offset: uint64(max(cost.Milliseconds(), 1)),
	}, CommitSeq: uint64(time.Now().UnixNano()), SourceCommitID: how})
}

// LoadCost returns what SaveCost last recorded for view.
func (p *ViewProgress) LoadCost(ctx context.Context, view string) (cost time.Duration, ranges, found bool, err error) {
	if p == nil {
		return 0, false, false, nil
	}
	store, err := p.storeOf(ctx, "cost", view)
	if err != nil {
		return 0, false, false, err
	}
	ckpt, found, err := store.Load(ctx)
	if err != nil || !found || ckpt.Position.File != catchUpCostFile {
		return 0, false, false, err
	}
	return time.Duration(ckpt.Position.Offset) * time.Millisecond, ckpt.SourceCommitID == "ranges", true, nil
}

// Load returns where view last caught up, when the applier resumes a run.
func (p *ViewProgress) Load(ctx context.Context, view string) (externalsource.Checkpoint, bool, error) {
	if p == nil || !p.resumed {
		return externalsource.Checkpoint{}, false, nil
	}
	return p.LoadPolicy(ctx, view)
}

// LoadPolicy reads protocol metadata even before the first source checkpoint.
// A crash between policy publication and snapshot start must retain the policy.
func (p *ViewProgress) LoadPolicy(ctx context.Context, view string) (externalsource.Checkpoint, bool, error) {
	store, err := p.store(ctx, view)
	if err != nil {
		return externalsource.Checkpoint{}, false, err
	}
	return store.Load(ctx)
}

// Save records where view caught up, once its target holds the rows.
func (p *ViewProgress) Save(ctx context.Context, view string, ckpt externalsource.Checkpoint) error {
	if p == nil {
		return nil
	}
	store, err := p.store(ctx, view)
	if err != nil {
		return err
	}
	return store.Save(ctx, ckpt)
}

// countStuck counts the runs of the capture that failed in a row at its
// checkpoint with the error of cause, in a row of the checkpoint table that
// outlives the process: a failure that stops the process fails it again
// after its restart. Another checkpoint or error counts anew.
func countStuck(ctx context.Context, o *Options, cause error) (int, error) {
	db, err := openTarget(ctx, o)
	if err != nil {
		return 0, err
	}
	defer db.Close()
	applier, err := newCheckpointStore(ctx, o, db)
	if err != nil {
		return 0, err
	}
	ckpt, found, err := applier.Load(ctx)
	if err != nil || !found {
		return 0, err
	}
	stuck := *o
	stuck.ApplierName = o.ApplierName + ".stuck"
	store, err := newCheckpointStore(ctx, &stuck, db)
	if err != nil {
		return 0, err
	}
	last, found, err := store.Load(ctx)
	if err != nil {
		return 0, err
	}
	sum := sha256.Sum256([]byte(externalsource.RedactError(cause).Error()))
	key := hex.EncodeToString(sum[:8])
	n := 1
	if found && last.Position == ckpt.Position && last.CommitSeq == ckpt.CommitSeq && last.CommitTime == key {
		if prev, err := strconv.Atoi(last.SourceCommitID); err == nil {
			n = prev + 1
		}
	}
	err = store.Save(ctx, externalsource.Checkpoint{
		Position: ckpt.Position, CommitSeq: ckpt.CommitSeq,
		SourceCommitID: strconv.Itoa(n), CommitTime: key,
	})
	return n, err
}

// viewGapName names the row of the checkpoint table that holds the SCN the
// capture of a View pipeline last skipped ahead to (skipStuck).
func viewGapName(o *Options) string { return o.ApplierName + ".gap" }

// skipStuck skips the capture of a View pipeline that keeps failing at one
// change ahead to the source as it is now: mining restarts before the first
// change of every transaction open now, and the commits up to now are
// skipped. The SCN is saved first (ViewProgress.Gap): every View that did
// not catch up later then catches up, which reads what was skipped, after
// any restart.
func skipStuck(ctx context.Context, o *Options, cause error) error {
	if o.Source != SourceLogMiner {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("only a LogMiner capture skips ahead")
	}
	source, err := o.Oracle.Open(o.Oracle.Service)
	if err != nil {
		return err
	}
	defer source.Close()
	ckpt, scn, err := oraclelogminer.HandoffCheckpoint(ctx, source, oraclelogminer.DefaultSnapshotLookback)
	if err != nil {
		return err
	}
	db, err := openTarget(ctx, o)
	if err != nil {
		return err
	}
	defer db.Close()
	gap := *o
	gap.ApplierName = viewGapName(o)
	gapStore, err := newCheckpointStore(ctx, &gap, db)
	if err != nil {
		return err
	}
	if err := gapStore.Save(ctx, externalsource.Checkpoint{
		Position: ckpt.Position, CommitSeq: ckpt.CommitSeq,
		SourceCommitID: strconv.FormatUint(scn, 10),
	}); err != nil {
		return err
	}
	store, err := newCheckpointStore(ctx, o, db)
	if err != nil {
		return err
	}
	if err := store.Save(ctx, ckpt); err != nil {
		return err
	}
	log.Warn("external source capture skips ahead past a change it keeps failing at: every View catches up, "+
		"which reads what was skipped",
		zap.String("applier", o.ApplierName), zap.Uint64("scn", scn), zap.Stringer("position", ckpt.Position),
		zap.Error(externalsource.RedactError(cause)))
	return nil
}

// Gap is the SCN the capture last skipped ahead to (skipStuck), when the
// applier resumes a run: a View that did not catch up later catches up.
func (p *ViewProgress) Gap(ctx context.Context) (uint64, error) {
	if p == nil || !p.resumed {
		return 0, nil
	}
	gap := *p.o
	gap.ApplierName = viewGapName(p.o)
	store, err := newCheckpointStore(ctx, &gap, p.db)
	if err != nil {
		return 0, err
	}
	ckpt, found, err := store.Load(ctx)
	if err != nil || !found {
		return 0, err
	}
	return strconv.ParseUint(ckpt.SourceCommitID, 10, 64)
}
