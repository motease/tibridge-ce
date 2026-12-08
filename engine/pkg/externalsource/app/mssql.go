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

package app

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/externalsource/mssqlcdc"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/zap"
)

// MSSQLOptions configure the SQL Server source.
type MSSQLOptions struct {
	Address           string
	Database          string
	User              string
	PasswordFile      string
	TLS               string
	TLSCA             string
	PollInterval      time.Duration
	SnapshotWait      time.Duration
	StartLSN          string
	SnapshotChunkRows int
	MaxTxnRows        int
	WindowTxns        int
	RetireOwnedCDC    bool
	AddedColumns      string
}

// What the table applier does when ALTER TABLE ... ADD adds columns to a
// captured table (--mssql-added-columns).
const (
	addedColumnsFollow = "follow"
	addedColumnsStop   = "stop"
)

func (o *MSSQLOptions) registerFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.Address, "mssql-address", "", "SQL Server host:port")
	fs.StringVar(&o.Database, "mssql-database", "", "database of the tables")
	fs.StringVar(&o.User, "mssql-user", "",
		"user with db_owner in the database; enabling Change Data Capture on the database itself needs sysadmin once")
	fs.StringVar(&o.PasswordFile, "mssql-password-file", "", "file containing the password of the user")
	fs.StringVar(&o.TLS, "mssql-tls", "", "TLS to the server: empty for none, verify, or skip-verify")
	fs.StringVar(&o.TLSCA, "mssql-tls-ca", "", "PEM file of the CA that verifies the server certificate; implies --mssql-tls=verify")
	fs.DurationVar(&o.PollInterval, "mssql-poll-interval", time.Second, "how often to ask for newly harvested changes")
	fs.DurationVar(&o.SnapshotWait, "mssql-snapshot-wait", time.Minute,
		"how long a new snapshot waits for the capture job's first harvest and for transactions older than the capture instances")
	fs.StringVar(&o.StartLSN, "mssql-start-lsn", "",
		"with --snapshot=none and no checkpoint: LSN (20 hex digits) to stream from; the newest harvested LSN by default")
	fs.IntVar(&o.SnapshotChunkRows, "mssql-snapshot-chunk-rows", 1000, "rows the snapshot reads and applies at once")
	fs.IntVar(&o.MaxTxnRows, "mssql-max-txn-rows", 20000,
		"rows of one source transaction held in memory; a larger transaction is applied in parts, and its target rows "+
			"are not atomic until its end; 0 keeps every transaction whole")
	fs.IntVar(&o.WindowTxns, "mssql-window-txns", 4096, "commits read from the change tables in one poll")
	fs.BoolVar(&o.RetireOwnedCDC, "mssql-retire-owned-cdc", false,
		"with --schema-recovery=follow, retire this applier's oldest CDC capture instance only after archiving the target and clearing the old checkpoint; "+
			"with --mssql-added-columns=follow, disable the capture instance of this applier that a new one replaced once the checkpoint passed the switch")
	fs.StringVar(&o.AddedColumns, "mssql-added-columns", addedColumnsFollow,
		"what the table applier does when ALTER TABLE ... ADD adds columns to a captured table: follow adds them to the target table and "+
			"reads them from a new capture instance, without a new snapshot; stop stops it, unless schema_drift is ignore-additive "+
			"or --schema-recovery=follow")
}

func (o *MSSQLOptions) complete(snapshotMode string) error {
	invalid := func(msg string) error { return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(msg) }
	switch {
	case o.Address == "":
		return invalid("--mssql-address is required")
	case o.Database == "":
		return invalid("--mssql-database is required")
	case o.User == "":
		return invalid("--mssql-user is required")
	case o.PasswordFile == "":
		return invalid("--mssql-password-file is required")
	case o.StartLSN != "" && snapshotMode != SnapshotNone:
		return invalid("--mssql-start-lsn needs --snapshot=none")
	case o.SnapshotChunkRows <= 0:
		return invalid("--mssql-snapshot-chunk-rows must be positive")
	case o.MaxTxnRows < 0:
		return invalid("--mssql-max-txn-rows must not be negative")
	case o.WindowTxns <= 0:
		return invalid("--mssql-window-txns must be positive")
	case o.PollInterval <= 0:
		return invalid("--mssql-poll-interval must be positive")
	case o.AddedColumns != addedColumnsFollow && o.AddedColumns != addedColumnsStop:
		return invalid("--mssql-added-columns must be follow or stop")
	}
	switch o.TLS {
	case "", "verify", "skip-verify":
	default:
		return invalid("--mssql-tls must be empty, verify or skip-verify")
	}
	if o.StartLSN != "" {
		if _, err := mssqlcdc.ParseLSN(o.StartLSN); err != nil {
			return err
		}
	}
	return nil
}

// prepareMSSQL checks the server and the mapped tables, creates missing
// target tables of a new capture when asked, runs the Setup of ext, if any,
// binds the tables to capture instances, and prepares a new capture when
// there is no checkpoint: it enables Change Data Capture where needed,
// empties the targets of the snapshot, takes the start LSN and persists the
// checkpoint that starts from it before anything is written. It returns the
// source configuration, the Capture of ext and the function that closes the
// source connections.
func prepareMSSQL(ctx context.Context, o *Options, target *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, store externalsource.TargetCheckpointStore, ext Extension, retireOwnedCDC bool,
	schemas externalsource.TableSource,
) (_ mssqlcdc.Config, _ *Capture, _ func(), err error) {
	fail := func(err error) (mssqlcdc.Config, *Capture, func(), error) {
		return mssqlcdc.Config{}, nil, nil, err
	}
	if mapping.AutoMap {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the SQL Server source needs explicit table rules; auto_map is not supported"))
	}
	loc := time.UTC
	if name, err := sinkTimeZone(o.SinkURI); err != nil {
		return fail(err)
	} else if name != "" {
		if loc, err = util.GetTimezone(name); err != nil {
			return fail(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "invalid sink time-zone "+name))
		}
	}
	secret, err := os.ReadFile(o.MSSQL.PasswordFile)
	if err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read --mssql-password-file"))
	}
	password := strings.TrimRight(string(secret), "\r\n")
	db, err := mssqlcdc.Open(o.MSSQL.Address, o.MSSQL.User, password, o.MSSQL.Database, o.MSSQL.TLS, o.MSSQL.TLSCA)
	if err != nil {
		return fail(err)
	}
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	server, err := mssqlcdc.CheckServer(ctx, db)
	if err != nil {
		return fail(err)
	}
	sources := make([]string, len(mapping.Tables))
	for i, r := range mapping.Tables {
		sources[i] = r.Source
	}
	var tables []*mssqlcdc.Table
	checkpoint, found, err := store.Load(ctx)
	if err != nil {
		return fail(err)
	}
	if ext == nil && o.BaseTablesOnly {
		if !found {
			tables, err = describeInitialTables(ctx, mapping, db, mssqlcdc.DescribeBaseTables)
		} else {
			tables, err = mssqlcdc.DescribeBaseTables(ctx, db, sources)
		}
		if err != nil {
			return fail(err)
		}
	}
	if found && strings.HasPrefix(checkpoint.Position.File, "mssqlshared.v1/") {
		return fail(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("SQL Server shared capture checkpoints require the original shared capture mode"))
	}
	if !server.CDCEnabled {
		if found {
			return fail(errors.ErrExternalSourceFeed.GenWithStackByArgs(
				"Change Data Capture was disabled on database " + server.Database +
					" after the snapshot, which dropped its change tables; delete the checkpoint to take a new snapshot"))
		}
		if err := mssqlcdc.EnableDatabase(ctx, db, server); err != nil {
			return fail(err)
		}
	}
	// The mapped tables are captured, or the tables ext captures for the
	// objects of the mapping, such as the base tables of Views.
	if ext == nil && !o.BaseTablesOnly {
		if tables, err = mssqlcdc.DescribeTables(ctx, db, sources); err != nil {
			return fail(err)
		}
	}
	objects := tables
	if ext != nil {
		objects = make([]*mssqlcdc.Table, len(sources))
		for i, source := range sources {
			if objects[i], _, err = mssqlcdc.DescribeObject(ctx, db, source); err != nil {
				return fail(err)
			}
		}
	}
	initial := !found && (o.CreateTargetTables || o.BaseTablesOnly)
	if err := refuseCutKeys(ctx, o.target(), target, mssqlCutObjects(objects), mapping, router, schemas, initial); err != nil {
		return fail(err)
	}
	uniques := make(map[*mssqlcdc.Table][]mssqlcdc.UniqueIndex, len(objects))
	if err := inspectStructures(ctx, mapping.Tables, initial, "indexes", func(i int, r externalsource.TableRule) error {
		object := objects[i]
		if object == nil {
			if initial {
				return errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(fmt.Sprintf("%s does not exist or the capture user cannot see it", r.Source))
			}
			return nil
		}
		var err error
		uniques[object], err = mssqlcdc.UniqueIndexes(ctx, db, object)
		return err
	}); err != nil {
		return fail(err)
	}
	// A table dropped under an existing checkpoint must not come back empty.
	if initial {
		if err := createMSSQLTargetTables(ctx, o.CreateTargetTables || !o.BaseTablesOnly, o.target(), db, target, objects, mapping, router, uniques); err != nil {
			return fail(err)
		}
	}
	if err := warnStructure(ctx, o.target(), target, objects, uniques, mapping, router, schemas); err != nil {
		return fail(err)
	}
	capture := &Capture{}
	if ext != nil {
		if capture, err = ext.Setup(ctx, &Env{
			Options: o, MSSQL: db, Location: loc, NewCapture: !found, Target: target, Mapping: mapping, Router: router,
		}); err != nil {
			return fail(err)
		}
		defer func() {
			if err != nil && capture.Close != nil {
				capture.Close()
			}
		}()
		captured := capture.Tables
		if len(captured) == 0 {
			captured = sources
		}
		if tables, err = mssqlcdc.DescribeTables(ctx, db, captured); err != nil {
			return fail(err)
		}
	}
	if ext == nil {
		if err := markExactTimes(ctx, o.target(), target, tables, mapping, router, schemas); err != nil {
			return fail(err)
		}
	}
	mssqlcdc.SizePool(db, len(tables))
	warnCutTimes(tables)
	enabled := time.Now()
	// The Views of a View applier read only the base-table columns their
	// definitions name: columns ADD added are left out, as schema_drift
	// ignore-additive leaves them out of tables.
	ignoreAdded := mapping.SchemaDrift == externalsource.SchemaDriftIgnoreAdditive || ext != nil
	// The table applier follows ADD COLUMN with capture instances named for
	// it, which it alone disables.
	followAdded := ext == nil && o.MSSQL.AddedColumns == addedColumnsFollow && !ignoreAdded
	instanceOwner := ""
	if o.SchemaRecovery == schemaRecoveryFollow || followAdded {
		instanceOwner = o.ApplierName
	}
	// (an instance created beside one that does not capture the current
	// columns, as GoldenGate's enabled before an ALTER TABLE, is named for
	// this applier)
	if _, err := mssqlcdc.EnsureCaptureNamed(ctx, db, tables, !found, instanceOwner, o.ApplierName, retireOwnedCDC,
		found && (followAdded || ignoreAdded)); err != nil {
		return fail(err)
	}
	var (
		snapshot []*mssqlcdc.Table
		views    map[string]string
		slices   = map[string][]string{}
	)
	if len(capture.Snapshot) > 0 {
		names := make([]string, len(capture.Snapshot))
		for i, t := range capture.Snapshot {
			names[i] = t.Name
			slices[strings.ToUpper(t.Name)] = append(append([]string(nil), t.OrderBy...), t.SliceColumns...)
		}
		if snapshot, err = mssqlcdc.DescribeViews(ctx, db, names); err != nil {
			return fail(err)
		}
		views = make(map[string]string, len(snapshot))
		for _, v := range snapshot {
			definition, ok := capture.ViewDefinitions[v.String()]
			if !ok {
				return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
					fmt.Sprintf("View %s has no definition to keep", v)))
			}
			views[v.String()] = definition
		}
	} else {
		for _, t := range tables {
			if len(t.Key) == 0 {
				log.Warn("mssql applier snapshots a table without a usable key in one query, and a resumed snapshot copies it again",
					zap.Stringer("table", t), zap.String("reason", t.KeyNote))
			}
		}
	}
	if !found {
		ckpt, err := newMSSQLCapture(ctx, o, target, mapping, db, server, tables, snapshot, enabled)
		if err != nil {
			return fail(err)
		}
		if err := store.Save(ctx, ckpt); err != nil {
			return fail(err)
		}
		log.Info("mssql applier prepared a new capture", zap.Stringer("position", ckpt.Position),
			zap.String("serverVersion", server.Version), zap.String("edition", server.Edition))
	}
	cfg := mssqlcdc.Config{
		DB:                 db,
		DatabaseID:         server.DatabaseID,
		Tables:             tables,
		Snapshot:           snapshot,
		Views:              views,
		RecoverAdditiveDDL: o.SchemaRecovery == schemaRecoveryFollow,
		IgnoreAddedColumns: ignoreAdded,
		CaptureOwner:       o.ApplierName,
		RetireOwned:        o.MSSQL.RetireOwnedCDC,
		Location:           loc,
		PollInterval:       o.MSSQL.PollInterval,
		MaxWindowTxns:      o.MSSQL.WindowTxns,
		SnapshotChunkRows:  o.MSSQL.SnapshotChunkRows,
		MaxTxnRows:         o.MSSQL.MaxTxnRows,
		Progress:           o.ProgressInterval,
		SnapshotPacer:      o.snapshotPacer(),
		SnapshotParallel:   o.snapshotParallel(),
		SliceColumns:       slices,
	}
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = t.String()
	}
	if cfg.RowKeyTables, err = rowKeyTables(ctx, o, target, router, names); err != nil {
		return mssqlcdc.Config{}, nil, nil, err
	}
	if len(cfg.RowKeyTables) > 0 {
		// their copies are read in snapshots at the gates the stream skips to
		cfg.Gates = newTargetRowKeyGates(target, o.target(), o.CheckpointSchema, o.ApplierName)
	}
	if len(capture.ViewDefinitions) != 0 && o.ViewClockRefresh > 0 {
		// a View that reads the clock is read again on a heartbeat
		cfg.Heartbeat = min(o.ViewClockRefresh, viewHeartbeat)
	}
	if followAdded {
		cfg.AddColumns = mssqlColumnAdder(o.target(), target, mapping, router, schemas)
	}
	cfg.Captures = mssqlCapturePublisher(target, o)
	return cfg, capture, func() { db.Close() }, nil
}

// viewHeartbeat is how often an idle SQL Server or MySQL View pipeline gets a
// heartbeat, on which it reads again the Views that read the clock.
const viewHeartbeat = 10 * time.Second

// mssqlCaptureTable is the table of the checkpoint schema where the SQL
// Server appliers publish the capture instances they use.
const mssqlCaptureTable = "external_source_mssql_capture"

// mssqlCapturePublisher returns the Config.Captures that writes the capture
// instances the applier needs, released and waits for into the checkpoint
// schema, replacing its earlier rows in one transaction: a scheduler that
// starts every applier of a database disables the instances that one
// released and no other needs.
func mssqlCapturePublisher(target *sql.DB, o *Options) func(context.Context, []mssqlcdc.CaptureUse) error {
	t := o.target()
	table := t.quote(o.CheckpointSchema, mssqlCaptureTable)
	created := false
	return func(ctx context.Context, uses []mssqlcdc.CaptureUse) error {
		if !created {
			if _, err := target.ExecContext(ctx, t.createTableIfMissing(table, ` (
  applier_name VARCHAR(128) NOT NULL,
  source_id VARCHAR(255) NOT NULL,
  source_table VARCHAR(300) NOT NULL,
  capture_instance VARCHAR(128) NOT NULL,
  state VARCHAR(16) NOT NULL,
  start_lsn VARCHAR(20)`+notNullEmpty(t)+`,
  detail VARCHAR(1024)`+notNullEmpty(t)+`,
  `+t.updatedAtColumn()+`,
  PRIMARY KEY (applier_name, source_table, capture_instance)
)`)); err != nil {
				return errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			created = true
		}
		tx, err := target.BeginTx(ctx, nil)
		if err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, t.rebind("DELETE FROM "+table+" WHERE applier_name = ?"), o.ApplierName); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		for _, u := range uses {
			start := ""
			if !u.StartLSN.IsZero() {
				start = u.StartLSN.String()
			}
			if _, err := tx.ExecContext(ctx, t.rebind("INSERT INTO "+table+
				" (applier_name, source_id, source_table, capture_instance, state, start_lsn, detail) VALUES (?, ?, ?, ?, ?, ?, ?)"),
				o.ApplierName, o.SourceID, u.Table, u.Instance, string(u.State), start, u.Detail); err != nil {
				return errors.WrapError(errors.ErrMySQLQueryError, err)
			}
		}
		if err := tx.Commit(); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		return nil
	}
}

// mssqlColumnAdder returns the Config.AddColumns of the table applier. It
// adds the columns ALTER TABLE ... ADD added to a captured table to the
// target table, with the TiDB types of the SQL Server columns or their
// column_types, as --create-target-tables creates them, and as default the
// value that the rows the table had before the ADD hold. Columns the rule
// ignores are left out; columns the target has already are kept. It returns
// the added columns that the target replicates.
func mssqlColumnAdder(ts targetSQL, target *sql.DB, mapping *externalsource.MappingConfig, router *externalsource.Router,
	schemas externalsource.TableSource,
) func(context.Context, *mssqlcdc.Table, []mssqlcdc.AddedColumn) ([]string, error) {
	return func(ctx context.Context, t *mssqlcdc.Table, added []mssqlcdc.AddedColumn) ([]string, error) {
		rule, ok, err := router.Resolve(t.String())
		if err != nil || !ok {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", t))
		}
		types := map[string]string{}
		for _, r := range mapping.Tables {
			if other, ok, err := router.Resolve(r.Source); err == nil && ok &&
				other.TargetSchema == rule.TargetSchema && other.TargetTable == rule.TargetTable {
				for col, typ := range r.ColumnTypes {
					types[strings.ToUpper(strings.TrimSpace(col))] = strings.TrimSpace(typ)
				}
			}
		}
		name := common.QuoteSchema(rule.TargetSchema, rule.TargetTable)
		existing := map[string]bool{}
		if !ts.mysql() {
			columns, err := ts.columnNames(ctx, target, rule.TargetSchema, rule.TargetTable)
			if err != nil {
				return nil, err
			}
			for _, c := range columns {
				existing[strings.ToLower(c)] = true
			}
		} else {
			rows, err := target.QueryContext(ctx,
				"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
				rule.TargetSchema, rule.TargetTable)
			if err != nil {
				return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			for rows.Next() {
				var column string
				if err := rows.Scan(&column); err != nil {
					rows.Close()
					return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
				}
				existing[strings.ToLower(column)] = true
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			rows.Close()
		}
		var replicated []string
		for _, c := range added {
			column, ignored := rule.TargetColumn(c.Name)
			if ignored {
				continue
			}
			column = strings.ToLower(column)
			replicated = append(replicated, c.Name)
			if existing[column] {
				continue
			}
			if !ts.mysql() {
				var def *string
				if c.Fill == mssqlcdc.FillValue {
					def = &c.Default
				}
				irType, ok := mssqlcdc.IRType(c.Column)
				if given, isGiven := types[strings.ToUpper(c.Name)]; isGiven {
					irType, ok = irTypeOf(given)
				}
				if !ok {
					return nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(rule.TargetSchema+"."+rule.TargetTable,
						fmt.Sprintf("added column %s has SQL Server type %s, which is not replicated; ignore the column or give its type in column_types",
							c.Name, mssqlcdc.TypeText(c.Column)))
				}
				stmts, err := ts.addColumn(ctx, target, rule.TargetSchema, rule.TargetTable, column, irType,
					c.Fill != mssqlcdc.FillValue || c.Nullable, def)
				if err != nil {
					return nil, err
				}
				log.Info("mssql applier added a column to a target table", zap.Stringer("source", t),
					zap.String("table", name), zap.Strings("ddl", stmts))
				continue
			}
			typ, ok := types[strings.ToUpper(c.Name)]
			if !ok {
				if typ, ok = mssqlcdc.TiDBType(c.Column, false); !ok {
					return nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(rule.TargetSchema+"."+rule.TargetTable,
						fmt.Sprintf("added column %s has SQL Server type %s, which has no TiDB mapping; ignore the column or give its type in column_types",
							c.Name, mssqlcdc.TypeText(c.Column)))
				}
			}
			stmt := "ALTER TABLE " + name + " ADD COLUMN " + common.QuoteName(column) + " " + typ
			if c.Fill == mssqlcdc.FillValue {
				if !c.Nullable {
					stmt += " NOT NULL"
				}
				stmt += " DEFAULT " + c.Default
			}
			if _, err := target.ExecContext(ctx, stmt); err != nil {
				var mysqlErr *mysql.MySQLError
				if errors.As(err, &mysqlErr) {
					return nil, errors.WrapError(errors.ErrExternalSourceTargetTable, err,
						rule.TargetSchema+"."+rule.TargetTable, "add a column: "+stmt)
				}
				return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			log.Info("mssql applier added a column to a target table", zap.Stringer("source", t),
				zap.String("table", name), zap.String("ddl", stmt))
		}
		schemas.Invalidate(rule.TargetSchema, rule.TargetTable)
		return replicated, nil
	}
}

// newMSSQLCapture returns the checkpoint a new capture starts from. The
// snapshot position covers the harvested log and the capture instances,
// which EnsureCapture bound before enabled.
func newMSSQLCapture(ctx context.Context, o *Options, target *sql.DB, mapping *externalsource.MappingConfig,
	db *sql.DB, server *mssqlcdc.Server, tables, snapshot []*mssqlcdc.Table, enabled time.Time,
) (externalsource.Checkpoint, error) {
	if o.SnapshotMode == SnapshotNone {
		var lsn mssqlcdc.LSN
		var err error
		if o.MSSQL.StartLSN != "" {
			if lsn, err = mssqlcdc.ParseLSN(o.MSSQL.StartLSN); err != nil {
				return externalsource.Checkpoint{}, err
			}
		} else if lsn, err = mssqlcdc.SnapshotStart(ctx, db, tables, enabled, o.MSSQL.SnapshotWait); err != nil {
			return externalsource.Checkpoint{}, err
		}
		return externalsource.Checkpoint{Position: mssqlcdc.StreamPosition(server.DatabaseID, lsn)}, nil
	}
	if err := emptySnapshotTargets(ctx, o.SnapshotMode, o.target(), target, mapping, "mssql applier"); err != nil {
		return externalsource.Checkpoint{}, err
	}
	lsn, err := mssqlcdc.SnapshotStart(ctx, db, tables, enabled, o.MSSQL.SnapshotWait)
	if err != nil {
		return externalsource.Checkpoint{}, err
	}
	if len(snapshot) == 0 {
		snapshot = tables
	}
	return externalsource.Checkpoint{Position: mssqlcdc.SnapshotPosition(server.DatabaseID, lsn, snapshot)}, nil
}

// createMSSQLTargetTables creates the missing target tables of the mapping
// rules from the SQL Server catalog, of tables and Views; existing tables
// are left as they are. Computed columns are not replicated and get no
// target column. Every table is rendered before any is created, so that a
// column without a TiDB type leaves no table behind.
func createMSSQLTargetTables(ctx context.Context, allowCreate bool, ts targetSQL, source, target *sql.DB, tables []*mssqlcdc.Table,
	mapping *externalsource.MappingConfig, router *externalsource.Router, uniques map[*mssqlcdc.Table][]mssqlcdc.UniqueIndex,
) error {
	type missing struct {
		rule    *externalsource.ResolvedRule
		ddl     string
		table   *ir.Table
		indexes []initialddl.Index
		attrs   initialddl.Attributes
	}
	var create []missing
	var targetEnv mysqlDefinitionEnvironment
	if ts.mysql() {
		var err error
		targetEnv, err = definitionEnvironment(ctx, target)
		if err != nil {
			return err
		}
	}
	if err := walkInitialStructures(ctx, mapping.Tables, "plan", func(i int, r externalsource.TableRule) error {
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		t := tables[i]
		var key []string
		for _, k := range t.Key {
			key = append(key, t.Columns[k].Name)
		}
		if len(key) == 0 && len(r.Key) == 0 {
			key = keyOrRowKey(r.Source, nil, t.KeyNote)
		}
		if allowCreate && !t.View {
			initialddl.BeginReport(r.Source)
		}
		var keys []initialddl.Index
		for _, u := range uniques[t] {
			if u.Primary {
				continue
			}
			if why := t.UniqueKeyNote(u); why != "" {
				initialddl.Index{Name: u.Name}.WarnSkipped(r.Source, why)
				continue
			}
			k := initialddl.Index{Name: u.Name, Desc: u.Desc}
			for _, i := range u.Columns {
				k.Columns = append(k.Columns, t.Columns[i].Name)
			}
			keys = append(keys, k)
		}
		ordinary, err := initialddl.Read(ctx, source, initialddl.SQLServerOrdinary, t.ObjectID)
		if err != nil {
			return err
		}
		keys = append(keys, ordinary...)
		var attrs initialddl.Attributes
		if allowCreate && !t.View {
			initialddl.ReportCatalogOmissions(ctx, source, r.Source, initialddl.MSSQLOmissions, t.ObjectID)
			attrs, err = initialddl.ReadSQLServerAttributes(ctx, source, t.ObjectID)
			if err != nil {
				return err
			}
		}
		attrs.Source = r.Source
		attrs.SelectKey(key, r.Key)
		if !ts.mysql() {
			tbl, err := targetIRTable(ts.(sqlTarget).dialect.FoldName, rule, r, "SQL Server", mssqlColumns(t), key)
			if err != nil {
				return err
			}
			create = append(create, missing{rule: rule, table: &tbl, indexes: keys, attrs: attrs})
			return nil
		}

		if attrs.Columns != nil {
			applyMySQLAttributes(targetEnv, &attrs, keys, rule.IncludesDDLColumn)
		}
		ddl, err := createTableSQLWithIndexes(rule, r, "SQL Server", mssqlColumns(t), key, keys, attrs)
		if err != nil {
			return err
		}
		create = append(create, missing{rule: rule, ddl: ddl, attrs: attrs})
		return nil
	}); err != nil {
		return err
	}
	return walkInitialStructures(ctx, mapping.Tables, "prepare", func(i int, _ externalsource.TableRule) error {
		m := create[i]
		if m.table != nil {
			return prepareInitialPortable(ctx, ts, target, m.rule, "SQL Server", *m.table, m.indexes, m.attrs, allowCreate)
		}
		opts := mysqlInitialOptions{mssqlToTiDB: targetEnv.defaultSupport() == initialddl.TiDBDefaults}
		return prepareInitialMySQL(ctx, ts, target, m.rule, m.ddl, allowCreate, m.attrs, opts)
	})
}

// warnStructure names, once per table, how the target tables differ from
// the structure of their SQL Server tables: the primary keys and unique
// indexes they lack, and the computed columns, which are not replicated.
func warnStructure(ctx context.Context, ts targetSQL, target *sql.DB, objects []*mssqlcdc.Table,
	uniques map[*mssqlcdc.Table][]mssqlcdc.UniqueIndex, mapping *externalsource.MappingConfig,
	router *externalsource.Router, schemas externalsource.TableSource,
) error {
	for i, r := range mapping.Tables {
		object := objects[i]
		if object == nil || object.View {
			continue
		}
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		if exists, err := targetExists(ctx, ts, target, rule); err != nil || !exists {
			return err
		}
		table, err := schemas.Get(ctx, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return err
		}
		notes := object.StructureNotes(uniques[object], func(c string) (string, bool) {
			name, ignored := rule.TargetColumn(c)
			return name, !ignored
		}, externalsource.TargetUniqueKeys(table))
		for _, note := range notes {
			initialddl.Warn(r.Source, note)
		}
	}
	return nil
}

// markExactTimes sets the ExactTimes of the mapped tables: their times of
// scale 7 and datetimeoffset columns whose target columns hold text, as
// column_types can make them, keep their source text whole there, with the
// 100ns digit and the UTC offset. tables are those of the mapping rules.
func markExactTimes(ctx context.Context, ts targetSQL, target *sql.DB, tables []*mssqlcdc.Table,
	mapping *externalsource.MappingConfig, router *externalsource.Router, schemas externalsource.TableSource,
) error {
	for i, r := range mapping.Tables {
		t := tables[i]
		var times []string
		for _, c := range t.Columns {
			if !c.Computed && (c.CutsTime() || c.DataType == "datetimeoffset") {
				times = append(times, c.Name)
			}
		}
		if len(times) == 0 {
			continue
		}
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		if exists, err := targetExists(ctx, ts, target, rule); err != nil || !exists {
			if err != nil {
				return err
			}
			continue
		}
		table, err := schemas.Get(ctx, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return err
		}
		var exact []string
		for _, name := range times {
			dst, ignored := rule.TargetColumn(name)
			if ignored {
				continue
			}
			if off, ok := table.ColumnOffset(dst); ok && externalsource.TextColumn(table.Info.GetColumns()[off]) {
				if t.ExactTimes == nil {
					t.ExactTimes = make(map[string]bool)
				}
				t.ExactTimes[strings.ToLower(name)] = true
				exact = append(exact, name)
			}
		}
		if len(exact) > 0 {
			log.Info("mssql applier writes times whole into text target columns, with their 100ns digit and UTC offset",
				zap.Stringer("table", t), zap.Strings("columns", exact))
		}
	}
	return nil
}

// mssqlCutObjects describes the mapped tables or Views for refuseCutKeys:
// times of scale 7 lose their 100ns digit. objects are nil where one is
// missing.
func mssqlCutObjects(objects []*mssqlcdc.Table) []*cutObject {
	out := make([]*cutObject, len(objects))
	for i, t := range objects {
		if t == nil {
			continue
		}
		o := &cutObject{}
		for _, k := range t.Key {
			o.key = append(o.key, t.Columns[k].Name)
		}
		for _, c := range t.Columns {
			if !c.Computed && c.CutsTime() {
				o.cuts = append(o.cuts, cutColumn{name: c.Name, typ: mssqlcdc.TypeText(c)})
			}
		}
		out[i] = o
	}
	return out
}

// warnCutTimes names the time columns of captured tables whose values have a
// 100ns digit, which TiDB does not keep: the applier writes them cut to
// microseconds.
func warnCutTimes(tables []*mssqlcdc.Table) {
	var cut []string
	for _, t := range tables {
		for _, c := range t.Columns {
			if !c.Computed && c.CutsTime() && !t.ExactTimes[strings.ToLower(c.Name)] {
				cut = append(cut, t.String()+"."+c.Name+" "+mssqlcdc.TypeText(c))
			}
		}
	}
	if len(cut) > 0 {
		log.Warn("mssql applier writes times of scale 7 cut to microseconds, as TiDB keeps no 100ns digit",
			zap.Int("columns", len(cut)), zap.Strings("examples", cut[:min(len(cut), 10)]))
	}
}

// mssqlColumns describes the replicated columns of a SQL Server table for
// createTableSQL.
func mssqlColumns(t *mssqlcdc.Table) []sourceColumn {
	src := make([]sourceColumn, 0, len(t.Columns))
	for _, c := range t.Columns {
		if c.Computed {
			continue
		}
		col := sourceColumn{
			Name: c.Name, Type: mssqlcdc.TypeText(c), Nullable: c.Nullable,
			tidb: func(key bool) (string, bool) { return mssqlcdc.TiDBType(c, key) },
			ir:   func() (ir.Type, bool) { return mssqlcdc.IRType(c) },
		}
		if _, unlimited := mssqlcdc.KeyType(c, 0); unlimited {
			col.keyType = func(n int) string {
				typ, _ := mssqlcdc.KeyType(c, n)
				return typ
			}
		}
		src = append(src, col)
	}
	return src
}
