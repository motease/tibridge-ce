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
	"net"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"github.com/pingcap/ticdc/pkg/ir"
	"go.uber.org/zap"
)

// PostgresOptions configure the PostgreSQL source.
type PostgresOptions struct {
	OrderedCommit          bool
	ConsistentSnapshot     bool
	SnapshotStartTimeout   time.Duration
	SnapshotWorkers        int
	SnapshotSlices         int
	TableRepairTimeout     time.Duration
	TableRepairLockTimeout time.Duration
	TableRepairMaxBytes    int64
	ViewKeyLocator         bool
	Address                string
	Database               string
	User                   string
	PasswordFile           string
	SSLMode                string
	Slot                   string
	StartLSN               string
	Publication            string
	StatusInterval         time.Duration
	ReceiveTimeout         time.Duration
}

func (o *PostgresOptions) registerFlags(fs *flag.FlagSet) {
	fs.BoolVar(&o.OrderedCommit, "pg-ordered-commit", false, "experimental single-table TiDB: parallel execution with WAL-ordered commits; requires both txn split limits set to zero")
	fs.DurationVar(&o.SnapshotStartTimeout, "pg-snapshot-start-timeout", 5*time.Minute, "per source preparation and snapshot establishment budget in consistent mode; excludes copying and recovery (0 disables, maximum 24h)")
	fs.DurationVar(&o.TableRepairTimeout, "pg-table-repair-timeout", 12*time.Hour, "total ordinary table snapshot reconciliation budget after snapshot export (0 disables, maximum 24h); exhaustion rolls back repair and requires intervention")
	fs.DurationVar(&o.TableRepairLockTimeout, "pg-table-repair-lock-timeout", 30*time.Second, "per-lock wait limit during ordinary table snapshot reconciliation (0 disables, maximum 1h)")
	fs.Int64Var(&o.TableRepairMaxBytes, "pg-table-repair-max-bytes", 4<<30, "ordinary table recovery temporary relation bytes including indexes and TOAST, checked after each batch (0 disables); excludes target WAL and query spill files")
	fs.BoolVar(&o.ViewKeyLocator, "pg-view-key-locator", true, "cost-selected primary key or proven public range probes for eligible whole PostgreSQL views; bounded failures fall back to whole reads")
	fs.BoolVar(&o.ConsistentSnapshot, "pg-consistent-snapshot", false, "copy all initial objects at one exported snapshot while capturing WAL; interrupted copies require supported reconciliation or target and checkpoint reset")
	fs.IntVar(&o.SnapshotWorkers, "pg-snapshot-workers", 1, "parallel initial table/view readers (1-8); above 1 requires --pg-consistent-snapshot")
	fs.IntVar(&o.SnapshotSlices, "pg-snapshot-slices", 1, "maximum initial ranges per object (1-128); above 1 requires multiple snapshot workers; heap ranges need PostgreSQL 14+, proven view ranges need at least 3; unsupported or costly objects read whole")
	fs.StringVar(&o.Address, "pg-address", "", "PostgreSQL host:port")
	fs.StringVar(&o.Database, "pg-database", "", "database of the tables")
	fs.StringVar(&o.User, "pg-user", "", "user with REPLICATION and SELECT on the tables")
	fs.StringVar(&o.PasswordFile, "pg-password-file", "", "file containing the password of the user")
	fs.StringVar(&o.SSLMode, "pg-sslmode", "prefer", "disable, allow, prefer, require, verify-ca or verify-full")
	fs.StringVar(&o.Slot, "pg-slot", "",
		"logical replication slot dedicated to this applier, created when a capture starts; ticdc_ and the applier name by default. "+
			"Drop it when the applier is removed, or it keeps WAL")
	fs.StringVar(&o.Publication, "pg-publication", "",
		"publication FOR TABLE of the mapped tables, which a new capture creates or completes; the slot name by default")
	fs.StringVar(&o.StartLSN, "pg-start-lsn", "",
		"with --snapshot=none and an existing dedicated --pg-slot: begin after this WAL LSN (X/Y), without recreating the slot")
	fs.DurationVar(&o.StatusInterval, "pg-status-interval", 10*time.Second,
		"how often the applied position is confirmed to the server, which then drops older WAL")
	fs.DurationVar(&o.ReceiveTimeout, "pg-receive-timeout", 5*time.Minute,
		"restart the pipeline when the replication connection stays silent this long")
}

func (o *PostgresOptions) complete(applierName string) error {
	invalid := func(msg string) error { return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(msg) }
	if o.SnapshotStartTimeout < 0 || o.SnapshotStartTimeout > 24*time.Hour {
		return invalid("--pg-snapshot-start-timeout must be between 0 and 24h")
	}
	if o.TableRepairTimeout < 0 || o.TableRepairTimeout > 24*time.Hour {
		return invalid("--pg-table-repair-timeout must be between 0 and 24h")
	}
	if o.TableRepairLockTimeout < 0 || o.TableRepairLockTimeout > time.Hour {
		return invalid("--pg-table-repair-lock-timeout must be between 0 and 1h")
	}
	if o.TableRepairMaxBytes < 0 {
		return invalid("--pg-table-repair-max-bytes must not be negative")
	}
	if o.SnapshotWorkers < 1 || o.SnapshotWorkers > 8 {
		return invalid("--pg-snapshot-workers must be between 1 and 8")
	}
	if o.SnapshotWorkers > 1 && !o.ConsistentSnapshot {
		return invalid("--pg-snapshot-workers above 1 requires --pg-consistent-snapshot")
	}
	if o.SnapshotSlices < 1 || o.SnapshotSlices > 128 {
		return invalid("--pg-snapshot-slices must be between 1 and 128")
	}
	if o.SnapshotSlices > 1 && o.SnapshotWorkers < 2 {
		return invalid("--pg-snapshot-slices above 1 requires --pg-snapshot-workers above 1")
	}
	switch {
	case o.Address == "":
		return invalid("--pg-address is required")
	case o.Database == "":
		return invalid("--pg-database is required")
	case o.User == "":
		return invalid("--pg-user is required")
	case o.PasswordFile == "":
		return invalid("--pg-password-file is required")
	}
	if _, _, err := net.SplitHostPort(o.Address); err != nil {
		return invalid("--pg-address must be host:port")
	}
	if o.StartLSN != "" {
		if o.Slot == "" || o.ConsistentSnapshot {
			return invalid("--pg-start-lsn needs an explicit dedicated --pg-slot without --pg-consistent-snapshot")
		}
		if _, err := postgreslogical.ParseStartLSN(o.StartLSN); err != nil {
			return err
		}
	}
	if o.Slot == "" {
		o.Slot = defaultSlotName(applierName)
	}
	if o.Publication == "" {
		o.Publication = o.Slot
	}
	if !postgreslogical.ValidName(o.Slot) || !postgreslogical.ValidName(o.Publication) {
		return invalid("--pg-slot and --pg-publication take lower case letters, digits and underscores")
	}
	return nil
}

// defaultSlotName derives a slot name from the applier name: PostgreSQL
// takes only lower case letters, digits and underscores.
func defaultSlotName(applier string) string {
	var b strings.Builder
	b.WriteString("ticdc_")
	for _, r := range strings.ToLower(applier) {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	name := b.String()
	if len(name) > 63 {
		name = name[:63]
	}
	return name
}

// connConfig configures the connections to the database: their session
// time zone is the one the target writes in.
func (o *PostgresOptions) connConfig(applier, timeZone string) (*pgconn.Config, error) {
	secret, err := os.ReadFile(o.PasswordFile)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read --pg-password-file")
	}
	cfg, err := postgreslogical.ConnConfig(o.Address, o.Database, o.User, strings.TrimRight(string(secret), "\r\n"),
		o.SSLMode, "ticdc-"+applier, timeZone)
	if err != nil {
		return nil, err
	}
	// WAL and SQL reads must have complete visibility. Keep this PostgreSQL
	// capture requirement out of ConnConfig, also used by older Greenplum.
	cfg.RuntimeParams["row_security"] = "off"
	return cfg, nil
}

// postgresConnConfig configures the connections to the PostgreSQL database:
// their session time zone is the time zone of the sink, UTC by default.
func postgresConnConfig(o *Options) (*pgconn.Config, error) {
	timeZone, err := sinkTimeZone(o.SinkURI)
	if err != nil {
		return nil, err
	}
	if timeZone == "" {
		timeZone = "UTC"
	}
	return o.Postgres.connConfig(o.ApplierName, timeZone)
}

// preparePostgres checks the prerequisites and the publication of the
// captured tables, and prepares a new capture (found is false): it empties
// the targets for the snapshot, creates the slot, and persists the
// checkpoint that starts from it before anything is written.
func preparePostgres(ctx context.Context, o *Options, db *sql.DB, mapping *externalsource.MappingConfig,
	store externalsource.TargetCheckpointStore, connCfg *pgconn.Config, capture *Capture, found bool,
) (result postgreslogical.Config, resultErr error) {
	parent := ctx
	if o.Postgres.ConsistentSnapshot && o.Postgres.SnapshotStartTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, o.Postgres.SnapshotStartTimeout)
		defer cancel()
		defer func() {
			if resultErr != nil && parent.Err() == nil && ctx.Err() == context.DeadlineExceeded {
				resultErr = externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
					"[manual_recovery_required] PostgreSQL source preparation exceeded --pg-snapshot-start-timeout; inspect source blockers and restart"))
			}
		}()
	}
	if mapping.AutoMap {
		return postgreslogical.Config{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the PostgreSQL source needs explicit table rules; auto_map is not supported")
	}
	var initialLSN pglogrepl.LSN
	if !found && o.Postgres.StartLSN != "" {
		lsn, err := postgreslogical.ExistingSlotStart(ctx, connCfg, o.Postgres.Slot, o.Postgres.StartLSN)
		if err != nil {
			return postgreslogical.Config{}, err
		}
		initialLSN = lsn
	}
	setup := postgreslogical.Setup
	if o.BaseTablesOnly {
		setup = postgreslogical.SetupBaseTables
	}
	tables, err := setup(ctx, connCfg, o.Postgres.Publication, capture.Tables, !found)
	if err != nil {
		return postgreslogical.Config{}, err
	}
	files, err := postgreslogical.TableFiles(ctx, connCfg, tables)
	if err != nil {
		return postgreslogical.Config{}, err
	}
	if files != nil {
		if err := checkTableFiles(ctx, o, db, tables, files, !found); err != nil {
			return postgreslogical.Config{}, err
		}
	}
	snapshot, views, err := resolveCaptureObjects(ctx, connCfg, o.Postgres.Database, capture)
	if err != nil {
		return postgreslogical.Config{}, err
	}
	// The large objects of the rows the snapshot copies: of the tables, or
	// of the Views a View applier reads, which reads them itself afterwards.
	objects := tables
	if len(snapshot) > 0 {
		objects = snapshot
	}
	lobs, err := postgresLargeObjects(ctx, connCfg, o.Postgres.Database, objects, mapping)
	if err != nil {
		return postgreslogical.Config{}, err
	}
	if !found {
		if o.SnapshotMode != SnapshotNone {
			if err := emptySnapshotTargets(ctx, o.SnapshotMode, o.target(), db, mapping, "postgres applier"); err != nil {
				return postgreslogical.Config{}, err
			}
		}
		// An explicit start is a handoff from an existing slot. PrepareSlot
		// deliberately replaces an old slot and would discard retained WAL.
		lsn := initialLSN
		if o.Postgres.StartLSN == "" {
			lsn, err = postgreslogical.PrepareSlot(ctx, connCfg, o.Postgres.Slot)
			if err != nil {
				return postgreslogical.Config{}, err
			}
		}
		ckpt := externalsource.Checkpoint{Position: postgreslogical.SnapshotPosition(lsn)}
		if o.SnapshotMode == SnapshotNone {
			ckpt = externalsource.Checkpoint{Position: postgreslogical.StreamPosition(lsn), CommitSeq: uint64(lsn)}
		}
		if err := store.Save(ctx, ckpt); err != nil {
			return postgreslogical.Config{}, err
		}
		log.Info("postgres applier prepared a new capture", zap.Stringer("position", ckpt.Position))
	}
	pg := postgreslogical.Config{
		ConsistentSnapshot:         o.Postgres.ConsistentSnapshot,
		SnapshotStartTimeout:       o.Postgres.SnapshotStartTimeout,
		ResumeSnapshot:             capture.ResumePostgresSnapshot,
		SnapshotWorkers:            o.Postgres.SnapshotWorkers,
		SnapshotSlices:             o.Postgres.SnapshotSlices,
		PlanViewSnapshot:           capture.PlanPostgresViewSnapshot,
		PrepareViewSnapshotQueries: capture.PreparePostgresViewSnapshotQueries,
		Conn:                       connCfg,
		Database:                   o.Postgres.Database,
		Slot:                       o.Postgres.Slot,
		Publication:                o.Postgres.Publication,
		Tables:                     tables,
		Snapshot:                   snapshot,
		Views:                      views,
		Files:                      files,
		StatusInterval:             o.Postgres.StatusInterval,
		ReceiveTimeout:             o.Postgres.ReceiveTimeout,
		Progress:                   o.ProgressInterval,
		SnapshotPacer:              o.snapshotPacer(),
		LargeObjects:               lobs,
		LOBMaxBytes:                o.LOBMaxBytes,
		LOBTxnMaxBytes:             o.LOBTxnMaxBytes,
	}
	router, err := externalsource.NewRouter(mapping)
	if err != nil {
		return postgreslogical.Config{}, err
	}
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = postgreslogical.SourceName(o.Postgres.Database, t)
	}
	if pg.RowKeyTables, err = rowKeyTables(ctx, o, db, router, names); err != nil {
		return postgreslogical.Config{}, err
	}
	if len(pg.RowKeyTables) > 0 {
		// their copies are read in snapshots exported at the gates the
		// stream skips to
		pg.Gates = newTargetRowKeyGates(db, o.target(), o.CheckpointSchema, o.ApplierName)
	}
	if pg.ResumeSnapshot == nil && capture.Wrap == nil && len(snapshot) == 0 && len(views) == 0 && len(pg.RowKeyTables) == 0 {
		pg.ResumeSnapshot = postgresTableSnapshotRecovery(o, db, router, pg)
	}
	return pg, nil
}

// checkTableFiles records the files of the tables (TableFiles) next to the
// checkpoint of a new capture, before its slot, and otherwise checks them
// against the record: PostgreSQL 10 does not publish TRUNCATE, and a table
// truncated while the applier was stopped keeps its old rows in the target.
func checkTableFiles(ctx context.Context, o *Options, db *sql.DB, tables []postgreslogical.Table,
	files map[uint32]uint32, newCapture bool,
) error {
	ts := o.target()
	table := ts.quote(o.CheckpointSchema, "external_source_table_files")
	wrap := func(err error) error { return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "table files") }
	if _, err := db.ExecContext(ctx, ts.createTableIfMissing(table, ` (
  applier_name VARCHAR(128) NOT NULL,
  table_oid `+ts.uint64Type()+` NOT NULL,
  table_name VARCHAR(255) NOT NULL,
  relfilenode `+ts.uint64Type()+` NOT NULL,
  PRIMARY KEY (applier_name, table_oid))`)); err != nil {
		return wrap(err)
	}
	if newCapture {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return wrap(err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, ts.rebind("DELETE FROM "+table+" WHERE applier_name = ?"), o.ApplierName); err != nil {
			return wrap(err)
		}
		for _, t := range tables {
			if _, err := tx.ExecContext(ctx, ts.rebind("INSERT INTO "+table+" VALUES (?, ?, ?, ?)"),
				o.ApplierName, t.OID, t.String(), files[t.OID]); err != nil {
				return wrap(err)
			}
		}
		return wrap(tx.Commit())
	}
	rows, err := db.QueryContext(ctx, ts.rebind("SELECT table_oid, relfilenode FROM "+table+" WHERE applier_name = ?"), o.ApplierName)
	if err != nil {
		return wrap(err)
	}
	defer rows.Close()
	recorded := make(map[uint32]uint32)
	for rows.Next() {
		var oid, file uint32
		if err := rows.Scan(&oid, &file); err != nil {
			return wrap(err)
		}
		recorded[oid] = file
	}
	if err := rows.Err(); err != nil {
		return wrap(err)
	}
	return postgreslogical.CheckFiles(tables, recorded, files)
}

// oidType is the OID of the type oid, of the columns that refer to large
// objects.
const oidType = 26

// MarkLargeObjects marks the columns of a table or View that refer to large
// objects: columns of the type lo, and the oid columns its rule names in
// large_objects. They cannot be key columns.
func MarkLargeObjects(source string, cols []postgreslogical.Column, key []string, rule *externalsource.ResolvedRule) error {
	invalid := func(format string, args ...any) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(format, args...))
	}
	named := 0
	for i := range cols {
		c := &cols[i]
		if rule.LargeObject(c.Name) {
			if c.OID != oidType {
				return invalid("large_objects of %s names column %s of type %s; large objects are referred to by oid columns",
					source, c.Name, c.Type)
			}
			c.LargeObject = true
			named++
		}
		if c.LargeObject && slices.Contains(key, c.Name) {
			return invalid("column %s of %s refers to large objects and cannot be a key column", c.Name, source)
		}
	}
	if named != rule.LargeObjectCount() {
		return invalid("large_objects of %s names a column that the table does not have", source)
	}
	return nil
}

// postgresLargeObjects returns the columns of tables or Views that refer to
// large objects, by the source names of their rows.
func postgresLargeObjects(ctx context.Context, connCfg *pgconn.Config, database string, tables []postgreslogical.Table,
	mapping *externalsource.MappingConfig,
) (_ map[string]map[string]bool, err error) {
	defer func() { err = postgreslogical.ClassifyError(err) }()
	router, err := externalsource.NewRouter(mapping)
	if err != nil {
		return nil, err
	}
	conn, err := pgconn.ConnectConfig(ctx, connCfg)
	if err != nil {
		return nil, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	lobs := make(map[string]map[string]bool)
	for _, t := range tables {
		source := postgreslogical.SourceName(database, t)
		rule, ok, err := router.Resolve(source)
		if err != nil || !ok {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", source))
		}
		cols, key, err := postgreslogical.Describe(ctx, conn, t)
		if err != nil {
			return nil, err
		}
		if err := MarkLargeObjects(source, cols, key, rule); err != nil {
			return nil, err
		}
		for _, c := range cols {
			if c.LargeObject {
				if lobs[source] == nil {
					lobs[source] = make(map[string]bool)
				}
				lobs[source][c.Name] = true
			}
		}
	}
	return lobs, nil
}

// resolveCaptureObjects resolves the relations the snapshot of a capture
// copies and the Views whose definitions it keeps.
func resolveCaptureObjects(ctx context.Context, connCfg *pgconn.Config, database string, capture *Capture,
) (snapshot []postgreslogical.Table, views []postgreslogical.View, err error) {
	if len(capture.Snapshot) == 0 && len(capture.ViewDefinitions) == 0 {
		return nil, nil, nil
	}
	defer func() { err = postgreslogical.ClassifyError(err) }()
	conn, err := pgconn.ConnectConfig(ctx, connCfg)
	if err != nil {
		return nil, nil, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	for _, o := range capture.Snapshot {
		t, _, err := postgreslogical.ResolveRelation(ctx, conn, database, o.Name)
		if err != nil {
			return nil, nil, err
		}
		snapshot = append(snapshot, t)
	}
	names := make([]string, 0, len(capture.ViewDefinitions))
	for name := range capture.ViewDefinitions {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		t, kind, err := postgreslogical.ResolveRelation(ctx, conn, database, name)
		if err != nil {
			return nil, nil, err
		}
		if kind != "v" {
			return nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("%s is not a View", name))
		}
		if oid, ok := capture.PostgresViewOIDs[name]; ok && t.OID != oid {
			return nil, nil, errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs("View identity changed after compilation: " + name)
		}
		views = append(views, postgreslogical.View{Table: t, Definition: capture.ViewDefinitions[name]})
	}
	return snapshot, views, nil
}

// createPostgresTargetTables creates the missing target tables of the
// mapping rules from the PostgreSQL catalog, of tables and Views; existing
// tables are left as they are.
func createPostgresTargetTables(ctx context.Context, target *sql.DB, connCfg *pgconn.Config, database string,
	mapping *externalsource.MappingConfig, router *externalsource.Router, options *Options, refiner PostgresTargetColumnRefiner,
) (err error) {
	defer func() { err = postgreslogical.ClassifyError(err) }()
	conn, err := pgconn.ConnectConfig(ctx, connCfg)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	var baseRelations []postgreslogical.Table
	if options.BaseTablesOnly {
		// Resolve every source before creating any target, including sources
		// with an existing target and mappings containing a mix of types.
		baseRelations = make([]postgreslogical.Table, len(mapping.Tables))
		if err := walkInitialStructures(ctx, mapping.Tables, "inspect", func(i int, rule externalsource.TableRule) error {
			var err error
			baseRelations[i], err = postgreslogical.ResolveBaseRelation(ctx, conn, database, rule.Source)
			return err
		}); err != nil {
			return err
		}
	}
	var plan initialDDLPlan
	return plan.run(ctx, mapping.Tables, options.CheckDefaultsOnly, func(i int, r externalsource.TableRule) error {
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		var relation postgreslogical.Table
		kind := "r"
		if options.BaseTablesOnly {
			relation = baseRelations[i]
		} else {
			relation, kind, err = postgreslogical.ResolveRelation(ctx, conn, database, r.Source)
			if err != nil {
				return err
			}
		}
		cols, key, err := postgreslogical.Describe(ctx, conn, relation)
		if err != nil {
			return err
		}
		if refiner != nil {
			cols, err = refiner.RefinePostgresTargetColumns(ctx, options, connCfg, database, r.Source, r.Key, cols)
			if err != nil {
				return err
			}
		}
		if err := MarkLargeObjects(r.Source, cols, key, rule); err != nil {
			return err
		}
		ts := options.target()
		family := options.targetName()
		// The standalone table snapshot reads the same PostgreSQL catalog as
		// logical replication. Both must prepare and recognize the same indexes.
		pgSnapshot := options.Source == SourceWatermark && options.BaseTablesOnly && options.Watermark.Type == "postgres"
		pgTable := (options.Source == SourcePostgres || pgSnapshot) && (kind == "r" || kind == "p")
		mapPartial := pgTable && (ts.mysql() || family == "SQL Server" || family == "Oracle")
		indexes, err := postgreslogical.SecondaryIndexes(ctx, conn, relation, mapPartial)
		if err != nil {
			return err
		}
		allowCreate := options.CreateTargetTables || !options.BaseTablesOnly
		var attrs initialddl.Attributes
		if allowCreate && pgTable {
			initialddl.BeginReport(r.Source)
			postgreslogical.WarnOmittedDDL(ctx, conn, relation, r.Source, mapPartial)
			attrs, err = postgreslogical.InitialAttributes(ctx, conn, relation, rule.IncludesDDLColumn)
			if err != nil {
				return err
			}
		}
		for name, col := range attrs.Columns {
			g := col.Generator
			if g == nil || !g.SequenceDefault {
				continue
			}
			if g.Shared {
				initialddl.Warn(r.Source, fmt.Sprintf("列 %s 的共享序列 %s 在目标按表独立发号", name, g.Source))
			}
		}
		attrs.Source = r.Source
		attrs.AllowDefaultLoss = options.AllowDefaultLoss
		attrs.SelectKey(key, r.Key)
		hasPartial := slices.ContainsFunc(indexes, func(i initialddl.Index) bool { return i.Predicate != "" })
		if ts.mysql() && (attrs.Columns != nil || hasPartial) {
			if err := prepareMySQLAttributes(ctx, target, &attrs, indexes, rule.IncludesDDLColumn); err != nil {
				return err
			}
		}
		var partial pgPartialPlan
		if hasPartial {
			rowKey := key
			if len(r.Key) > 0 {
				rowKey = r.Key
			}
			indexes, partial, err = planPGPartialIndexes(ts, rule, cols, rowKey, indexes, attrs)
			if err != nil {
				return err
			}
		}
		if !ts.mysql() {
			if err := preparePortableColumns(&plan, ctx, ts, target, rule, r, "PostgreSQL", postgresColumns(cols), key, indexes, attrs, allowCreate, partial); err != nil {
				return err
			}
			return nil
		}
		ddl, err := createTableSQLWithIndexes(rule, r, "PostgreSQL", postgresColumns(cols), key, indexes, attrs)
		if err != nil {
			return err
		}
		return plan.add(func() error {
			return prepareInitialMySQL(ctx, ts, target, rule, ddl, allowCreate, attrs, mysqlInitialOptions{}, partial)
		})
	})
}

// PostgresTargetColumnRefiner lets a PostgreSQL View extension recover
// numeric typmods which PostgreSQL omits from arithmetic View outputs. It is
// called only while creating a new capture's missing target tables.
type PostgresTargetColumnRefiner interface {
	RefinePostgresTargetColumns(context.Context, *Options, *pgconn.Config, string, string, []string,
		[]postgreslogical.Column) ([]postgreslogical.Column, error)
}

// postgresColumns describes PostgreSQL columns for createTableSQL.
func postgresColumns(cols []postgreslogical.Column) []sourceColumn {
	src := make([]sourceColumn, len(cols))
	for i, c := range cols {
		src[i] = sourceColumn{
			Name: c.Name, Type: c.Type, Nullable: c.Nullable,
			tidb: func(key bool) (string, bool) { return postgreslogical.TiDBType(c, key) },
			ir:   func() (ir.Type, bool) { return postgreslogical.IRType(c) },
		}
		if _, ok := postgreslogical.KeyType(c, 0); ok {
			src[i].keyType = func(n int) string {
				typ, _ := postgreslogical.KeyType(c, n)
				return typ
			}
		}
	}
	return src
}
