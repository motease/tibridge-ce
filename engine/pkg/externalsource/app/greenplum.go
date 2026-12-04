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

package app

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/greenplum"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"go.uber.org/zap"
)

const (
	envGreenplumSinkURI   = "GREENPLUM_APPLIER_SINK_URI"
	envGreenplumTargetDSN = "GREENPLUM_APPLIER_TARGET_DSN"
)

// GreenplumOptions configure the Greenplum source.
type GreenplumOptions struct {
	Address      string
	Database     string
	User         string
	PasswordFile string
	SSLMode      string
	// CDCMode is wal or query (greenplum.Mode).
	CDCMode string
	Slot    string
	// SegmentAddresses overrides the addresses of segments, as
	// content=host:port separated by commas.
	SegmentAddresses string
	// PollColumns names the incremental column of every table of the query
	// mode, as SCHEMA.TABLE=COLUMN separated by commas.
	PollColumns  string
	PollInterval time.Duration
	PollLookback time.Duration
	// DeleteScanInterval and DeleteScanRows configure the scan for deleted
	// rows of the query mode.
	DeleteScanInterval time.Duration
	DeleteScanRows     int
	// ViewRefreshInterval is how often the query mode refreshes the Views
	// without an incremental column as a whole.
	ViewRefreshInterval time.Duration
	StatusInterval      time.Duration
	ReceiveTimeout      time.Duration
	SnapshotWorkers     int
	SnapshotChunkRows   int
	// SnapshotFromSegments reads the snapshot on the primary segments.
	SnapshotFromSegments bool

	segmentAddresses map[int]string
	pollColumns      map[string]string
}

func (o *GreenplumOptions) registerFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.Address, "gp-address", "", "Greenplum coordinator (master) host:port")
	fs.StringVar(&o.Database, "gp-database", "", "database of the tables")
	fs.StringVar(&o.User, "gp-user", "",
		"user with SELECT on the tables, and for --gp-cdc-mode=wal REPLICATION and utility mode connections to the segments")
	fs.StringVar(&o.PasswordFile, "gp-password-file", "", "file containing the password of the user")
	fs.StringVar(&o.SSLMode, "gp-sslmode", "prefer", "disable, allow, prefer, require, verify-ca or verify-full")
	fs.StringVar(&o.CDCMode, "gp-cdc-mode", string(greenplum.ModeQuery),
		"how changes are captured after the snapshot: query reads the rows whose incremental column (--gp-poll-columns) grew, "+
			"needs only SELECT and works on every Greenplum 6, but captures no deletes; wal decodes the WAL of every primary "+
			"segment through a logical replication slot and needs wal_level=logical and test_decoding on the segments, heap tables, "+
			"and tables distributed by their key or DISTRIBUTED REPLICATED. The decoder of Greenplum 6 stops for good at the "+
			"nextRelfilenode record that a segment writes at its first CREATE TABLE, TRUNCATE or temporary table after it started, "+
			"and after every 8192 relation files; a slot that stops so, or is lost, is replaced, and its segment synchronized again: "+
			"its rows are read again and the target rows Greenplum no longer has deleted")
	fs.StringVar(&o.Slot, "gp-slot", "",
		"wal: logical replication slot of the applier on every primary segment, created when a capture starts; "+
			"ticdc_ and the applier name by default. Drop it on every segment when the applier is removed, or the segments keep WAL")
	fs.StringVar(&o.SegmentAddresses, "gp-segment-addresses", "",
		"wal and --gp-snapshot-from-segments: addresses of primary segments by content, such as 0=10.0.0.5:6000,1=10.0.0.5:6001, "+
			"where the address the cluster knows (gp_segment_configuration) is not reachable from the applier")
	fs.StringVar(&o.PollColumns, "gp-poll-columns", "",
		"query: the incremental column of every mapped table, such as public.orders=updated_at,public.items=id; a column "+
			"that every insert and update sets to a larger value, best a timestamp set to now() or clock_timestamp(), with an index. "+
			"A mapped View may have one too, such as GREATEST of the update times of the tables it joins; one without is "+
			"refreshed as a whole (--gp-view-refresh-interval)")
	fs.DurationVar(&o.PollInterval, "gp-poll-interval", 5*time.Second, "query: how often the tables are polled")
	fs.DurationVar(&o.PollLookback, "gp-poll-lookback", time.Minute,
		"query: how far back of its watermark a time column is read again, which must be longer than the transactions that "+
			"write the tables: now() is the start of a transaction, which commits later")
	fs.DurationVar(&o.DeleteScanInterval, "gp-delete-scan-interval", 0,
		"query: how often to start a scan for deleted rows, which the polls do not see: the keys of the target rows are read "+
			"in pages, and the rows whose keys the Greenplum table no longer has are deleted from the target; 0 disables it")
	fs.IntVar(&o.DeleteScanRows, "gp-delete-scan-rows", 10000,
		"query: the most target keys the delete scan checks between two polls, which bounds how long it holds the polls back")
	fs.DurationVar(&o.ViewRefreshInterval, "gp-view-refresh-interval", time.Minute,
		"query: how often a View of the mapping without an incremental column in --gp-poll-columns, such as one of aggregates, "+
			"is read whole, in one statement, and the rows that differ from its last refresh written: new and changed rows, "+
			"and the deletes of the keys it no longer returns; it holds at most --view-whole-max-rows rows")
	fs.DurationVar(&o.StatusInterval, "gp-status-interval", 10*time.Second,
		"wal: how often the applied position is confirmed to the slots, which then drop older WAL")
	fs.DurationVar(&o.ReceiveTimeout, "gp-receive-timeout", 5*time.Minute,
		"wal: restart the pipeline when a segment stays silent this long")
	fs.IntVar(&o.SnapshotWorkers, "gp-snapshot-workers", 1,
		"splits the snapshot copies at a time, each in a session of its own: a table, or with --gp-snapshot-from-segments "+
			"the rows of a table on one segment")
	fs.IntVar(&o.SnapshotChunkRows, "gp-snapshot-chunk-rows", 1000,
		"rows the snapshot reads and applies at once; a table with an index that starts with its key is read in chunks by "+
			"that key, whose progress a restarted snapshot resumes from, other tables whole through a cursor. "+
			"query: a poll reads pages of as many rows")
	fs.BoolVar(&o.SnapshotFromSegments, "gp-snapshot-from-segments", false,
		"read the snapshot of the tables that are not DISTRIBUTED REPLICATED on every primary segment directly, in utility mode, "+
			"a split for every segment, instead of through the coordinator; the applier must reach the segments "+
			"(--gp-segment-addresses), which must accept its utility mode connections. Views are read through the coordinator")
}

func (o *GreenplumOptions) complete(applierName string) error {
	invalid := func(msg string) error { return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(msg) }
	switch {
	case o.Address == "":
		return invalid("--gp-address is required")
	case o.Database == "":
		return invalid("--gp-database is required")
	case o.User == "":
		return invalid("--gp-user is required")
	case o.PasswordFile == "":
		return invalid("--gp-password-file is required")
	case o.SnapshotWorkers < 1:
		return invalid("--gp-snapshot-workers must be at least 1")
	case o.SnapshotChunkRows < 1:
		return invalid("--gp-snapshot-chunk-rows must be at least 1")
	case o.PollLookback < 0:
		return invalid("--gp-poll-lookback must not be negative")
	case o.DeleteScanInterval < 0 || o.DeleteScanRows < 1:
		return invalid("--gp-delete-scan-interval must not be negative and --gp-delete-scan-rows must be at least 1")
	case o.ViewRefreshInterval <= 0:
		return invalid("--gp-view-refresh-interval must be positive")
	case o.DeleteScanInterval > 0 && greenplum.Mode(o.CDCMode) != greenplum.ModeQuery:
		return invalid("--gp-delete-scan-interval needs --gp-cdc-mode=query; the wal mode captures deletes")
	}
	if _, _, err := net.SplitHostPort(o.Address); err != nil {
		return invalid("--gp-address must be host:port")
	}
	switch greenplum.Mode(o.CDCMode) {
	case greenplum.ModeWAL:
		if o.Slot == "" {
			o.Slot = defaultSlotName(applierName)
		}
		if !postgreslogical.ValidName(o.Slot) {
			return invalid("--gp-slot takes lower case letters, digits and underscores")
		}
	case greenplum.ModeQuery:
		if o.PollColumns == "" {
			return invalid("--gp-cdc-mode=query needs --gp-poll-columns")
		}
	default:
		return invalid("--gp-cdc-mode must be wal or query")
	}
	var err error
	if o.segmentAddresses, err = parseSegmentAddresses(o.SegmentAddresses); err != nil {
		return err
	}
	if o.pollColumns, err = parsePollColumns(o.PollColumns); err != nil {
		return err
	}
	return nil
}

// parseSegmentAddresses parses content=host:port,...
func parseSegmentAddresses(s string) (map[int]string, error) {
	addresses := make(map[int]string)
	for _, item := range strings.Split(s, ",") {
		if item = strings.TrimSpace(item); item == "" {
			continue
		}
		content, address, ok := strings.Cut(item, "=")
		n, err := strconv.Atoi(strings.TrimSpace(content))
		if _, _, splitErr := net.SplitHostPort(strings.TrimSpace(address)); !ok || err != nil || n < 0 || splitErr != nil {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("--gp-segment-addresses item %q must be content=host:port", item))
		}
		addresses[n] = strings.TrimSpace(address)
	}
	return addresses, nil
}

// parsePollColumns parses SCHEMA.TABLE=COLUMN,... into columns by upper
// case SCHEMA.TABLE.
func parsePollColumns(s string) (map[string]string, error) {
	columns := make(map[string]string)
	for _, item := range strings.Split(s, ",") {
		if item = strings.TrimSpace(item); item == "" {
			continue
		}
		table, column, ok := strings.Cut(item, "=")
		schema, name, err := postgreslogical.SplitTable(table)
		if !ok || err != nil || strings.TrimSpace(column) == "" {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("--gp-poll-columns item %q must be SCHEMA.TABLE=COLUMN", item))
		}
		columns[strings.ToUpper(schema+"."+name)] = strings.TrimSpace(column)
	}
	return columns, nil
}

// greenplumConnConfig configures the connections to the coordinator: their
// session time zone is the time zone of the sink, UTC by default.
func greenplumConnConfig(o *Options) (*pgconn.Config, error) {
	timeZone, err := sinkTimeZone(o.SinkURI)
	if err != nil {
		return nil, err
	}
	if timeZone == "" {
		timeZone = "UTC"
	}
	secret, err := os.ReadFile(o.Greenplum.PasswordFile)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read --gp-password-file")
	}
	return greenplum.ConnConfig(o.Greenplum.Address, o.Greenplum.Database, o.Greenplum.User,
		strings.TrimRight(string(secret), "\r\n"), o.Greenplum.SSLMode, "ticdc-"+o.ApplierName, timeZone)
}

// prepareGreenplum resolves the captured tables and checks that the mode can
// capture them, and prepares a new capture (found is false): it empties the
// targets for the snapshot, creates the slots on the segments or saves the
// watermarks to start from, and persists the checkpoint that starts from
// them before anything is written.
func prepareGreenplum(ctx context.Context, o *Options, db *sql.DB, mapping *externalsource.MappingConfig,
	store externalsource.TargetCheckpointStore, connCfg *pgconn.Config, capture *Capture, found bool,
) (_ greenplum.Config, err error) {
	defer func() { err = postgreslogical.ClassifyError(err) }()
	if mapping.AutoMap {
		return greenplum.Config{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the Greenplum source needs explicit table rules; auto_map is not supported")
	}
	gp := &o.Greenplum
	mode := greenplum.Mode(gp.CDCMode)
	conn, err := pgconn.ConnectConfig(ctx, connCfg)
	if err != nil {
		return greenplum.Config{}, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	version, err := greenplum.ServerVersion(ctx, conn)
	if err != nil {
		return greenplum.Config{}, err
	}
	keys := make(map[string][]string, len(mapping.Tables))
	for _, r := range mapping.Tables {
		keys[strings.ToUpper(r.Source)] = r.Key
	}
	specs := make([]greenplum.TableSpec, 0, len(capture.Tables))
	used := make(map[string]bool)
	for _, source := range capture.Tables {
		spec := greenplum.TableSpec{Source: source, Key: keys[strings.ToUpper(source)]}
		if schema, name, err := postgreslogical.SplitTable(source); err == nil {
			name := strings.ToUpper(schema + "." + name)
			spec.PollColumn, used[name] = gp.pollColumns[name], true
		}
		specs = append(specs, spec)
	}
	for name := range gp.pollColumns {
		if !used[name] {
			return greenplum.Config{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("--gp-poll-columns names %s, which no mapping rule captures", name))
		}
	}
	tables, err := greenplum.Resolve(ctx, conn, version, gp.Database, specs, mode)
	if err != nil {
		return greenplum.Config{}, err
	}
	cfg := greenplum.Config{
		Mode: mode, Conn: connCfg, Version: version, Tables: tables, Slot: gp.Slot,
		StatusInterval: gp.StatusInterval, ReceiveTimeout: gp.ReceiveTimeout,
		PollInterval: gp.PollInterval, PollLookback: gp.PollLookback,
		SnapshotWorkers: gp.SnapshotWorkers, SnapshotBatchRows: gp.SnapshotChunkRows,
		SnapshotFromSegments: gp.SnapshotFromSegments, Progress: o.ProgressInterval,
		DeleteScanInterval: gp.DeleteScanInterval, DeleteScanRows: gp.DeleteScanRows,
		ViewRefreshInterval: gp.ViewRefreshInterval, ViewMaxRows: o.ViewWholeMaxRows,
		SnapshotPacer: o.snapshotPacer(),
	}
	snapshotStore, err := greenplum.NewSnapshotStore(ctx, db, o.CheckpointSchema, o.ApplierName)
	if err != nil {
		return greenplum.Config{}, err
	}
	cfg.SnapshotProgress = snapshotStore
	if mode == greenplum.ModeWAL || gp.SnapshotFromSegments {
		if cfg.Segments, err = greenplum.Segments(ctx, conn, gp.segmentAddresses); err != nil {
			return greenplum.Config{}, err
		}
		cfg.SegmentConns = greenplum.SegmentConfigs(connCfg, version, cfg.Segments)
	}
	// the delete scan, the first refresh of a View and the segments
	// synchronized again read the target keys
	router, err := externalsource.NewRouter(mapping)
	if err != nil {
		return greenplum.Config{}, err
	}
	cfg.TargetKeys = &targetKeys{db: db, router: router}
	var resync *greenplum.ResyncStore
	switch mode {
	case greenplum.ModeWAL:
		for _, s := range cfg.Segments {
			if err := greenplum.CheckSegment(ctx, cfg.SegmentConns[s.Content], s); err != nil {
				return greenplum.Config{}, err
			}
		}
		if err := checkGreenplumFiles(ctx, o, db, tables, !found); err != nil {
			return greenplum.Config{}, err
		}
		if resync, err = greenplum.NewResyncStore(ctx, db, o.CheckpointSchema, o.ApplierName); err != nil {
			return greenplum.Config{}, err
		}
		cfg.Resync = resync
	case greenplum.ModeQuery:
		if cfg.Watermarks, err = greenplum.NewWatermarkStore(ctx, db, o.CheckpointSchema, o.ApplierName); err != nil {
			return greenplum.Config{}, err
		}
	}
	log.Info("greenplum applier resolved the capture", zap.Stringer("version", version), zap.String("mode", gp.CDCMode),
		zap.Int("tables", len(tables)), zap.Int("segments", len(cfg.Segments)))
	if found {
		return cfg, nil
	}
	if o.SnapshotMode != SnapshotNone {
		if err := emptySnapshotTargets(ctx, o.SnapshotMode, o.target(), db, mapping, "greenplum applier"); err != nil {
			return greenplum.Config{}, err
		}
	}
	if err := snapshotStore.Reset(ctx); err != nil {
		return greenplum.Config{}, err
	}
	ckpt := externalsource.Checkpoint{Position: greenplum.SnapshotPosition(mode)}
	if o.SnapshotMode == SnapshotNone {
		ckpt.Position = greenplum.StreamPosition(mode)
	}
	switch mode {
	case greenplum.ModeWAL:
		if err := resync.Reset(ctx); err != nil {
			return greenplum.Config{}, err
		}
		for _, s := range cfg.Segments {
			if _, err := greenplum.PrepareSlot(ctx, cfg.SegmentConns[s.Content], s, gp.Slot); err != nil {
				return greenplum.Config{}, err
			}
		}
	case greenplum.ModeQuery:
		marks := map[string]string{}
		if o.SnapshotMode == SnapshotNone {
			if marks, err = greenplum.CurrentWatermarks(ctx, connCfg, tables); err != nil {
				return greenplum.Config{}, err
			}
		}
		// A snapshot saves its own once it is done.
		if err := cfg.Watermarks.Save(ctx, marks, true); err != nil {
			return greenplum.Config{}, err
		}
	}
	if err := store.Save(ctx, ckpt); err != nil {
		return greenplum.Config{}, err
	}
	log.Info("greenplum applier prepared a new capture", zap.Stringer("position", ckpt.Position))
	return cfg, nil
}

// checkGreenplumFiles records the files of the leaves of the tables next to
// the checkpoint of a new capture, before its slots, and otherwise checks
// them against the record: Greenplum 6 decodes no TRUNCATE, nor the rows a
// dropped or exchanged partition takes along, and a table changed so while
// the applier was stopped keeps its old rows in the target. Leaves added
// since are recorded: their rows are in the WAL.
func checkGreenplumFiles(ctx context.Context, o *Options, db *sql.DB, tables []*greenplum.Table, newCapture bool) error {
	table := common.QuoteSchema(o.CheckpointSchema, "external_source_table_files")
	wrap := func(err error) error { return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "table files") }
	if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+table+` (
  applier_name VARCHAR(128) NOT NULL,
  table_oid BIGINT UNSIGNED NOT NULL,
  table_name VARCHAR(255) NOT NULL,
  relfilenode BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (applier_name, table_oid))`); err != nil {
		return wrap(err)
	}
	type record struct {
		name string
		file uint32
	}
	recorded := make(map[uint32]record)
	if !newCapture {
		rows, err := db.QueryContext(ctx, "SELECT table_oid, table_name, relfilenode FROM "+table+" WHERE applier_name = ?", o.ApplierName)
		if err != nil {
			return wrap(err)
		}
		defer rows.Close()
		for rows.Next() {
			var (
				oid uint32
				r   record
			)
			if err := rows.Scan(&oid, &r.name, &r.file); err != nil {
				return wrap(err)
			}
			recorded[oid] = r
		}
		if err := rows.Err(); err != nil {
			return wrap(err)
		}
	}
	current := make(map[uint32]greenplum.Leaf)
	for _, t := range tables {
		for oid, leaf := range t.Leaves {
			current[oid] = leaf
		}
	}
	for oid, r := range recorded {
		stale := func(what string) error {
			return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(fmt.Sprintf("%s %s since the snapshot: Greenplum does not "+
				"decode it, and the target rows are stale; delete the checkpoint and restart to take a new snapshot", r.name, what))
		}
		leaf, ok := current[oid]
		switch {
		case !ok:
			return stale("was dropped, exchanged or created again")
		case leaf.File != r.file:
			return stale(fmt.Sprintf("was truncated or rewritten (file %d, now %d)", r.file, leaf.File))
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return wrap(err)
	}
	defer func() { _ = tx.Rollback() }()
	if newCapture {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE applier_name = ?", o.ApplierName); err != nil {
			return wrap(err)
		}
	}
	for oid, leaf := range current {
		if _, ok := recorded[oid]; ok {
			continue
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+table+" VALUES (?, ?, ?, ?)",
			o.ApplierName, oid, leaf.Table.String(), leaf.File); err != nil {
			return wrap(err)
		}
	}
	return wrap(tx.Commit())
}

// oidBytea is the type bytea, whose target values are binary.
const oidBytea = 17

// targetKeys reads the keys of target rows for the delete scan of the query
// mode, as the source text of their values.
type targetKeys struct {
	db     *sql.DB
	router *externalsource.Router
}

func (k *targetKeys) Keys(ctx context.Context, t *greenplum.Table, after []string, limit int) ([][]string, error) {
	rule, ok, err := k.router.Resolve(t.Source)
	if err != nil || !ok {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", t.Source))
	}
	binary := make(map[string]bool)
	for _, c := range t.Columns {
		binary[c.Name] = c.OID == oidBytea
	}
	columns := make([]string, len(t.Key))
	selects := make([]string, len(t.Key))
	params := make([]string, len(t.Key))
	for i, name := range t.Key {
		target, _ := rule.TargetColumn(name)
		columns[i] = common.QuoteName(strings.ToLower(target))
		selects[i], params[i] = columns[i], "?"
		if binary[name] {
			selects[i], params[i] = "HEX("+columns[i]+")", "UNHEX(?)"
		}
	}
	stmt := "SELECT " + strings.Join(selects, ", ") + " FROM " + common.QuoteSchema(rule.TargetSchema, rule.TargetTable)
	args := make([]any, len(after))
	if after != nil {
		stmt += " WHERE (" + strings.Join(columns, ", ") + ") > (" + strings.Join(params, ", ") + ")"
		for i, v := range after {
			args[i] = v
		}
	}
	stmt += " ORDER BY " + strings.Join(columns, ", ") + " LIMIT " + strconv.Itoa(limit)
	rows, err := k.db.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	var keys [][]string
	values := make([]sql.RawBytes, len(t.Key))
	dest := make([]any, len(values))
	for i := range values {
		dest[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		key := make([]string, len(values))
		for i, v := range values {
			key[i] = string(v)
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return keys, nil
}
