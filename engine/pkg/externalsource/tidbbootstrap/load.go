// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// Package tidbbootstrap loads a fixed TiDB snapshot into precreated SQL targets.
// TiBridge CE contributions by TenSafe.

package tidbbootstrap

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/dialects"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/oracle"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"go.etcd.io/bbolt"
	"golang.org/x/sync/errgroup"
)

// Config binds the task to one source and one changefeed request. The caller
// supplies a fixed, previously protected TSO and the canonical request hash.
// VerifySourceAndLease checks that SQL and PD point at SourceClusterID and that
// the bootstrap lease remains valid. The caller also cancels the run context
// if lease renewal fails. Target tables must have no other writers, DDL,
// triggers, or foreign-key side effects until native changefeed takes over.
type Config struct {
	IncrementalOnly                       bool // Verify the existing baseline without scanning or writing source rows.
	StateFile                             string
	SourceClusterID                       uint64
	Keyspace                              string
	StartTS                               uint64
	Changefeed, FeedDigest                string
	ChangefeedErrorStuckDuration          *time.Duration // Nil preserves the original request and handoff digest.
	SourceAddress, SourceUser, SourcePass string
	SourceTLS                             *tls.Config
	SourcePDTLS                           *tls.Config
	ReadTimeout                           time.Duration
	SnapshotConcurrency                   int // Zero uses one reader, as in existing tasks.
	SnapshotPacing                        func() externalsource.SnapshotPacer
	TargetURI                             *url.URL
	Routes                                []Route
	VerifySourceAndLease                  func(context.Context) error
}

// Load commits bounded primary-key pages and records each key only after
// target commit. An ambiguous commit is replayed using the same TSO and key
// upsert. It returns a handoff after the ready record is durable. The caller
// creates or verifies the native changefeed before releasing GC protection.
// A restart always uses the same state file and must reuse its handoff binding.
func Load(ctx context.Context, cfg Config) (Handoff, error) {
	binding, uri, err := cfg.validate()
	if err != nil {
		return Handoff{}, err
	}
	backend, err := bindSnapshotTarget(ctx, &binding, uri)
	if err != nil {
		return Handoff{}, err
	}
	if backend != nil {
		defer backend.Close()
	}
	db, err := openState(cfg.StateFile)
	if err != nil {
		return Handoff{}, err
	}
	defer db.Close()
	return loadSnapshot(ctx, cfg, binding, uri, db, backend)
}

func loadSnapshot(ctx context.Context, cfg Config, binding Handoff, uri *url.URL, db *bbolt.DB,
	backend snapshotTarget,
) (Handoff, error) {
	saved, err := loadState(db, binding)
	if err != nil {
		return Handoff{}, err
	}
	if err := cfg.VerifySourceAndLease(ctx); err != nil {
		return Handoff{}, err
	}
	if saved != nil && saved.Ready {
		return saved.Handoff, nil
	}

	source, backend, closeCatalogs, err := openCatalogs(ctx, cfg, binding, uri, backend)
	if err != nil {
		return Handoff{}, err
	}
	defer closeCatalogs()
	id := common.NewChangeFeedIDWithName(binding.Changefeed, binding.Keyspace)
	plans, shape, err := preflight(ctx, source, backend, binding, saved == nil)
	if err != nil {
		return Handoff{}, err
	}
	if binding.IncrementalOnly {
		// Catalog and key admission are shared with bootstrap. No page cursor,
		// converter, writer or snapshot completion is created in this mode.
		if err := cfg.VerifySourceAndLease(ctx); err != nil {
			return Handoff{}, err
		}
		ready := &state{Version: 1, Handoff: binding, Shape: shape, Ready: true}
		if err := ready.save(db); err != nil {
			return Handoff{}, err
		}
		return binding, nil
	}
	if saved == nil {
		saved = &state{Version: 1, Handoff: binding, Shape: shape, Progress: make([]tableProgress, len(plans))}
		if err := saved.save(db); err != nil {
			return Handoff{}, err
		}
	} else if saved.Shape != shape {
		return Handoff{}, bootstrapConfigError("source or target table shape changed since the first bootstrap attempt")
	}

	statistics := metrics.NewStatistics(id, common.DefaultKeyspaceID, "TiDBSnapshot")
	defer statistics.Close()
	converter := externalsource.NewConverter(externalsource.BinaryRaw)
	converter.ExactNumbers = true
	converter.Location = time.UTC
	copyTable := func(ctx context.Context, i int, flush func(*commonEvent.DMLEvent) error) error {
		route := binding.Routes[i]
		var after mysqlbinlog.TiDBSnapshotCursor
		if key := saved.Progress[i].Key; key != "" {
			after = mysqlbinlog.TiDBSnapshotCursor{TSO: binding.StartTS, Table: route.Source, Key: key}
		}
		err := source.ScanTable(ctx, route.Source, after, 256, func(ctx context.Context, rows []externalsource.RowChange, cursor mysqlbinlog.TiDBSnapshotCursor) error {
			if err := cfg.VerifySourceAndLease(ctx); err != nil {
				return err
			}
			event, err := snapshotEvent(converter, plans[i], rows, binding.StartTS, uri.Scheme == config.OracleScheme, route.IgnoreTargetColumns...)
			if err != nil {
				return err
			}
			if err := saved.recordPage(db, i, cursor.Key, func() error { return flush(event) }); err != nil {
				return err
			}
			if cfg.SnapshotPacing != nil {
				return cfg.SnapshotPacing().AfterBatch(ctx)
			}
			return nil
		})
		if err != nil {
			return err
		}
		return saved.completeTable(db, i)
	}

	tables := make(chan int, len(plans))
	for i, progress := range saved.Progress {
		if !progress.Done {
			tables <- i
		}
	}
	close(tables)
	group, readCtx := errgroup.WithContext(ctx)
	for range min(max(cfg.SnapshotConcurrency, 1), len(tables)) {
		group.Go(func() error {
			flush, closeWriter := backend.writer(readCtx, statistics)
			defer closeWriter()
			first := true
			for i := range tables {
				if !first && cfg.SnapshotPacing != nil {
					if err := cfg.SnapshotPacing().BetweenObjects(readCtx); err != nil {
						return err
					}
				}
				first = false
				if err := readCtx.Err(); err != nil {
					return err
				}
				if err := copyTable(readCtx, i, flush); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return Handoff{}, err
	}
	if err := cfg.VerifySourceAndLease(ctx); err != nil {
		return Handoff{}, err
	}
	if err := saved.finish(db); err != nil {
		return Handoff{}, err
	}
	return saved.Handoff, nil
}

type snapshotTarget interface {
	Close()
	admit(context.Context, *mysqlbinlog.Table, *common.TableInfo, bool) (tableShape, error)
	writer(context.Context, *metrics.Statistics) (func(*commonEvent.DMLEvent) error, func())
}

type sqlSnapshotTarget struct {
	*sqltarget.Backend
}

func (t *sqlSnapshotTarget) writer(ctx context.Context, stats *metrics.Statistics) (func(*commonEvent.DMLEvent) error, func()) {
	w := t.NewWriter(ctx, stats)
	return func(e *commonEvent.DMLEvent) error { return w.Flush([]*commonEvent.DMLEvent{e}) }, func() {}
}

func bindSnapshotTarget(ctx context.Context, binding *Handoff, uri *url.URL) (snapshotTarget, error) {
	var backend *sqltarget.Backend
	var err error
	switch uri.Scheme {
	case config.MySQLScheme, config.MySQLSSLScheme, config.TiDBScheme, config.TiDBSSLScheme:
		return bindMySQLTarget(ctx, binding, uri)
	case config.OracleScheme:
		backend, err = bindOracleTarget(ctx, binding, uri)
	default:
		backend, err = bindSQLServerTarget(ctx, binding, uri)
	}
	if err != nil || backend == nil {
		return nil, err
	}
	return &sqlSnapshotTarget{backend}, nil
}

func openSnapshotBackend(ctx context.Context, binding Handoff, uri *url.URL) (*sqltarget.Backend, error) {
	dialect, _ := dialects.Of(uri.Scheme)
	id := common.NewChangeFeedIDWithName(binding.Changefeed, binding.Keyspace)
	return sqltarget.NewBackend(ctx, dialect, id, uri, sqltarget.Options{WallClockTimeZone: true, IgnoreTargetColumns: targetColumns(binding.Routes)})
}

func bootstrapConfigError(message string) error {
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("TiDB bootstrap: " + message)
}

func (cfg Config) validate() (Handoff, *url.URL, error) {
	fail := func(reason string) (Handoff, *url.URL, error) {
		return Handoff{}, nil, bootstrapConfigError(reason)
	}
	if !filepath.IsAbs(cfg.StateFile) || cfg.SourceClusterID == 0 || cfg.StartTS <= 1 || len(cfg.Routes) == 0 ||
		cfg.VerifySourceAndLease == nil || cfg.SourceAddress == "" || cfg.SourceUser == "" || cfg.ReadTimeout <= 0 {
		return fail("requires absolute state path, verified source and lease, explicit routes and fixed start TSO")
	}
	if cfg.SnapshotConcurrency < 0 || cfg.SnapshotConcurrency > 8 {
		return fail("snapshot concurrency must be between 1 and 8")
	}
	if common.ValidateChangefeedID(cfg.Changefeed) != nil || common.ValidateKeyspace(cfg.Keyspace) != nil {
		return fail("invalid changefeed ID or keyspace")
	}
	if raw, err := hex.DecodeString(cfg.FeedDigest); err != nil || len(raw) != sha256.Size {
		return fail("requires the hexadecimal SHA-256 digest of the native changefeed request")
	}
	uri, err := normalizeTargetURI(cfg.TargetURI)
	if err != nil {
		return Handoff{}, nil, err
	}
	if uri.Query().Has(sqltarget.IncrementalParam) && !cfg.IncrementalOnly {
		return fail("tibridge-incremental requires incremental-only mode")
	}
	identity := *uri
	identity.User = url.User(uri.User.Username())
	targetDigest := sha256.Sum256([]byte(identity.String()))

	routes := slices.Clone(cfg.Routes)
	slices.SortFunc(routes, func(a, b Route) int { return strings.Compare(a.Source, b.Source) })
	seen := make(map[[2]string]bool, len(routes))
	for i, route := range routes {
		if _, _, err := mysqlbinlog.SplitTable(route.Source); err != nil {
			return Handoff{}, nil, err
		}
		if route.TargetSchema == "" || route.TargetTable == "" || i > 0 && routes[i-1].Source == route.Source {
			return fail("all source and target tables must have unique explicit names")
		}
		target := [2]string{strings.ToLower(route.TargetSchema), strings.ToLower(route.TargetTable)}
		if seen[target] {
			return fail("two source tables map to one target table")
		}
		seen[target] = true
	}
	return Handoff{IncrementalOnly: cfg.IncrementalOnly, SourceClusterID: cfg.SourceClusterID, Keyspace: cfg.Keyspace, StartTS: cfg.StartTS,
		Changefeed: cfg.Changefeed, FeedDigest: strings.ToLower(cfg.FeedDigest), TargetDigest: hex.EncodeToString(targetDigest[:]), Routes: routes}, uri, nil
}

func normalizeTargetURI(targetURI *url.URL) (*url.URL, error) {
	if targetURI == nil || targetURI.User == nil || targetURI.User.Username() == "" || targetURI.Host == "" {
		return nil, bootstrapConfigError("requires an Oracle, PostgreSQL, SQL Server, MySQL or TiDB target URI")
	}
	uri := *targetURI
	switch config.GetScheme(&uri) {
	case config.OracleScheme, config.PostgresScheme, config.PostgreSQLScheme, config.SQLServerScheme, config.MSSQLScheme,
		config.MySQLScheme, config.MySQLSSLScheme, config.TiDBScheme, config.TiDBSSLScheme:
		uri.Scheme = config.GetScheme(&uri)
	default:
		return nil, bootstrapConfigError("requires an Oracle, PostgreSQL, SQL Server, MySQL or TiDB target URI")
	}
	query, err := url.ParseQuery(uri.RawQuery)
	if err != nil {
		return nil, bootstrapConfigError("invalid target URI parameters")
	}
	if config.IsMySQLCompatibleScheme(uri.Scheme) {
		return normalizeMySQLTarget(&uri, query)
	}
	for name, values := range query {
		if strings.EqualFold(name, sqltarget.IncrementalParam) && (name != sqltarget.IncrementalParam || len(values) != 1 || values[0] != "true") {
			return nil, bootstrapConfigError("tibridge-incremental must be specified once as true")
		}
	}
	strictOracle, err := config.OracleStrictMode(&uri)
	if err != nil {
		return nil, err
	}
	if uri.Scheme == config.SQLServerScheme || uri.Scheme == config.MSSQLScheme {
		query, err = normalizeSQLServerOptions(query)
		if err != nil {
			return nil, err
		}
		uri.Scheme = config.SQLServerScheme
	}
	if uri.Scheme == config.OracleScheme {
		if !strictOracle {
			return nil, bootstrapConfigError("Oracle bootstrap requires oracle-strict=true")
		}
		query, err = normalizeOracleTarget(&uri, query)
		if err != nil {
			return nil, err
		}
	}
	if tz := query.Get("time-zone"); tz != "" && tz != "UTC" {
		return nil, bootstrapConfigError("first bootstrap implementation requires the native feed and target to use UTC")
	}
	query.Set("time-zone", "UTC")
	query.Set("ddl-policy", "manual")
	uri.RawQuery = query.Encode()
	return &uri, nil
}

// Keep the catalog guard on the live plan out of the durable shape digest.
type tableShape struct {
	SourceColumns []mysqlbinlog.Column
	SourceKey     []int
	Schema, Table string
	Columns       []sqltarget.TargetColumn
	MySQLColumns  []mysqlbinlog.Column `json:",omitempty"`
	UniqueKeys    [][]int
	Indexes       []sqltarget.TargetIndex
}

func preflight(ctx context.Context, source *mysqlbinlog.TiDBSnapshot, target snapshotTarget, binding Handoff,
	firstAttempt bool,
) ([]*common.TableInfo, string, error) {
	routes := binding.Routes
	sqlTarget, isSQL := target.(*sqlSnapshotTarget)
	guarded := binding.IncrementalOnly && isSQL && sqlTarget.Config.IncrementalOnly
	plans := make([]*common.TableInfo, 0, len(routes))
	shapes := make([]tableShape, 0, len(routes))
	tables := source.Tables()
	err := initialddl.Walk(ctx, len(tables), func(i int) string { return routes[i].Source }, func(i int) error {
		table := tables[i]
		route := routes[i]
		if table.String() != route.Source {
			return bootstrapConfigError("source table must use its exact catalog name: " + route.Source)
		}
		definition, err := source.ShowCreateTable(ctx, route.Source)
		if err != nil {
			return err
		}
		model, err := externalsource.TableInfoFromCreateSQL(definition, int64(i+1))
		if err != nil {
			return err
		}
		if model.Partition != nil || model.Name.O != table.Name {
			return bootstrapConfigError("requires an ordinary unpartitioned table: " + route.Source)
		}
		info := common.WrapTableInfo(table.Schema, model).CloneWithRouting(route.TargetSchema, route.TargetTable)
		if err := checkSourceIndexes(info, binding.IncrementalOnly, guarded); err != nil {
			return err
		}
		if _, err := info.TargetColumnMask(route.IgnoreTargetColumns); err != nil {
			return err
		}
		if err := sourceShape(table, info, binding.IncrementalOnly); err != nil {
			return err
		}
		shape, err := target.admit(ctx, table, info, firstAttempt && !binding.IncrementalOnly)
		if err != nil {
			return err
		}
		plans = append(plans, info)
		shapes = append(shapes, shape)
		return nil
	}, initialddl.ProgressReporter("prepare", len(tables)))
	if ctx.Err() != nil {
		return nil, "", ctx.Err()
	}
	if err != nil {
		return nil, "", bootstrapConfigError(err.Error())
	}
	encoded, err := json.Marshal(shapes)
	if err != nil {
		return nil, "", stateError(err, "encode table shape")
	}
	digest := sha256.Sum256(encoded)
	return plans, hex.EncodeToString(digest[:]), nil
}

func (target *sqlSnapshotTarget) admit(ctx context.Context, table *mysqlbinlog.Table, info *common.TableInfo, fresh bool) (tableShape, error) {
	catalog, err := target.AdmitSnapshotTable(ctx, info)
	if err != nil {
		return tableShape{}, err
	}
	mask, err := info.TargetColumnMask(target.Config.IgnoreTargetColumns[table.String()])
	if err != nil {
		return tableShape{}, err
	}
	sourceCount, targetCount := 0, 0
	for _, col := range table.Columns {
		if !mask[strings.ToLower(col.Name)] {
			sourceCount++
		}
	}
	for _, col := range catalog.Columns {
		if !mask[strings.ToLower(col.Name)] {
			targetCount++
		}
	}
	if sourceCount != targetCount {
		return tableShape{}, bootstrapConfigError("target must match all source columns and have one usable key: " + table.String())
	}
	if err := checkTargetKeys(info, table, catalog, target.Config.IncrementalOnly); err != nil {
		return tableShape{}, err
	}
	for _, column := range catalog.Columns {
		if mask[strings.ToLower(column.Name)] {
			continue
		}
		if d, ok := target.Dialect.(*oracle.Dialect); ok &&
			(column.Type.Kind == ir.KindString || column.Type.Kind == ir.KindBytes) && !d.RejectsNonNullEmpty(&column) {
			return tableShape{}, bootstrapConfigError("Oracle character and binary targets require VARCHAR2, NVARCHAR2 or RAW: " + table.String() + "." + column.Name)
		}
		if !writableColumn(column, target.Config.IncrementalOnly) {
			if target.Config.IncrementalOnly {
				return tableShape{}, bootstrapConfigError("target generated or non-overridable identity column is not writable in incremental mode: " + table.String() + "." + column.Name)
			}
			return tableShape{}, bootstrapConfigError("target generated and identity columns are outside first bootstrap scope: " + table.String())
		}
	}
	if fresh {
		empty, err := target.Dialect.IsEmpty(ctx, target.DB, catalog)
		if err != nil {
			return tableShape{}, err
		}
		if !empty {
			return tableShape{}, bootstrapConfigError("new bootstrap requires empty precreated target: " + table.String())
		}
	}
	return tableShape{
		SourceColumns: table.Columns, SourceKey: table.Key, Schema: catalog.Schema, Table: catalog.Name,
		Columns: catalog.Columns, UniqueKeys: catalog.UniqueKeys, Indexes: catalog.Indexes,
	}, nil
}

func sourceShape(table *mysqlbinlog.Table, info *common.TableInfo, incremental bool) error {
	columns, keys := info.GetColumns(), info.GetOrderedHandleKeyColumnIDs()
	if len(columns) != len(table.Columns) || len(keys) != len(table.Key) {
		return bootstrapConfigError("historical DDL and catalog do not match: " + table.String())
	}
	for i, col := range columns {
		if col.Name.O != table.Columns[i].Name {
			return bootstrapConfigError("historical column order does not match: " + table.String())
		}
		switch ir.FromTiDB(&col.FieldType).Kind {
		case ir.KindInt, ir.KindDecimal, ir.KindString, ir.KindBytes, ir.KindDate, ir.KindTimestamp:
		default:
			return bootstrapConfigError("column type is outside first bootstrap scope: " + table.String() + "." + col.Name.O)
		}
	}
	for i, index := range table.Key {
		column := columns[index]
		kind := ir.FromTiDB(&column.FieldType).Kind
		if incremental {
			if keys[i] != column.ID || kind != ir.KindInt && kind != ir.KindDecimal && kind != ir.KindString && kind != ir.KindBytes {
				return bootstrapConfigError("incremental mode requires an exact numeric, character or binary primary key: " + table.String())
			}
		} else if keys[i] != column.ID || kind != ir.KindInt && kind != ir.KindDecimal {
			return bootstrapConfigError("first bootstrap requires an exact numeric primary key: " + table.String())
		}
	}
	return nil
}

func snapshotEvent(converter *externalsource.Converter, info *common.TableInfo, rows []externalsource.RowChange,
	tso uint64, oracle bool, names ...string,
) (*commonEvent.DMLEvent, error) {
	event := commonEvent.NewDMLEvent(common.NewDispatcherID(), info.TableName.TableID, tso, tso, info)
	columns := info.GetColumns()
	mask, err := info.TargetColumnMask(names)
	if err != nil {
		return nil, err
	}
	data := chunk.NewChunkWithCapacity(info.GetFieldSlice(), len(rows))
	for _, row := range rows {
		if row.Op != externalsource.OpInsert || row.SourceTable != info.TableName.Schema+"."+info.TableName.Table || len(row.After) != len(columns) {
			return nil, bootstrapConfigError("unexpected row shape from historical snapshot")
		}
		for i, v := range row.After {
			column := columns[i]
			if v.Name != column.Name.O {
				return nil, bootstrapConfigError("historical row column does not match its DDL: " + v.Name)
			}
			if mask[column.Name.L] {
				data.AppendNull(i)
				continue
			}
			kind := ir.FromTiDB(&column.FieldType).Kind
			if oracle && !v.Null && v.Value == "" && (kind == ir.KindString || kind == ir.KindBytes) {
				return nil, bootstrapConfigError("Oracle target cannot preserve an empty non-NULL value: " + v.Name)
			}
			datum, err := converter.TableDatum(row.SourceTable, column, v)
			if err != nil {
				return nil, err
			}
			data.AppendDatum(i, &datum)
			event.ApproximateSize += int64(len(v.Value))
		}
		event.RowTypes = append(event.RowTypes, common.RowTypeInsert)
	}
	event.Length = int32(len(rows))
	event.SetRows(data)
	event.TableInfoVersion = info.GetUpdateTS()
	return event, nil
}
