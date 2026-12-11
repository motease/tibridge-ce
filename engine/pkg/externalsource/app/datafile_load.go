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

// cdc-source oracle datafile-load loads Oracle tables into the target from
// the datafile copies of an export directory (oradul_export.sql),
// without the database: the copies give the rows, dict.json the structure of
// the tables and their character sets. It is a full copy only: no change of
// the source follows it.
//
// The copies are as the files were while RMAN read them. A row that a
// transaction held during the copy cannot be told committed or not without
// the database: the load fails on such rows, unless they are taken as
// committed (--uncommitted committed, automatic for the copies of read-only
// tablespaces, which Oracle makes read-only only once their transactions
// ended).

import (
	"context"
	"database/sql"
	stderrors "errors"
	"flag"
	"fmt"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracledatafile"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleexport"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// DatafileLoadOptions are the options of datafile-load.
type DatafileLoadOptions struct {
	Dir             string
	TruncateTargets bool
	// Uncommitted is what a row held by a transaction during the copy is:
	// fail (the default: the load fails, naming such rows) or committed.
	Uncommitted string
	Workers     int
	store       externalsource.TargetCheckpointStore
	position    externalsource.Position
}

const (
	uncommittedFail      = "fail"
	uncommittedCommitted = "committed"
	datafileLoadName     = "oracle datafile load"
)

// errDatafileLoaded ends the pipeline of a load that is written.
var errDatafileLoaded = stderrors.New("datafile load complete")

// RegisterDatafileLoadFlags binds the flags of datafile-load and the log flags.
func (c *Command) RegisterDatafileLoadFlags(fs *flag.FlagSet) {
	o := &c.Options
	d := &o.DatafileLoad
	o.registerExchangeTypeFlags(fs)
	fs.StringVar(&d.Dir, "datafile-dir", "", "the export directory: handoff.json, manifest.json, dict.json and the datafile copies")
	fs.StringVar(&o.MappingFile, "mapping", "", "table mapping JSON file")
	fs.StringVar(&o.SinkURI, "sink-uri", "", "target sink URI, for example mysql://user:pass@tidb:4000/?time-zone=UTC; defaults to $"+envSinkURI)
	fs.BoolVar(&o.CreateTargetTables, "create-target-tables", false,
		"create missing target tables from the dictionary of the export; existing tables are kept as they are")
	fs.BoolVar(&d.TruncateTargets, "truncate-targets", false, "empty the target tables first; without it they must be empty")
	fs.StringVar(&d.Uncommitted, "uncommitted", uncommittedFail,
		"rows a transaction held during the copy: fail, or committed (only for copies no transaction wrote to; "+
			"automatic when every copy is of a read-only tablespace)")
	fs.IntVar(&d.Workers, "datafile-workers", 0, "goroutines parsing blocks; 0 is GOMAXPROCS")
	fs.Int64Var(&o.LOBMaxBytes, "lob-max-bytes", oraclelogminer.DefaultLOBMaxBytes, "largest LOB value loaded")
	fs.Int64Var(&o.MaxRowBytes, "max-row-bytes", 6<<20, "largest row written; the txn-entry-size-limit of TiDB")
	fs.DurationVar(&o.ProgressInterval, "progress-interval", 30*time.Second, "interval of the progress log")
	fs.StringVar(&o.ApplierName, "applier-name", "oracle-datafile-load", "name of the load in the log and the sink")
	fs.StringVar(&o.SourceID, "source-id", "", "source identity bound to the load checkpoint")
	fs.StringVar(&o.CheckpointSchema, "checkpoint-schema", "tidb_cdc", "target checkpoint schema")
	fs.StringVar(&o.CheckpointTable, "checkpoint-table", "external_source_checkpoint", "target checkpoint table")
	fs.StringVar(&o.BaselineImportFile, "baseline-import-file", "", "independent task baseline provenance")
	fs.StringVar(&o.BaselineOutputFile, "baseline-output", "", "write the common completed baseline certificate for CDC handoff")
	fs.IntVar(&o.MaxInflightTxns, "max-inflight-txns", 4096, "maximum batches written but not yet persisted")
	fs.Int64Var(&o.MaxInflightBytes, "max-inflight-bytes", 512<<20, "maximum bytes of rows written but not yet persisted")
	c.registerLogFlags(fs)
}

// ExecuteDatafileLoad runs datafile-load.
func (c *Command) ExecuteDatafileLoad(ctx context.Context) error {
	return c.execute(ctx, datafileLoadName, func() error { return RunDatafileLoad(ctx, &c.Options) })
}

// datafileLoadTable is a table of the load.
type datafileLoadTable struct {
	source  string // OWNER.TABLE, as the rows name it
	dict    *oracleexport.Table
	layout  *oracledatafile.Table
	visible []int
	rows    int64
}

// RunDatafileLoad loads the tables of the mapping from the export directory.
func RunDatafileLoad(ctx context.Context, o *Options) (err error) {
	started := time.Now()
	d := &o.DatafileLoad
	defer func() {
		if err != nil {
			log.Error(datafileLoadName+" failed", zap.String("dir", d.Dir), zap.Duration("took", time.Since(started)), zap.Error(err))
		}
	}()
	if err := o.completeDatafileLoad(); err != nil {
		return err
	}
	if err := o.loadBaselineImport(); err != nil {
		return err
	}
	mapping, err := externalsource.LoadMappingConfig(o.MappingFile)
	if err != nil {
		return err
	}
	router, err := externalsource.NewRouter(mapping)
	if err != nil {
		return err
	}
	if err := mapping.RefuseDefinitions("datafile load"); err != nil {
		return err
	}
	if mapping.BinaryEncoding == "" {
		// RAW values are read as upper-case hex, as sync reads them
		mapping.BinaryEncoding = externalsource.BinaryHex
	}

	exp, err := openDatafileExport(d.Dir, mapping)
	if err != nil {
		return err
	}
	defer exp.close()
	set, tables, handoff := exp.set, exp.tables, exp.handoff
	assume := d.Uncommitted == uncommittedCommitted
	if !assume && exp.readOnly {
		assume = true
		log.Info(datafileLoadName + " takes the rows held by transactions as committed: every copy is of a read-only tablespace")
	}
	names := make([]string, 0, len(tables))
	for _, t := range tables {
		names = append(names, t.source)
	}
	log.Info(datafileLoadName+" starts",
		zap.String("dir", d.Dir), zap.String("database", handoff.Database), zap.Uint64("dbid", handoff.DBID),
		zap.Uint64("handoffSCN", handoff.SCN), zap.String("exportedAt", handoff.Time),
		zap.Int("files", len(set.Files)), zap.Int64("bytes", exp.blocks*int64(set.BlockSize)), zap.Strings("tables", names),
		zap.String("charset", exp.dict.Charset), zap.Bool("rowsHeldTakenCommitted", assume))

	db, err := openTarget(ctx, o)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := refuseOracleDictionaryTransition(ctx, o, db); err != nil {
		return err
	}
	if o.CreateTargetTables {
		if err := createDatafileLoadTargets(ctx, o, db, mapping, router, tables, exp.dict.Charset, exp.dict.NCharset); err != nil {
			return err
		}
	}
	targets, err := datafileLoadTargets(ctx, o, db, mapping, router)
	if err != nil {
		return err
	}
	if err := prepareDatafileBaseline(ctx, o, db, exp, mapping, router, targets, assume); err != nil {
		return err
	}
	res, total, counts, err := exp.load(ctx, o, db, mapping, router, targets, assume)
	if err != nil {
		return err
	}
	if o.BaselineOutputFile != "" {
		// A fuzzy export is not advertised as an exact snapshot. Its data can
		// still be used by the existing datafile+redo convergence protocol.
		point, err := oraclelogminer.CompletedSnapshotCheckpoint(handoff.SCN, handoff.Restart)
		if err != nil {
			return err
		}
		certificate := BaselineCertificate{
			Version: 1, Complete: true, Consistent: exp.readOnly || !assume && res.MaxBlockSCN <= handoff.SCN,
			DBID: strconv.FormatUint(handoff.DBID, 10), Resetlogs: strconv.FormatUint(handoff.Resetlogs, 10), SnapshotSCN: strconv.FormatUint(handoff.SCN, 10), ClockPolicy: "unverified", Checkpoint: point,
		}
		if err := o.writeBaselineCertificate(ctx, db, mapping, certificate); err != nil {
			return err
		}
	}
	log.Info(datafileLoadName+" done",
		zap.String("dir", d.Dir), zap.Int("tables", len(tables)), zap.Int64("rows", total), zap.Any("tableRows", counts),
		zap.Int64("blocks", res.Blocks), zap.Int64("lobs", res.LOBs), zap.Int64("lobBytes", res.LOBBytes),
		zap.Uint64("maxBlockSCN", res.MaxBlockSCN), zap.Duration("took", time.Since(started)))
	return nil
}

// datafileExport is an export directory opened for a load: the copies, and
// the tables of the mapping as its dictionary lays them out.
type datafileExport struct {
	handoff  oracleexport.Handoff
	dict     *oracleexport.Dict
	set      *oracledatafile.Set
	readOnly bool // every copy is of a read-only tablespace
	tables   []*datafileLoadTable
	blocks   int64
}

// openDatafileExport opens the copies and dictionary for an ordinary table export.
func openDatafileExport(dir string, mapping *externalsource.MappingConfig) (_ *datafileExport, err error) {
	if err := oracleexport.RefuseViewExport(dir); err != nil {
		return nil, err
	}
	e := &datafileExport{}
	if e.dict, err = oracleexport.ReadDict(dir); err != nil {
		return nil, err
	}
	if e.handoff, err = oracleexport.ReadHandoff(dir); err != nil {
		return nil, err
	}
	files, readOnly, err := oracleexport.Copies(dir)
	if err != nil {
		return nil, err
	}
	e.readOnly = readOnly
	if e.set, err = oracledatafile.Open(files); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "open the datafile copies")
	}
	defer func() {
		if err != nil {
			e.set.Close()
		}
	}()
	for _, r := range mapping.Tables {
		owner, name, err := oraclelogminer.SplitTable(r.Source)
		if err != nil {
			return nil, err
		}
		t, err := e.dict.Table(owner, name)
		if err != nil {
			return nil, err
		}
		if why := t.Unreadable(e.set.BlockSize); why != "" {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"%s.%s cannot be loaded from the copies (%s): sync it from the database instead", owner, name, why))
		}
		layout, visible, err := t.Layout()
		if err != nil {
			return nil, err
		}
		e.tables = append(e.tables, &datafileLoadTable{source: owner + "." + name, dict: t, layout: layout, visible: visible})
	}
	if len(e.tables) == 0 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the mapping holds no tables")
	}
	for _, f := range e.set.Files {
		e.blocks += int64(f.Blocks)
	}
	return e, nil
}

func (e *datafileExport) close() { e.set.Close() }

// load writes the rows of the copies into the empty targets, and checks that
// the targets hold them.
func (e *datafileExport) load(ctx context.Context, o *Options, db *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, targets []datafileLoadTarget, assume bool,
) (*oracledatafile.Result, int64, map[string]int64, error) {
	res, err := writeDatafileLoad(ctx, o, db, mapping, router, e.set, e.tables, e.dict, e.handoff.SCN, e.blocks, assume)
	if err != nil {
		return nil, 0, nil, err
	}
	var total int64
	counts := make(map[string]int64, len(e.tables))
	for _, t := range e.tables {
		total += t.rows
		counts[t.source] = t.rows
		log.Info(datafileLoadName+" copied a table", zap.String("table", t.source), zap.Int64("rows", t.rows))
	}
	if len(res.Pending) > 0 {
		return nil, 0, nil, pendingRowsError(res.Pending, assume)
	}
	if err := checkDatafileLoadCounts(ctx, o, db, targets, counts); err != nil {
		return nil, 0, nil, err
	}
	return res, total, counts, nil
}

// completeDatafileLoad checks the options and derives the target DSN.
func (o *Options) completeDatafileLoad() error {
	d := &o.DatafileLoad
	if o.SinkURI == "" {
		o.SinkURI = os.Getenv(envSinkURI)
	}
	switch {
	case d.Dir == "":
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--datafile-dir is required")
	case o.MappingFile == "":
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--mapping is required")
	case o.SinkURI == "":
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--sink-uri or $" + envSinkURI + " is required")
	case d.Uncommitted != uncommittedFail && d.Uncommitted != uncommittedCommitted:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--uncommitted must be fail or committed")
	}
	o.Source = SourceLogMiner
	if o.SourceID == "" {
		o.SourceID = "oracle-datafile:" + filepath.Base(d.Dir)
	}
	if o.TxnSplitRows == 0 {
		o.TxnSplitRows = 1024
	}
	if o.TxnSplitBytes == 0 {
		o.TxnSplitBytes = 64 << 20
	}
	if o.CheckpointInterval == 0 {
		o.CheckpointInterval = time.Second
	}
	if err := checkSQLTargetOptions(o); err != nil {
		return err
	}
	if o.target().mysql() && o.TargetDSN == "" {
		dsn, err := dsnFromSinkURI(o.SinkURI)
		if err != nil {
			return err
		}
		o.TargetDSN = dsn
	}
	return nil
}

// createDatafileLoadTargets creates the missing target tables from the
// dictionary of the export, as --create-target-tables of sync creates them
// from the database.
func createDatafileLoadTargets(ctx context.Context, o *Options, db *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, tables []*datafileLoadTable, charset, nationalCharset string,
) error {
	bySource := make(map[string]*datafileLoadTable, len(tables))
	for _, t := range tables {
		bySource[t.source] = t
	}
	for _, r := range mapping.Tables {
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		if exists, err := targetExists(ctx, o.target(), db, rule); err != nil || exists {
			if err != nil {
				return err
			}
			continue
		}
		owner, name, err := oraclelogminer.SplitTable(r.Source)
		if err != nil {
			return err
		}
		t := bySource[owner+"."+name]
		cols, key := t.dict.Schema()
		sourceColumns := oracleColumns(cols, charset, nationalCharset)
		if ts := o.target(); !ts.mysql() {
			if err := createIRTargetTable(ctx, ts, db, rule, r, "Oracle", sourceColumns, key); err != nil {
				return err
			}
			continue
		}
		ddl, err := createTableSQLWithIndexes(rule, r, "Oracle", sourceColumns, key, oracleschema.SecondaryUniqueIndexes(t.dict.UniqueKeys(key)), initialddl.Attributes{})
		if err != nil {
			return err
		}
		if err := createTargetTable(ctx, o.target(), db, rule, ddl); err != nil {
			return err
		}
		log.Info(datafileLoadName+" created a target table", zap.String("source", rule.Source),
			zap.String("table", common.QuoteSchema(rule.TargetSchema, rule.TargetTable)), zap.String("ddl", ddl))
	}
	return nil
}

// datafileLoadStore keeps the checkpoint of the load in memory: a load is
// written whole, or again.
type datafileLoadStore struct {
	ckpt  externalsource.Checkpoint
	saved bool
}

var _ externalsource.TargetCheckpointStore = (*datafileLoadStore)(nil)

func (s *datafileLoadStore) Load(context.Context) (externalsource.Checkpoint, bool, error) {
	return s.ckpt, s.saved, nil
}

func (s *datafileLoadStore) Save(_ context.Context, ckpt externalsource.Checkpoint) error {
	s.ckpt, s.saved = ckpt, true
	return nil
}

func (s *datafileLoadStore) Delete(context.Context) error {
	s.ckpt, s.saved = externalsource.Checkpoint{}, false
	return nil
}

// writeDatafileLoad scans the copies and writes their rows through the
// applier of sync, in batches, and waits until the target holds them.
func writeDatafileLoad(ctx context.Context, o *Options, db *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, set *oracledatafile.Set, tables []*datafileLoadTable, dict *oracleexport.Dict,
	scn uint64, blocks int64, assume bool,
) (*oracledatafile.Result, error) {
	conv := o.captureConverter(mapping, &Capture{})
	conv.Location = time.UTC
	if name, err := sinkTimeZone(o.SinkURI); err != nil {
		return nil, err
	} else if name != "" {
		if conv.Location, err = time.LoadLocation(name); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "sink time-zone "+name)
		}
	}
	schemas := newTableSource(o, db)
	if err := validateExchangeTargets(ctx, mapping, router, schemas); err != nil {
		return nil, err
	}
	if err := prepareRowKeyIdentities(ctx, o, db, mapping, router, schemas); err != nil {
		return nil, err
	}
	builder := externalsource.NewBuilder(router, schemas, conv, mapping.SchemaDrift, o.TxnSplitRows)
	builder.SetRowKeyMoves(true)
	builder.SetByteLimits(o.TxnSplitBytes, o.MaxRowBytes)
	// the tables without a key are written by the hash of their rows
	builder.SetRowKeyLookup(&targetRowKeys{db: db, t: o.TargetSQL()})

	sinkURI := o.SinkURI
	var err error
	if o.target().mysql() {
		if sinkURI, err = withSinkParams(o.SinkURI, sinkParams); err != nil {
			return nil, err
		}
	}
	changefeedID := common.NewChangeFeedIDWithName(o.ApplierName, common.DefaultKeyspaceName)
	cfg := &config.ChangefeedConfig{ChangefeedID: changefeedID, SinkURI: sinkURI, SinkConfig: config.GetDefaultReplicaConfig().Sink}
	cfg.SinkConfig.TiDBSourceID = config.DefaultTiDBSourceID
	if cfg.TimeZone, err = sinkTimeZone(sinkURI); err != nil {
		return nil, err
	}
	sink, err := newSink(ctx, o, cfg, changefeedID)
	if err != nil {
		return nil, err
	}
	closeSink := sync.OnceFunc(sink.Close)
	defer closeSink()
	initialSnapshot := initialExchangeSnapshot(o, o.DatafileLoad.TruncateTargets, false)
	loadStore := o.DatafileLoad.store
	if loadStore == nil {
		loadStore = &datafileLoadStore{}
	}
	applier, _, err := externalsource.NewApplier(ctx, externalsource.ApplierConfig{
		InitialSnapshot: &initialSnapshot,
		Name:            o.ApplierName, MaxInflightTxns: o.MaxInflightTxns, MaxInflightBytes: o.MaxInflightBytes,
		CheckpointInterval: o.CheckpointInterval, ProgressInterval: o.ProgressInterval,
	}, sink, builder, loadStore)
	if err != nil {
		return nil, err
	}

	byLayout := make(map[*oracledatafile.Table]*datafileLoadTable, len(tables))
	layouts := make([]*oracledatafile.Table, 0, len(tables))
	for _, t := range tables {
		byLayout[t.layout] = t
		layouts = append(layouts, t.layout)
	}
	maxLOB := o.LOBMaxBytes
	if maxLOB <= 0 {
		maxLOB = oraclelogminer.DefaultLOBMaxBytes
	}
	// batches as the datafile snapshot of sync cuts them
	batchRows := datafileBatchRows(blocks, set.BlockSize)
	const batchBytes = 64 << 20
	pos := externalsource.Position{File: "datafile-load", Offset: scn}
	if !o.DatafileLoad.position.IsZero() {
		pos = o.DatafileLoad.position
	}

	var res *oracledatafile.Result
	g, gctx := errgroup.WithContext(ctx)
	sourceDone := make(chan struct{})
	g.Go(func() error { return sink.Run(gctx) })
	g.Go(func() error {
		<-sourceDone
		closeSink()
		return nil
	})
	g.Go(func() error { return applier.RunCheckpointLoop(gctx) })
	g.Go(func() error {
		defer close(sourceDone)
		var (
			batch uint64
			rows  []externalsource.RowChange
			size  int64
			last  uint64
		)
		flush := func() error {
			if len(rows) == 0 {
				return nil
			}
			batch++
			seq, err := oraclelogminer.CommitSeq(scn, batch)
			if err != nil {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("the load needs too many batches: %v", err))
			}
			if _, err := applier.Apply(gctx, &externalsource.Txn{CommitSeq: seq, Position: pos, Rows: rows, Snapshot: true}); err != nil {
				return err
			}
			rows, size, last = nil, 0, seq
			return nil
		}
		scanStart := time.Now()
		r, err := set.Scan(gctx, layouts, oracledatafile.Options{
			Charset: dict.Charset, NCharset: dict.NCharset, Workers: o.DatafileLoad.Workers, MaxLOBBytes: maxLOB,
			AssumeCommitted: assume, ProgressEvery: o.ProgressInterval,
			Progress: func(p oracledatafile.Progress) {
				if o.ProgressInterval <= 0 {
					return
				}
				secs := time.Since(scanStart).Seconds()
				log.Info(datafileLoadName+" progress", zap.Int64("blocksRead", p.Blocks), zap.Int64("blocks", p.TotalBlocks),
					zap.Int64("rowsRead", p.Rows), zap.Int64("rowsPerSecond", int64(float64(p.Rows)/secs)),
					zap.Int64("mibPerSecond", int64(float64(p.Blocks)*float64(set.BlockSize)/(1<<20)/secs)))
			},
		}, func(row *oracledatafile.Row) error {
			t := byLayout[row.Table]
			t.rows++
			cols := make([]externalsource.Column, len(t.visible))
			for i, ci := range t.visible {
				v := row.Values[ci]
				cols[i] = externalsource.Column{Name: row.Table.Columns[ci].Name, Value: v.Text, Null: v.Null, Raw: v.Raw}
				size += int64(len(v.Text))
			}
			rows = append(rows, externalsource.RowChange{SourceTable: t.source, Op: externalsource.OpInsert, After: cols})
			if int64(len(rows)) >= batchRows || size >= batchBytes {
				return flush()
			}
			return nil
		})
		if err != nil {
			var se *oracledatafile.ScanError
			var big *oracledatafile.LOBTooLargeError
			if errors.As(err, &big) && errors.As(err, &se) {
				return errors.ErrExternalSourceConvertValue.GenWithStackByArgs(fmt.Sprintf(
					"%s column %s holds a LOB of %s bytes, over the limit of %d bytes (--lob-max-bytes); "+
						"raise the limit, with the txn-entry-size-limit of TiDB, or ignore the column", se.Table, se.Column, big.Size(), maxLOB))
			}
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "datafile load")
		}
		if err := flush(); err != nil {
			return err
		}
		if err := oracleexport.CheckBlockSCN(set, r.MaxBlockSCN); err != nil {
			return err
		}
		res = r
		// done once the target holds every batch
		for applier.Persisted().CommitSeq < last {
			if err := externalsource.Wait(gctx, 100*time.Millisecond); err != nil {
				return err
			}
		}
		return errDatafileLoaded
	})
	if err := g.Wait(); err != nil && !errors.Is(err, errDatafileLoaded) {
		return nil, err
	}
	if o.DatafileLoad.store != nil {
		stats := applier.Stats()
		log.Info("oracle datafile baseline persisted", zap.Uint64("snapshotSCN", scn), zap.Uint64("skippedTxns", stats.Skipped), zap.Uint64("snapshotRowsWritten", stats.SnapshotWritten))
	}
	return res, nil
}

// pendingRowsError names the rows the copies cannot give without the
// database, by table and kind.
func pendingRowsError(pending []oracledatafile.Pending, assumed bool) error {
	advice := "the copy was taken while transactions wrote to these tables; if none did (or they all committed), " +
		"load again with --uncommitted committed and --truncate-targets, else export again with the tablespaces read-only, " +
		"or load with the database (sync --snapshot datafile)"
	if assumed {
		advice = "pieces of migrated or chained rows were copied at different times: export again while no transaction writes " +
			"to these tables, or load with the database (sync --snapshot datafile)"
	}
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
		"%d rows of the copies cannot be read without the database (%s); the other rows are written: %s",
		len(pending), oracleexport.PendingCounts(pending), advice))
}

// datafileLoadTarget is the target table of a source table, quoted as the
// target catalog holds it.
type datafileLoadTarget struct {
	source         string // OWNER.TABLE
	table          string
	stableIdentity bool
}

func datafileLoadTargets(ctx context.Context, o *Options, db *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router,
) ([]datafileLoadTarget, error) {
	t := o.target()
	out := make([]datafileLoadTarget, 0, len(mapping.Tables))
	for _, r := range mapping.Tables {
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		owner, name, err := oraclelogminer.SplitTable(r.Source)
		if err != nil {
			return nil, err
		}
		schema, table, err := t.catalogName(ctx, db, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return nil, err
		}
		out = append(out, datafileLoadTarget{
			source: owner + "." + name, table: t.quote(schema, table),
			stableIdentity: r.ExchangeType != nil && externalsource.IsRowKey(r.Key),
		})
	}
	return out, nil
}

// emptyDatafileLoadTargets checks the target tables are empty, or empties
// them: a load writes every row of the copies once.
func emptyDatafileLoadTargets(ctx context.Context, o *Options, db *sql.DB, targets []datafileLoadTarget, truncate bool) error {
	t := o.target()
	for _, target := range targets {
		var one int
		err := db.QueryRowContext(ctx, t.firstRow(target.table)).Scan(&one)
		switch {
		case err == sql.ErrNoRows:
		case err != nil:
			if strings.Contains(err.Error(), "doesn't exist") || strings.Contains(err.Error(), "does not exist") {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
					"target table %s does not exist: create it, or load with --create-target-tables", target.table))
			}
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		case truncate:
			if target.stableIdentity {
				return rowKeyIdentityResetError(target.table)
			}
			if _, err := db.ExecContext(ctx, "TRUNCATE TABLE "+target.table); err != nil {
				return errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			log.Info(datafileLoadName+" truncated a target table", zap.String("table", target.table))
		default:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"target table %s is not empty; a load needs empty targets, add --truncate-targets to empty them first", target.table))
		}
	}
	return nil
}

// checkDatafileLoadCounts compares the rows each target table holds with the
// rows the copies gave it.
func checkDatafileLoadCounts(ctx context.Context, o *Options, db *sql.DB, targets []datafileLoadTarget, copied map[string]int64) error {
	var differ []string
	for _, target := range targets {
		var n int64
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+target.table).Scan(&n); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		if n != copied[target.source] {
			differ = append(differ, fmt.Sprintf("%s: copies %d, target %d", target.table, copied[target.source], n))
			continue
		}
		log.Info(datafileLoadName+" verified a table", zap.String("table", target.source), zap.String("target", target.table),
			zap.Int64("rows", n))
	}
	if len(differ) > 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"the target tables do not hold the rows of the copies: %s", strings.Join(differ, "; ")))
	}
	return nil
}
