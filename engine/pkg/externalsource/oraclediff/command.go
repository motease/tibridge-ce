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

package oraclediff

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/ticdc/pkg/logger"
	"github.com/pingcap/ticdc/pkg/version"
	go_ora "github.com/sijms/go-ora/v2"
)

// Exit codes of Command.Execute.
const (
	// ExitEqual means every table is equal, after a repair if one ran.
	ExitEqual = 0
	// ExitDifferent means a table differs or has rows that were still
	// changing.
	ExitDifferent = 1
	// ExitError means a table could not be compared.
	ExitError = 2
)

// Command is the oracle-diff command line.
type Command struct {
	Mapping, Tables        string
	CompareFilters         string
	SkipRepairVerification bool
	// BaseTablesOnly restricts the source objects for the CE table command.
	BaseTablesOnly bool

	OracleAddress, OracleService, OracleUser, OraclePasswordFile, OraclePDB string
	OracleReadTimeout                                                       time.Duration
	// Programmatic source admission for a shared View fusion repair.
	OracleConnectionAdmission func(context.Context) (func(), error)
	OracleBeforeLogin         func(context.Context) error

	TiDBAddress, TiDBUser, TiDBPasswordFile string
	TiDBReadTimeout                         time.Duration
	TiDBTLSCA                               string
	// TargetURI names a target that is not TiDB, such as
	// postgres://user@host:5432/db, instead of the TiDB flags.
	TargetURI, TargetPasswordFile string

	TimeZone, OutputDir                   string
	Threads, ChunkRows, Recheck, MaxDiffs int
	RecheckInterval                       time.Duration
	Fix                                   bool
	LOBMaxBytes                           int64
	LOBValues                             bool
	// Scope is the --scope flag (tablediff.ParseScope); Keys are the rows
	// that recent compares and Whole the tables it compares whole, which the
	// watermark comparison sets.
	Scope string
	Keys  map[string][][]externalsource.Column
	Whole map[string]bool
	// Rolling is the --rolling flag (Options.Rolling), Fingerprint the
	// --fingerprint flag (Options.Fingerprint).
	Rolling     int
	Fingerprint string
	// Ranges bound the compared rows by table (Options.Ranges).
	Ranges map[string]tablediff.Range

	LogFile, LogLevel string
	// TiDBPassword is the TiDB password when TiDBPasswordFile is empty, and
	// KeepLogger keeps the process logger instead of LogFile, for a
	// comparison an applier runs.
	TiDBPassword string
	KeepLogger   bool
	// RowKeySCN is Options.RowKeySCN.
	RowKeySCN uint64
	// ViewClock is Options.ViewClock.
	ViewClock func(ctx context.Context, owner, name string, columns []string) (*ViewClock, error)
	// ViewSliceColumns is the --view-slice-column flag (Options.ViewSlices),
	// and ViewSlice is Options.ViewSlice.
	ViewSliceColumns      string
	ViewSlice             func(ctx context.Context, rule externalsource.TableRule) (string, error)
	ViewStreamOuterFilter bool
	// DatafileDir compares with the copies of an export directory instead
	// of Oracle (Options.Datafile); DatafileUncommitted is fail or
	// committed, DatafileSortMB the memory that sorts their rows.
	DatafileDir, DatafileUncommitted string
	DatafileWorkers                  int
	DatafileSortMB                   int64
	// AsOfSCN is the --as-of-scn flag (Options.AsOfSCN).
	AsOfSCN uint64
	// HandoffSCN is a programmatic-only repair of stopped View targets. The
	// caller holds the watermark writer stopped until checkpoint replacement.
	// Public --as-of-scn remains read-only.
	HandoffSCN uint64
	Shards     *ShardProgress
}

// RegisterFlags binds the command line flags of oracle-diff.
func (c *Command) RegisterFlags(fs *flag.FlagSet) {
	fs.Bool("require-exchange-type", false, "require exchange_type soft-delete comparison and repair support; older engines reject this flag")
	fs.Bool("require-ignore-target-columns", false, "require target-owned columns support; names absent from the target are skipped")
	fs.StringVar(&c.Mapping, "mapping", "", "table mapping JSON file of the applier")
	fs.BoolVar(&c.SkipRepairVerification, "skip-repair-verification", false, "finish after repair writes without post-repair consistency reads")
	fs.StringVar(&c.CompareFilters, "compare-filters", "", "JSON file of per-source column filters used by comparison and repair")
	fs.StringVar(&c.Tables, "tables", "", "comma separated mapping sources to compare, as OWNER.TABLE; empty compares every table rule")
	fs.StringVar(&c.OracleAddress, "oracle-address", "", "Oracle host:port")
	fs.StringVar(&c.OracleService, "oracle-service", "", "Oracle service: the CDB root with --oracle-pdb, or the database of the tables")
	fs.StringVar(&c.OracleUser, "oracle-user", "", "Oracle user that can read the mapped tables and Views")
	fs.StringVar(&c.OraclePasswordFile, "oracle-password-file", "", "file containing the Oracle password")
	fs.StringVar(&c.OraclePDB, "oracle-pdb", "", "pluggable database of the tables when --oracle-service is the CDB root")
	fs.DurationVar(&c.OracleReadTimeout, "oracle-read-timeout", 30*time.Minute,
		"longest wait for one network read or write of an Oracle session; it must exceed the time the slowest table or View "+
			"takes to return its first row, which for an aggregate View is the whole aggregation")
	fs.StringVar(&c.TiDBAddress, "tidb-address", "127.0.0.1:4000", "TiDB host:port")
	fs.StringVar(&c.TiDBUser, "tidb-user", "root", "TiDB user")
	fs.StringVar(&c.TiDBPasswordFile, "tidb-password-file", "", "file containing the TiDB password; empty for none")
	fs.StringVar(&c.TiDBTLSCA, "tidb-tls-ca", "", "PEM CA file; require TLS and verify the MySQL or TiDB target certificate")
	fs.DurationVar(&c.TiDBReadTimeout, "tidb-read-timeout", 2*time.Minute,
		"longest wait for one network read or write of a TiDB connection; a lost or partitioned connection fails after it and is retried")
	fs.StringVar(&c.TargetURI, "target-uri", "",
		"target that is not TiDB, as the sink URI of the applier without its password, for example "+
			"postgres://user@host:5432/db?sslmode=disable; the --tidb flags are used when empty")
	fs.StringVar(&c.TargetPasswordFile, "target-password-file", "", "file containing the password of the --target-uri user")
	fs.StringVar(&c.TimeZone, "time-zone", "UTC",
		"time zone the applier writes TiDB in (time-zone of its sink URI); only TIMESTAMP columns depend on it")
	fs.StringVar(&c.OutputDir, "output-dir", "oracle-diff", "directory of the fix files and of the default log file")
	fs.IntVar(&c.Threads, "threads", 4, "chunks compared at once, each with one Oracle session and one TiDB connection")
	fs.IntVar(&c.ChunkRows, "chunk-rows", 100000, "approximate rows per chunk, split on the first key column or the public slice column of a durable SCN shard; equal slice values stay together; 0 compares each table as one chunk")
	fs.IntVar(&c.Recheck, "recheck", 3,
		"times the differences are read again before they are reported, which drops rows still on their way through the applier")
	fs.DurationVar(&c.RecheckInterval, "recheck-interval", 5*time.Second, "pause before each recheck")
	fs.IntVar(&c.MaxDiffs, "max-diffs", 100000, "stop comparing a table at this many differences")
	fs.IntVar(&c.Rolling, "rolling", 0,
		"with --scope full, compare one N-th of the chunks of each table per run, from where the last run with this --output-dir "+
			"stopped, so that N runs compare every row without one large read; a View is compared whole every N runs; "+
			"0 compares every chunk")
	fs.StringVar(&c.Fingerprint, "fingerprint", string(tablediff.FingerprintOff),
		"with --scope full, compare a table keyed by one NUMBER column by the MD5 of its rows summed by ranges of the key "+
			"in Oracle and in TiDB first, which sends no rows, and read row by row only the ranges that differ: on wherever the "+
			"key, column types and character set allow it; auto where it also pays, tables of 1000000 rows or more on Oracle 12c "+
			"and later, which hash natively; off. It costs the Oracle server the MD5 of every row")
	fs.StringVar(&c.Scope, "scope", "full",
		"what is compared: full reads every column of every row; keys reads only the key columns of every row, "+
			"which Oracle reads from its key index, and compares whole the rows it finds missing or extra: "+
			"it finds deleted and missing rows, not rows whose other columns differ")
	fs.BoolVar(&c.Fix, "fix", false,
		"repair the differences in TiDB: rows are read again from Oracle right before they are written, and compared again afterwards; "+
			"the statements run are kept in --output-dir")
	fs.Int64Var(&c.LOBMaxBytes, "lob-max-bytes", oraclelogminer.DefaultLOBMaxBytes,
		"largest CLOB, NCLOB or BLOB value compared, as --lob-max-bytes of the applier; a larger one fails its table")
	fs.BoolVar(&c.LOBValues, "include-lob-values", false,
		"write CLOB, NCLOB and BLOB values into the fix files and repair logs; they show their size and SHA-256 otherwise, "+
			"and the statements that need them are left commented out of the fix files")
	fs.StringVar(&c.DatafileDir, "datafile-dir", "",
		"compare with the export directory of the DBA export script (oradul_export.sql) instead of Oracle: the rows come from its "+
			"datafile copies, as datafile-load reads them, and no Oracle connection is made, so the --oracle flags are not needed; "+
			"it tells whether the target holds the tables as the export holds them, compares every row in one pass over the copies, "+
			"and takes --scope full without --fix, --recheck, --rolling or --fingerprint")
	fs.StringVar(&c.DatafileUncommitted, "datafile-uncommitted", "fail",
		"with --datafile-dir, what a row held by a transaction during the copy is: fail fails its table, committed takes it as committed "+
			"(as --uncommitted of datafile-load; automatic for the copies of read-only tablespaces)")
	fs.IntVar(&c.DatafileWorkers, "datafile-workers", 0, "with --datafile-dir, goroutines that parse the blocks of the copies; 0 is the number of CPUs")
	fs.Int64Var(&c.DatafileSortMB, "datafile-sort-memory", DefaultSortMemory>>20,
		"with --datafile-dir, MiB of rows of the copies sorted in memory; more are sorted in runs in --output-dir")
	fs.Uint64Var(&c.AsOfSCN, "as-of-scn", 0,
		"read Oracle as of this SCN (flashback query): compares the target of a load of a point in time, such as an export "+
			"(the scn of its view.json or handoff.json), with Oracle as it was then; the undo must still hold that SCN; "+
			"no rechecks, and without --fix")
	fs.StringVar(&c.ViewSliceColumns, "view-slice-column", "",
		"comma separated OWNER.VIEW=COLUMN, or COLUMN for every other View: the column a View keyed by row hash (_cdc_row_key) "+
			"is compared by ranges of, each read from Oracle by the index of the column and repaired before the next one, "+
			"instead of whole at once; empty takes the one column the View applier slices the View by. The column holds numbers "+
			"or text of a binary collation, and its target has 100000 rows or more and an index that starts with it")
	fs.StringVar(&c.LogFile, "log-file", "", "log file; oracle-diff.log in --output-dir by default")
	fs.StringVar(&c.LogLevel, "log-level", "info", "log level")
}

// Execute compares the tables of the mapping: it writes one line per table to
// stdout, and the progress and failures to stderr, and returns ExitEqual,
// ExitDifferent or ExitError. It sets up the process logger.
func (c *Command) Execute(ctx context.Context, stdout, stderr io.Writer) int {
	fail := func(err error) int {
		fmt.Fprintln(stderr, "oracle-diff:", externalsource.RedactError(err))
		return ExitError
	}
	if c.DatafileDir != "" {
		if err := c.checkDatafile(); err != nil {
			return fail(err)
		}
	} else if c.Mapping == "" || c.OracleAddress == "" || c.OracleService == "" || c.OracleUser == "" || c.OraclePasswordFile == "" {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"--mapping, --oracle-address, --oracle-service, --oracle-user and --oracle-password-file are required"))
	}
	if c.AsOfSCN != 0 && (c.Fix || c.DatafileDir != "" || c.RowKeySCN != 0 || c.TargetURI != "") {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"--as-of-scn reads Oracle as it was: it takes neither --fix, --datafile-dir nor --target-uri"))
	}
	if err := c.checkHandoffSCN(); err != nil {
		return fail(err)
	}
	if c.TargetURI != "" && c.TiDBTLSCA != "" {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--tidb-tls-ca cannot be combined with --target-uri"))
	}
	if c.TargetURI != "" {
		return c.executeTarget(ctx, stdout, stderr)
	}
	if strings.ContainsAny(c.TimeZone, `'\`) {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid --time-zone"))
	}
	if err := os.MkdirAll(c.OutputDir, 0o755); err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "create --output-dir"))
	}
	if !c.KeepLogger {
		logFile := c.LogFile
		if logFile == "" {
			logFile = filepath.Join(c.OutputDir, "oracle-diff.log")
		}
		if err := logger.InitLogger(&logger.Config{Level: c.LogLevel, File: logFile}); err != nil {
			return fail(err)
		}
		version.LogVersionInfo("oracle diff")
	}

	scan, recent, err := tablediff.ParseScope(c.Scope)
	if err != nil {
		return fail(err)
	}
	if recent && c.Keys == nil {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--scope recent is a scope of watermark sync-cmp"))
	}
	fingerprint, err := tablediff.ParseFingerprintMode(c.Fingerprint)
	if err != nil {
		return fail(err)
	}
	if c.Rolling < 0 || c.Rolling > 0 && scan != tablediff.ScanRows {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--rolling must not be negative, and takes --scope full"))
	}
	filters, err := tablediff.LoadFilters(c.CompareFilters)
	if err != nil {
		return fail(err)
	}
	mapping, err := externalsource.LoadMappingConfig(c.Mapping)
	if err != nil {
		return fail(err)
	}
	if c.BaseTablesOnly {
		if err := mapping.RefuseDefinitions("TiBridge CE table comparison"); err != nil {
			return fail(err)
		}
	}
	if err := tablediff.ValidateFilterSources(filters, mapping); err != nil {
		return fail(err)
	}
	o := &Options{
		Shards: c.Shards, Mapping: mapping, BaseTablesOnly: c.BaseTablesOnly, PDB: c.OraclePDB, Threads: c.Threads, ChunkRows: c.ChunkRows,
		Recheck: c.Recheck, RecheckInterval: c.RecheckInterval, MaxDiffs: c.MaxDiffs, Fix: c.Fix, SkipRepairVerification: c.SkipRepairVerification,
		OutputDir: c.OutputDir, TimeZone: c.TimeZone, ProgressInterval: 10 * time.Second,
		LOBMaxBytes: c.LOBMaxBytes, LOBValues: c.LOBValues, Scan: scan, Keys: c.Keys, Whole: c.Whole,
		Rolling: c.Rolling, Fingerprint: fingerprint, Ranges: c.Ranges, Filters: filters, ViewClock: c.ViewClock, RowKeySCN: c.RowKeySCN,
		ViewSlice: c.ViewSlice, ViewStreamOuterFilter: c.ViewStreamOuterFilter,
	}
	if o.ViewSlices, err = viewSlices(mapping, c.ViewSliceColumns); err != nil {
		return fail(err)
	}
	if c.Rolling > 0 {
		if o.Cursors, err = tablediff.LoadRolling(c.OutputDir); err != nil {
			return fail(err)
		}
	}
	if c.Tables != "" {
		o.Sources = strings.Split(c.Tables, ",")
	}
	if c.AsOfSCN != 0 {
		// the rows as of an SCN do not change
		o.Recheck, o.AsOfSCN = 0, c.AsOfSCN
	}
	if c.HandoffSCN != 0 {
		// One worker and one source session per admitted repair. A LOB worker
		// must not hold one slot while waiting for a second source connection.
		o.Recheck, o.AsOfSCN, o.Threads, o.SerialRepair = 0, c.HandoffSCN, 1, true
		o.TargetWritersStopped, o.SpillRowKeyRows = true, true
	}
	if c.DatafileDir != "" {
		o.Recheck = 0
		o.Datafile = &Datafile{
			Dir: c.DatafileDir, AssumeCommitted: c.DatafileUncommitted == "committed",
			Workers: c.DatafileWorkers, SortMemory: c.DatafileSortMB << 20,
		}
	} else {
		if o.Oracle, err = c.openOracle(c.sessions(), prefetchRows, false); err != nil {
			return fail(err)
		}
		defer o.Oracle.Close()
		lobsAfterRows, err := oraclelogminer.LOBsAfterRows(ctx, o.Oracle)
		if err != nil {
			return fail(oracleError(err, "read the server version"))
		}
		if o.OracleLOB, err = c.openOracle(c.sessions(), oraclelogminer.LOBFetchRows(c.LOBMaxBytes, prefetchRows), lobsAfterRows); err != nil {
			return fail(err)
		}
		defer o.OracleLOB.Close()
	}
	if o.TiDB, err = c.openTiDB(c.sessions() + 2); err != nil {
		return fail(err)
	}
	defer o.TiDB.Close()
	o.Progress = func(p Progress) {
		fmt.Fprintf(stderr, "oracle-diff: progress phase=%s tables=%d/%d chunks=%d/%d source-rows=%d target-rows=%d written=%d deleted=%d\n",
			p.Phase, p.TablesDone, p.Tables, p.ChunksDone, p.Chunks,
			p.OracleRows, p.TiDBRows, p.Written, p.Deleted)
	}
	code := ExitEqual
	for pass := 1; ; pass++ {
		results, err := Run(ctx, o)
		if err != nil {
			return fail(err)
		}
		if c.Rolling > 0 {
			moveRolling(o.Cursors, results)
			if err := tablediff.SaveRolling(c.OutputDir, o.Cursors); err != nil {
				return fail(err)
			}
		}
		var next []string
		for _, r := range results {
			fmt.Fprintln(stdout, summary(r, c.MaxDiffs))
			switch {
			case r.Err != nil:
				code = ExitError
			case c.Fix && r.Truncated && r.Written+r.Deleted > 0:
				next = append(next, r.Source)
			case !r.Equal() && code == ExitEqual:
				code = ExitDifferent
			}
		}
		if code == ExitError || len(next) == 0 {
			return code
		}
		if pass >= maxRepairPasses {
			return fail(errors.ErrExternalSourceDiff.GenWithStackByArgs(
				fmt.Sprintf("repair still exceeds --max-diffs after %d passes", pass)))
		}
		fmt.Fprintf(stderr, "oracle-diff: repaired a full batch; continuing %d table(s) with remaining differences\n", len(next))
		o.Sources = next
	}
}

// checkDatafile refuses what a comparison with the copies cannot do.
func (c *Command) checkDatafile() error {
	invalid := func(why string) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--datafile-dir " + why)
	}
	switch {
	case c.Mapping == "":
		return invalid("needs --mapping")
	case c.TargetURI != "":
		return invalid("compares with TiDB only, not --target-uri")
	case c.Fix:
		return invalid("does not repair: apply the fix files, or load the export again (datafile-load --truncate-targets)")
	case c.Scope != "full" || c.Keys != nil || c.Whole != nil || c.Ranges != nil || c.CompareFilters != "":
		return invalid("compares every row: it takes --scope full")
	case c.Rolling != 0:
		return invalid("compares every row in one pass: it does not take --rolling")
	case c.Fingerprint != "" && c.Fingerprint != string(tablediff.FingerprintOff):
		return invalid("reads the rows of the copies: it does not take --fingerprint")
	case c.RowKeySCN != 0:
		return invalid("holds the tables as of the export: it does not take a row key SCN")
	case c.DatafileUncommitted != "fail" && c.DatafileUncommitted != "committed":
		return invalid("takes --datafile-uncommitted fail or committed")
	case c.DatafileSortMB < 16:
		return invalid("needs --datafile-sort-memory of 16 MiB or more")
	}
	return nil
}

// maxRepairPasses prevents an unbounded loop when another writer keeps
// recreating more differences than one pass can hold.
const maxRepairPasses = 1000

// summary is the line of a table.
// viewSlices parses --view-slice-column into Options.ViewSlices.
func viewSlices(m *externalsource.MappingConfig, flag string) (map[string]string, error) {
	if strings.TrimSpace(flag) == "" {
		return nil, nil
	}
	out := map[string]string{}
	for _, item := range strings.Split(flag, ",") {
		name, column, ok := strings.Cut(item, "=")
		if !ok {
			name, column = "", name
		}
		column = strings.TrimSpace(column)
		if column == "" {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("--view-slice-column %q names no column", item))
		}
		if ok {
			sources, err := selectSources(m, []string{name})
			if err != nil {
				return nil, err
			}
			name = sources[0]
		}
		out[name] = column
	}
	return out, nil
}

func summary(r *Result, maxDiffs int) string {
	name := r.Source
	if r.Target != "" {
		name += " -> " + r.Target
	}
	if r.Err != nil {
		s := name + ": ERROR " + externalsource.RedactError(r.Err).Error()
		if r.RepairLog != "" {
			s += "; statements run: " + r.RepairLog
		}
		return s
	}
	read := "Oracle rows"
	if r.Copies {
		read = "rows of the copies"
	}
	found := fmt.Sprintf("%d rows missing in TiDB, %d rows only in TiDB, %d rows different (read %d %s, %d TiDB rows)",
		r.Missing, r.Extra, r.Changed, r.OracleRows, read, r.TiDBRows)
	var s string
	switch {
	case r.Repaired:
		s = fmt.Sprintf("%s: REPAIRED %s: wrote %d rows, deleted %d rows", name, found, r.Written, r.Deleted)
		if r.Remaining > 0 {
			s += fmt.Sprintf(", %d rows still differ", r.Remaining)
		}
		if r.RepairLog != "" {
			s += "; statements run: " + r.RepairLog
		}
	case r.Equal():
		return fmt.Sprintf("%s: equal, %d rows", name, r.OracleRows) + scopeNote(r) + roundedNote(r) + structureNote(r)
	case r.Missing+r.Extra+r.Changed == 0 && r.InFlight > 0:
		s = fmt.Sprintf("%s: CHANGING, no confirmed differences (read %d Oracle rows, %d TiDB rows)",
			name, r.OracleRows, r.TiDBRows)
	default:
		s = name + ": DIFFERENT, " + found
	}
	s += changedNote(r)
	if r.InFlight > 0 {
		s += fmt.Sprintf("; %d rows were still changing during the last recheck, run again when replication has caught up", r.InFlight)
	}
	if r.Lossy > 0 {
		s += fmt.Sprintf("; %d rows hold Oracle numbers that their target columns cannot hold exactly, which no repair fixes", r.Lossy)
	}
	if r.Truncated {
		s += fmt.Sprintf("; stopped at %d differences, run again", maxDiffs)
	}
	if r.FixFile != "" {
		s += "; fix: " + r.FixFile
	}
	return s + scopeNote(r) + roundedNote(r) + structureNote(r)
}

// changedNote names the columns the rows different differ in and, of a
// View that reads the clock, those whose values change with time alone.
func changedNote(r *Result) string {
	if len(r.ChangedColumns) == 0 {
		return ""
	}
	cols := make([]string, 0, len(r.ChangedColumns))
	for col := range r.ChangedColumns {
		cols = append(cols, col)
	}
	sort.Slice(cols, func(a, b int) bool {
		if ca, cb := r.ChangedColumns[cols[a]], r.ChangedColumns[cols[b]]; ca != cb {
			return ca > cb
		}
		return cols[a] < cols[b]
	})
	parts := make([]string, len(cols))
	for i, col := range cols {
		parts[i] = fmt.Sprintf("%s (%d rows)", col, r.ChangedColumns[col])
	}
	s := "; columns that differ: " + strings.Join(parts, ", ")
	c := r.Clock
	if c == nil {
		return s
	}
	clock := strings.Join(c.Clock, ", ")
	timed := 0
	for _, col := range cols {
		if slices.Contains(c.Columns, col) {
			timed++
		}
	}
	switch {
	case timed == len(cols) && r.Missing+r.Extra == 0:
		s += "; time-dependent only: these columns compute from the clock (" + clock + ") and change with time alone; " +
			"the View applier reads such a View again whole every --view-clock-refresh, so rows that changed since " +
			"its last read differ until its next one, which is no replication loss"
	case timed > 0:
		s += "; time-dependent: " + strings.Join(c.Columns, ", ") + " compute from the clock (" + clock +
			") and change with time alone"
		if c.Traced {
			s += "; the other differences are not explained by the clock"
		}
	case !c.Traced:
		s += "; the View reads the clock (" + clock + "): the columns that compute from it change with time alone"
	}
	return s
}

// scopeNote tells what of a table was compared when it was not every row
// whole.
func scopeNote(r *Result) string {
	var s string
	if r.KeysOnly {
		s = "; key columns only"
	}
	if r.KeySums {
		s += fmt.Sprintf(", summed by ranges in the databases, %d ranges read", r.RangesRead)
	}
	if r.Fingerprinted {
		s += fmt.Sprintf("; rows fingerprinted by ranges in the databases, %d ranges read", r.RangesRead)
	}
	if r.NoFingerprint != "" {
		s += "; compared row by row, without fingerprints: " + r.NoFingerprint
	}
	if r.KeyRows > 0 {
		s += fmt.Sprintf("; %d changed rows compared whole", r.KeyRows)
	}
	if r.NotDue {
		s += "; not its turn in this rolling run"
	}
	if r.Slice != "" {
		s += "; rolling: " + r.Slice
	}
	return s
}

// structureNote names how the target table differs from the structure of
// the Oracle table.
func structureNote(r *Result) string {
	if len(r.Structure) == 0 {
		return ""
	}
	return "; structure differs: " + strings.Join(r.Structure, "; ")
}

// roundedNote names the columns whose numbers were rounded to the scale of
// their target column, which compare as the applier writes them.
func roundedNote(r *Result) string {
	if len(r.Rounded) == 0 {
		return ""
	}
	cols := make([]string, 0, len(r.Rounded))
	var n int64
	for col, count := range r.Rounded {
		cols = append(cols, fmt.Sprintf("%s %d", col, count))
		n += count
	}
	sort.Strings(cols)
	return fmt.Sprintf("; %d values rounded to the scale of their target columns, which keep fewer fractional digits: %s",
		n, strings.Join(cols, ", "))
}

func readSecret(path, flagName string) (string, error) {
	if path == "" {
		return "", nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read "+flagName)
	}
	return strings.TrimRight(string(b), "\r\n"), nil
}

// prefetchRows is how many rows an Oracle session fetches per round trip;
// go-ora fetches 25 by default.
const prefetchRows = 1000

// openOracle opens the sessions of the Oracle user; lobsAfterRows is
// oraclelogminer.LOBsAfterRows of the server.
// sessions is how many sessions a run keeps of a database: one a thread,
// and one a repair worker with --fix (startRepairs), as a thread that hands
// a chunk to the repairs keeps its session meanwhile.
func (c *Command) sessions() int {
	if c.Fix {
		return c.Threads + repairWorkers(c.Threads)
	}
	return c.Threads
}

func (c *Command) openOracle(conns, fetchRows int, lobsAfterRows bool) (*sql.DB, error) {
	password, err := readSecret(c.OraclePasswordFile, "--oracle-password-file")
	if err != nil {
		return nil, err
	}
	host, port, err := net.SplitHostPort(c.OracleAddress)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "--oracle-address must be host:port")
	}
	portNum, err := strconv.Atoi(port)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "--oracle-address must be host:port")
	}
	options := map[string]string{
		"CONNECTION TIMEOUT": "10",
		"TIMEOUT":            strconv.Itoa(max(1, int(c.OracleReadTimeout.Seconds()))),
		"PREFETCH_ROWS":      strconv.Itoa(fetchRows),
	}
	if lobsAfterRows {
		options["LOB FETCH"] = "POST"
	}
	db, err := oraclelogminer.OpenDBAdmitted(go_ora.BuildUrl(host, portNum, c.OracleService, c.OracleUser, password, options), c.OracleConnectionAdmission, c.OracleBeforeLogin)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "open Oracle")
	}
	db.SetMaxOpenConns(conns)
	// Workers keep their sessions; a session closed after a failure may be
	// broken and must not be handed to the retry.
	db.SetMaxIdleConns(0)
	return db, nil
}

func (c *Command) openTiDB(conns int) (*sql.DB, error) {
	password, err := readSecret(c.TiDBPasswordFile, "--tidb-password-file")
	if err != nil {
		return nil, err
	}
	if c.TiDBPasswordFile == "" {
		password = c.TiDBPassword
	}
	cfg := mysql.NewConfig()
	cfg.Net, cfg.Addr, cfg.User, cfg.Passwd = "tcp", c.TiDBAddress, c.TiDBUser, password
	cfg.Timeout = 10 * time.Second
	cfg.ReadTimeout, cfg.WriteTimeout = c.TiDBReadTimeout, c.TiDBReadTimeout
	// Values come back in the text protocol, formatted by TiDB.
	cfg.InterpolateParams = true
	cfg.Params = map[string]string{"time_zone": "'" + c.TimeZone + "'"}
	db, err := tablediff.OpenMySQLTarget(cfg, c.TiDBTLSCA)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "open TiDB")
	}
	db.SetMaxOpenConns(conns)
	return db, nil
}

func (c *Command) checkHandoffSCN() error {
	if c.HandoffSCN != 0 && (!c.Fix || c.Scope != "full" || c.TargetURI != "" || c.DatafileDir != "" || c.AsOfSCN != 0 || c.RowKeySCN != 0) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("shared View handoff requires stopped-target full repair to MySQL/TiDB at one SCN")
	}
	return nil
}
