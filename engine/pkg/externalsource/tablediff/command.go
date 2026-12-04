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

package tablediff

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/logger"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/dialects"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/pkg/version"
)

// Exit codes of Command.Execute.
const (
	// ExitEqual means every table is equal, after a repair if one ran.
	ExitEqual = 0
	// ExitDifferent means a table differs, has source values that lost what
	// the target does not keep (Result.Lossy), or has rows that were still
	// changing.
	ExitDifferent = 1
	// ExitError means a table could not be compared.
	ExitError = 2
)

// Command holds the command line flags of a comparison that do not depend
// on the source database.
type Command struct {
	Mapping, Tables        string
	CompareFilters         string
	SkipRepairVerification bool
	// RefuseViewDefinitions applies the ordinary mapping contract before opening the source.
	RefuseViewDefinitions bool

	TiDBAddress, TiDBUser, TiDBPasswordFile string
	TiDBReadTimeout                         time.Duration
	TiDBTLSCA                               string
	// TargetURI names a target that is not MySQL compatible, such as
	// postgres://user@host:5432/db, instead of the TiDB flags.
	TargetURI, TargetPasswordFile string
	// TiDBPassword is the TiDB password when TiDBPasswordFile is empty, for
	// a comparison an applier runs.
	TiDBPassword string

	TimeZone, OutputDir                   string
	Threads, ChunkRows, Recheck, MaxDiffs int
	RecheckInterval                       time.Duration
	Fix, LOBValues                        bool
	// Scope is the --scope flag (ParseScope); Keys are the rows that recent
	// compares and Whole the tables it compares whole, which the watermark
	// comparison sets.
	Scope string
	Keys  map[string][][]externalsource.Column
	Whole map[string]bool
	// Rolling is the --rolling flag (Options.Rolling), Fingerprint the
	// --fingerprint flag.
	Rolling     int
	Fingerprint string
	// Ranges bound the compared rows by table (Options.Ranges), which the
	// watermark comparison sets.
	Ranges map[string]Range

	LogFile, LogLevel string
	// KeepLogger keeps the process logger, of the applier that runs the
	// comparison, instead of LogFile.
	KeepLogger bool
	// RowKeyGates gates the reads of the tables keyed by row hash
	// (Options.RowKeyGates).
	RowKeyGates externalsource.RowKeyGates
}

// ParseScope reads a --scope flag: full, keys, recent, or keys,recent. It
// returns what is read of the whole tables and whether the rows that
// changed lately are compared.
func ParseScope(scope string) (Scan, bool, error) {
	scan, recent := ScanNone, false
	for _, part := range strings.Split(scope, ",") {
		switch strings.TrimSpace(part) {
		case "full":
			scan = ScanRows
		case "keys":
			if scan == ScanNone {
				scan = ScanKeys
			}
		case "recent":
			recent = true
		default:
			return 0, false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"--scope must be full, keys, recent or keys,recent")
		}
	}
	if scan == ScanNone && !recent {
		return 0, false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--scope is empty")
	}
	return scan, recent, nil
}

// RegisterFlags binds the flags; tool names the command, which is also the
// default output directory.
func (c *Command) RegisterFlags(fs *flag.FlagSet, tool string) {
	fs.Bool("require-exchange-type", false, "require exchange_type soft-delete comparison and repair support; older engines reject this flag")
	fs.Bool("require-ignore-target-columns", false, "require target-owned columns support; names absent from the target are skipped")
	fs.StringVar(&c.Mapping, "mapping", "", "table mapping JSON file of the applier")
	fs.BoolVar(&c.SkipRepairVerification, "skip-repair-verification", false, "finish after repair writes without post-repair consistency reads")
	fs.StringVar(&c.CompareFilters, "compare-filters", "", "JSON file of per-source column filters used by comparison and repair")
	fs.StringVar(&c.Tables, "tables", "", "comma separated mapping sources to compare, as SCHEMA.TABLE; empty compares every table rule")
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
		"time zone the applier writes TiDB in (time-zone of its sink URI)")
	fs.StringVar(&c.OutputDir, "output-dir", tool, "directory of the fix files and of the default log file")
	fs.IntVar(&c.Threads, "threads", 4, "chunks compared at once, each with one source session and one TiDB connection")
	fs.IntVar(&c.ChunkRows, "chunk-rows", 100000, "rows per chunk, split on the first key column; 0 compares each table as one chunk")
	fs.IntVar(&c.Recheck, "recheck", 3,
		"times the differences are read again before they are reported, which drops rows still on their way through the applier")
	fs.DurationVar(&c.RecheckInterval, "recheck-interval", 5*time.Second, "pause before each recheck")
	fs.StringVar(&c.Scope, "scope", "full",
		"what is compared: full reads every column of every row; keys reads only the key columns of every row, "+
			"which the source reads from its key index, and compares whole the rows it finds missing or extra: "+
			"it finds deleted and missing rows, not rows whose other columns differ; "+
			"watermark sync-cmp also takes recent, the rows whose watermark grew since the last comparison, and keys,recent")
	fs.IntVar(&c.Rolling, "rolling", 0,
		"with --scope full, compare one N-th of the chunks of each table per run, from where the last run with this --output-dir "+
			"stopped, so that N runs compare every row without one large read; a table that cannot be split is compared whole "+
			"every N runs; 0 compares every chunk")
	fs.StringVar(&c.Fingerprint, "fingerprint", string(FingerprintOff),
		"with --scope full, compare a table keyed by one numeric column by the MD5 of its rows summed by ranges of the key "+
			"in both databases first, which sends no rows, and read row by row only the ranges that differ: on wherever the "+
			"key, column types and character set allow it; auto where it also pays, tables of 1000000 rows or more on sources "+
			"that hash natively (not Oracle before 12c); off. It costs the source the MD5 of every row")
	fs.IntVar(&c.MaxDiffs, "max-diffs", 100000, "stop comparing a table at this many differences")
	fs.BoolVar(&c.Fix, "fix", false,
		"repair the differences in TiDB: rows are read again from the source right before they are written, and compared again afterwards; "+
			"the statements run are kept in --output-dir")
	fs.BoolVar(&c.LOBValues, "include-lob-values", false,
		"write the contents of large objects into the fix files and repair logs; they show their size and SHA-256 otherwise, "+
			"and the statements that need them are left commented out of the fix files")
	fs.StringVar(&c.LogFile, "log-file", "", "log file; "+tool+".log in --output-dir by default")
	fs.StringVar(&c.LogLevel, "log-level", "info", "log level")
}

// Execute compares the tables of the mapping with the source that open
// returns: it writes one line per table to stdout, and the progress and
// failures to stderr, and returns ExitEqual, ExitDifferent or ExitError. It
// sets up the process logger. tool names the command.
func (c *Command) Execute(ctx context.Context, tool string, open func() (Source, error), stdout, stderr io.Writer) int {
	fail := func(err error) int {
		fmt.Fprintln(stderr, tool+":", externalsource.RedactError(err))
		return ExitError
	}
	if c.Mapping == "" {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--mapping is required"))
	}
	if c.TargetURI != "" && c.TiDBTLSCA != "" {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--tidb-tls-ca cannot be combined with --target-uri"))
	}
	if strings.ContainsAny(c.TimeZone, `'\`) {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid --time-zone"))
	}
	scan, recent, err := ParseScope(c.Scope)
	if err != nil {
		return fail(err)
	}
	if recent && c.Keys == nil {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--scope recent is a scope of watermark sync-cmp"))
	}
	fingerprint, err := ParseFingerprintMode(c.Fingerprint)
	if err != nil {
		return fail(err)
	}
	if c.Rolling < 0 || c.Rolling > 0 && scan != ScanRows {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--rolling must not be negative, and takes --scope full"))
	}

	if err := os.MkdirAll(c.OutputDir, 0o755); err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "create --output-dir"))
	}
	if !c.KeepLogger {
		logFile := c.LogFile
		if logFile == "" {
			logFile = filepath.Join(c.OutputDir, tool+".log")
		}
		if err := logger.InitLogger(&logger.Config{Level: c.LogLevel, File: logFile}); err != nil {
			return fail(err)
		}
		version.LogVersionInfo(strings.ReplaceAll(tool, "-", " "))
	}

	filters, err := LoadFilters(c.CompareFilters)
	if err != nil {
		return fail(err)
	}
	mapping, err := externalsource.LoadMappingConfig(c.Mapping)
	if err != nil {
		return fail(err)
	}
	if c.RefuseViewDefinitions {
		if err := mapping.RefuseDefinitions("TiBridge CE table comparison"); err != nil {
			return fail(err)
		}
	}
	if err := ValidateFilterSources(filters, mapping); err != nil {
		return fail(err)
	}
	src, err := open()
	if err != nil {
		return fail(err)
	}
	o := &Options{
		Tool: tool, Mapping: mapping, Source: src, TimeoutFlags: "--tidb-read-timeout",
		Threads: c.Threads, ChunkRows: c.ChunkRows, Recheck: c.Recheck, RecheckInterval: c.RecheckInterval,
		MaxDiffs: c.MaxDiffs, Fix: c.Fix, SkipRepairVerification: c.SkipRepairVerification, OutputDir: c.OutputDir, TimeZone: c.TimeZone, LOBValues: c.LOBValues,
		Scan: scan, Keys: c.Keys, Whole: c.Whole, ProgressInterval: 10 * time.Second,
		Rolling: c.Rolling, Fingerprint: fingerprint, Ranges: c.Ranges, Filters: filters, RowKeyGates: c.RowKeyGates,
	}
	if c.Rolling > 0 {
		if o.Cursors, err = LoadRolling(c.OutputDir); err != nil {
			return fail(err)
		}
	}
	if c.Tables != "" {
		o.Sources = strings.Split(c.Tables, ",")
	}
	if c.TargetURI != "" {
		o.TiDB, o.Dialect, err = c.openTarget(ctx, c.Threads+2)
	} else {
		o.TiDB, err = c.openTiDB(c.Threads + 2)
	}
	if err != nil {
		return fail(err)
	}
	defer o.TiDB.Close()
	targetLabel := "TiDB"
	if o.Dialect != nil {
		targetLabel = o.Dialect.Name()
	}
	o.Progress = func(p Progress) {
		fmt.Fprintf(stderr, "%s: progress phase=%s tables=%d/%d chunks=%d/%d source-rows=%d target-rows=%d written=%d deleted=%d\n",
			tool, p.Phase, p.TablesDone, p.Tables, p.ChunksDone, p.Chunks,
			p.SourceRows, p.TiDBRows, p.Written, p.Deleted)
	}
	code := ExitEqual
	for pass := 1; ; pass++ {
		results, err := Run(ctx, o)
		if err != nil {
			return fail(err)
		}
		if c.Rolling > 0 {
			MoveRolling(o.Cursors, results)
			if err := SaveRolling(c.OutputDir, o.Cursors); err != nil {
				return fail(err)
			}
		}
		var next []string
		for _, r := range results {
			fmt.Fprintln(stdout, summary(r, src.Name(), targetLabel, c.MaxDiffs))
			switch {
			case r.Err != nil:
				code = ExitError
			case c.Fix && r.Truncated:
				next = append(next, r.Source)
			case (!r.Equal() || r.Lossy()) && code == ExitEqual:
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
		fmt.Fprintf(stderr, "%s: repaired a full batch; continuing %d table(s) with remaining differences\n", tool, len(next))
		o.Sources = next
	}
}

// maxRepairPasses prevents an unbounded loop when another writer keeps
// recreating more differences than one pass can hold.
const maxRepairPasses = 1000

// summary is the line of a table; database names the source database.
func summary(r *Result, database, target string, maxDiffs int) string {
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
	found := fmt.Sprintf("%d rows missing in %s, %d rows only in %s, %d rows different (read %d %s rows, %d %s rows)",
		r.Missing, target, r.Extra, target, r.Changed, r.SourceRows, database, r.TiDBRows, target)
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
	case r.Equal() && r.Lossy():
		return fmt.Sprintf("%s: LOSSY, %d rows equal as the applier writes them", name, r.SourceRows) + scopeNote(r) + cutNote(r)
	case r.Equal():
		return fmt.Sprintf("%s: equal, %d rows", name, r.SourceRows) + scopeNote(r) + cutNote(r)
	case r.Missing+r.Extra+r.Changed == 0 && r.InFlight > 0:
		s = fmt.Sprintf("%s: CHANGING, no confirmed differences (read %d %s rows, %d %s rows)",
			name, r.SourceRows, database, r.TiDBRows, target)
	default:
		s = name + ": DIFFERENT, " + found
	}
	if r.InFlight > 0 {
		s += fmt.Sprintf("; %d rows were still changing during the last recheck, run again when replication has caught up", r.InFlight)
	}
	if r.Truncated {
		s += fmt.Sprintf("; stopped at %d differences, run again", maxDiffs)
	}
	if r.FixFile != "" {
		s += "; fix: " + r.FixFile
	}
	return s + scopeNote(r) + cutNote(r)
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

// cutNote names the columns whose values lost digits that TiDB does not
// keep, or their UTC offsets, which compare as the applier writes them, and
// how the structure of the target differs.
func cutNote(r *Result) string {
	note := func(counts map[string]int64, what string) string {
		if len(counts) == 0 {
			return ""
		}
		cols := make([]string, 0, len(counts))
		var n int64
		for col, count := range counts {
			cols = append(cols, fmt.Sprintf("%s %d", col, count))
			n += count
		}
		sort.Strings(cols)
		return fmt.Sprintf("; %d values %s: %s", n, what, strings.Join(cols, ", "))
	}
	s := note(r.Cut, "lost their digits below a microsecond, which TiDB does not keep") +
		note(r.Offsets, "lost their UTC offset, as the target holds the time point in --time-zone alone")
	if len(r.Structure) != 0 {
		s += "; structure differs: " + strings.Join(r.Structure, "; ")
	}
	return s
}

// sinkSQLMode is the sql_mode of the TiCDC MySQL sink, the default mode as
// AdjustSQLModeCompatible of pkg/sink/mysql adjusts it: a repair writes the
// values the applier writes, zero dates among them.
const sinkSQLMode = "ONLY_FULL_GROUP_BY,NO_ENGINE_SUBSTITUTION,IGNORE_SPACE,NO_AUTO_VALUE_ON_ZERO,ALLOW_INVALID_DATES"

// ReadSecret reads a password file; an empty path is no password.
func ReadSecret(path, flagName string) (string, error) {
	if path == "" {
		return "", nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read "+flagName)
	}
	return strings.TrimRight(string(b), "\r\n"), nil
}

func (c *Command) openTiDB(conns int) (*sql.DB, error) {
	password, err := ReadSecret(c.TiDBPasswordFile, "--tidb-password-file")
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
	cfg.Params = map[string]string{"time_zone": "'" + c.TimeZone + "'", "sql_mode": "'" + sinkSQLMode + "'"}
	db, err := OpenMySQLTarget(cfg, c.TiDBTLSCA)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "open TiDB")
	}
	db.SetMaxOpenConns(conns)
	return db, nil
}

// openTarget connects to the --target-uri, in the session time zone the
// applier writes it in.
func (c *Command) openTarget(ctx context.Context, conns int) (*sql.DB, sqltarget.Dialect, error) {
	u, err := url.Parse(c.TargetURI)
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, util.MaskSensitiveDataInURLError(err), "--target-uri")
	}
	if _, err := config.OracleStrictMode(u); err != nil {
		return nil, nil, err
	}
	d, ok := dialects.Of(config.GetScheme(u))
	if !ok {
		return nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--target-uri scheme " + u.Scheme + " is not supported")
	}
	if c.TargetPasswordFile != "" {
		password, err := ReadSecret(c.TargetPasswordFile, "--target-password-file")
		if err != nil {
			return nil, nil, err
		}
		u.User = url.UserPassword(u.User.Username(), password)
	}
	q := u.Query()
	q.Set("time-zone", c.TimeZone)
	u.RawQuery = q.Encode()
	cfg, driverURI, err := sqltarget.NewConfig(u, "", sqltarget.Options{WallClockTimeZone: true})
	if err != nil {
		return nil, nil, err
	}
	cfg.WorkerCount = conns
	db, err := d.Open(ctx, driverURI, cfg)
	return db, d, err
}
