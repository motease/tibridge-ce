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
	"database/sql"
	"flag"
	"fmt"
	"math/big"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/damengdriver"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/damengdsn"
	"github.com/pingcap/ticdc/pkg/externalsource/mssqlcdc"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/externalsource/parallelsnapshot"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"github.com/pingcap/ticdc/pkg/externalsource/watermark"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/types"
	"go.uber.org/zap"
)

// The databases the watermark source reads (--wm-type).
const (
	WatermarkMySQL    = "mysql"
	WatermarkPostgres = "postgres"
	WatermarkMSSQL    = "mssql"
	WatermarkOracle   = "oracle"
	WatermarkDameng   = "dameng"
)

// WatermarkOptions configure the watermark source: a snapshot, then the
// rows whose watermark column grew, read by queries.
type WatermarkOptions struct {
	Type         string
	Address      string
	Database     string
	User         string
	PasswordFile string
	TLS          string
	TLSCA        string
	SSLMode      string
	ReadTimeout  time.Duration
	// Shared View fusion charges SELECT polling to the same physical source
	// connection budget as discovery, exact reads and handoff repair.
	OracleConnectionAdmission func(context.Context) (func(), error)
	OracleBeforeLogin         func(context.Context) error

	PollInterval       time.Duration
	MaxPollInterval    time.Duration
	SafetyLag          time.Duration
	OpenTxnMaxWait     time.Duration
	FullCompareMaxRows int64
	WholeReadInterval  time.Duration
	KeySweepInterval   time.Duration
	BatchRows          int
	// HiddenVersion captures the large tables without a watermark column
	// by the hidden row version of Oracle and PostgreSQL, a whole scan every
	// VersionInterval.
	HiddenVersion   bool
	VersionInterval time.Duration
	// SnapshotFrom and SnapshotTo bound, by their watermarks, the rows the
	// snapshot copies of the tables with one (--wm-snapshot-from/-to).
	SnapshotFrom, SnapshotTo string
	// CacheAggregates computes the Views that aggregate one base table from
	// the cached rows of the table (View pipelines).
	CacheAggregates bool
}

func (o *WatermarkOptions) registerFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.Type, "wm-type", "", "source database: mysql, postgres, mssql, oracle or dameng")
	fs.StringVar(&o.Address, "wm-address", "", "source host:port")
	fs.StringVar(&o.Database, "wm-database", "",
		"postgres and mssql: database of the tables; oracle: service of the database of the tables (the PDB service of a CDB)")
	fs.StringVar(&o.User, "wm-user", "", "source user that can read the mapped tables")
	fs.StringVar(&o.PasswordFile, "wm-password-file", "", "file containing the password of the user")
	fs.StringVar(&o.TLS, "wm-tls", "", "mysql and mssql: TLS to the server: empty for none, verify, or skip-verify")
	fs.StringVar(&o.TLSCA, "wm-tls-ca", "", "mysql and mssql: PEM file of the CA that verifies the server certificate")
	fs.StringVar(&o.SSLMode, "wm-pg-sslmode", "prefer", "postgres: disable, allow, prefer, require, verify-ca or verify-full")
	fs.DurationVar(&o.ReadTimeout, "wm-read-timeout", 30*time.Minute,
		"mysql and oracle: network read timeout of the source sessions, which must exceed the time a query takes to its first row")
	fs.StringVar(&o.SnapshotFrom, "wm-snapshot-from", "",
		"the snapshot copies only the rows whose watermark is at least this, as \"2025-01-01\" or \"2025-01-01 08:00:00\" in the "+
			"clock of the column (or a number for a number watermark); snapshot_from of a mapping rule replaces it for its table. "+
			"Tables without a watermark column are copied whole; a row before it comes once it changes")
	fs.StringVar(&o.SnapshotTo, "wm-snapshot-to", "",
		"the snapshot copies only the rows whose watermark is at most this, and the polling starts after it: the rows after it "+
			"come from the first windows; empty, or later than the newest watermark, polls from now as without it")
	o.registerPollFlags(fs)
}

// snapshotBound turns a bound of the rows a snapshot copies into watermark
// text of a strategy: a time, a day being its midnight, or a number; empty
// stays empty.
func snapshotBound(s watermark.Strategy, digits int, text string) (string, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return "", nil
	}
	if s.Type == watermark.MarkNumber {
		if _, ok := new(big.Rat).SetString(text); !ok {
			return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("snapshot bound %q is not a number", text))
		}
		return text, nil
	}
	for _, layout := range []string{"2006-01-02 15:04:05.999999999", "2006-01-02T15:04:05.999999999", "2006-01-02"} {
		if t, err := time.Parse(layout, text); err == nil {
			return watermark.FormatMarkTime(t, digits), nil
		}
	}
	return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
		"snapshot bound %q is not a time such as 2025-01-01 or 2025-01-01 08:00:00", text))
}

// boundsApply reports whether bounds are of the type of a watermark: a range
// of times does not bound a number watermark, which is copied whole.
func boundsApply(s watermark.Strategy, bounds ...string) bool {
	if s.Type == watermark.MarkVersion {
		// a hidden version is no time, and bounds no copy
		return false
	}
	if s.Type != watermark.MarkNumber {
		return true
	}
	for _, b := range bounds {
		if _, ok := new(big.Rat).SetString(strings.TrimSpace(b)); b != "" && !ok {
			return false
		}
	}
	return true
}

// WatermarkRange bounds the compared rows of a table by its watermark
// column (tablediff.Range).
type WatermarkRange struct{ Column, From, To string }

// WatermarkRanges returns, by mapping source, the rows a comparison of a
// watermark capture compares: those whose watermark is from the start of
// the snapshot of the table (snapshot_from of its rule) or from, and up to
// to, empty for open; the rows after a snapshot of a range come from the
// polling, and are compared too. A table the capture copies whole, without
// a watermark or a small one with a number key alone, has none.
func WatermarkRanges(ctx context.Context, w *WatermarkOptions, timeZone string, lobMaxBytes int64,
	mapping *externalsource.MappingConfig, sources []string, from, to string, wholeMaxRows int64,
) (_ map[string]WatermarkRange, err error) {
	need := from != "" || to != ""
	for _, r := range mapping.Tables {
		need = need || r.SnapshotFrom != ""
	}
	if !need {
		return nil, nil
	}
	loc, err := util.GetTimezone(timeZone)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "invalid --time-zone "+timeZone)
	}
	d, err := openWatermarkSource(w, loc, "ticdc-watermark-diff", lobMaxBytes, 1)
	if err != nil {
		return nil, err
	}
	defer d.Close()
	defer func() { err = d.Classify(err) }()
	lastTwo := func(s string) string {
		parts := strings.Split(strings.ToUpper(strings.TrimSpace(s)), ".")
		return strings.Join(parts[max(0, len(parts)-2):], ".")
	}
	wanted := make(map[string]bool, len(sources))
	for _, s := range sources {
		wanted[lastTwo(s)] = true
	}
	out := map[string]WatermarkRange{}
	for _, r := range mapping.Tables {
		lo := from
		if lo == "" {
			lo = r.SnapshotFrom
		}
		if len(wanted) > 0 && !wanted[lastTwo(r.Source)] || lo == "" && to == "" {
			continue
		}
		t, err := d.Describe(ctx, r.Source, r.Key)
		if err != nil {
			return nil, err
		}
		s, err := watermark.Resolve(t, r.Watermark, -1, 0)
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err)
		}
		whole := !watermark.Marked(s) || !boundsApply(s, lo, to)
		if !whole && s.Kind == watermark.KindIdentity && r.Watermark == "" {
			rows, err := countFirstRows(ctx, d, t, wholeMaxRows)
			if err != nil {
				return nil, err
			}
			whole = rows >= 0 && rows <= wholeMaxRows
		}
		if whole {
			log.Info("watermark diff compares whole a table the capture copies whole", zap.String("table", r.Source))
			continue
		}
		digits := d.MarkDigits(t, s)
		rg := WatermarkRange{Column: s.Column}
		if rg.From, err = snapshotBound(s, digits, lo); err != nil {
			return nil, err
		}
		if rg.To, err = snapshotBound(s, digits, to); err != nil {
			return nil, err
		}
		out[r.Source] = rg
		log.Info("watermark diff compares a range of watermarks", zap.String("table", r.Source),
			zap.String("column", rg.Column), zap.String("from", rg.From), zap.String("to", rg.To))
	}
	return out, nil
}

// setSnapshotRange bounds the snapshot of a table by the range of its rule,
// or of the options; a table without a watermark is copied whole.
func setSnapshotRange(d watermark.Dialect, w *WatermarkOptions, r externalsource.TableRule, c *watermark.Captured) error {
	from, to := w.SnapshotFrom, w.SnapshotTo
	if r.SnapshotFrom != "" || r.SnapshotTo != "" {
		from, to = r.SnapshotFrom, r.SnapshotTo
	}
	if from == "" && to == "" {
		return nil
	}
	if !watermark.Marked(c.Strategy) || !boundsApply(c.Strategy, from, to) {
		log.Info("watermark snapshot copies whole a table whose watermark the range does not bound",
			zap.String("table", r.Source), zap.Stringer("strategy", c.Strategy))
		return nil
	}
	digits := d.MarkDigits(c.Table, c.Strategy)
	var err error
	if c.SnapshotFrom, err = snapshotBound(c.Strategy, digits, from); err != nil {
		return err
	}
	if c.SnapshotTo, err = snapshotBound(c.Strategy, digits, to); err != nil {
		return err
	}
	if c.SnapshotFrom != "" && c.SnapshotTo != "" {
		if after, err := watermark.MarkAfter(c.Strategy.Type, c.SnapshotFrom, c.SnapshotTo); err != nil || after {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"the snapshot of %s starts at %s, after it ends at %s", r.Source, c.SnapshotFrom, c.SnapshotTo))
		}
	}
	return nil
}

// registerPollFlags binds the options of the polling, which a View pipeline
// that connects with the options of its database also takes.
func (o *WatermarkOptions) registerPollFlags(fs *flag.FlagSet) {
	fs.DurationVar(&o.PollInterval, "wm-poll-interval", 2*time.Second,
		"how often a table that changes is asked for the largest value of its watermark column, an index probe")
	fs.DurationVar(&o.MaxPollInterval, "wm-max-poll-interval", 2*time.Second,
		"a table whose watermark does not move is asked half as often each time, down to once in this interval; "+
			"its first change makes it --wm-poll-interval again. All due tables are asked at once, an index probe each, "+
			"so the default does not back off")
	fs.DurationVar(&o.SafetyLag, "wm-safety-lag", time.Second,
		"how far a time watermark moves back after a window, so that a transaction committing after rows with later times is read again; "+
			"a window that does not move is read again only this long")
	fs.DurationVar(&o.OpenTxnMaxWait, "wm-open-txn-max-wait", 10*time.Minute,
		"a time watermark window stops before the oldest transaction open on the source, whose rows commit later; "+
			"a transaction open longer than this is left to --wm-safety-lag, so that it cannot stall the capture; 0 waits for every one")
	fs.Int64Var(&o.FullCompareMaxRows, "wm-full-compare-max-rows", 20000,
		"a table without a watermark column of at most this many rows is read whole every --wm-whole-read-interval; "+
			"of a table with one, the keys are read then to find deleted rows")
	fs.DurationVar(&o.WholeReadInterval, "wm-whole-read-interval", time.Minute,
		"how often the small tables are read whole, those with a watermark column only their keys; 0 reads them only in the snapshot")
	fs.IntVar(&o.BatchRows, "wm-batch-rows", 1000, "rows applied as one transaction")
	fs.DurationVar(&o.KeySweepInterval, "wm-key-sweep-interval", 5*time.Minute,
		"View pipelines: how often the keys of the large base tables are read, from their key index, to find the rows "+
			"deleted from them, whose View rows are then read again; 0 never")
	fs.BoolVar(&o.HiddenVersion, "wm-hidden-version", true,
		"Oracle and PostgreSQL: a table without a watermark column of more than --wm-full-compare-max-rows rows is captured "+
			"by its hidden row version, ORA_ROWSCN or xmin, which every insert and update moves; it has no index, so each "+
			"window scans the whole table, every --wm-version-interval. Off, only the snapshot copies such a table")
	fs.DurationVar(&o.VersionInterval, "wm-version-interval", 10*time.Minute,
		"how often a table captured by its hidden row version is read, a scan of the whole table")
}

func (o *WatermarkOptions) complete() error {
	invalid := func(msg string) error { return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(msg) }
	switch o.Type {
	case WatermarkMySQL:
	case WatermarkDameng:
		if !damengdriver.Available() {
			return invalid(damengdriver.UnavailableMessage)
		}
	case WatermarkPostgres, WatermarkMSSQL, WatermarkOracle:
		if o.Database == "" {
			return invalid("--wm-database is required for --wm-type=" + o.Type)
		}
	default:
		return invalid("--wm-type must be mysql, postgres, mssql, oracle or dameng")
	}
	switch {
	case o.Address == "":
		return invalid("--wm-address is required")
	case o.User == "":
		return invalid("--wm-user is required")
	case o.PasswordFile == "":
		return invalid("--wm-password-file is required")
	case o.PollInterval <= 0:
		return invalid("--wm-poll-interval must be positive")
	case o.MaxPollInterval < o.PollInterval:
		return invalid("--wm-max-poll-interval must not be below --wm-poll-interval")
	case o.SafetyLag < 0 || o.WholeReadInterval < 0 || o.OpenTxnMaxWait < 0 || o.KeySweepInterval < 0 || o.VersionInterval < 0:
		return invalid("--wm-safety-lag, --wm-whole-read-interval, --wm-open-txn-max-wait, --wm-key-sweep-interval and " +
			"--wm-version-interval must not be negative")
	case o.FullCompareMaxRows < 0:
		return invalid("--wm-full-compare-max-rows must not be negative")
	case o.BatchRows <= 0:
		return invalid("--wm-batch-rows must be positive")
	}
	return nil
}

// binaryEncoding is how the reads of the source carry binary values.
func (o *WatermarkOptions) binaryEncoding() externalsource.BinaryEncoding {
	if o.Type == WatermarkMySQL || o.Type == WatermarkMSSQL {
		return externalsource.BinaryRaw
	}
	return externalsource.BinaryHex
}

// openWatermark connects to the source with the sessions its log-based
// source uses, so that values are read alike.
func openWatermark(o *Options) (watermark.Dialect, error) {
	loc := time.UTC
	if name, err := sinkTimeZone(o.SinkURI); err != nil {
		return nil, err
	} else if name != "" {
		if loc, err = util.GetTimezone(name); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "invalid sink time-zone "+name)
		}
	}
	return openWatermarkSource(&o.Watermark, loc, "ticdc-"+o.ApplierName, o.LOBMaxBytes, o.SnapshotConcurrency)
}

// oracleOptions configures both ordinary and LOB session reads. OpenLOB
// uses SnapshotReadTimeout, even for watermark polling after the snapshot.
func (w *WatermarkOptions) oracleOptions() OracleOptions {
	return OracleOptions{
		Address: w.Address, Service: w.Database, User: w.User, PasswordFile: w.PasswordFile,
		ReadTimeout: w.ReadTimeout, SnapshotReadTimeout: w.ReadTimeout,
		ConnectionAdmission: w.OracleConnectionAdmission, BeforeLogin: w.OracleBeforeLogin,
	}
}

// openWatermarkSource connects to the source of w; loc is the time zone the
// target is written in, and appName names the PostgreSQL sessions.
func openWatermarkSource(w *WatermarkOptions, loc *time.Location, appName string, lobMaxBytes int64, workers int) (watermark.Dialect, error) {
	secret, err := os.ReadFile(w.PasswordFile)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read --wm-password-file")
	}
	password := strings.TrimRight(string(secret), "\r\n")
	switch w.Type {
	case WatermarkMySQL:
		tlsCfg, err := mysqlbinlog.TLSConfig(w.TLS, w.TLSCA, w.Address)
		if err != nil {
			return nil, err
		}
		db, err := mysqlbinlog.Open(w.Address, w.User, password, tlsCfg, w.ReadTimeout)
		if err != nil {
			return nil, err
		}
		return &watermark.MySQL{DB: db, Location: loc}, nil
	case WatermarkMSSQL:
		db, err := mssqlcdc.Open(w.Address, w.User, password, w.Database, w.TLS, w.TLSCA)
		if err != nil {
			return nil, err
		}
		return &watermark.MSSQL{DB: db, Location: loc}, nil
	case WatermarkPostgres:
		cfg, err := postgreslogical.ConnConfig(w.Address, w.Database, w.User, password, w.SSLMode,
			appName, loc.String())
		if err != nil {
			return nil, err
		}
		return &watermark.Postgres{Config: cfg, Database: w.Database, Workers: workers}, nil
	case WatermarkOracle:
		oracle := w.oracleOptions()
		db, err := oracle.OpenLOB(w.Database, lobMaxBytes)
		if err != nil {
			return nil, err
		}
		// The polls keep their sessions: a logon costs the server far more
		// than the probe of an index, and these sessions keep no state, as
		// the LogMiner ones do.
		db.SetMaxIdleConns(2)
		db.SetConnMaxLifetime(time.Hour)
		// The reads without LOBs, such as keys and the windows of most
		// tables, fetch many rows per round trip.
		plain, err := oracle.OpenSnapshot(w.Database)
		if err != nil {
			db.Close()
			return nil, err
		}
		plain.SetMaxIdleConns(2)
		plain.SetConnMaxLifetime(time.Hour)
		if w.OracleConnectionAdmission != nil {
			// Idle sessions cannot pin all permits across many polling tasks.
			db.SetMaxIdleConns(0)
			plain.SetMaxIdleConns(0)
		}
		return &watermark.Oracle{
			DB: db, Plain: plain, LOBMaxBytes: lobMaxBytes,
			ReleaseBeforeCallback: w.OracleConnectionAdmission != nil,
		}, nil
	case WatermarkDameng:
		db, err := damengdriver.Open(damengdsn.Format(w.Address, w.User, password))
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "open Dameng driver")
		}
		db.SetMaxIdleConns(1)
		return &watermark.Oracle{DB: db, Dameng: true, LOBMaxBytes: lobMaxBytes}, nil
	}
	return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unsupported --wm-type " + w.Type)
}

// WatermarkChanges are the rows of the watermark tables that changed since
// a comparison: Keys by mapping source, and Marks, where the next comparison
// starts. Whole names the small tables without a watermark column, which
// are compared whole.
type WatermarkChanges struct {
	Keys  map[string][][]externalsource.Column
	Marks map[string]string
	Whole map[string]bool
}

// WatermarkChangedKeys reads, from the index of the watermark column of
// each table of sources (every table of the mapping when empty), the keys
// of the rows whose watermark is at least its mark in since; for a table
// that since lacks, within first of its largest watermark when that is a
// time, and none otherwise. A table without a watermark column of at most
// wholeMaxRows rows is in Whole; a larger one is left out, with a warning.
// A table with more than maxRows changed rows fails. The marks returned are the largest
// watermarks before the read, held back by the open transactions of the
// source and by overlap, so that the next comparison reads again the rows
// that commit late. timeZone is the time zone the applier writes in.
func WatermarkChangedKeys(ctx context.Context, w *WatermarkOptions, timeZone string, lobMaxBytes int64,
	mapping *externalsource.MappingConfig, sources []string, since map[string]string, first, overlap time.Duration, maxRows int,
	wholeMaxRows int64,
) (_ *WatermarkChanges, err error) {
	loc, err := util.GetTimezone(timeZone)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "invalid --time-zone "+timeZone)
	}
	d, err := openWatermarkSource(w, loc, "ticdc-watermark-diff", lobMaxBytes, 1)
	if err != nil {
		return nil, err
	}
	defer d.Close()
	defer func() { err = d.Classify(err) }()
	// sources name tables as the mapping does, or by SCHEMA.TABLE
	lastTwo := func(s string) string {
		parts := strings.Split(strings.ToUpper(strings.TrimSpace(s)), ".")
		return strings.Join(parts[max(0, len(parts)-2):], ".")
	}
	wanted := make(map[string]bool, len(sources))
	for _, s := range sources {
		wanted[lastTwo(s)] = true
	}
	out := &WatermarkChanges{Keys: map[string][][]externalsource.Column{}, Marks: map[string]string{}, Whole: map[string]bool{}}
	for _, r := range mapping.Tables {
		if len(wanted) > 0 && !wanted[lastTwo(r.Source)] {
			continue
		}
		t, err := d.Describe(ctx, r.Source, r.Key)
		if err != nil {
			return nil, err
		}
		s, err := watermark.Resolve(t, r.Watermark, -1, 0)
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err)
		}
		if !watermark.Marked(s) {
			rows, err := countFirstRows(ctx, d, t, wholeMaxRows)
			if err != nil {
				return nil, err
			}
			if rows >= 0 && rows <= wholeMaxRows {
				out.Whole[r.Source] = true
				log.Info("watermark diff compares a small table without a watermark column whole",
					zap.String("table", r.Source), zap.Int64("rows", rows))
			} else {
				log.Warn("watermark diff cannot tell the changed rows of a table without a watermark column; "+
					"compare it with --scope keys or full", zap.String("table", r.Source), zap.Int64("maxRows", wholeMaxRows))
			}
			continue
		}
		if err := watermark.ResolveIndex(ctx, d, t, s.Column); err != nil {
			return nil, err
		}
		c := &watermark.Captured{Table: t, Strategy: s}
		from, ok := since[r.Source]
		if !ok {
			// The first comparison asks for the largest watermark once.
			current, err := watermark.CurrentMarks(ctx, d, []*watermark.Captured{c}, 0)
			if err != nil {
				return nil, err
			}
			if from, err = watermark.Rewind(d, c, current[t.Source], first); err != nil {
				return nil, err
			}
		}
		// The next comparison starts from the largest watermark read here,
		// not from a MAX, which reads a whole View that joins or filters.
		// An empty mark, of a table that was empty, reads every row.
		var (
			keys [][]externalsource.Column
			top  string
			high string
		)
		if s.Type == watermark.MarkVersion {
			// A hidden version is not written in the order of the commits:
			// the next comparison starts where none can commit below.
			current, err := watermark.CurrentMarks(ctx, d, []*watermark.Captured{c}, 0)
			if err != nil {
				return nil, err
			}
			high = current[t.Source]
		}
		err = watermark.ChangedKeys(ctx, d, c, from, func(key []externalsource.Column, mark string) error {
			if len(keys) >= maxRows {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
					"more than %d rows of %s changed since the last comparison; compare it with --scope full", maxRows, r.Source))
			}
			keys = append(keys, key)
			var err error
			top, err = watermark.Later(c, top, mark)
			return err
		})
		if err != nil {
			return nil, err
		}
		next := from
		if top != "" {
			if top, err = watermark.BoundByOpen(ctx, d, c, top); err != nil {
				log.Warn("watermark diff cannot see the open transactions of the source; "+
					"a transaction that commits late can be left to the next full comparison",
					zap.String("table", r.Source), zap.Error(err))
			}
			if top, err = watermark.Rewind(d, c, top, overlap); err != nil {
				return nil, err
			}
			if next, err = watermark.Later(c, from, top); err != nil {
				return nil, err
			}
		}
		if high != "" {
			if next, err = watermark.Later(c, from, high); err != nil {
				return nil, err
			}
		}
		out.Marks[r.Source] = next
		out.Keys[r.Source] = keys
		log.Info("watermark diff read the keys of the rows that changed", zap.String("table", r.Source),
			zap.String("column", s.Column), zap.String("from", from), zap.String("next", next), zap.Int("rows", len(keys)))
	}
	return out, nil
}

// prepareWatermark describes the mapped tables and chooses how each is
// captured, creates the missing target tables of a new capture when asked,
// and prepares a new capture (found is false): it empties the targets for
// the snapshot, saves where the windows start and persists the checkpoint
// that starts from them before anything is written.
func prepareWatermark(ctx context.Context, o *Options, target *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, store externalsource.TargetCheckpointStore, d watermark.Dialect, capture *Capture,
) (_ watermark.Config, err error) {
	defer func() { err = d.Classify(err) }()
	w := &o.Watermark
	if mapping.AutoMap {
		return watermark.Config{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the watermark source needs explicit table rules; auto_map is not supported")
	}
	last, found, err := store.Load(ctx)
	if err != nil {
		return watermark.Config{}, err
	}
	if found && !watermark.IsPosition(last.Position) {
		return watermark.Config{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"applier " + o.ApplierName + " handed its tables over to the log-based capture (checkpoint " + last.Position.String() +
				"): run it with --wm-handoff=auto, or the log-based sync command of the database")
	}
	// A new snapshot of tables in parallel, or one that started so, makes
	// ready each table as it starts to copy it (pipeline).
	digest := watermarkTablesDigest(o, mapping)
	pipeline := (capture == nil || capture.BeforeColumns == nil) && o.SnapshotMode != SnapshotNone && o.SnapshotConcurrency > 1 && len(mapping.Tables) > 1 &&
		!o.BaseTablesOnly && !isPostgresDialect(d) && (!found || watermark.ResumesTablesOf(last.Position, digest))
	if (capture == nil || capture.BeforeColumns == nil) && !pipeline {
		if err := chooseRowKeys(ctx, o, target, mapping, router, d, found, false); err != nil {
			return watermark.Config{}, err
		}
	}
	if (o.CreateTargetTables || o.BaseTablesOnly) && !found && !pipeline {
		if err := createWatermarkTargetTables(ctx, o, target, mapping, router, d); err != nil {
			return watermark.Config{}, err
		}
	}
	cfg := watermark.Config{
		Dialect: d, PollInterval: w.PollInterval, MaxPollInterval: w.MaxPollInterval, SafetyLag: w.SafetyLag,
		OpenTxnMaxWait:    w.OpenTxnMaxWait,
		WholeReadInterval: w.WholeReadInterval, BatchRows: w.BatchRows, VersionInterval: w.VersionInterval,
		ViewRefreshDuty: o.ViewRefreshDuty, ViewRefreshMaxDelay: o.ViewRefreshMaxDelay,
		SnapshotPacer:    o.snapshotPacer(),
		SnapshotParallel: o.snapshotParallel(),
	}
	// a parallel snapshot of tables resumes each table from the progress
	// it keeps in the checkpoint schema
	cfg.SnapshotParallel.Progress = newTargetSnapshotProgress(target, o.target(), o.CheckpointSchema, o.ApplierName)
	if capture != nil && capture.BeforeColumns != nil {
		// A View pipeline: the snapshot copies the Views, and the windows
		// poll their base tables.
		cfg.Bindings, cfg.KeySweepInterval, cfg.OnCacheRows = map[string][]string{}, w.KeySweepInterval, capture.OnBaseRows
		cfg.DiskBindings = true
		if w.SnapshotFrom != "" || w.SnapshotTo != "" {
			// An aggregate or a join of a part of the rows of its base
			// tables is not the View.
			log.Warn("watermark View capture copies the Views whole: a range of the snapshot applies to tables")
		}
		cfg.Views = make([]*watermark.Captured, len(mapping.Tables))
		err := prepareObjects(ctx, o, d, router, mapping, "describe Views", len(mapping.Tables),
			func(i int) string { return mapping.Tables[i].Source }, func(ctx context.Context, i int) error {
				t, err := d.Describe(ctx, mapping.Tables[i].Source, mapping.Tables[i].Key)
				if err != nil {
					return err
				}
				cfg.Views[i] = &watermark.Captured{Table: t, Strategy: watermark.Strategy{Kind: watermark.KindFull}}
				return nil
			})
		if err != nil {
			return watermark.Config{}, err
		}
		bases := make([]*watermark.Captured, len(capture.Tables))
		err = prepareObjects(ctx, o, d, nil, nil, "resolve base tables", len(capture.Tables),
			func(i int) string { return capture.Tables[i] }, func(ctx context.Context, i int) error {
				base := capture.Tables[i]
				key := baseKey(mapping, base)
				c, err := resolveWatermarkTable(ctx, d, w, base, key, baseWatermark(mapping, base), o.SnapshotOnly,
					o.Handoff == handoffAuto, false)
				if err == nil && len(capture.IgnoreColumns[base]) > 0 {
					err = watermark.PruneOracleBaseColumns(c, capture.IgnoreColumns[base], capture.BeforeColumns[base])
				}
				if err == nil && len(key) > 0 && !externalsource.IsRowKey(key) {
					err = checkBaseKey(ctx, d, c.Table)
				}
				bases[i] = c
				return err
			})
		if err != nil {
			return watermark.Config{}, err
		}
		baseSources := make(map[string]string, len(capture.Tables))
		for i, base := range capture.Tables {
			column := baseWatermark(mapping, base)
			c := bases[i]
			if c.Strategy.Kind == watermark.KindIdentity && c.Small && column == "" {
				// A dimension of a View changes by updates, which a number
				// key does not show: a small one is read whole.
				c.Strategy = watermark.Strategy{
					Kind:   watermark.KindFull,
					Reason: "small base table of a View without a last-modified column: read whole now and then",
				}
				log.Info("watermark View applier reads a small base table whole", zap.String("table", base))
			}
			if !watermark.Marked(c.Strategy) && c.Strategy.Kind != watermark.KindNone && !c.Small {
				log.Warn("watermark View applier sees no change of a base table: it has no watermark column and more than "+
					"--wm-full-compare-max-rows rows; name its watermark column in base_watermarks of the mapping",
					zap.String("table", base))
			}
			// by the name the dialect reads the table by, in its case
			cfg.Bindings[c.Table.Source] = capture.BeforeColumns[base]
			baseSources[base] = c.Table.Source
			cfg.Tables = append(cfg.Tables, c)
		}
		if capture.RelatedTables != nil {
			cfg.RelatedTables = make(map[string][]string, len(capture.RelatedTables))
			for base, related := range capture.RelatedTables {
				source := baseSources[base]
				if source == "" {
					continue
				}
				for _, other := range related {
					peer := baseSources[other]
					if peer != "" && peer != source && !slices.Contains(cfg.RelatedTables[source], peer) {
						cfg.RelatedTables[source] = append(cfg.RelatedTables[source], peer)
					}
				}
			}
		}
	} else {
		resolve := func(ctx context.Context, i int) (*watermark.Captured, error) {
			return resolveTable(ctx, o, mapping, router, d, i)
		}
		if pipeline {
			// Each table is checked, created, described and counted as its
			// snapshot starts (watermark.Config.Prepare): a table slow to
			// count or check holds back no other.
			cfg.PlanDigest = digest
			cfg.Prepare = func(ctx context.Context, i int) (*watermark.Captured, error) {
				if err := chooseRowKey(ctx, o, target, mapping, router, d, i, false, false); err != nil {
					return nil, err
				}
				if o.CreateTargetTables {
					one := *mapping
					one.Tables = mapping.Tables[i : i+1]
					if err := createWatermarkTargetTables(ctx, o, target, &one, router, d); err != nil {
						return nil, err
					}
				}
				return resolve(ctx, i)
			}
			for _, r := range mapping.Tables {
				cfg.Tables = append(cfg.Tables, &watermark.Captured{Table: &watermark.Table{Source: r.Source}})
			}
		} else {
			resolved := make([]*watermark.Captured, len(mapping.Tables))
			err := prepareObjects(ctx, o, d, router, mapping, "resolve tables", len(mapping.Tables),
				func(i int) string { return mapping.Tables[i].Source }, func(ctx context.Context, i int) error {
					c, err := resolve(ctx, i)
					resolved[i] = c
					return err
				})
			if err != nil {
				return watermark.Config{}, err
			}
			cfg.Tables = append(cfg.Tables, resolved...)
		}
	}
	marks, err := newWatermarkStore(ctx, o.target(), target, o.CheckpointSchema, o.ApplierName)
	if err != nil {
		return watermark.Config{}, err
	}
	cfg.Marks = marks
	if cfg.Bindings != nil {
		if cfg.BindingStore, err = newViewBindingStore(ctx, o.target(), target, o.CheckpointSchema, o.ApplierName); err != nil {
			return watermark.Config{}, err
		}
	}
	if found {
		return cfg, nil
	}
	ckpt := externalsource.Checkpoint{Position: watermark.SnapshotPosition()}
	current := map[string]string{}
	if o.SnapshotMode == SnapshotNone {
		ckpt.Position = watermark.StreamPosition()
		if current, err = watermark.CurrentMarks(ctx, d, cfg.Tables, w.SafetyLag); err != nil {
			return watermark.Config{}, err
		}
	} else if toEmpty := existingTargets(ctx, o, target, mapping, router, pipeline); len(toEmpty.Tables) == 0 {
		// the targets are created as the snapshot copies their tables
	} else if err := emptySnapshotTargets(ctx, o.SnapshotMode, o.target(), target, toEmpty, "watermark applier"); err != nil {
		return watermark.Config{}, err
	}
	// A snapshot saves its own before it reads a row.
	if err := marks.Save(ctx, current, true); err != nil {
		return watermark.Config{}, err
	}
	if err := store.Save(ctx, ckpt); err != nil {
		return watermark.Config{}, err
	}
	log.Info("watermark applier prepared a new capture", zap.Stringer("position", ckpt.Position))
	return cfg, nil
}

// resolveTable describes the table of mapping rule i and chooses how it is
// captured, as a watermark source copies and polls it.
func resolveTable(ctx context.Context, o *Options, mapping *externalsource.MappingConfig,
	router *externalsource.Router, d watermark.Dialect, i int,
) (*watermark.Captured, error) {
	w := &o.Watermark
	r := mapping.Tables[i]
	c, err := resolveWatermarkTable(ctx, d, w, r.Source, r.Key, r.Watermark, o.SnapshotOnly, false, o.BaseTablesOnly)
	if err != nil {
		return nil, err
	}
	// A key that no constraint of the source makes unique was checked, if
	// at all, within keyCheckBudget (chooseRowKeys): the snapshot checks it
	// as it copies the rows in its order.
	c.Table.VerifyKey = !c.Table.RowKey && (c.Table.View || len(r.Key) != 0)
	if c.Table.RowKey {
		if c.Table.SnapshotKey, err = snapshotKeyColumns(c.Table, r, router); err != nil {
			return nil, err
		}
		c.Table.SnapshotKeyDefault = len(r.SnapshotKey) == 0 && len(c.Table.SnapshotKey) > 0
		if c.Table.View && c.Table.SnapshotKeyDefault {
			log.Info("watermark applier reads a View without a key of its rows in one pass, unordered: ordering it would "+
				"compute every row before the first comes; a copy that stops reads it again, unless snapshot_key orders it",
				zap.String("source", r.Source), zap.Strings("key", c.Table.SnapshotKey))
		}
	}
	if c.Strategy.Kind == watermark.KindIdentity && c.Small && r.Watermark == "" {
		// A number key does not show updates: a small table is read whole,
		// as the base tables of Views are.
		c.Strategy = watermark.Strategy{
			Kind:   watermark.KindFull,
			Reason: "small table without a last-modified column: read whole now and then, which finds updates too",
		}
		log.Info("watermark applier reads a small table whole", zap.String("table", r.Source))
	}
	if err := setSnapshotRange(d, w, r, c); err != nil {
		return nil, err
	}
	return c, nil
}

// watermarkTablesDigest identifies the tables of a watermark snapshot by
// their mapping rules, which a snapshot that makes its tables ready as it
// copies them resumes only with.
func watermarkTablesDigest(o *Options, mapping *externalsource.MappingConfig) string {
	w := &o.Watermark
	parts := []string{"tables", w.SnapshotFrom, w.SnapshotTo}
	for _, r := range mapping.Tables {
		parts = append(parts, r.Source, strings.Join(r.Key, ","), r.Watermark, strings.Join(r.SnapshotKey, ","),
			r.SnapshotFrom, r.SnapshotTo)
	}
	return parallelsnapshot.Digest(parts...)
}

// PostgreSQL prepares target definitions before parallel table reads.
func isPostgresDialect(d watermark.Dialect) bool {
	_, ok := d.(*watermark.Postgres)
	return ok
}

// existingTargets returns the mapping of the rules whose target tables
// exist, when the tables are created as they are copied (pipeline): a new
// snapshot empties those; the others are created empty.
func existingTargets(ctx context.Context, o *Options, target *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, pipeline bool,
) *externalsource.MappingConfig {
	if !pipeline {
		return mapping
	}
	existing := *mapping
	existing.Tables = nil
	for _, r := range mapping.Tables {
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			// emptySnapshotTargets tells
			existing.Tables = append(existing.Tables, r)
			continue
		}
		if exists, err := targetExists(ctx, o.target(), target, rule); err != nil || exists {
			existing.Tables = append(existing.Tables, r)
		}
	}
	return &existing
}

// resolveWatermarkTable describes a table and chooses how it is captured,
// with its key columns (from the catalog when empty) and its configured
// watermark column (resolved by name when empty). A snapshot-only capture
// polls no windows: it does not count the first rows of a View. handoff
// tells that the hand-over comparison of --wm-handoff=auto repairs what the
// windows do not follow: a base table of a View without a key of its rows is
// then left alone, where the capture otherwise refuses it.
func resolveWatermarkTable(ctx context.Context, d watermark.Dialect, w *WatermarkOptions, source string, key []string,
	column string, snapshotOnly, handoff, ordinaryOnly bool,
) (*watermark.Captured, error) {
	rowKey := externalsource.IsRowKey(key)
	if rowKey {
		key = nil
	}
	t, err := d.Describe(ctx, source, key)
	if err != nil {
		return nil, err
	}
	if rowKey {
		// copied whole, each row keyed by a hash of its content
		t.RowKey, t.Key, t.Version = true, []string{externalsource.RowKeyColumn}, ""
		s := watermark.Strategy{
			Kind: watermark.KindNone,
			Reason: "no key of its rows: only the snapshot copies it, each row keyed by a hash of its content (" +
				externalsource.RowKeyColumn + ")",
		}
		log.Info("watermark applier resolved a table", zap.String("table", t.Source), zap.Stringer("strategy", s),
			zap.String("reason", s.Reason))
		return &watermark.Captured{Table: t, Strategy: s}, nil
	}
	if !w.HiddenVersion && !strings.EqualFold(strings.TrimSpace(column), t.Version) {
		t.Version = ""
	}
	if len(t.Key) == 0 {
		if handoff {
			// A base table of a View without a key of its rows: the windows
			// do not follow it, and the hand-over comparison repairs its
			// rows, as the log-based capture then follows it by the hash of
			// each whole row. Without the hand-over its changes would never
			// be seen, which the capture refuses.
			t.RowKey, t.Version = true, ""
			s := watermark.Strategy{
				Kind: watermark.KindNone,
				Reason: "no key of its rows: the watermark capture does not follow it, and the hand-over " +
					"comparison repairs its rows",
			}
			log.Warn("watermark applier resolved a base table", zap.String("table", t.Source), zap.Stringer("strategy", s),
				zap.String("reason", s.Reason))
			return &watermark.Captured{Table: t, Strategy: s}, nil
		}
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"%s has no primary key or unique key over NOT NULL columns; name its key columns in the mapping rule", source))
	}
	if snapshotOnly && ordinaryOnly {
		return &watermark.Captured{Table: t, Strategy: watermark.Strategy{Kind: watermark.KindNone, Reason: "snapshot only"}}, nil
	}
	rows := int64(-1)
	if !snapshotOnly || !t.View {
		if rows, err = countFirstRows(ctx, d, t, w.FullCompareMaxRows); err != nil {
			return nil, err
		}
	}
	s, err := watermark.Resolve(t, column, rows, w.FullCompareMaxRows)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err)
	}
	if snapshotOnly && t.View && s.Kind == watermark.KindNone {
		s.Reason = "snapshot only: View row count was not queried; no incremental polling"
	}
	if s.Type == watermark.MarkVersion {
		log.Warn("watermark applier captures a table by its hidden row version: every window scans the whole table, "+
			"every --wm-version-interval; deletes are found by the key sweeps of View pipelines only. "+
			"Name an indexed watermark column in the mapping when the table has one",
			zap.String("table", t.Source), zap.String("version", s.Column), zap.Duration("interval", w.VersionInterval))
	} else if s.Column != "" {
		// Without an index, MAX and every window read the whole table.
		if err := watermark.ResolveIndex(ctx, d, t, s.Column); err != nil {
			return nil, err
		}
		switch {
		case t.View && t.BaseIndex != "":
			log.Info("watermark applier found a base index with the watermark column name; "+
				"a View that joins or aggregates may still read all its base rows, its polls are paced by view refresh duty",
				zap.String("view", t.Source), zap.String("column", s.Column), zap.String("baseIndex", t.BaseIndex))
		case t.View:
			log.Warn("watermark applier finds no base table of the View with an index that starts with a column named as "+
				"its watermark column: unless the View passes an indexed base column through under another name, "+
				"every poll reads the whole View; index the base column, or name such a column in the mapping",
				zap.String("view", t.Source), zap.String("column", s.Column))
		case t.MarkIndex == "":
			log.Warn("watermark applier finds no index that starts with the watermark column: every poll reads the whole table; "+
				"create one, or name an indexed watermark column in the mapping",
				zap.String("table", t.Source), zap.String("column", s.Column))
		}
	}
	log.Info("watermark applier resolved a table", zap.String("table", t.Source), zap.Stringer("strategy", s),
		zap.String("reason", s.Reason), zap.Strings("key", t.Key), zap.Bool("small", rows >= 0 && rows <= w.FullCompareMaxRows))
	return &watermark.Captured{Table: t, Strategy: s, Small: rows >= 0 && rows <= w.FullCompareMaxRows}, nil
}

// baseWatermark returns the watermark column the mapping names for a base
// table, as SCHEMA.TABLE in any case.
func baseWatermark(mapping *externalsource.MappingConfig, table string) string {
	for t, column := range mapping.BaseWatermarks {
		if strings.EqualFold(t, table) {
			return column
		}
	}
	return ""
}

// baseKey returns the key columns the mapping names for a base table, as
// SCHEMA.TABLE in any case, nil when it names none.
func baseKey(mapping *externalsource.MappingConfig, table string) []string {
	for t, key := range mapping.BaseKeys {
		if strings.EqualFold(t, table) {
			return key
		}
	}
	return nil
}

// createWatermarkTargetTables creates the missing target tables as the
// log-based source of the database creates them.
func createWatermarkTargetTables(ctx context.Context, o *Options, target *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, d watermark.Dialect,
) error {
	sources := make([]string, len(mapping.Tables))
	for i, r := range mapping.Tables {
		sources[i] = r.Source
	}
	switch src := d.(type) {
	case *watermark.MySQL:
		tables := make([]*mysqlbinlog.Table, len(sources))
		for i, source := range sources {
			t, _, err := mysqlbinlog.DescribeObject(ctx, src.DB, source)
			if err != nil {
				return err
			}
			if t == nil {
				return errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(
					fmt.Sprintf("%s does not exist or the capture user cannot see it", source))
			}
			tables[i] = t
		}
		return createMySQLTargetTables(ctx, o.CreateTargetTables || !o.BaseTablesOnly, o.target(), src.DB, target, tables, mapping, router)
	case *watermark.MSSQL:
		tables := make([]*mssqlcdc.Table, len(sources))
		uniques := make(map[*mssqlcdc.Table][]mssqlcdc.UniqueIndex, len(sources))
		for i, source := range sources {
			t, _, err := mssqlcdc.DescribeObject(ctx, src.DB, source)
			if err != nil {
				return err
			}
			if t == nil {
				return errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(
					fmt.Sprintf("%s does not exist or the capture user cannot see it", source))
			}
			if uniques[t], err = mssqlcdc.UniqueIndexes(ctx, src.DB, t); err != nil {
				return err
			}
			tables[i] = t
		}
		return createMSSQLTargetTables(ctx, o.CreateTargetTables || !o.BaseTablesOnly, o.target(), src.DB, target, tables, mapping, router, uniques)
	case *watermark.Postgres:
		return createPostgresTargetTables(ctx, target, src.Config, src.Database, mapping, router, o, nil)
	case *watermark.Oracle:
		return createTargetTables(ctx, target, src.DB, "", mapping, router, o, nil)
	}
	return nil
}

// watermarkStore keeps the watermarks of the watermark source in the
// checkpoint schema of the target: by source table, the watermark the next
// window after a restart starts from.
type watermarkStore struct {
	t       targetSQL
	db      *sql.DB
	table   string
	applier string
}

var _ watermark.MarkStore = (*watermarkStore)(nil)

func newWatermarkStore(ctx context.Context, t targetSQL, db *sql.DB, schema, applier string) (*watermarkStore, error) {
	s := &watermarkStore{t: t, db: db, table: t.quote(schema, "external_source_watermarks"), applier: applier}
	if _, err := db.ExecContext(ctx, t.createSchema(schema)); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create the watermark schema")
	}
	// An empty watermark, of a table without rows, is NULL in Oracle.
	if _, err := db.ExecContext(ctx, t.createTableIfMissing(s.table, ` (
  applier_name VARCHAR(128) NOT NULL,
  source_table VARCHAR(255) NOT NULL,
  watermark `+t.longTextType()+`,
  PRIMARY KEY (applier_name, source_table))`)); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create the watermark table")
	}
	return s, nil
}

func (s *watermarkStore) Load(ctx context.Context) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, s.t.rebind("SELECT source_table, watermark FROM "+s.table+" WHERE applier_name = ?"), s.applier)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load the watermarks")
	}
	defer rows.Close()
	marks := make(map[string]string)
	for rows.Next() {
		var (
			table string
			mark  sql.NullString
		)
		if err := rows.Scan(&table, &mark); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load the watermarks")
		}
		marks[table] = mark.String
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load the watermarks")
	}
	return marks, nil
}

func (s *watermarkStore) Save(ctx context.Context, marks map[string]string, reset bool) error {
	wrap := func(err error) error {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save the watermarks")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return wrap(err)
	}
	defer func() { _ = tx.Rollback() }()
	if reset {
		if _, err := tx.ExecContext(ctx, s.t.rebind("DELETE FROM "+s.table+" WHERE applier_name = ?"), s.applier); err != nil {
			return wrap(err)
		}
	}
	for table, mark := range marks {
		if !reset {
			if _, err := tx.ExecContext(ctx, s.t.rebind("DELETE FROM "+s.table+" WHERE applier_name = ? AND source_table = ?"),
				s.applier, table); err != nil {
				return wrap(err)
			}
		}
		if _, err := tx.ExecContext(ctx, s.t.rebind("INSERT INTO "+s.table+" (applier_name, source_table, watermark) VALUES (?, ?, ?)"),
			s.applier, table, mark); err != nil {
			return wrap(err)
		}
	}
	return wrap(tx.Commit())
}

// Delete removes the row of a source table.
func (s *watermarkStore) Delete(ctx context.Context, table string) error {
	if _, err := s.db.ExecContext(ctx, s.t.rebind("DELETE FROM "+s.table+" WHERE applier_name = ? AND source_table = ?"),
		s.applier, table); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "delete a watermark")
	}
	return nil
}

// watermarkTargetKeys reads the keys of target rows for the watermark
// source, and makes the canonical text of keys: the text of the datums of
// the target handle key columns, converted as the builder converts them.
type watermarkTargetKeys struct {
	db     *sql.DB
	ts     targetSQL
	router *externalsource.Router
	tables externalsource.TableSource
	conv   *externalsource.Converter
}

var _ watermark.TargetKeys = (*watermarkTargetKeys)(nil)

// handle resolves the target table of a source and its handle key columns,
// each with the source column it is written from.
func (k *watermarkTargetKeys) handle(ctx context.Context, source string) (*externalsource.ResolvedRule,
	*externalsource.TargetTable, []*model.ColumnInfo, error,
) {
	rule, ok, err := k.router.Resolve(source)
	if err != nil || !ok {
		return nil, nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", source))
	}
	target, err := k.tables.Get(ctx, rule.TargetSchema, rule.TargetTable)
	if err != nil {
		return nil, nil, nil, err
	}
	var cols []*model.ColumnInfo
	for _, id := range target.Info.GetOrderedHandleKeyColumnIDs() {
		for _, c := range target.Info.GetColumns() {
			if c.ID == id {
				cols = append(cols, c)
			}
		}
	}
	return rule, target, cols, nil
}

func (k *watermarkTargetKeys) canonical(table string, cols []*model.ColumnInfo, values []externalsource.Column) (string, error) {
	var b strings.Builder
	for i, c := range cols {
		d, err := k.conv.TableDatum(table, c, values[i])
		if err != nil {
			return "", err
		}
		s, err := d.ToString()
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "%d:%s|", len(s), s)
	}
	return b.String(), nil
}

func (k *watermarkTargetKeys) Canonical(ctx context.Context, source string, key []externalsource.Column) (string, error) {
	rule, target, cols, err := k.handle(ctx, source)
	if err != nil {
		return "", err
	}
	values := make([]externalsource.Column, len(cols))
	for i, c := range cols {
		found := false
		for _, v := range key {
			if name, ignored := rule.TargetColumn(v.Name); !ignored && strings.EqualFold(name, c.Name.O) {
				values[i], found = v, true
			}
		}
		if !found {
			return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"the key of %s lacks the column of target key column %s; the key of the mapping rule must be the target primary key",
				source, c.Name.O))
		}
	}
	return k.canonical(target.Info.TableName.String(), cols, values)
}

func (k *watermarkTargetKeys) Keys(ctx context.Context, source string, key []string) (map[string][]externalsource.Column, error) {
	rule, target, cols, err := k.handle(ctx, source)
	if err != nil {
		return nil, err
	}
	// a source column name of each target key column, which a delete
	// carries
	sourceNames := make([]string, len(cols))
	names := make([]string, len(cols))
	table := k.ts.quote(rule.TargetSchema, rule.TargetTable)
	quote := func(name string) string { return common.QuoteName(name) }
	if st, ok := k.ts.(sqlTarget); ok && target.Target != nil {
		table = st.dialect.QuoteIdent(target.Target.Schema) + "." + st.dialect.QuoteIdent(target.Target.Name)
		quote = st.dialect.QuoteIdent
	}
	for i, c := range cols {
		names[i] = quote(c.Name.O)
		for _, k := range key {
			if name, ignored := rule.TargetColumn(k); !ignored && strings.EqualFold(name, c.Name.O) {
				sourceNames[i] = k
			}
		}
		if sourceNames[i] == "" {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"the key of %s lacks the column of target key column %s; the key of the mapping rule must be the target primary key",
				source, c.Name.O))
		}
	}
	rows, err := k.db.QueryContext(ctx, "SELECT "+strings.Join(names, ", ")+" FROM "+table)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read the target keys of "+source)
	}
	defer rows.Close()
	vals := make([]any, len(cols))
	ptrs := make([]any, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	keys := make(map[string][]externalsource.Column)
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read the target keys of "+source)
		}
		key := make([]externalsource.Column, len(cols))
		for i, v := range vals {
			key[i] = externalsource.Column{Name: sourceNames[i], Key: true}
			switch v := v.(type) {
			case nil:
				key[i].Null = true
			case []byte:
				key[i].Value = string(v)
				key[i].Raw = types.IsBinaryStr(&cols[i].FieldType)
			case time.Time:
				key[i].Value = v.Format("2006-01-02 15:04:05.999999999")
			default:
				key[i].Value = fmt.Sprint(v)
			}
		}
		canonical, err := k.canonical(target.Info.TableName.String(), cols, key)
		if err != nil {
			return nil, errors.Annotate(err, "the target key of "+source)
		}
		// the delete carries the key as the canonical datums
		keys[canonical] = key
	}
	return keys, errors.WrapError(errors.ErrExternalSourceCheckpoint, rows.Err(), "read the target keys of "+source)
}

// chooseRowKeys gives the objects of a watermark copy that have no key of
// their rows the key externalsource.RowKeyColumn, which the target computes
// from each whole row: those without a primary key or unique key over NOT
// NULL columns, and those whose key, as Views and mapping rules name it,
// holds NULL or duplicate values. A copy that started keeps the choice its
// target tables record, as a preparation of the target tables does for the
// tables that exist (prepareOnly).
func chooseRowKeys(ctx context.Context, o *Options, target *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, d watermark.Dialect, found, prepareOnly bool,
) error {
	source := func(i int) string { return mapping.Tables[i].Source }
	return prepareObjects(ctx, o, d, router, mapping, "key check", len(mapping.Tables), source, func(ctx context.Context, i int) error {
		if o.BaseTablesOnly {
			table, err := d.Describe(ctx, source(i), nil)
			if err != nil {
				return err
			}
			if table.View {
				return fmt.Errorf("%s is a view, expected an ordinary table", source(i))
			}
		}
		return chooseRowKey(ctx, o, target, mapping, router, d, i, found, prepareOnly)
	})
}

// chooseRowKey is chooseRowKeys for the object of mapping rule i.
func chooseRowKey(ctx context.Context, o *Options, target *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, d watermark.Dialect, i int, found, prepareOnly bool,
) error {
	{
		r := &mapping.Tables[i]
		if externalsource.IsRowKey(r.Key) {
			return nil
		}
		// the key the rule names orders the copy (snapshot_key) when the
		// row key replaces it
		named := r.Key
		rowKey := func() {
			r.Key = []string{externalsource.RowKeyColumn}
			r.SetNamedKey(named)
		}
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		hasRowKey, exists, err := targetHasRowKey(ctx, o, target, rule)
		if err != nil {
			return err
		}
		if hasRowKey {
			rowKey()
			return nil
		}
		if found || prepareOnly && exists {
			return nil
		}
		t, err := d.Describe(ctx, r.Source, r.Key)
		if err != nil {
			return err
		}
		var reasons []string
		if len(t.Key) == 0 {
			reasons = append(reasons, "no primary key or unique key over NOT NULL columns")
		} else if !t.View && len(r.Key) != 0 {
			var err error
			if reasons, err = keyReasons(ctx, d, t); err != nil {
				return err
			}
		}
		if len(reasons) == 0 {
			return nil
		}
		if exists && !hasRowKey {
			return errors.ErrExternalSourceTargetTable.GenWithStackByArgs(rule.TargetSchema+"."+rule.TargetTable, fmt.Sprintf(
				"%s has no key of its rows (%s), so its target table must be keyed by %s: drop the target table, "+
					"or take a new snapshot of the task, to have it created so", r.Source, strings.Join(reasons, "; "),
				externalsource.RowKeyColumn))
		}
		log.Warn("watermark applier copies an object without a key of its rows by a hash of each whole row: "+
			"every source row is one target row, NULLs and duplicates included, keyed by "+externalsource.RowKeyColumn+
			"; only the snapshot copies it", zap.String("source", r.Source), zap.Strings("key", t.Key),
			zap.String("reason", strings.Join(reasons, "; ")), zap.Strings("snapshotKey", named))
		rowKey()
		return nil
	}
}

// keyCheckBudget bounds checks of explicitly named table keys. Views skip
// startup data scans and validate the rows during ordinary capture instead.
var keyCheckBudget = time.Minute

// keyReasons tells why the key of t does not identify its rows, if it does
// not: NULL key columns, or key values held by more than one row.
func keyReasons(ctx context.Context, d watermark.Dialect, t *watermark.Table) ([]string, error) {
	checkCtx, cancel := context.WithTimeout(ctx, keyCheckBudget)
	defer cancel()
	nulls := make([]string, len(t.Key))
	for j, k := range t.Key {
		nulls[j] = d.Quote(k) + " IS NULL"
	}
	var reasons []string
	n, err := d.CountWhere(checkCtx, t, strings.Join(nulls, " OR "), nil)
	if err == nil {
		if n > 0 {
			reasons = append(reasons, fmt.Sprintf("%d rows with a NULL key column", n))
		}
		n, err = d.DuplicateKeys(checkCtx, t)
	}
	if err == nil {
		if n > 0 {
			reasons = append(reasons, fmt.Sprintf("%d key values held by more than one row", n))
		}
		return reasons, nil
	}
	if ctx.Err() == nil && checkCtx.Err() != nil {
		log.Warn("watermark applier keeps the key of an object it could not check in time: the snapshot checks "+
			"that no two rows hold a key value as it copies them in their order", zap.String("source", t.Source),
			zap.Strings("key", t.Key), zap.Duration("budget", keyCheckBudget))
		return nil, nil
	}
	return nil, err
}

// checkBaseKey checks the key columns a base_keys rule names for a base
// table of a View pipeline: each must exist and identify its rows. A base
// table is not copied to a target, so no snapshot verifies the key; the
// check fails here instead of binding the rows by a key that NULL or
// duplicate values would conflate.
func checkBaseKey(ctx context.Context, d watermark.Dialect, t *watermark.Table) error {
	for _, k := range t.Key {
		if t.Column(k) == nil {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"%s: base_keys names column %s, which does not exist", t.Source, k))
		}
	}
	checkCtx, cancel := context.WithTimeout(ctx, keyCheckBudget)
	defer cancel()
	nulls := make([]string, len(t.Key))
	for j, k := range t.Key {
		nulls[j] = d.Quote(k) + " IS NULL"
	}
	n, err := d.CountWhere(checkCtx, t, strings.Join(nulls, " OR "), nil)
	if err == nil && n > 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"%s: the base_keys columns hold NULL in %d rows; name a key over NOT NULL columns", t.Source, n))
	}
	if err == nil {
		n, err = d.DuplicateKeys(checkCtx, t)
	}
	if err == nil && n > 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"%s: the base_keys columns are held by more than one row (%d key values); name a unique key", t.Source, n))
	}
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if checkCtx.Err() != nil {
		log.Warn("watermark applier keeps the base_keys of a table it could not check in time: no snapshot copies "+
			"the base table, so name a key that identifies its rows", zap.String("source", t.Source),
			zap.Strings("key", t.Key), zap.Duration("budget", keyCheckBudget))
		return nil
	}
	return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, fmt.Sprintf("check the base_keys of %s", t.Source))
}

// viewCountBudget bounds counting the first rows of a View: one that
// joins, groups or sorts is computed whole before ROWNUM or LIMIT stops it.
// A View that does not give a count in this time retains an unknown size,
// which does not qualify for periodic small-table whole comparison.
var viewCountBudget = 30 * time.Second

// countFirstRows counts the rows of t up to limit+1 (Dialect.Count),
// within viewCountBudget for a View: -1 (unknown) when it runs out.
func countFirstRows(ctx context.Context, d watermark.Dialect, t *watermark.Table, limit int64) (int64, error) {
	if !t.View {
		return d.Count(ctx, t, limit)
	}
	countCtx, cancel := context.WithTimeout(ctx, viewCountBudget)
	defer cancel()
	rows, err := d.Count(countCtx, t, limit)
	if err != nil && ctx.Err() == nil && countCtx.Err() != nil {
		log.Warn("watermark applier could not count a View within budget and keeps its row count unknown",
			zap.String("source", t.Source), zap.Int64("limit", limit), zap.Duration("budget", viewCountBudget))
		return -1, nil
	}
	return rows, err
}

// snapshotKeyColumns resolves the columns the snapshot of a table keyed by
// row hash is ordered by (TableRule.SnapshotKey): replicated columns, so
// that the rows alike hold the same values of them, of a type the source
// orders. None, a stopped snapshot reads the table again.
func snapshotKeyColumns(t *watermark.Table, r externalsource.TableRule, router *externalsource.Router) ([]string, error) {
	if len(r.SnapshotKey) == 0 && len(r.NamedKey()) > 0 {
		// the key the rule named, unless it cannot order the copy
		r.SnapshotKey = r.NamedKey()
		keys, err := snapshotKeyColumns(t, r, router)
		if err == nil {
			return keys, nil
		}
		log.Warn("watermark applier cannot order the copy of an object without a key of its rows by the key its "+
			"mapping rule names", zap.String("source", t.Source), zap.Error(err))
		r.SnapshotKey = nil
	}
	if len(r.SnapshotKey) == 0 {
		log.Warn("watermark applier copies an object without a key of its rows and without a snapshot key: "+
			"a copy that stops reads the object again, and the rows alike are counted in memory; "+
			"name the columns that order it in snapshot_key", zap.String("source", t.Source))
		return nil, nil
	}
	rule, ok, err := router.Resolve(r.Source)
	if err != nil || !ok {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
	}
	invalid := func(reason string) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("%s: snapshot_key %s", r.Source, reason))
	}
	keys := make([]string, 0, len(r.SnapshotKey))
	for _, name := range r.SnapshotKey {
		c := t.Column(strings.TrimSpace(name))
		switch {
		case c == nil:
			return nil, invalid(fmt.Sprintf("names %s, which is not a column of it", name))
		case slices.Contains(keys, c.Name):
			return nil, invalid(fmt.Sprintf("names %s twice", name))
		case unorderable(c.Type):
			return nil, invalid(fmt.Sprintf("column %s has type %s, which cannot be ordered", c.Name, c.Type))
		}
		if _, ignored := rule.TargetColumn(c.Name); ignored {
			return nil, invalid(fmt.Sprintf("column %s is ignored; the target must hold it", c.Name))
		}
		keys = append(keys, c.Name)
	}
	log.Info("watermark applier copies an object without a key of its rows in the order of its snapshot key: "+
		"a copy that stops resumes after the last rows it wrote", zap.String("source", t.Source), zap.Strings("snapshotKey", keys))
	return keys, nil
}

// unorderable reports whether a source type cannot order the rows of a
// query: large objects and documents.
func unorderable(typ string) bool {
	typ = strings.ToUpper(typ)
	for _, kind := range []string{"LOB", "LONG", "XML", "BFILE", "IMAGE", "NTEXT"} {
		if strings.Contains(typ, kind) {
			return true
		}
	}
	return false
}

// targetHasRowKey reports whether the target table of rule exists, and
// whether it has the column externalsource.RowKeyColumn.
func targetHasRowKey(ctx context.Context, o *Options, target *sql.DB, rule *externalsource.ResolvedRule) (has, exists bool, err error) {
	t := o.target()
	if exists, err = targetExists(ctx, t, target, rule); err != nil || !exists {
		return false, exists, err
	}
	if !t.mysql() {
		columns, err := t.columnNames(ctx, target, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return false, true, err
		}
		for _, c := range columns {
			if strings.EqualFold(c, externalsource.RowKeyColumn) {
				return true, true, nil
			}
		}
		return false, true, nil
	}
	var n int
	if err := target.QueryRowContext(ctx, `SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS
 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?`, rule.TargetSchema, rule.TargetTable,
		externalsource.RowKeyColumn).Scan(&n); err != nil {
		return false, true, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return n > 0, true, nil
}
