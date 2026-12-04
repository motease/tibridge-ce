// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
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
	"encoding/json"
	"flag"
	"io"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/watermark"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/zap"
)

// A watermark table applier hands its tables over to the log-based source
// of its database once that can start (--wm-handoff=auto), without a new
// snapshot:
//
//  1. Once the windows poll, every --wm-handoff-check-interval it prepares
//     the log-based capture as one that starts without a snapshot would, with
//     the flags of --wm-handoff-flags: the checks of that source, its
//     replication slot, publication or capture instances, and the position it
//     streams from, kept in memory. The Oracle and Dameng captures mine from
//     before every transaction open then, and skip what commits up to the
//     current SCN, as after a new snapshot.
//  2. The windows go on until the durable checkpoint covers every row
//     committed before that position (watermark.Handoff).
//  3. The windows stop and drain their writes. The targets of what the windows
//     do not cover are then compared and repaired (--wm-handoff-verify), with
//     no watermark writer left to change them during the comparison.
//  4. The checkpoint of the watermark capture is replaced
//     by the one the log-based capture starts from, and the hand-over is
//     recorded in external_source_watermarks.
//  5. The log-based capture streams from the position: it writes again the
//     changes after it, which bring every row to its latest state.
//
// A restart before step 4 starts over from step 1; one after it goes on with
// the log-based capture. Without a checkpoint, as after it was deleted, the
// applier starts anew with a snapshot.

// The values of --wm-handoff.
const (
	handoffOff  = "off"
	handoffAuto = "auto"
)

// The values of --wm-handoff-verify.
const (
	handoffVerifyAuto = "auto"
	handoffVerifyKeys = "keys"
	handoffVerifyFull = "full"
	handoffVerifyOff  = "off"
)

// handoffKey is the row of external_source_watermarks, by applier, that
// records the hand-over once the log-based capture took over; the
// checkpoint of the log-based capture is what tells it.
const handoffKey = "#handoff"

// handoffPhaseLog is the phase of a hand-over whose log-based capture took
// over.
const handoffPhaseLog = "log"

// handoffState is the hand-over of an applier: the log-based source and the
// checkpoint it starts from, when it has one before it streams, and the SCN
// an Oracle or Dameng capture skips the commits up to.
type handoffState struct {
	FusionID      string                     `json:"fusion_id,omitempty"`
	FusionSource  string                     `json:"fusion_source,omitempty"`
	FusionMapping string                     `json:"fusion_mapping,omitempty"`
	Phase         string                     `json:"phase"`
	Source        string                     `json:"source"`
	Checkpoint    *externalsource.Checkpoint `json:"checkpoint,omitempty"`
	SCN           uint64                     `json:"scn,omitempty"`
	Shared        json.RawMessage            `json:"shared,omitempty"`
	// Retained only to refuse historical shared state without modifying it.
	ViewRepair bool   `json:"view_repair,omitempty"`
	At         string `json:"at,omitempty"`
}

// HandoffVerify names, by mapping source, the tables whose targets are
// compared before the log-based capture takes over: Keys by their keys, for
// the rows deleted or never read, and Full whole, for the rows updated too.
//
// RowKeys are the tables keyed by row hash, which only the snapshot copied:
// the log-based capture writes their changes again as rows of their own, so
// their targets must hold the rows of a point of its log exactly. They are
// compared by content and repaired as of the SCN an Oracle capture skips
// the commits up to, or else as of a gate of each that Gates keeps and the
// capture skips their changes up to.
type HandoffVerify struct {
	Keys, Full []string
	RowKeys    []string
	SCN        uint64
	Gates      externalsource.RowKeyGates
}

// handoffPrepare keeps in memory the checkpoint a log-based capture
// prepares as a new one: runPipeline prepares the capture only.
type handoffPrepare struct {
	ckpt  externalsource.Checkpoint
	saved bool
	// tables are the tables the log-based capture captures, OWNER.TABLE of
	// Oracle: the mapped tables, or the base tables of the Views.
	tables []string
}

var _ externalsource.TargetCheckpointStore = (*handoffPrepare)(nil)

func (p *handoffPrepare) Load(context.Context) (externalsource.Checkpoint, bool, error) {
	return p.ckpt, p.saved, nil
}

func (p *handoffPrepare) Save(_ context.Context, ckpt externalsource.Checkpoint) error {
	p.ckpt, p.saved = ckpt, true
	return nil
}

func (p *handoffPrepare) Delete(context.Context) error {
	p.ckpt, p.saved = externalsource.Checkpoint{}, false
	return nil
}

// registerHandoffFlags binds the flags of the hand-over of watermark sync.
func (o *Options) registerHandoffFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.Handoff, "wm-handoff", handoffOff,
		"auto hands the tables over to the log-based capture of --wm-type (Oracle LogMiner, MySQL binlog, PostgreSQL logical "+
			"replication, SQL Server CDC or Dameng LogMiner) once it can start, without a new snapshot: it streams from a position "+
			"taken once the polling covers every row committed before it; fresh Oracle auto snapshots use fixed-scn-v1: "+
			"exact snapshots with durable independent LogMiner buffering, without watermark catchup; off only polls")
	fs.DurationVar(&o.HandoffCheckInterval, "wm-handoff-check-interval", time.Minute,
		"--wm-handoff=auto: how often the log-based capture is tried until it can start")
	fs.StringVar(&o.HandoffFlags, "wm-handoff-flags", "",
		"--wm-handoff=auto: flags of the log-based sync command of --wm-type for its capture, as "+
			"\"--oracle-service=ORCLCDB --oracle-pdb=ORCLPDB1 --oracle-user=C##TICDC --oracle-password-file=/path\"; "+
			"its address, database or service, user and password file default to the --wm-* ones. "+
			"The mapping, target, applier and checkpoint stay those of this command")
	fs.StringVar(&o.HandoffVerify, "wm-handoff-verify", handoffVerifyAuto,
		"--wm-handoff=auto: what is compared and repaired before the log-based capture takes over: auto compares by their keys the "+
			"large tables with a watermark column or hidden version, whose deletes the polling does not see, and whole the tables "+
			"captured by a number key or not at all, whose updates it does not see; keys compares every table by its keys, "+
			"full every table whole, off nothing")
	fs.StringVar(&o.HandoffVerifyDir, "wm-handoff-verify-dir", "watermark-handoff",
		"--wm-handoff=auto: directory of the repair statements of the comparison")
}

// completeHandoff checks the hand-over flags.
func (o *Options) completeHandoff() error {
	invalid := func(msg string) error { return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(msg) }
	switch o.Handoff {
	case "", handoffOff:
		return nil
	case handoffAuto:
	default:
		return invalid("--wm-handoff must be off or auto")
	}
	switch o.HandoffVerify {
	case handoffVerifyAuto, handoffVerifyKeys, handoffVerifyFull, handoffVerifyOff:
	default:
		return invalid("--wm-handoff-verify must be auto, keys, full or off")
	}
	if o.HandoffCheckInterval <= 0 {
		return invalid("--wm-handoff-check-interval must be positive")
	}
	return nil
}

// handoffFixedFlags are the flags of the log-based command that
// --wm-handoff-flags cannot set: the hand-over chooses them.
var handoffFixedFlags = []string{
	"snapshot", "start-scn", "mysql-start-position", "mssql-start-lsn", "dameng-start-scn", "create-target-tables",
}

// handoffLogOptions returns the options of the log-based pipeline that
// takes the tables of a watermark applier over: those of its command for
// --wm-type with --wm-handoff-flags, the connection taken from the --wm-*
// flags where they set none, and the mapping, target, applier and
// checkpoint of the watermark applier.
func handoffLogOptions(o *Options) (*Options, error) {
	invalid := func(msg string) error { return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(msg) }
	n := &Options{}
	fs := flag.NewFlagSet("wm-handoff-flags", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	w := &o.Watermark
	switch w.Type {
	case WatermarkOracle:
		n.RegisterFlags(fs)
	case WatermarkMySQL:
		n.RegisterMySQLFlags(fs)
	case WatermarkPostgres:
		n.RegisterPostgresFlags(fs)
	case WatermarkMSSQL:
		n.RegisterMSSQLFlags(fs)
	case WatermarkDameng:
		n.RegisterDamengFlags(fs)
	default:
		return nil, invalid("--wm-handoff needs --wm-type mysql, postgres, mssql, oracle or dameng")
	}
	// The command's default task directory also belongs to a table hand-over,
	// whose outer watermark command has no LogMiner flags. Explicit inner
	// flags below still take precedence.
	n.LogMinerWindowStateDir = o.LogMinerWindowStateDir
	if o.handoffLogFlags {
		// the log flags of this command, under those of --wm-handoff-flags
		n.PollInterval, n.Oracle = o.PollInterval, o.Oracle
		n.LogMinerLag, n.LogMinerWindow, n.LogMinerDuty = o.LogMinerLag, o.LogMinerWindow, o.LogMinerDuty
		n.LogMinerMaxDelay, n.LogMinerContinuous = o.LogMinerMaxDelay, o.LogMinerContinuous
		n.LogMinerDictionary = o.LogMinerDictionary
		n.LogMinerTxnStateDir = o.LogMinerTxnStateDir
		n.LOBLookback, n.SnapshotLookback = o.LOBLookback, o.SnapshotLookback
		n.LOBMaxBytes, n.LOBTxnMaxBytes = o.LOBMaxBytes, o.LOBTxnMaxBytes
		n.Postgres, n.MySQL, n.MSSQL, n.Dameng = o.Postgres, o.MySQL, o.MSSQL, o.Dameng
	}
	if err := fs.Parse(strings.Fields(o.HandoffFlags)); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "--wm-handoff-flags")
	}
	if fs.NArg() > 0 {
		return nil, invalid("--wm-handoff-flags takes flags only, not " + strings.Join(fs.Args(), " "))
	}
	// The flags every applier shares are those of this command.
	fixed := map[string]bool{}
	shared := flag.NewFlagSet("", flag.ContinueOnError)
	(&Options{}).registerTargetFlags(shared, "", "", "", "")
	shared.VisitAll(func(f *flag.Flag) { fixed[f.Name] = true })
	for _, name := range handoffFixedFlags {
		fixed[name] = true
	}
	set := map[string]bool{}
	var refused []string
	fs.Visit(func(f *flag.Flag) {
		set[f.Name] = true
		if fixed[f.Name] || f.Name == "source" && w.Type != WatermarkOracle {
			refused = append(refused, "--"+f.Name)
		}
	})
	if len(refused) > 0 {
		return nil, invalid("--wm-handoff-flags cannot set " + strings.Join(refused, ", ") +
			": the hand-over and the flags of this command set them")
	}
	def := func(flagName string, dst *string, value string) {
		if !set[flagName] {
			*dst = value
		}
	}
	switch w.Type {
	case WatermarkOracle:
		if !set["source"] {
			n.Source = SourceLogMiner
		}
		if n.Source != SourceLogMiner {
			return nil, invalid("Oracle handoff source must be logminer; shared-logminer requires EE")
		}
		def("oracle-address", &n.Oracle.Address, w.Address)
		def("oracle-service", &n.Oracle.Service, w.Database)
		def("oracle-user", &n.Oracle.User, w.User)
		def("oracle-password-file", &n.Oracle.PasswordFile, w.PasswordFile)
	case WatermarkMySQL:
		def("mysql-address", &n.MySQL.Address, w.Address)
		def("mysql-user", &n.MySQL.User, w.User)
		def("mysql-password-file", &n.MySQL.PasswordFile, w.PasswordFile)
		def("mysql-tls", &n.MySQL.TLS, w.TLS)
		def("mysql-tls-ca", &n.MySQL.TLSCA, w.TLSCA)
	case WatermarkPostgres:
		def("pg-address", &n.Postgres.Address, w.Address)
		def("pg-database", &n.Postgres.Database, w.Database)
		def("pg-user", &n.Postgres.User, w.User)
		def("pg-password-file", &n.Postgres.PasswordFile, w.PasswordFile)
		def("pg-sslmode", &n.Postgres.SSLMode, w.SSLMode)
	case WatermarkMSSQL:
		def("mssql-address", &n.MSSQL.Address, w.Address)
		def("mssql-database", &n.MSSQL.Database, w.Database)
		def("mssql-user", &n.MSSQL.User, w.User)
		def("mssql-password-file", &n.MSSQL.PasswordFile, w.PasswordFile)
		def("mssql-tls", &n.MSSQL.TLS, w.TLS)
		def("mssql-tls-ca", &n.MSSQL.TLSCA, w.TLSCA)
	case WatermarkDameng:
		def("dameng-address", &n.Dameng.Address, w.Address)
		def("dameng-user", &n.Dameng.User, w.User)
		def("dameng-password-file", &n.Dameng.PasswordFile, w.PasswordFile)
	}
	lo := *o
	lo.Source = n.Source
	lo.PollInterval = n.PollInterval
	if lo.PollInterval <= 0 {
		lo.PollInterval = time.Second
	}
	lo.Oracle, lo.StartSCN = n.Oracle, 0
	lo.Oracle.RuntimePolicies = o.RuntimePolicies
	lo.LogMinerLag, lo.LogMinerWindow, lo.LogMinerDuty = n.LogMinerLag, n.LogMinerWindow, n.LogMinerDuty
	lo.LogMinerMaxDelay, lo.LogMinerContinuous = n.LogMinerMaxDelay, n.LogMinerContinuous
	lo.LogMinerDictionary = n.LogMinerDictionary
	lo.LogMinerTxnStateDir = n.LogMinerTxnStateDir
	lo.LogMinerWindowStateDir = n.LogMinerWindowStateDir
	lo.LOBLookback, lo.SnapshotLookback = n.LOBLookback, n.SnapshotLookback
	if n.LOBMaxBytes > 0 {
		lo.LOBMaxBytes, lo.LOBTxnMaxBytes = n.LOBMaxBytes, n.LOBTxnMaxBytes
	}
	lo.Postgres, lo.MySQL, lo.MSSQL, lo.Dameng = n.Postgres, n.MySQL, n.MSSQL, n.Dameng
	lo.SnapshotMode, lo.CreateTargetTables = SnapshotNone, false
	if o.SchemaRecovery == schemaRecoveryFollow {
		// a schema recovery copies the targets it rebuilds again, creating
		// them as the task does; the capture copies and creates none while
		// it has a checkpoint, which the hand-over writes first
		lo.SnapshotMode, lo.CreateTargetTables = SnapshotAuto, o.CreateTargetTables
	}
	lo.Handoff, lo.handoff, lo.handoffPrepare = handoffOff, nil, nil
	return &lo, nil
}

// handoff drives the hand-over of a watermark applier (Run).
type handoff struct {
	o, lo *Options
	// ext is the extension of the log-based pipeline: nil for tables, and
	// for Views one of its own, which compiles them for the log capture.
	ext Extension
	// polling closes once the windows poll, begun once the log-based
	// capture took its position, covered once the windows cover the rows
	// committed before it, and stop once the windows may drain and exit.
	polling, begun, covered, stop chan struct{}
	pollingOnce, coveredOnce      sync.Once

	// prepareExt prepares the log-based View pipeline (prepare).
	prepareExt *setupOnce

	mu sync.Mutex
	// verify is the comparison of the tables (setTables), which
	// chooseVerify chooses once the windows poll.
	verify       HandoffVerify
	chooseVerify func()
	// state is the hand-over once begun closed; switched tells that the
	// log-based capture took over.
	state    handoffState
	switched bool
}

func newHandoff(o, lo *Options, ext Extension) *handoff {
	var prepareExt *setupOnce
	if ext != nil {
		prepareExt = &setupOnce{ext: ext}
	}
	return &handoff{
		o: o, lo: lo, ext: ext, prepareExt: prepareExt,
		polling: make(chan struct{}), begun: make(chan struct{}), covered: make(chan struct{}), stop: make(chan struct{}),
	}
}

// config is the hand-over of a watermark capture.
func (h *handoff) config() *watermark.Handoff {
	return &watermark.Handoff{
		Polling: func() { h.pollingOnce.Do(func() { close(h.polling) }) },
		Begun:   h.begun,
		Covered: func() { h.coveredOnce.Do(func() { close(h.covered) }) },
		Stop:    h.stop,
	}
}

// setupOnce sets the log-based View pipeline up once, for its preparations:
// every --wm-handoff-check-interval until the source can be captured
// prepares it, which needs what it captures, and the Views compile once. A
// preparation neither wraps the sink nor reads the Views; the pipeline that
// takes over sets them up anew.
type setupOnce struct {
	ext     Extension
	capture *Capture
}

func (s *setupOnce) Setup(ctx context.Context, env *Env) (*Capture, error) {
	if s.capture != nil {
		c := *s.capture
		c.Close = nil
		return &c, nil
	}
	capture, err := s.ext.Setup(ctx, env)
	if err != nil {
		return nil, err
	}
	s.capture = capture
	return capture, nil
}

// setTables chooses what is compared of the objects of the mapping: of a
// View pipeline every View, whole unless --wm-handoff-verify is keys or off,
// as a View row also changes when its base rows leave it; of a table
// pipeline the tables captured as cfg.Tables (in the order of the mapping
// rules) the windows do not cover.
//
// The tables of a snapshot that makes them ready as it copies them
// (watermark.Config.Prepare) are described once it ends, before the windows
// poll: the comparison is chosen then (drive).
func (h *handoff) setTables(mapping *externalsource.MappingConfig, cfg watermark.Config) {
	h.mu.Lock()
	h.chooseVerify = func() { h.chooseTables(mapping, cfg) }
	h.mu.Unlock()
}

func (h *handoff) chooseTables(mapping *externalsource.MappingConfig, cfg watermark.Config) {
	var v HandoffVerify
	if cfg.Bindings != nil {
		for _, r := range mapping.Tables {
			switch h.o.HandoffVerify {
			case handoffVerifyKeys:
				v.Keys = append(v.Keys, r.Source)
			case handoffVerifyFull, handoffVerifyAuto:
				v.Full = append(v.Full, r.Source)
			}
		}
		h.mu.Lock()
		h.verify = v
		h.mu.Unlock()
		return
	}
	for i, c := range cfg.Tables {
		if i >= len(mapping.Tables) {
			break
		}
		source := mapping.Tables[i].Source
		if c.Table != nil && c.Table.RowKey {
			// whatever --wm-handoff-verify: the log would duplicate their rows
			v.RowKeys = append(v.RowKeys, source)
			continue
		}
		switch h.o.HandoffVerify {
		case handoffVerifyKeys:
			v.Keys = append(v.Keys, source)
		case handoffVerifyFull:
			v.Full = append(v.Full, source)
		case handoffVerifyAuto:
			switch {
			case c.Strategy.Kind == watermark.KindFull || c.Small:
				// a whole read after the position covers it
			case c.Strategy.Kind == watermark.KindIdentity || c.Strategy.Kind == watermark.KindNone:
				v.Full = append(v.Full, source)
			default:
				v.Keys = append(v.Keys, source)
			}
		}
	}
	h.mu.Lock()
	h.verify = v
	h.mu.Unlock()
}

// drive takes the position of the log-based capture once the windows poll
// and it can start, then stops the windows once they cover the rows committed
// before it. switchOver compares only after the pipeline has drained and exited.
func (h *handoff) drive(ctx context.Context) {
	select {
	case <-ctx.Done():
		return
	case <-h.polling:
	}
	h.mu.Lock()
	choose := h.chooseVerify
	h.mu.Unlock()
	if choose != nil {
		choose()
	}
	var last string
	for {
		state, err := h.prepare(ctx)
		if err == nil {
			err = h.repairRowKeys(ctx, state)
		}
		if err == nil {
			h.mu.Lock()
			h.state = state
			h.mu.Unlock()
			break
		}
		if ctx.Err() != nil {
			return
		}
		// once per reason, which can last for days
		if msg := externalsource.RedactError(err).Error(); msg != last {
			last = msg
			log.Info("watermark applier keeps polling: the log-based capture cannot start yet",
				zap.String("applier", h.o.ApplierName), zap.String("source", h.lo.Source),
				zap.Duration("retryIn", h.o.HandoffCheckInterval), zap.Error(externalsource.RedactError(err)))
		}
		if externalsource.Wait(ctx, h.o.HandoffCheckInterval) != nil {
			return
		}
	}
	log.Info("the log-based capture took its position: the watermark applier polls until it covers the rows committed before it",
		zap.String("applier", h.o.ApplierName), zap.String("source", h.lo.Source), zap.Any("position", h.state.Checkpoint),
		zap.Uint64("scn", h.state.SCN))
	close(h.begun)
	select {
	case <-ctx.Done():
		return
	case <-h.covered:
	}
	close(h.stop)
}

// compareStopped retries the comparison with the watermark pipeline stopped.
// Neither a failed repair nor cancellation may replace its checkpoint.
func (h *handoff) compareStopped(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := h.compare(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Warn("watermark applier could not verify the stopped targets; it keeps the watermark checkpoint and retries",
			zap.String("applier", h.o.ApplierName), zap.Duration("retryIn", h.o.HandoffCheckInterval),
			zap.Error(externalsource.RedactError(err)))
		if externalsource.Wait(ctx, h.o.HandoffCheckInterval) != nil {
			return ctx.Err()
		}
	}
}

// prepare prepares the log-based capture (begin); a View pipeline sets its
// extension up once for the preparations (setupOnce).
func (h *handoff) prepare(ctx context.Context) (handoffState, error) {
	if h.prepareExt != nil {
		return h.begin(ctx, h.prepareExt)
	}
	return h.begin(ctx, nil)
}

// begin prepares the log-based capture as a new one without a snapshot,
// keeping its checkpoint in memory; an Oracle or Dameng capture takes the
// checkpoint a snapshot at the current SCN would leave.
func (h *handoff) begin(ctx context.Context, ext Extension) (handoffState, error) {
	lo := *h.lo
	prep := &handoffPrepare{}
	lo.handoffPrepare = prep
	mapping, router, ext, err := pipelineMapping(&lo, ext)
	if err != nil {
		return handoffState{}, err
	}
	if _, err := runPipeline(ctx, &lo, mapping, router, ext, nil); err != nil {
		return handoffState{}, err
	}
	state := handoffState{Phase: handoffPhaseLog, Source: lo.Source}
	if prep.saved {
		ckpt := prep.ckpt
		state.Checkpoint = &ckpt
	}
	var ckpt externalsource.Checkpoint
	switch lo.Source {
	case SourceLogMiner:
		ckpt, state.SCN, err = oracleHandoffCheckpoint(ctx, &lo, prep.tables)
		state.Checkpoint = &ckpt
	case SourceDameng:
		ckpt, state.SCN, err = damengHandoffCheckpoint(ctx, &lo)
		state.Checkpoint = &ckpt
	}
	return state, err
}

// repairRowKeys compares and repairs the targets of the tables keyed by row
// hash as of the position the log-based capture took (HandoffVerify.RowKeys),
// before the windows cover the others: the windows do not write them, and an
// Oracle capture reads them as of its SCN while the undo still holds it.
func (h *handoff) repairRowKeys(ctx context.Context, state handoffState) error {
	h.mu.Lock()
	tables := h.verify.RowKeys
	h.mu.Unlock()
	if len(tables) == 0 {
		return nil
	}
	invalid := func(msg string) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(msg + ": " + strings.Join(tables, ", "))
	}
	if h.o.VerifyHandoff == nil {
		return invalid("the log-based capture cannot take tables keyed by row hash over without a comparison")
	}
	if !h.o.target().mysql() {
		return invalid("tables keyed by row hash are handed over to the log-based capture with a TiDB target only")
	}
	v := HandoffVerify{RowKeys: tables}
	switch h.lo.Source {
	case SourceLogMiner:
		if state.SCN == 0 {
			return invalid("the LogMiner capture took no SCN to read the tables keyed by row hash as of")
		}
		v.SCN = state.SCN
	case SourceDameng:
		return invalid("the Dameng capture cannot take tables keyed by row hash over yet; they stay copied once")
	default:
		db, err := openTarget(ctx, h.o)
		if err != nil {
			return err
		}
		defer db.Close()
		gates := newTargetRowKeyGates(db, h.o.target(), h.o.CheckpointSchema, h.o.ApplierName)
		// creates their table
		if _, err := gates.Load(ctx); err != nil {
			return err
		}
		v.Gates = gates
	}
	log.Info("watermark applier compares and repairs the tables keyed by row hash as of the position of the log-based capture",
		zap.String("applier", h.o.ApplierName), zap.String("source", h.lo.Source), zap.Strings("tables", tables),
		zap.Uint64("scn", v.SCN))
	return h.o.VerifyHandoff(ctx, h.o, v)
}

// compare compares and repairs the targets of the tables the windows do
// not cover (--wm-handoff-verify).
func (h *handoff) compare(ctx context.Context) error {
	h.mu.Lock()
	v := h.verify
	h.mu.Unlock()
	// repaired when the log-based capture took its position (repairRowKeys)
	v.RowKeys = nil
	if len(v.Keys) == 0 && len(v.Full) == 0 {
		return nil
	}
	if h.o.VerifyHandoff == nil {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the hand-over requires a comparison of the stopped targets")
	}
	log.Info("watermark applier compares and repairs the tables before the hand-over",
		zap.String("applier", h.o.ApplierName), zap.Strings("keys", v.Keys), zap.Strings("full", v.Full))
	return h.o.VerifyHandoff(ctx, h.o, v)
}

// switchOver replaces the checkpoint of the watermark capture by the one of
// the log-based capture, which tells from then on that the log-based capture
// took over, and then records the hand-over.
func (h *handoff) switchOver(ctx context.Context) error {
	if err := h.compareStopped(ctx); err != nil {
		return err
	}
	h.mu.Lock()
	state := h.state
	h.mu.Unlock()
	if state.Checkpoint == nil {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("the log-based capture prepared no checkpoint")
	}
	state.At = time.Now().UTC().Format(time.RFC3339)
	db, err := openTarget(ctx, h.o)
	if err != nil {
		return err
	}
	defer db.Close()
	store, err := newCheckpointStore(ctx, h.o, db)
	if err != nil {
		return err
	}
	ckpt, found, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if found && watermark.IsPosition(ckpt.Position) {
		// Saves never move the checkpoint back: the watermark one goes first.
		// A stop before the next save leaves no checkpoint, and the applier
		// starts anew with a snapshot.
		if err := store.Delete(ctx); err != nil {
			return err
		}
	}
	if err := store.Save(ctx, *state.Checkpoint); err != nil {
		return err
	}
	if h.ext != nil {
		// the bindings of the base rows the windows kept, by their sequence
		bindings, err := newViewBindingStore(ctx, h.o.target(), db, h.o.CheckpointSchema, h.o.ApplierName)
		if err != nil {
			return err
		}
		if err := bindings.Clear(ctx); err != nil {
			return err
		}
	}
	if err := saveHandoff(ctx, h.o, db, state); err != nil {
		return err
	}
	h.mu.Lock()
	h.state, h.switched = state, true
	h.mu.Unlock()
	log.Info("watermark applier handed the tables over to the log-based capture",
		zap.String("applier", h.o.ApplierName), zap.String("source", state.Source), zap.Any("position", state.Checkpoint),
		zap.Uint64("scn", state.SCN))
	return nil
}

// runHandoff runs a watermark table applier with --wm-handoff=auto: the
// log-based capture once its checkpoint replaced the one of the windows, the
// windows until then.
func runHandoff(ctx context.Context, o *Options, ext Extension) error {
	lo, err := handoffLogOptions(o)
	if err != nil {
		return err
	}
	// A View pipeline goes on with the log-based View pipeline of its
	// command, with an extension of its own: the Views compile otherwise for
	// a log capture.
	var logExt Extension
	if ext != nil {
		if _, tables := ext.(mappedTables); !tables {
			if o.HandoffView == nil {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
					"this View pipeline cannot hand its Views over to the log-based capture")
			}
			logExt = o.HandoffView(lo)
		}
	}
	if err := (*lo).complete(); err != nil {
		return errors.Annotate(err, "--wm-handoff-flags")
	}
	if o.PprofAddr != "" {
		servePprof(o.PprofAddr)
	}
	wo := *o
	wo.PprofAddr, lo.PprofAddr = "", ""
	// The watermark pipeline copies and polls; schema changes are followed
	// by the log-based capture that takes the tables over, as lo keeps them.
	wo.SchemaRecovery, wo.SchemaRecoveryFallback, wo.SelfHealInterval = schemaRecoveryOff, 0, 0
	state, handed, err := loadHandoff(ctx, o)
	if err != nil {
		return err
	}
	if state, err = prepareImportedFusion(ctx, o, state, handed); err != nil {
		return err
	}
	if state.FusionID != "" {
		if err := configureOracleFusion(lo, o, state.FusionID); err != nil {
			return err
		}
		return Run(ctx, lo, logExt)
	}
	for !handed {
		ready, err := readyLogSnapshot(ctx, &wo, lo)
		if err != nil {
			return err
		}
		if ready {
			log.Info("watermark applier starts with the ready log based snapshot",
				zap.String("applier", o.ApplierName), zap.String("source", lo.Source))
			return Run(ctx, lo, logExt)
		}
		h := newHandoff(&wo, lo, logExt)
		wo.handoff = h
		hctx, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.drive(hctx)
		}()
		err = Run(ctx, &wo, ext)
		cancel()
		wg.Wait()
		h.mu.Lock()
		switched := h.switched
		state = h.state
		h.mu.Unlock()
		if ctx.Err() != nil {
			return err
		}
		if !switched {
			return err
		}
		handed = true
	}
	log.Info("watermark applier runs the log-based capture that took its tables over",
		zap.String("applier", o.ApplierName), zap.String("source", lo.Source), zap.String("handedOverAt", state.At))
	if lo.Source == SourceLogMiner {
		// A fresh fusion task may have chosen the regular log snapshot. Its
		// current-read snapshot must retake targets after interruption, just
		// like a regular Oracle log task; an existing stream stays unchanged.
		lo.SnapshotMode = SnapshotAuto
	}
	return Run(ctx, lo, logExt)
}

// loadHandoff tells whether the log-based capture took the tables of an
// applier over: its checkpoint is not one of the watermark capture. A
// record of a hand-over without such a checkpoint, as after the checkpoint
// was deleted for a new snapshot, is removed.
func loadHandoff(ctx context.Context, o *Options) (handoffState, bool, error) {
	db, err := openTarget(ctx, o)
	if err != nil {
		return handoffState{}, false, err
	}
	defer db.Close()
	return loadHandoffFrom(ctx, o, db)
}

func loadHandoffFrom(ctx context.Context, o *Options, db *sql.DB) (handoffState, bool, error) {
	store, err := newCheckpointStore(ctx, o, db)
	if err != nil {
		return handoffState{}, false, err
	}
	ckpt, found, err := store.Load(ctx)
	if err != nil {
		return handoffState{}, false, err
	}
	marks, err := newWatermarkStore(ctx, o.target(), db, o.CheckpointSchema, o.ApplierName)
	if err != nil {
		return handoffState{}, false, err
	}
	all, err := marks.Load(ctx)
	if err != nil {
		return handoffState{}, false, err
	}
	text, recorded := all[handoffKey]
	var pending handoffState
	if recorded {
		if pending, err = decodeHandoffState(text); err != nil {
			return handoffState{}, false, err
		}
	}
	if found {
		if err := refuseSharedOraclePosition(ckpt.Position); err != nil {
			return handoffState{}, false, err
		}
	}
	if pending.FusionID != "" || pending.Phase == "fixed-scn-v1" {
		if err := validateFusionCheckpoint(pending, ckpt, found); err != nil {
			return handoffState{}, false, err
		}
		return pending, true, nil
	}
	if !found || watermark.IsPosition(ckpt.Position) {
		if recorded {
			log.Warn("watermark applier resumes polling and drops its uncommitted handover record",
				zap.String("applier", o.ApplierName), zap.Bool("checkpointFound", found))
			if err := marks.Delete(ctx, handoffKey); err != nil {
				return handoffState{}, false, err
			}
		}
		return handoffState{}, false, nil
	}
	return pending, true, nil
}

// saveHandoff records the hand-over of an applier.
func saveHandoff(ctx context.Context, o *Options, db *sql.DB, state handoffState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode the hand-over")
	}
	marks, err := newWatermarkStore(ctx, o.target(), db, o.CheckpointSchema, o.ApplierName)
	if err != nil {
		return err
	}
	return marks.Save(ctx, map[string]string{handoffKey: string(data)}, false)
}

// oracleHandoffCheckpoint checks that LogMiner can capture the tables, and
// returns the checkpoint it starts from (oraclelogminer.HandoffCheckpoint).
func oracleHandoffCheckpoint(ctx context.Context, o *Options, tables []string) (
	externalsource.Checkpoint, uint64, error,
) {
	fail := func(err error) (externalsource.Checkpoint, uint64, error) { return externalsource.Checkpoint{}, 0, err }
	db, err := o.Oracle.Open(o.Oracle.Service)
	if err != nil {
		return fail(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceFeed, err, "connect to Oracle"))
	}
	defer conn.Close()
	if !o.noDictionary() {
		if err := oraclelogminer.CheckWritable(ctx, conn); err != nil {
			return fail(err)
		}
	}
	var logMode, minimal, all string
	if err := conn.QueryRowContext(ctx,
		"SELECT LOG_MODE, SUPPLEMENTAL_LOG_DATA_MIN, SUPPLEMENTAL_LOG_DATA_ALL FROM V$DATABASE").Scan(&logMode, &minimal, &all); err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceFeed, err, "read the redo settings of the database"))
	}
	var problems []string
	if logMode != "ARCHIVELOG" {
		problems = append(problems, "the database is in "+logMode+" mode, not ARCHIVELOG")
	}
	if minimal == "NO" {
		problems = append(problems, "minimal supplemental logging is off (ALTER DATABASE ADD SUPPLEMENTAL LOG DATA)")
	}
	if all != "YES" {
		if o.Oracle.PDB != "" {
			if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+quoteOracleName(strings.ToUpper(o.Oracle.PDB))); err != nil {
				return fail(errors.WrapError(errors.ErrExternalSourceFeed, err, "switch to the pluggable database"))
			}
		}
		var missing []string
		for _, table := range tables {
			owner, name, err := oraclelogminer.SplitTable(table)
			if err != nil {
				return fail(err)
			}
			var n int
			if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM DBA_LOG_GROUPS
 WHERE OWNER = :1 AND TABLE_NAME = :2 AND LOG_GROUP_TYPE = 'ALL COLUMN LOGGING'`, owner, name).Scan(&n); err != nil {
				return fail(errors.WrapError(errors.ErrExternalSourceFeed, err, "read the supplemental log groups"))
			}
			if n == 0 {
				missing = append(missing, owner+"."+name)
			}
		}
		if len(missing) > 0 {
			sort.Strings(missing)
			problems = append(problems, "tables without supplemental log data (ALL) columns: "+strings.Join(missing, ", "))
		}
	}
	if len(problems) > 0 {
		return fail(errors.ErrExternalSourceFeed.GenWithStackByArgs("LogMiner cannot capture the tables yet: " + strings.Join(problems, "; ")))
	}
	ckpt, scn, err := oraclelogminer.HandoffCheckpoint(ctx, db, o.SnapshotLookback)
	if err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceFeed, err, "take the SCN of the hand-over"))
	}
	return ckpt, scn, nil
}

// damengHandoffCheckpoint returns the checkpoint a Dameng capture starts
// from (oraclelogminer.DamengHandoffCheckpoint).
func damengHandoffCheckpoint(ctx context.Context, o *Options) (externalsource.Checkpoint, uint64, error) {
	db, err := o.Dameng.open()
	if err != nil {
		return externalsource.Checkpoint{}, 0, err
	}
	defer db.Close()
	return oraclelogminer.DamengHandoffCheckpoint(ctx, db)
}

func quoteOracleName(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// DiffTarget is the target of an applier as a comparison connects to it:
// a TiDB or MySQL address, or the sink URI of another database, and the time
// zone the applier writes in.
type DiffTarget struct {
	TiDBAddress, TiDBUser, TiDBPassword string
	TargetURI                           string
	TimeZone                            string
}

// DiffTarget returns the target of the applier as a comparison connects to
// it.
func (o *Options) DiffTarget() (DiffTarget, error) {
	t := DiffTarget{TimeZone: "UTC"}
	if name, err := sinkTimeZone(o.SinkURI); err != nil {
		return DiffTarget{}, err
	} else if name != "" {
		t.TimeZone = name
	}
	if !o.target().mysql() {
		t.TargetURI = o.SinkURI
		return t, nil
	}
	u, err := url.Parse(o.SinkURI)
	if err != nil {
		return DiffTarget{}, errors.WrapError(errors.ErrSinkURIInvalid, util.MaskSensitiveDataInURLError(err), "<redacted>")
	}
	t.TiDBAddress, t.TiDBUser = u.Host, u.User.Username()
	t.TiDBPassword, _ = u.User.Password()
	return t, nil
}

// decodeHandoffState leaves historical shared capture records untouched.
func decodeHandoffState(text string) (handoffState, error) {
	var state handoffState
	if err := json.Unmarshal([]byte(text), &state); err != nil {
		return handoffState{}, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode handover protocol")
	}
	if state.Source == retiredSharedLogMiner || state.ViewRepair || len(state.Shared) != 0 && string(state.Shared) != "null" {
		return handoffState{}, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("historical Oracle shared capture or View repair requires the original EE task; preserve its handoff state")
	}
	if state.Checkpoint != nil {
		if err := refuseSharedOraclePosition(state.Checkpoint.Position); err != nil {
			return handoffState{}, err
		}
	}
	return state, nil
}

const retiredSharedLogMiner = "shared-logminer"

func refuseSharedOraclePosition(position externalsource.Position) error {
	if strings.HasPrefix(position.File, "lmshared.v1/") {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("historical Oracle shared checkpoint requires the original EE task; preserve its position")
	}
	return nil
}
