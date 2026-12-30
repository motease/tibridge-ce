// Copyright 2026 TenSafe, Inc.

// TiBridge CE, 2026-11-22. The table commands use the original TiCDC
// applier and comparison implementations, including their error conventions.
// TiBridge CE contributions by TenSafe.

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource/app"
	"github.com/pingcap/ticdc/pkg/externalsource/mssqldiff"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqldiff"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclediff"
	"github.com/pingcap/ticdc/pkg/externalsource/postgresdiff"
	"github.com/pingcap/ticdc/pkg/version"
)

const usage = "TiBridge CE tables: cdc-source {oracle|postgres|mysql|mssql} {sync|snapshot|sync-cmp} [flags]\nFor a TiDB source, load the snapshot at the selected TSO and run cdc cli changefeed with that start-ts.\nVersion: cdc-source version"

// Register the driver's original flag.Value so parsing, validation, and
// defaults stay with the implementation. New modes require explicit review.
const tableFlags = `
mapping tables create-target-tables prepare-target-tables-only validate-target-tables-only applier-name source-id
snapshot snapshot-concurrency snapshot-batch-pause snapshot-object-pause
checkpoint-schema checkpoint-interval progress-interval committed-write-counters-file committed-write-counters-since error-stuck-duration max-inflight-bytes
txn-split-rows txn-split-bytes max-row-bytes max-inflight-txns
object-failure-policy object-state-file object-retry-file pprof-addr
schema-recovery schema-recovery-target schema-recovery-fallback
sink-uri target-dsn target-uri target-password-file log-file log-level time-zone
source oracle-address oracle-service oracle-pdb oracle-pdb-service oracle-user oracle-password-file
oracle-read-timeout oracle-snapshot-read-timeout oracle-flashback start-scn oracle-after-scn logminer-txn-state-dir
logminer-dictionary logminer-duty logminer-max-delay logminer-lag logminer-continuous oracle-managed-dictionary
pg-address pg-database pg-user pg-password-file pg-sslmode pg-slot pg-publication pg-start-lsn
pg-ordered-commit pg-consistent-snapshot pg-snapshot-workers pg-snapshot-slices pg-snapshot-start-timeout
pg-table-repair-timeout pg-table-repair-lock-timeout pg-table-repair-max-bytes
mysql-address mysql-user mysql-password-file mysql-server-id mysql-tls mysql-tls-ca
mysql-consistent-snapshot mysql-snapshot-lock mysql-snapshot-workers mysql-snapshot-slices
mysql-snapshot-start-timeout mysql-start-position mysql-snapshot-recovery
mysql-failover-server-uuids mysql-gtid-state-dir
mssql-address mssql-database mssql-user mssql-password-file mssql-tls mssql-tls-ca
mssql-start-lsn mssql-snapshot-wait mssql-snapshot-chunk-rows mssql-added-columns mssql-retire-owned-cdc
tidb-address tidb-user tidb-password-file tidb-tls-ca fix compare-filters include-lob-values
output-dir scope chunk-rows threads recheck recheck-interval max-diffs
`

type comparison interface {
	RegisterFlags(*flag.FlagSet)
	Execute(context.Context, io.Writer, io.Writer) int
}

func run(ctx context.Context, args []string, out, diagnostics io.Writer) int {
	if len(args) == 1 && args[0] == "version" {
		fmt.Fprint(out, version.GetRawInfo())
		return 0
	}
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		fmt.Fprintln(out, usage)
		return 0
	}
	if len(args) < 2 {
		fmt.Fprintln(diagnostics, usage)
		return 2
	}

	var syncCmd app.Command
	syncCmd.Options.BaseTablesOnly = true
	var cmp comparison
	var register func(*flag.FlagSet)
	switch args[0] {
	case "postgres":
		register, cmp = syncCmd.RegisterPostgresFlags, &postgresdiff.Command{BaseTablesOnly: true}
	case "oracle":
		register, cmp = syncCmd.RegisterFlags, &oraclediff.Command{BaseTablesOnly: true}
	case "mysql":
		register, cmp = syncCmd.RegisterMySQLFlags, &mysqldiff.Command{BaseTablesOnly: true}
	case "mssql":
		register, cmp = syncCmd.RegisterMSSQLFlags, &mssqldiff.Command{BaseTablesOnly: true}
	default:
		fmt.Fprintln(diagnostics, usage)
		return 2
	}

	flags := tableFlags
	switch args[1] {
	case "snapshot":
		register = syncCmd.RegisterWatermarkFlags
		flags = `mapping create-target-tables prepare-target-tables-only validate-target-tables-only
applier-name source-id checkpoint-schema progress-interval committed-write-counters-file committed-write-counters-since error-stuck-duration snapshot-concurrency
snapshot-batch-pause snapshot-object-pause max-inflight-bytes txn-split-rows pprof-addr log-file time-zone sink-uri
require-ignore-target-columns runtime-policy-file runtime-policy-status-file
wm-address wm-user wm-password-file wm-database wm-read-timeout wm-tls wm-tls-ca wm-pg-sslmode`
	case "sync":
	case "sync-cmp":
		register = cmp.RegisterFlags
	default:
		fmt.Fprintln(diagnostics, usage)
		return 2
	}

	defaults := flag.NewFlagSet(args[1], flag.ContinueOnError)
	register(defaults)
	if args[1] == "snapshot" {
		syncCmd.Options.SnapshotOnly = true
		syncCmd.Options.Watermark.Type = args[0]
	}
	if args[0] == "oracle" && args[1] == "sync" {
		// The CE command requires LogMiner explicitly.
		syncCmd.Options.Source = ""
	}
	selected := flag.NewFlagSet(strings.Join(args[:2], " "), flag.ContinueOnError)
	selected.SetOutput(diagnostics)
	var mysqlStart string
	if args[0] == "mysql" && args[1] == "sync" {
		selected.StringVar(&mysqlStart, "mysql-resolve-start", "", "inspect current, file:pos or RFC3339 time and exit without opening a target")
	}
	if args[1] != "sync-cmp" {
		selected.BoolVar(&syncCmd.Options.CheckDefaultsOnly, "check-defaults-only", false, "check mapped column defaults without creating target tables or starting capture")
		selected.BoolVar(&syncCmd.Options.AllowDefaultLoss, "allow-default-loss", false, "allow documented lossy default conversions when creating tables")
	}
	for _, name := range strings.Fields(flags) {
		if original := defaults.Lookup(name); original != nil {
			help := original.Usage
			if args[1] == "snapshot" && name == "snapshot-concurrency" {
				help = "maximum number of source tables read concurrently during the full copy"
				if args[0] == "postgres" {
					// Older snapshot commands accepted the generic flag but read PostgreSQL serially.
					selected.Var(original.Value, "pg-snapshot-workers", help)
				}
			}
			if args[0] == "oracle" && args[1] == "sync" {
				switch name {
				case "source":
					help = "Oracle capture source (required: logminer)"
				case "checkpoint-schema":
					help = "target schema of the checkpoint table"
				case "snapshot":
					help = "without a checkpoint: auto copies tables into empty targets at a fixed SCN, truncate empties the targets before copying, none only streams changes"
				case "oracle-flashback":
					help = "read table rows as of an SCN: auto where permitted, on always, off never"
				case "oracle-snapshot-read-timeout":
					help = "network read timeout for the initial Oracle table snapshot"
				case "schema-recovery":
					help = "off stops at source schema changes; follow rebuilds affected target tables in modes that support recovery"
				case "snapshot-concurrency":
					help = "Oracle table snapshot reader count; above 1 can split keyed tables into parallel ranges"
				case "snapshot-object-pause":
					help = "pause between tables in a serial initial snapshot; 0 disables the pause"
				}
			}
			if name == "object-failure-policy" {
				help = "stop (default) or isolate: keep healthy Oracle LogMiner tables running when one cannot initialize"
			}
			selected.Var(original.Value, name, help)
		}
	}
	// The object coordinator re-executes this binary for a table cohort.
	parent := os.Getppid()
	oracleWorker := args[0] == "oracle" && args[1] == "sync" && parent > 0 &&
		slices.Contains(args[2:], "--object-worker-parent="+strconv.Itoa(parent))
	if oracleWorker {
		for _, name := range []string{"object-worker-parent", "object-worker-error-file", "logminer-window-state-dir"} {
			original := defaults.Lookup(name)
			selected.Var(original.Value, name, original.Usage)
		}
	}
	if err := selected.Parse(args[2:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if selected.NArg() != 0 {
		fmt.Fprintln(diagnostics, "unexpected positional argument")
		return 2
	}
	if args[1] == "sync-cmp" {
		return cmp.Execute(ctx, out, diagnostics)
	}
	if mysqlStart != "" {
		uuid, position, err := app.ResolveMySQLStart(ctx, &syncCmd.Options, mysqlStart)
		if err != nil {
			fmt.Fprintln(diagnostics, err)
			return 1
		}
		fmt.Fprintf(out, "%s\t%s\n", uuid, position)
		return 0
	}
	if args[0] == "oracle" && args[1] == "sync" {
		o := &syncCmd.Options
		if o.Source != app.SourceLogMiner {
			fmt.Fprintln(diagnostics, "Oracle table sync requires --source logminer")
			return 2
		}
		if o.SnapshotMode == app.SnapshotDatafile {
			fmt.Fprintln(diagnostics, "Oracle table sync in TiBridge CE supports --snapshot auto, truncate or none")
			return 2
		}
		if oracleWorker && (o.ObjectWorkerParent != parent || o.ObjectFailurePolicy != "stop" || o.PrepareTargetTablesOnly || o.ValidateTargetTablesOnly ||
			!strings.HasSuffix(o.MappingFile, ".mapping.json") || o.ObjectWorkerErrorFile != o.MappingFile+".error.json") {
			fmt.Fprintln(diagnostics, "invalid Oracle table worker arguments")
			return 2
		}
	}
	if err := syncCmd.Execute(ctx, args[0]+" applier", nil); err != nil {
		fmt.Fprintln(diagnostics, err)
		return 1
	}
	return 0
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// The Windows runner cannot send SIGINT. It passes a unique path for
	// this launch only, including when cdc relays the command to cdc-source.
	if path := os.Getenv("TIBRIDGE_WORKER_STOP_FILE"); path != "" {
		go func() {
			tick := time.NewTicker(250 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					if _, err := os.Stat(path); err == nil {
						cancel()
						return
					}
				}
			}
		}()
	}
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	cancel()
	os.Exit(code)
}
