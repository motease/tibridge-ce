//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func TestCommunityOracleFeatureBoundary(t *testing.T) {
	store := newTestStore(t)
	task := newTestTask("ce_oracle_ordinary")
	task.Engine, task.Source.Service, task.Source.PDB = "oracle", "FREE", "FREEPDB1"
	task.Objects = task.Objects[:1]
	task.Objects[0].Source = "FREEPDB1.APP.ORDERS"
	task.OracleFlashback = "on"
	created, err := store.create(task)
	if err != nil {
		t.Fatal(err)
	}
	if created.OracleSharedCapture != nil || created.SharedCapture != nil {
		t.Fatal("ordinary Oracle task enabled shared capture")
	}

	// Older ordinary tasks may carry the former edition's default checkbox.
	// An actual shared-stream checkpoint must never become an independent SCN.
	legacy := created
	enabled := true
	legacy.OracleSharedCapture = &enabled
	if err := validateEditionTask(legacy); err != nil {
		t.Fatalf("historical ordinary task with legacy default: %v", err)
	}
	task.ID, task.OracleSharedCapture = "ce_oracle_explicit_shared", &enabled
	if _, err := store.create(task); !errors.Is(err, errEnterpriseFeature) {
		t.Fatalf("explicit shared capture accepted: %v", err)
	}

	r := newRunner(store, fakeSliceRowsCDC(t, "oracle-flashback logminer-txn-state-dir oracle-read-timeout oracle-snapshot-read-timeout"))
	for _, operation := range []string{"sync", "sync-cmp"} {
		workers, err := r.command(legacy, "table", operation)
		if err != nil {
			t.Fatalf("ordinary worker %s: %v", operation, err)
		}
		if !slices.Contains(workers.Args, operation) || !slices.Contains(workers.Args, "--oracle-pdb") {
			t.Fatalf("ordinary %s missing Oracle mapping arguments: %v", operation, workers.Args)
		}
		if operation == "sync" && (!slices.Contains(workers.Args, "logminer") || !slices.Contains(workers.Args, "auto")) {
			t.Fatalf("ordinary snapshot/LogMiner options missing: %v", workers.Args)
		}
		if operation == "sync" {
			index := slices.Index(workers.Args, "--logminer-dictionary")
			if index < 0 || index+1 == len(workers.Args) || workers.Args[index+1] != "online" {
				t.Fatalf("ordinary Oracle sync requires the online LogMiner dictionary: %v", workers.Args)
			}
		}
	}
	for name, makeUnsupported := range map[string]func(*Task){
		"datafile": func(task *Task) { task.Datafile = &DatafileSnapshot{Dir: "/not-an-export"} },
		"shared stream": func(task *Task) {
			task.SharedCapture = &SharedCaptureStatus{Mode: sharedModeShared, Stream: "historical"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			unsupported := legacy
			makeUnsupported(&unsupported)
			if cmd, err := r.command(unsupported, "table", "sync"); cmd != nil || !errors.Is(err, errEnterpriseFeature) {
				t.Fatalf("disabled Oracle worker %s: %v, %v", name, cmd, err)
			}
		})
	}

}

func TestCommunityOracleTableCapabilitiesDoNotRequireViewCommands(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("command fixture requires a POSIX shell")
	}
	dir := t.TempDir()
	binary, trace := filepath.Join(dir, "cdc"), filepath.Join(dir, "calls")
	t.Setenv("TIBRIDGE_TEST_COMMAND_TRACE", trace)
	script := `#!/bin/sh
printf '%s\n' "$3" >>"$TIBRIDGE_TEST_COMMAND_TRACE"
case "$3" in
  sync|sync-cmp)
    printf '%s\n' '  -source string' '  -oracle-pdb string' '  -mapping string' '  -create-target-tables' '  -f, --fix' '  -oracle-read-timeout' '  -oracle-snapshot-read-timeout' '  -error-stuck-duration' '  -snapshot-concurrency' '  -snapshot-batch-pause' '  -snapshot-object-pause' '  -max-inflight-bytes'
    ;;
  *) exit 2 ;;
esac
`
	if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	c := &Controller{runner: &runner{cdc: binary}}
	got := c.OracleCapabilities(context.Background())
	recovery := got.Recovery["oracle"]
	if !got.TableSyncReady || !got.CompareReady || !recovery.InternalRetryReady ||
		!recovery.SnapshotSpeedReady || !recovery.SnapshotParallelReady ||
		!recovery.OracleReadTimeoutReady || !recovery.OracleQueryTimeoutReady {
		t.Fatalf("ordinary capabilities require a view helper: %+v", got)
	}
	if got.DatafileSnapshotReady || got.DatafileLoadReady ||
		got.DatafileCompareReady {
		t.Fatalf("capability endpoint advertises disabled operation: %+v", got)
	}
	calls, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	for _, hidden := range []string{"view-sync", "datafile-load", "shared-capture"} {
		if strings.Contains(string(calls), hidden) {
			t.Fatalf("probed disabled %s", hidden)
		}
	}
}

func TestCommunityCapabilityProbeRequiresDeclaredOptions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("command fixture requires a POSIX shell")
	}
	binary := filepath.Join(t.TempDir(), "cdc")
	help := `#!/bin/sh
printf '%s\n' 'Usage of oracle sync:' '  -mapping-format string' '    See --mapping in the documentation.'
`
	if err := os.WriteFile(binary, []byte(help), 0700); err != nil {
		t.Fatal(err)
	}
	if err := sourceCommandOptions(context.Background(), binary, "oracle", "sync", "mapping"); err == nil || !strings.Contains(err.Error(), "--mapping") {
		t.Fatalf("undeclared mapping option was accepted: %v", err)
	}
}

func TestCommunityOracleTiDBStartupOptions(t *testing.T) {
	store := newTestStore(t)
	task := newTestTask("oracle_tidb_start")
	task.Engine, task.TargetEngine, task.Source.Service, task.Source.PDB = "oracle", "tidb", "FREE", "FREEPDB1"
	task.Objects = task.Objects[:1]
	task.Objects[0].Source = "FREEPDB1.APP.ORDERS"
	created, err := store.create(task)
	if err != nil {
		t.Fatal(err)
	}
	// Use the ordinary LogMiner route of a saved task without a managed dictionary.
	created.oracleDictionaryGeneration = ""
	created.SelfHealMode, created.SelfHealIntervalMin = "off", 0
	created.OracleFlashback, created.LogMinerTxnState = "auto", nil
	r := newRunner(store, filepath.Join(t.TempDir(), "no-self-heal-helper"))
	for _, recovery := range []string{"off", "follow"} {
		created.SchemaRecovery, created.SchemaRecoveryTarget = recovery, "archive"
		cmd, err := r.command(created, "table", "sync")
		if err != nil {
			t.Fatalf("schema recovery %s: %v", recovery, err)
		}
		if slices.Contains(cmd.Args, "--self-heal-mode") || !slices.Contains(cmd.Args, "--logminer-dictionary") ||
			slices.Contains(cmd.Args, "--schema-recovery") != (recovery == "follow") {
			t.Fatalf("incorrect Oracle startup arguments: %v", cmd.Args)
		}
	}
	created.SelfHealMode = "auto"
	if _, err := r.command(created, "table", "sync"); err == nil || !strings.Contains(err.Error(), "自愈") {
		t.Fatalf("unsupported explicit self-heal was accepted: %v", err)
	}
}

func TestCommunityOracleTiDBPreflightOptions(t *testing.T) {
	task := newTestTask("oracle_preflight")
	task.Engine, task.TargetEngine, task.OracleFlashback = "oracle", "tidb", "on"
	task.Objects = task.Objects[:1]
	// CE table help uses Go's single-dash declarations. A longer option or
	// a mention in prose must not satisfy a required option.
	const options = "source oracle-address oracle-password-file oracle-pdb mapping fix tidb-address tidb-password-file error-stuck-duration create-target-tables snapshot-batch-pause snapshot-object-pause max-inflight-bytes logminer-duty logminer-max-delay logminer-lag logminer-continuous"
	for _, present := range []bool{true, false} {
		dir := t.TempDir()
		binary := filepath.Join(dir, "cdc")
		start, newline := "#!/bin/sh", "\n"
		if runtime.GOOS == "windows" {
			binary += ".cmd"
			start, newline = "@echo off", "\r\n"
		}
		lines := []string{start}
		for _, option := range strings.Fields(options) {
			lines = append(lines, "echo -"+option+" string")
		}
		if present {
			lines = append(lines, "echo -oracle-flashback string")
		} else {
			lines = append(lines, "echo -oracle-flashback-extra string", "echo see --oracle-flashback")
		}
		if err := os.WriteFile(binary, []byte(strings.Join(lines, newline)+newline), 0700); err != nil {
			t.Fatal(err)
		}
		checks := taskBinaryChecks(context.Background(), binary, task)
		if len(checks) != 2 || !checks[1].OK || checks[0].OK != present ||
			!present && !strings.Contains(checks[0].Detail, "--oracle-flashback") {
			t.Fatalf("declared=%v, preflight=%+v", present, checks)
		}
	}
}
