// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

type OracleCapabilities struct {
	TargetEngines        []string `json:"target_engines"`
	TableSyncReady       bool     `json:"table_sync_ready"`
	CompareReady         bool     `json:"compare_ready"`
	RequiresCDCServer    bool     `json:"requires_cdc_server"`
	SnapshotMode         string   `json:"snapshot_mode"`
	ChangeSource         string   `json:"change_source"`
	SupportedColumnTypes []string `json:"supported_column_types"`
	UnsupportedTypes     []string `json:"unsupported_types"`
	Errors               []string `json:"errors,omitempty"`
	MSSQLTableSyncReady  bool     `json:"mssql_table_sync_ready"`
	MSSQLCompareReady    bool     `json:"mssql_compare_ready"`
	MSSQLErrors          []string `json:"mssql_errors,omitempty"`
	// WatermarkReady reports cdc source watermark sync, which captures
	// Oracle, MySQL, PostgreSQL and SQL Server tables without a change log.
	// DatafileSnapshotReady reports --snapshot datafile of oracle sync: the
	// full load of the tables from the datafile copies a DBA exported.
	DatafileSnapshotReady bool `json:"datafile_snapshot_ready"`
	// DatafileLoadReady reports oracle datafile-load: an offline full load
	// from an export directory, without the source database.
	DatafileLoadReady bool `json:"datafile_load_ready"`
	// DatafileCompareReady reports oracle sync-cmp --datafile-dir: the
	// comparison of an offline load without a source with its copies.
	DatafileCompareReady       bool                          `json:"datafile_compare_ready"`
	DatafileRoots              []string                      `json:"datafile_roots,omitempty"`
	TiDBBootstrapParallelReady bool                          `json:"tidb_bootstrap_parallel_ready"`
	TableSnapshotReady         bool                          `json:"table_snapshot_ready"`
	WatermarkReady             bool                          `json:"watermark_ready"`
	WatermarkErrors            []string                      `json:"watermark_errors,omitempty"`
	Recovery                   map[string]RecoveryCapability `json:"recovery"`
}

type RecoveryCapability struct {
	PGOrderedCommitReady      bool `json:"pg_ordered_commit_ready"`
	RuntimePolicyReady        bool `json:"runtime_policy_ready"`
	ObjectIsolationReady      bool `json:"object_isolation_ready"`
	InternalRetryReady        bool `json:"internal_retry_ready"`
	SchemaRecoveryReady       bool `json:"schema_recovery_ready"`
	SnapshotSpeedReady        bool `json:"snapshot_speed_ready"`
	SnapshotOnlyParallelReady bool `json:"snapshot_only_parallel_ready"`
	SnapshotParallelReady     bool `json:"snapshot_parallel_ready"`
	// SchemaRecoveryFallbackReady reports --schema-recovery-fallback of the engine.
	SchemaRecoveryFallbackReady bool `json:"schema_recovery_fallback_ready"`
	// SelfHealReady reports --self-heal-interval of the engine.
	SelfHealModeReady        bool `json:"self_heal_mode_ready"`
	SelfHealReady            bool `json:"self_heal_ready"`
	MSSQLRetireOwnedCDCReady bool `json:"mssql_retire_owned_cdc_ready,omitempty"`
	MSSQLAddedColumnsReady   bool `json:"mssql_added_columns_ready,omitempty"`
	OracleQueryTimeoutReady  bool `json:"oracle_query_timeout_ready,omitempty"`
	OracleReadTimeoutReady   bool `json:"oracle_read_timeout_ready"`
	// WatermarkHandoffReady reports --wm-handoff of watermark sync, which
	// hands the tables of a watermark task over to the log capture.
	WatermarkHandoffReady bool     `json:"watermark_handoff_ready"`
	Errors                []string `json:"errors"`
}

func sourceCommandHelpOutput(ctx context.Context, binary, engine, command string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, binary, "source", engine, command, "--help").CombinedOutput()
	if err != nil {
		return nil, errors.New(command + " 不可用: " + err.Error())
	}
	return output, nil
}

func sourceCommandHelp(ctx context.Context, binary, engine, command string, flags ...string) error {
	output, err := sourceCommandHelpOutput(ctx, binary, engine, command)
	if err != nil {
		return err
	}
	for _, flag := range flags {
		if !strings.Contains(string(output), flag) {
			return errors.New(command + " 缺少参数 " + flag)
		}
	}
	return nil
}

// sourceCommandOptions checks declared options rather than help text. The
// standard Go flag package renders -name while other releases render --name.
func sourceCommandOptions(ctx context.Context, binary, engine, command string, flags ...string) error {
	output, err := sourceCommandHelpOutput(ctx, binary, engine, command)
	if err != nil {
		return err
	}
	return checkDeclaredOptions(output, command, flags...)
}

func checkDeclaredOptions(output []byte, command string, flags ...string) error {
	declared := make(map[string]bool)
	for _, line := range strings.Split(string(output), "\n") {
		for _, field := range strings.Fields(line) {
			option, ok := strings.CutPrefix(field, "-")
			if !ok {
				break
			}
			name, _, _ := strings.Cut(strings.TrimSuffix(strings.TrimPrefix(option, "-"), ","), "=")
			declared[name] = true
		}
	}
	for _, flag := range flags {
		if !declared[flag] {
			return errors.New(command + " 缺少参数 --" + flag)
		}
	}
	return nil
}

func nativeBootstrapParallelHelp(ctx context.Context, binary string) error {
	return nativeBootstrapHelp(ctx, binary, "snapshot-concurrency")
}

func nativeBootstrapHelp(ctx context.Context, binary string, flags ...string) error {
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, binary, "cli", "changefeed", "bootstrap-tidb", "--help").CombinedOutput()
	if err != nil {
		return err
	}
	return checkDeclaredOptions(output, "bootstrap-tidb", flags...)
}

// New TiCDC distributions run every source command through cdc-source. Older
// distributions use individual appliers. Match the dispatcher's preference so
// leftover legacy files cannot override the capabilities of the active engine.
func sourceExecutable(binary string) (string, error) {
	suffix := ""
	if runtime.GOOS == "windows" {
		suffix = ".exe"
	}
	name := "cdc-source" + suffix
	path, err := exec.LookPath(filepath.Join(filepath.Dir(binary), name))
	if err == nil {
		return path, nil
	}
	return exec.LookPath(name)
}

func (c *Controller) OracleCapabilities(ctx context.Context) OracleCapabilities {
	out := OracleCapabilities{
		TargetEngines: []string{"oracle", "mysql", "postgres", "mssql", "tidb"},
		SnapshotMode:  "auto", ChangeSource: "logminer",
		SupportedColumnTypes: []string{"NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE", "DATE", "TIMESTAMP", "VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "RAW", "INTERVAL", "CLOB", "NCLOB", "BLOB", "LONG", "XMLTYPE", "TIMESTAMP(6) WITH TIME ZONE", "TIMESTAMP(9) WITH TIME ZONE", "TIMESTAMP(6) WITH LOCAL TIME ZONE"},
		UnsupportedTypes:     []string{"BFILE", "OBJECT", "TIMESTAMP(7–9) WITH LOCAL TIME ZONE"},
		Recovery:             make(map[string]RecoveryCapability),
	}
	if err := sourceCommandOptions(ctx, c.runner.cdc, "oracle", "sync", "source", "oracle-pdb", "mapping", "create-target-tables"); err != nil {
		out.Errors = append(out.Errors, err.Error())
	} else {
		out.TableSyncReady = true
	}
	out.TableSnapshotReady = sourceCommandOptions(ctx, c.runner.cdc, "mysql", "snapshot", "wm-password-file", "create-target-tables", "txn-split-rows", "mapping") == nil
	out.TiDBBootstrapParallelReady = nativeBootstrapParallelHelp(ctx, c.runner.cdc) == nil

	if err := sourceCommandOptions(ctx, c.runner.cdc, "oracle", "sync-cmp", "oracle-pdb", "mapping", "fix"); err != nil {
		out.Errors = append(out.Errors, err.Error())
	} else {
		out.CompareReady = true
	}
	if err := sourceCommandHelp(ctx, c.runner.cdc, "watermark", "sync", "wm-type", "wm-address", "wm-password-file",
		"wm-open-txn-max-wait", "mapping", "create-target-tables"); err != nil {
		out.WatermarkErrors = append(out.WatermarkErrors, err.Error())
	} else {
		out.WatermarkReady = true
	}
	if err := sourceCommandOptions(ctx, c.runner.cdc, "mssql", "sync", "mssql-address", "mssql-database", "mssql-password-file", "mapping", "create-target-tables", "mssql-added-columns"); err != nil {
		out.MSSQLErrors = append(out.MSSQLErrors, err.Error())
	} else {
		out.MSSQLTableSyncReady = true
	}

	if err := sourceCommandOptions(ctx, c.runner.cdc, "mssql", "sync-cmp", "mssql-address", "mssql-database", "mapping", "tidb-address", "fix"); err != nil {
		out.MSSQLErrors = append(out.MSSQLErrors, err.Error())
	} else {
		out.MSSQLCompareReady = true
	}
	if out.Errors == nil {
		out.Errors = []string{}
	}
	if out.MSSQLErrors == nil {
		out.MSSQLErrors = []string{}
	}
	handoffReady := sourceCommandHelp(ctx, c.runner.cdc, "watermark", "sync", "wm-handoff", "wm-handoff-flags", "wm-handoff-verify") == nil
	for _, engine := range []string{"oracle", "mysql", "postgres", "mssql"} {
		capability := RecoveryCapability{Errors: []string{}, WatermarkHandoffReady: handoffReady}
		if engine == "postgres" {
			capability.PGOrderedCommitReady = checkPGOrderedCommitEngine(ctx, c.runner.cdc) == nil
		}

		if engine == "oracle" {
			capability.ObjectIsolationReady = sourceCommandHelp(ctx, c.runner.cdc, engine, "sync", "object-failure-policy", "object-state-file", "object-retry-file") == nil
		}
		retrySyncErr := sourceCommandHelp(ctx, c.runner.cdc, engine, "sync", "error-stuck-duration")
		syncErr := sourceCommandHelp(ctx, c.runner.cdc, engine, "sync", "schema-recovery", "schema-recovery-target")
		snapshotSyncErr := sourceCommandHelp(ctx, c.runner.cdc, engine, "sync", "snapshot-batch-pause", "snapshot-object-pause", "max-inflight-bytes")
		capability.InternalRetryReady = retrySyncErr == nil
		capability.SchemaRecoveryReady = syncErr == nil
		capability.SnapshotSpeedReady = snapshotSyncErr == nil
		capability.RuntimePolicyReady = sourceCommandHelp(ctx, c.runner.cdc, engine, "sync", "runtime-policy-file", "runtime-policy-status-file") == nil
		capability.SnapshotOnlyParallelReady = sourceCommandOptions(ctx, c.runner.cdc, engine, "snapshot", snapshotWorkerFlag(engine, "snapshot")) == nil
		capability.SnapshotParallelReady = sourceCommandOptions(ctx, c.runner.cdc, engine, "sync", snapshotWorkerFlag(engine, "sync")) == nil
		capability.SchemaRecoveryFallbackReady = capability.SchemaRecoveryReady &&
			sourceCommandHelp(ctx, c.runner.cdc, engine, "sync", "schema-recovery-fallback") == nil
		capability.SelfHealReady = capability.SchemaRecoveryReady &&
			sourceCommandHelp(ctx, c.runner.cdc, engine, "sync", "self-heal-interval") == nil
		if engine == "oracle" {
			capability.SelfHealModeReady = sourceCommandHelp(ctx, c.runner.cdc, engine, "sync", fingerprintSelfHealHelp) == nil
			capability.OracleReadTimeoutReady =
				sourceCommandHelp(ctx, c.runner.cdc, engine, "sync", "oracle-read-timeout") == nil
			capability.OracleQueryTimeoutReady =
				sourceCommandHelp(ctx, c.runner.cdc, engine, "sync", "oracle-snapshot-read-timeout") == nil &&
					sourceCommandHelp(ctx, c.runner.cdc, engine, "sync-cmp", "oracle-read-timeout") == nil
		}
		if retrySyncErr != nil {
			capability.Errors = append(capability.Errors, retrySyncErr.Error())
		}
		if syncErr != nil {
			capability.Errors = append(capability.Errors, syncErr.Error())
		}
		if snapshotSyncErr != nil {
			capability.Errors = append(capability.Errors, snapshotSyncErr.Error())
		}
		if engine == "mssql" {
			addedErr := sourceCommandHelp(ctx, c.runner.cdc, engine, "sync", "mssql-added-columns")
			capability.MSSQLAddedColumnsReady = addedErr == nil
			if addedErr != nil {
				capability.Errors = append(capability.Errors, addedErr.Error())
			}
			retireErr := sourceCommandHelp(ctx, c.runner.cdc, engine, "sync", "mssql-retire-owned-cdc")
			capability.MSSQLRetireOwnedCDCReady = retireErr == nil
			if retireErr != nil {
				capability.Errors = append(capability.Errors, retireErr.Error())
			}
		}
		out.Recovery[engine] = capability
	}
	return out
}
