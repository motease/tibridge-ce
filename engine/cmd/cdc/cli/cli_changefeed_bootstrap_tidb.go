// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// TiBridge CE contributions by TenSafe.

package cli

import (
	"encoding/json"
	"io"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/ticdc/cmd/cdc/factory"
	"github.com/pingcap/ticdc/cmd/util"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/externalsource/tidbbootstrap"
	"github.com/spf13/cobra"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
)

const bootstrapTiDBCommand = "bootstrap-tidb"

func newCmdBootstrapTiDB(f factory.Factory) *cobra.Command {
	cfg := tidbbootstrap.Config{Keyspace: common.DefaultKeyspaceName}
	var errorStuckDuration time.Duration
	var checkOnly bool
	var speedFile string
	var pdURL, sourcePasswordFile, sourceTLS, sourceCA, targetURIFile, mappingFile string
	cmd := &cobra.Command{
		Use:          bootstrapTiDBCommand,
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		Short:        "Load an ordinary-table TiDB snapshot into PostgreSQL, SQL Server, Oracle, MySQL or a separate TiDB cluster and create its native changefeed",
		Long: "Load a fixed-TSO TiDB snapshot into precreated empty PostgreSQL, SQL Server, Oracle, MySQL or TiDB tables, then create its native changefeed. " +
			"With --incremental-only, keep the existing target rows and start native capture at the verified baseline TSO. " +
			"Use a UTC native CDC server. Keep source and target table DDL and competing target writes frozen during bootstrap. " +
			"Use the same state file, tables, and TSO when restarting. Oracle requires oracle-strict=true and an explicit service for a writable primary PDB or 11g non-CDB. " +
			"MySQL and TiDB use explicit TCP ports and their native DDL rules. For an independent TiDB target, use tidb:// or tidb+ssl:// with an endpoint bound to one cluster. " +
			"The TiDB target account needs direct global SELECT to verify cluster identity and incoming foreign keys. " +
			"A successful run writes its handoff JSON to stdout. TiCDC diagnostics go to stderr.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if cfg.SnapshotConcurrency < 1 || cfg.SnapshotConcurrency > 8 {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--snapshot-concurrency must be between 1 and 8")
			}
			if cmd.Flags().Changed("changefeed-error-stuck-duration") {
				cfg.ChangefeedErrorStuckDuration = &errorStuckDuration
			}
			if speedFile != "" {
				cfg.SnapshotPacing = bootstrapSnapshotPacing(speedFile)
			}
			ctx := cmd.Context()
			secret, err := readBootstrapFile(sourcePasswordFile, "TiDB source password")
			if err != nil {
				return err
			}
			cfg.SourcePass = strings.TrimRight(string(secret), "\r\n")
			cfg.SourceTLS, err = mysqlbinlog.TLSConfig(sourceTLS, sourceCA, cfg.SourceAddress)
			if err != nil {
				return externalsource.RedactError(err)
			}
			if sourceTLS != "" && sourceTLS != "verify" {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bootstrap source TLS must use certificate verification")
			}
			secret, err = readBootstrapFile(targetURIFile, "SQL target URI")
			if err != nil {
				return err
			}
			cfg.TargetURI, err = url.Parse(strings.TrimSpace(string(secret)))
			if err != nil {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid SQL target URI file")
			}
			cfg.Routes, err = readBootstrapRoutes(mappingFile)
			if err != nil {
				return err
			}
			credential := f.GetCredential()
			if err := util.VerifyPdEndpoint(pdURL, credential.IsTLSEnabled()); err != nil {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid source PD endpoint or mismatched TLS options")
			}
			cfg.SourcePDTLS = nil
			if credential.IsTLSEnabled() {
				cfg.SourcePDTLS, err = credential.ToTLSConfig()
				if err != nil {
					return errors.WrapError(errors.ErrExternalSourceFeed, err, "configure TLS for source PD identity")
				}
			}
			client, err := pd.NewClientWithContext(ctx, "tibridge-bootstrap", []string{pdURL}, credential.PDSecurityOption(),
				opt.WithCustomTimeoutOption(10*time.Second), opt.WithMaxErrorRetry(2), opt.WithEnableRouterClient(false))
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceFeed, err, "connect to source PD")
			}
			defer client.Close()
			api, err := f.APIV2Client()
			if err != nil {
				return errors.ErrExternalSourceFeed.GenWithStackByArgs("connect to native TiCDC; verify --server and its credentials")
			}
			run := tidbbootstrap.Start
			if checkOnly {
				run = tidbbootstrap.CheckIncremental
			}
			result, err := run(ctx, cfg, pdURL, client, api)
			if err != nil {
				return externalsource.RedactError(err)
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(result)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&pdURL, "source-pd", "", "HTTP(S) URL of the source PD member")
	flags.StringVar(&cfg.SourceAddress, "source-address", "", "TiDB SQL host:port used for historical reads")
	flags.StringVar(&cfg.SourceUser, "source-user", "", "TiDB SQL user with reads on the tables and CLUSTER_INFO")
	flags.StringVar(&sourcePasswordFile, "source-password-file", "", "file containing the TiDB SQL password")
	flags.StringVar(&sourceTLS, "source-tls", "", "TiDB SQL TLS mode: verify or unset for local non-TLS")
	flags.StringVar(&sourceCA, "source-tls-ca", "", "PEM CA file for TiDB SQL TLS verification")
	flags.BoolVar(&checkOnly, "check-only", false, "validate an incremental baseline without opening state, acquiring a GC lease or creating a feed")
	flags.BoolVar(&cfg.IncrementalOnly, "incremental-only", false, "use an existing consistent target baseline at --start-ts; verify schema and skip all snapshot writes")
	flags.StringVar(&speedFile, "snapshot-speed-file", "", "Web task JSON with a live snapshot_speed (low, medium, high)")
	flags.IntVar(&cfg.SnapshotConcurrency, "snapshot-concurrency", 1, "maximum number of tables to copy concurrently at the fixed start TSO (1-8)")
	flags.DurationVar(&cfg.ReadTimeout, "source-read-timeout", time.Minute, "timeout for each source SQL read")
	flags.StringVar(&targetURIFile, "target-uri-file", "", "file containing the PostgreSQL, SQL Server, strict Oracle, MySQL or TiDB sink URI")
	flags.StringVar(&mappingFile, "mapping", "", "JSON file with a tables array of source, target_schema and target_table")
	flags.StringVar(&cfg.StateFile, "state-file", "", "absolute path of the exclusive bootstrap state file")
	flags.StringVar(&cfg.Changefeed, "changefeed-id", "", "native changefeed ID to create")
	flags.DurationVar(&errorStuckDuration, "changefeed-error-stuck-duration", 0, "set the retry duration in the initial native changefeed request (e.g. 1h, minimum 30m or 0 for unlimited retries). Omit to preserve the default. Reuse the same setting on restart")
	flags.Uint64Var(&cfg.StartTS, "start-ts", 0, "fixed TiDB snapshot and native start TSO")
	for _, name := range []string{"source-pd", "source-address", "source-user", "source-password-file", "target-uri-file", "mapping", "state-file", "changefeed-id", "start-ts"} {
		_ = cmd.MarkFlagRequired(name)
	}
	return cmd
}

// Multiple table workers share one policy read per second. Retain the last
// valid speed if a read coincides with an interrupted task save.
func bootstrapSnapshotPacing(path string) func() externalsource.SnapshotPacer {
	var mu sync.Mutex
	var last time.Time
	speed := "medium"
	return func() externalsource.SnapshotPacer {
		mu.Lock()
		defer mu.Unlock()
		if time.Since(last) >= time.Second {
			last = time.Now()
			var task struct {
				Speed string `json:"snapshot_speed"`
			}
			if data, err := os.ReadFile(path); err == nil && json.Unmarshal(data, &task) == nil {
				switch task.Speed {
				case "low", "medium", "high":
					speed = task.Speed
				}
			}
		}
		batch, object := (externalsource.RuntimePolicy{SnapshotSpeed: speed}).SnapshotPauses()
		return externalsource.SnapshotPacer{BatchPause: batch, ObjectPause: object}
	}
}

func readBootstrapFile(path, purpose string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read "+purpose+" file")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read "+purpose+" file")
	}
	if len(data) > 1<<20 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(purpose + " file exceeds 1 MiB")
	}
	return data, nil
}

func readBootstrapRoutes(path string) ([]tidbbootstrap.Route, error) {
	data, err := readBootstrapFile(path, "bootstrap mapping")
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	var mapping struct {
		Tables []tidbbootstrap.Route `json:"tables"`
	}
	if err := decoder.Decode(&mapping); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "decode bootstrap mapping")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bootstrap mapping must contain one JSON object")
	}
	return mapping.Tables, nil
}
