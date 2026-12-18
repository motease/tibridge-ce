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
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclediff"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelinks"
	"github.com/pingcap/ticdc/pkg/logger"
	"github.com/pingcap/ticdc/pkg/version"
	"go.uber.org/zap"
)

// Command is the command line of an applier: its options and where it logs.
// The standalone appliers and "cdc source" share it, so both take the same
// flags.
type Command struct {
	Options        Options
	LogFile        string
	LogLevel       string
	LogMaxSize     int
	LogMaxDays     int
	LogMaxBackups  int
	LogCompression string
}

// RegisterFlags binds the options of the Oracle sources and the log flags.
func (c *Command) RegisterFlags(fs *flag.FlagSet) {
	c.Options.RegisterFlags(fs)
	c.registerLogFlags(fs)
}

// RegisterPostgresFlags binds the options of the PostgreSQL source and the
// log flags.
func (c *Command) RegisterPostgresFlags(fs *flag.FlagSet) {
	c.Options.RegisterPostgresFlags(fs)
	c.registerLogFlags(fs)
}

// RegisterMySQLFlags binds the options of the MySQL source and the log
// flags.
func (c *Command) RegisterMySQLFlags(fs *flag.FlagSet) {
	c.Options.RegisterMySQLFlags(fs)
	c.registerLogFlags(fs)
}

// RegisterTiDBFlags binds native TiDB capture and log flags.
func (c *Command) RegisterTiDBFlags(fs *flag.FlagSet) {
	c.Options.RegisterTiDBFlags(fs)
	c.registerLogFlags(fs)
}

// RegisterMSSQLFlags binds the options of the SQL Server source and the log
// flags.
func (c *Command) RegisterMSSQLFlags(fs *flag.FlagSet) {
	c.Options.RegisterMSSQLFlags(fs)
	c.registerLogFlags(fs)
}

// RegisterGreenplumFlags binds the options of the Greenplum source and the
// log flags.
func (c *Command) RegisterGreenplumFlags(fs *flag.FlagSet) {
	c.Options.RegisterGreenplumFlags(fs)
	c.registerLogFlags(fs)
}

// RegisterDamengFlags binds the options of the Dameng source and log flags.
func (c *Command) RegisterDamengFlags(fs *flag.FlagSet) {
	c.Options.RegisterDamengFlags(fs)
	c.registerLogFlags(fs)
}

// RegisterWatermarkFlags binds the options of the watermark source and log
// flags.
func (c *Command) RegisterWatermarkFlags(fs *flag.FlagSet) {
	c.Options.RegisterWatermarkFlags(fs)
	c.registerLogFlags(fs)
}

func (c *Command) registerLogFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.LogFile, "log-file", "", "log file path, stdout when empty")
	fs.StringVar(&c.LogLevel, "log-level", "info", "log level")
	fs.IntVar(&c.LogMaxSize, "log-max-size", 100, "maximum size of one log file in MB")
	fs.IntVar(&c.LogMaxDays, "log-max-days", 7, "maximum age of rotated log files in days")
	fs.IntVar(&c.LogMaxBackups, "log-max-backups", 10, "maximum number of rotated log files")
	fs.StringVar(&c.LogCompression, "log-compression", "gzip", "compression for rotated log files: gzip or empty")
}

// Execute sets up logging and runs the applier until ctx is done. name, such
// as "oracle applier", names it in the log.
func (c *Command) Execute(ctx context.Context, name string, ext Extension) error {
	// The Oracle sessions of an applier name it, so that a DBA tells which
	// task a session serves, and a session that outlived its process.
	c.Options.Oracle.Program = c.Options.ApplierName
	return c.execute(ctx, name, func() error {
		if c.Options.CheckDefaultsOnly || c.Options.ValidateTargetTablesOnly || c.Options.PrepareTargetTablesOnly || c.Options.SelfHealPreflight {
			return Run(ctx, &c.Options, ext)
		}
		if c.Options.ObjectWorkerParent > 0 {
			return runIsolationWorker(ctx, &c.Options, ext)
		}
		if c.Options.ObjectFailurePolicy == "isolate" {
			return runObjectIsolation(ctx, &c.Options, ext)
		}
		if c.Options.ObjectFailurePolicy != "" && c.Options.ObjectFailurePolicy != "stop" {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--object-failure-policy must be stop or isolate")
		}
		return Run(ctx, &c.Options, ext)
	})
}

func (c *Command) execute(ctx context.Context, name string, run func() error) error {
	root := os.Getenv("TICDC_SOURCE_STATE_DIR")
	if root == "" {
		root = c.Options.LogMinerTxnStateDir
	}
	if root != "" && c.Options.ApplierName != "" {
		if err := oraclelinks.CheckOriginalResultReplay(root, c.Options.ApplierName); err != nil {
			return err
		}
		if err := oraclediff.CheckSCNResultReplay(root, c.Options.ApplierName); err != nil {
			return err
		}
	}
	if c.Options.SelfHealPreflight && c.Options.Source != SourceLogMiner &&
		(c.Options.Source != SourceWatermark || c.Options.Handoff != handoffAuto) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("SCN repair admission requires independent Oracle LogMiner or fusion")
	}
	if c.Options.LogMinerWindowStateDir == "" && c.LogFile != "" {
		// Services may have a read only home/cache directory. The task's
		// log directory is already used for writable, persistent task files.
		c.Options.LogMinerWindowStateDir = filepath.Join(filepath.Dir(c.LogFile), "logminer-windows")
	}
	if err := logger.InitLogger(&logger.Config{
		Level: c.LogLevel, File: c.LogFile,
		FileMaxSize: c.LogMaxSize, FileMaxDays: c.LogMaxDays, FileMaxBackups: c.LogMaxBackups,
		FileCompression: c.LogCompression,
	}); err != nil {
		fmt.Fprintln(os.Stderr, "init logger failed:", err)
		return err
	}
	version.LogVersionInfo(name)
	tuneGC()
	stopResources := startResourceMetrics(ctx, c.LogFile)
	defer stopResources()
	watchProfileSignal(ctx, profileDir(&c.Options, c.LogFile))
	if err := run(); err != nil {
		// A driver error can quote a connection string.
		err = externalsource.RedactError(err)
		if c.Options.ObjectWorkerErrorFile != "" {
			failure := objectWorkerFailure{Version: 1, Fatal: externalsource.IsFatal(err), Reason: err.Error()}
			if saveErr := saveIsolationJSON(c.Options.ObjectWorkerErrorFile, failure); saveErr != nil {
				log.Warn("external source cannot persist worker failure", zap.Error(saveErr))
			}
		}
		log.Error(name+" exited with error", zap.Error(err))
		return err
	}
	log.Info(name + " exited")
	return nil
}
