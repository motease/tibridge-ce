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
	"net"
	"os"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/damengdriver"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/damengdsn"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"go.uber.org/zap"
)

// DamengOptions connects to a DM8 database as the LogMiner capture user.
type DamengOptions struct {
	Address      string
	User         string
	PasswordFile string
	StartSCN     uint64
	MaxWindow    uint64
	PollInterval time.Duration
	Lag          time.Duration
}

func (o *DamengOptions) registerFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.Address, "dameng-address", "", "Dameng host:port")
	fs.StringVar(&o.User, "dameng-user", "", "Dameng LogMiner capture user")
	fs.StringVar(&o.PasswordFile, "dameng-password-file", "", "file containing the capture user's password")
	fs.Uint64Var(&o.StartSCN, "dameng-start-scn", 0, "with --snapshot=none: SCN to start from; 0 starts at the current SCN")
	fs.Uint64Var(&o.MaxWindow, "dameng-window", 200000, "maximum SCNs mined per window")
	fs.DurationVar(&o.PollInterval, "dameng-poll-interval", time.Second, "how often to poll Dameng archives")
	fs.DurationVar(&o.Lag, "dameng-lag", 5*time.Second, "minimum age of the latest mined SCN")
}

func (o *DamengOptions) validateConnection() error {
	invalid := func(msg string) error { return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(msg) }
	switch {
	case !damengdriver.Available():
		return invalid(damengdriver.UnavailableMessage)
	case o.Address == "":
		return invalid("--dameng-address is required")
	case o.User == "":
		return invalid("--dameng-user is required")
	case o.PasswordFile == "":
		return invalid("--dameng-password-file is required")
	}
	if _, _, err := net.SplitHostPort(o.Address); err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "--dameng-address must be host:port")
	}
	return nil
}

func (o *DamengOptions) validate(snapshot string) error {
	if err := o.validateConnection(); err != nil {
		return err
	}
	invalid := func(msg string) error { return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(msg) }
	switch {
	case o.StartSCN != 0 && snapshot != SnapshotNone:
		return invalid("--dameng-start-scn requires --snapshot=none")
	case o.MaxWindow == 0:
		return invalid("--dameng-window must be positive")
	case o.PollInterval <= 0:
		return invalid("--dameng-poll-interval must be positive")
	case o.Lag < 0:
		return invalid("--dameng-lag must not be negative")
	}
	return nil
}

func (o *DamengOptions) open() (*sql.DB, error) {
	if !damengdriver.Available() {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(damengdriver.UnavailableMessage)
	}
	secret, err := os.ReadFile(o.PasswordFile)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read --dameng-password-file")
	}
	dsn := damengdsn.Format(o.Address, o.User, strings.TrimRight(string(secret), "\r\n"))
	db, err := damengdriver.Open(dsn)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "open Dameng driver")
	}
	db.SetMaxIdleConns(0)
	return db, nil
}

func prepareDamengSnapshot(ctx context.Context, o *Options, target, source *sql.DB,
	mapping *externalsource.MappingConfig, store externalsource.TargetCheckpointStore, capture *Capture,
) error {
	if o.SnapshotMode == SnapshotNone {
		return nil
	}
	if _, found, err := store.Load(ctx); err != nil || found {
		return err
	}
	if err := emptySnapshotTargets(ctx, o.SnapshotMode, o.target(), target, mapping, "dameng applier"); err != nil {
		return err
	}
	ckpt, err := oraclelogminer.PrepareDamengSnapshot(ctx, source, capture.Tables)
	if err != nil {
		return err
	}
	if err := store.Save(ctx, ckpt); err != nil {
		return err
	}
	log.Info("dameng applier prepared the initial snapshot", zap.Stringer("position", ckpt.Position))
	return nil
}
