// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"net/url"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

func validateManagedOracleDictionary(o *Options, ext Extension) error {
	_, tableExtension := ext.(mappedTables)
	if o.Source != SourceLogMiner || o.Oracle.PDB == "" || (ext != nil && !tableExtension) ||
		o.SnapshotMode != SnapshotAuto || o.StartSCN != 0 || o.SnapshotOnly || o.PrepareTargetTablesOnly ||
		o.noDictionary() || o.BaselineImport != nil || o.OracleBidirectional.Enabled || o.HandoffView != nil ||
		o.handoff != nil || o.handoffPrepare != nil || o.SelfHealPreflight || o.SelfHealMode == "auto" ||
		o.SelfHealInterval != 0 || o.RuntimePolicies != nil || o.RuntimePolicyFile != "" ||
		o.SchemaRecovery == schemaRecoveryFollow || o.ObjectFailurePolicy == "isolate" || o.ObjectWorkerParent > 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"managed Oracle dictionary requires independent ordinary table LogMiner with a named PDB, an online dictionary and snapshot=auto")
	}
	uri, err := url.Parse(o.SinkURI)
	if err != nil || uri.User == nil || (uri.Scheme != config.TiDBScheme && uri.Scheme != config.TiDBSSLScheme) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("managed Oracle dictionary requires an explicit tidb:// or tidb+ssl:// target")
	}
	dsn, err := mysql.ParseDSN(o.TargetDSN)
	if err != nil || dsn.Net != "tcp" || dsn.Addr != uri.Host || dsn.User != uri.User.Username() {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("managed Oracle dictionary requires target state and business writes to use the same TiDB endpoint and user")
	}
	query := uri.Query()
	if (uri.Scheme == config.TiDBSSLScheme || query.Get("ssl-ca") != "" || query.Get("ssl-cert") != "" || query.Get("ssl-key") != "") && dsn.TLSConfig != "true" {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("managed Oracle dictionary requires a verifying TLS connection for target state when sink TLS is configured")
	}
	return nil
}

// Guard alternate launch modes before they can prepare a new generation or
// update existing target state. A managed stream establishes its dictionary
// before the ordinary fixed SCN protocol can record its first state.
func guardOracleDictionaryStart(ctx context.Context, o *Options, ext Extension) error {
	if !o.OracleManagedDictionary && !o.PrepareTargetTablesOnly && !o.SelfHealPreflight &&
		o.ObjectFailurePolicy != "isolate" && o.Source != SourceLogMiner && o.Source != SourceFingerprint &&
		(o.Source != SourceWatermark || o.Handoff != handoffAuto) {
		// These pipelines have no setup that writes progress outside the
		// supervised worker. Check there without delaying its retry loop.
		return nil
	}
	if o.OracleManagedDictionary {
		if err := validateManagedOracleDictionary(o, ext); err != nil {
			return err
		}
		mapping, err := externalsource.LoadMappingConfig(o.MappingFile)
		if err != nil {
			return err
		}
		if err := mapping.RefuseDefinitions("managed Oracle ordinary tables"); err != nil {
			return err
		}
		o.BaseTablesOnly = true
	}
	if !o.target().mysql() {
		return nil
	}
	target, err := openTarget(ctx, o)
	if err != nil {
		return err
	}
	defer target.Close()
	if o.OracleManagedDictionary {
		return verifyManagedOracleDictionary(ctx, o, target, true)
	}
	return refuseOracleDictionaryTransition(ctx, o, target)
}

func refuseOracleDictionaryTransition(ctx context.Context, o *Options, target *sql.DB) error {
	if !o.target().mysql() {
		return nil
	}
	state, err := newOracleDictionaryStore(o, target)
	if err != nil {
		return err
	}
	if found, err := state.hasMarker(ctx); err != nil {
		return err
	} else if found {
		return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
			"this applier owns a managed Oracle dictionary generation; restore the same managed command or explicitly resynchronize"))
	}
	return nil
}

func verifyManagedOracleDictionary(ctx context.Context, o *Options, target *sql.DB, register bool) error {
	state, err := newOracleDictionaryStore(o, target)
	if err != nil {
		return err
	}
	// Use a separate pool because the role query changes its physical session
	// to the configured PDB. LogMiner and its root catalog connections must
	// not borrow the PDB session.
	source, err := o.Oracle.OpenContext(ctx, o.Oracle.Service)
	if err != nil {
		return err
	}
	defer source.Close()
	identity, err := readOracleDictionaryIdentity(ctx, source, o.Oracle.PDB)
	if err != nil {
		return err
	}
	if register {
		return state.bind(ctx, identity)
	}
	stored, found, err := state.load(ctx)
	if err != nil {
		return err
	}
	if !found {
		return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
			"managed Oracle dictionary marker disappeared before capture; restore the same generation"))
	}
	if _, err := state.checkpointExists(ctx); err != nil {
		return err
	}
	return checkOracleDictionaryIdentity(stored, identity)
}
