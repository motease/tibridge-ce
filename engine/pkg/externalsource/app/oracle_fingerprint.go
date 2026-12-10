// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

// TenSafe modified this file for TiBridge Community Edition.

package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"flag"
	"net/url"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclefingerprint"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/charset"
	tidbmysql "github.com/pingcap/tidb/pkg/parser/mysql"
)

// RegisterOracleFingerprintFlags exposes state synchronization independently
// of redo capture; its checkpoint is deliberately not a LogMiner checkpoint.
func (c *Command) RegisterOracleFingerprintFlags(fs *flag.FlagSet) {
	o := &c.Options
	o.Source, o.SnapshotMode = SourceFingerprint, SnapshotAuto
	o.Oracle.registerFlags(fs)
	o.Oracle.Flashback = string(oraclelogminer.FlashbackOn)
	fs.Lookup("oracle-flashback").DefValue = o.Oracle.Flashback
	fs.StringVar(&o.FingerprintState, "fingerprint-state", "", "persistent fingerprint and replay journal file; retain with the target checkpoint")
	fs.DurationVar(&o.PollInterval, "fingerprint-interval", time.Minute, "pause between completed fixed SCN fingerprint scans")
	fs.BoolVar(&o.FingerprintOnce, "once", false, "complete one fixed SCN round and exit after its checkpoint is durable")
	fs.BoolVar(&o.CreateTargetTables, "create-target-tables", false, "create missing targets; existing fresh targets must be empty")
	o.registerTargetFlags(fs, "oracle-fingerprint", "oracle:fingerprint", envSinkURI, envTargetDSN)
	c.registerLogFlags(fs)
}

func (o *Options) validateFingerprint() error {
	if err := o.Oracle.validate(); err != nil {
		return err
	}
	if o.FingerprintState == "" || o.PollInterval <= 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint sync requires --fingerprint-state and a positive --fingerprint-interval")
	}
	if o.Oracle.Flashback != string(oraclelogminer.FlashbackOn) || o.SchemaRecovery != schemaRecoveryOff || o.PrepareTargetTablesOnly || o.RowErrorDir != "" {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint sync requires flashback on, schema recovery off, and no row quarantine or prepare-only mode")
	}
	if !o.target().mysql() {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint sync currently supports TiDB/MySQL targets")
	}
	return nil
}

func prepareFingerprint(ctx context.Context, o *Options, target *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, schemas externalsource.TableSource, store externalsource.TargetCheckpointStore,
) (*oraclefingerprint.Engine, func(), error) {
	if err := validateFingerprintMapping(mapping); err != nil {
		return nil, nil, err
	}
	source, err := o.Oracle.OpenSnapshotContext(ctx, o.Oracle.Service)
	if err != nil {
		return nil, nil, err
	}
	var engine *oraclefingerprint.Engine
	closeSource := func() {
		if engine != nil {
			engine.Close()
		}
		source.Close()
	}
	fail := func(err error) (*oraclefingerprint.Engine, func(), error) { closeSource(); return nil, nil, err }
	start, found, err := store.Load(ctx)
	if err != nil {
		return fail(err)
	}
	uri, err := url.Parse(o.SinkURI)
	if err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "fingerprint sink URI"))
	}
	uri.User = nil
	dsn, err := mysql.ParseDSN(o.TargetDSN)
	if err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "fingerprint target DSN"))
	}
	raw, err := json.Marshal([]any{
		mapping, o.SourceID, o.ApplierName, o.Oracle.Address, o.Oracle.Service, o.Oracle.PDB, o.Oracle.User,
		uri.String(), dsn.Net, dsn.Addr, dsn.DBName, o.CheckpointSchema, o.CheckpointTable,
	})
	if err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "fingerprint identity"))
	}
	digest := sha256.Sum256(raw)
	var repair *oraclefingerprint.RepairConfig
	if o.fingerprintRepair {
		conv := o.captureConverter(mapping, &Capture{ExactNumbers: true})
		builder := externalsource.NewBuilder(router, schemas, conv, mapping.SchemaDrift, o.TxnSplitRows)
		repair = &oraclefingerprint.RepairConfig{
			ScanTarget: fingerprintTargetReader(target, router, schemas), RowHash: builder.RowHash,
			AllowSnapshot: o.fingerprintSnapshotRecovery,
		}
		if o.FingerprintViewReads != nil {
			repair.Reads, err = o.FingerprintViewReads(ctx, o, source, target, mapping, router)
			if err != nil {
				return fail(err)
			}
		}
	}
	engine, err = oraclefingerprint.Open(ctx, oraclefingerprint.Config{
		DB: source, PDB: o.Oracle.PDB, Mapping: mapping,
		StatePath: o.FingerprintState, Identity: hex.EncodeToString(digest[:]), Interval: o.PollInterval, BatchRows: 128, Once: o.FingerprintOnce, Repair: repair,
	}, start)
	if err != nil {
		return fail(err)
	}
	objects, err := oracleCutObjects(ctx, source, o.Oracle.PDB, mapping, o.BaseTablesOnly, false)
	if err != nil {
		return fail(err)
	}
	if err := refuseCutKeys(ctx, o.target(), target, objects, mapping, router, schemas, false); err != nil {
		return fail(err)
	}
	if o.CreateTargetTables && !found {
		if err := createTargetTables(ctx, target, source, o.Oracle.PDB, mapping, router, o, nil); err != nil {
			return fail(err)
		}
	}
	if err := validateFingerprintKeys(ctx, router, schemas, engine.Keys()); err != nil {
		return fail(err)
	}
	if o.fingerprintRepair {
		if err := validateFingerprintRepairTargets(ctx, target, router, schemas, engine.Columns()); err != nil {
			return fail(err)
		}
	}
	if engine.Fresh() {
		if err := emptySnapshotTargets(ctx, SnapshotAuto, o.target(), target, mapping, "oracle fingerprint sync"); err != nil {
			return fail(err)
		}
	}
	return engine, closeSource, nil
}

// Key conversion must preserve identity. Text collations can fold case or
// trailing spaces; floats can collapse distinct Oracle NUMBER values.
func validateFingerprintKey(source oracleschema.Column, target *model.ColumnInfo) error {
	t := target.GetType()
	ok := false
	switch typ := strings.ToUpper(source.DataType); {
	case typ == "NUMBER" || typ == "FLOAT":
		switch t {
		case tidbmysql.TypeTiny, tidbmysql.TypeShort, tidbmysql.TypeInt24, tidbmysql.TypeLong, tidbmysql.TypeLonglong, tidbmysql.TypeNewDecimal:
			ok = true
		}
	case typ == "VARCHAR2" || typ == "NVARCHAR2" || typ == "CHAR" || typ == "NCHAR" || typ == "RAW":
		ok = (t == tidbmysql.TypeVarchar || t == tidbmysql.TypeVarString) && target.GetCharset() == charset.CharsetBin
	case typ == "DATE" || strings.HasPrefix(typ, "TIMESTAMP"):
		ok = t == tidbmysql.TypeDatetime
	}
	if !ok {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint key " + source.Name + " requires an exact target type: integer/DECIMAL for numbers, VARBINARY for text/RAW, DATETIME for dates/timestamps")
	}
	return nil
}
