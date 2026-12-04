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
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/ticdc/pkg/externalsource/runtimeguard"
)

// OracleBidirectionalOptions opts into transaction-preserving Oracle replay.
// Sites and ledgers must be swapped in the reverse task's configuration.
type OracleBidirectionalOptions struct {
	Enabled                                             bool
	LocalSite, PeerSite, OriginTable, TargetOriginTable string
	PDURL                                               string `json:",omitempty"`
	TargetPDURL                                         string `json:",omitempty"`
}

func (o *Options) validateBidirectional() error {
	b := o.OracleBidirectional
	fail := func(s string) error { return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(s) }
	if !b.Enabled {
		if b.LocalSite != "" || b.PeerSite != "" || b.OriginTable != "" || b.TargetOriginTable != "" || b.PDURL != "" || b.TargetPDURL != "" {
			return fail("Oracle bidirectional options require --oracle-bidirectional")
		}
		return nil
	}
	if o.Source == SourceLogMiner && o.target().mysql() ||
		(o.Source == SourceMySQL || o.Source == SourceTiDB) && sinkScheme(o.SinkURI) == config.OracleScheme {
		return fail("Oracle and MySQL/TiDB bidirectional replication is outside TiBridge CE scope")
	}
	if !(o.Source == SourceLogMiner && sinkScheme(o.SinkURI) == config.OracleScheme ||
		(o.Source == SourceMySQL || o.Source == SourceTiDB) && o.target().mysql()) {
		return fail("bidirectional replication requires a supported same-engine peer")
	}
	if o.MySQL.ConsistentSnapshot {
		return fail("bidirectional replication requires its durable snapshot protocol; ordinary MySQL snapshot repair is not supported")
	}
	if !oraclebidir.Site(b.LocalSite) || !oraclebidir.Site(b.PeerSite) || b.LocalSite == b.PeerSite {
		return fail("Oracle bidirectional sites must be valid, distinct and stable")
	}
	if _, err := oraclebidir.Table(b.OriginTable); err != nil {
		return err
	}
	if _, err := oraclebidir.Table(b.TargetOriginTable); err != nil {
		return err
	}
	if o.Oracle.PDB != "" || o.BDRMode || o.ObjectFailurePolicy == "isolate" || o.SchemaRecovery == schemaRecoveryFollow || o.SelfHealInterval != 0 || o.PrepareTargetTablesOnly || o.CreateTargetTables || o.SnapshotOnly {
		return fail("Oracle bidirectional replication requires non-CDB ordinary tables, precreated targets, whole-transaction capture and manual schema recovery")
	}
	if o.SnapshotMode != SnapshotAuto && o.SnapshotMode != SnapshotNone {
		return fail("Oracle bidirectional replication supports --snapshot=auto or none; truncate can erase peer writes")
	}
	if o.Source == SourceMySQL || o.Source == SourceTiDB {
		if o.Source == SourceMySQL && o.target().mysql() && o.SnapshotMode == SnapshotAuto {
			if o.MySQL.SnapshotStateDir == "" || o.MySQL.SnapshotLock != mysqlLockTables || o.MySQL.SnapshotMaxBytes <= 0 {
				return fail("bidirectional MySQL full copy requires --mysql-snapshot-state-dir, a positive snapshot budget and --mysql-snapshot-lock=tables")
			}
			return nil
		}
		if o.SnapshotMode != SnapshotNone {
			return fail("bidirectional reverse capture requires --snapshot=none; initialize from the Oracle consistent snapshot before allowing peer writes")
		}
		return nil
	}
	if o.SnapshotConcurrency > 1 || o.LogMinerTxnStateDir == "" || o.Oracle.Flashback != "on" {
		return fail("Oracle bidirectional replication requires serial snapshots, --oracle-flashback=on and a persistent --logminer-txn-state-dir")
	}
	return nil
}

func preparePeerBidirectional(ctx context.Context, o *Options, source, target *sql.DB, mapping *externalsource.MappingConfig, router *externalsource.Router, capture *Capture, store externalsource.CheckpointStore) (*oraclebidir.Writer, error) {
	if o.target().mysql() && (o.Source == SourceMySQL || o.Source == SourceTiDB) {
		return prepareMySQLFamilyBidirectional(ctx, o, source, target, mapping, router, capture, store)
	}
	return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Oracle and MySQL/TiDB bidirectional replication is outside TiBridge CE scope")
}

func bidirectionalIdentity(ctx context.Context, db *sql.DB) (string, uint64, error) {
	var id, reset uint64
	if err := db.QueryRowContext(ctx, "SELECT DBID, RESETLOGS_CHANGE# FROM V$DATABASE").Scan(&id, &reset); err != nil {
		return "", 0, errors.WrapError(errors.ErrSQLTargetQuery, err, "read bidirectional database identity")
	}
	if id == 0 || reset == 0 {
		return "", 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Oracle database identity is unavailable")
	}
	return fmt.Sprintf("%d:%d", id, reset), id, nil
}

func prepareBidirectional(ctx context.Context, o *Options, source, target *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, capture *Capture, store externalsource.CheckpointStore,
) (*oraclebidir.Writer, error) {
	if !o.OracleBidirectional.Enabled {
		return nil, nil
	}
	if o.target().mysql() {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Oracle and MySQL/TiDB bidirectional replication is outside TiBridge CE scope")
	}
	b := o.OracleBidirectional
	fail := func(s string) error { return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(s) }
	if capture.Wrap != nil || len(capture.Views) != 0 || capture.SkipUndecoded || len(capture.Tables) != len(mapping.Tables) || mapping.AutoMap || len(mapping.Tables) == 0 || mapping.SchemaDrift == externalsource.SchemaDriftIgnoreAdditive || mapping.BinaryEncoding != externalsource.BinaryHex {
		return nil, fail("bidirectional capture requires explicit ordinary tables, hex binary encoding and strict schema handling")
	}
	identity, sourceID, err := bidirectionalIdentity(ctx, source)
	if err != nil {
		return nil, err
	}
	targetIdentity, targetID, err := bidirectionalIdentity(ctx, target)
	if err != nil {
		return nil, err
	}
	if sourceID == targetID {
		return nil, fail("bidirectional source and target have the same DBID (including a physical standby)")
	}
	sc, err := source.Conn(ctx)
	if err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "describe bidirectional source")
	}
	defer sc.Close()
	tc, err := target.Conn(ctx)
	if err != nil {
		return nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "describe bidirectional target")
	}
	defer tc.Close()
	if err := checkOriginTable(ctx, sc, b.OriginTable); err != nil {
		return nil, err
	}
	if err := checkOriginTable(ctx, tc, b.TargetOriginTable); err != nil {
		return nil, err
	}
	var specs []oraclebidir.TableSpec
	for _, r := range mapping.Tables {
		if r.Source == b.OriginTable || len(r.IgnoreColumns) != 0 || len(r.LargeObjects) != 0 || len(r.ColumnTypes) != 0 || len(r.Key) != 0 || len(r.SnapshotKey) != 0 {
			return nil, fail("bidirectional mapping cannot include the ledger, ignored columns, synthetic keys or type overrides")
		}
		// Resolve the exact upper-case Oracle names; quoted mixed-case identifiers
		// would not be the names LogMiner's case-folded tracker emits.
		src := strings.ToUpper(r.Source)
		if src == b.OriginTable {
			return nil, fail("origin ledger cannot be a mapped source")
		}
		if _, err := oraclebidir.Table(src); err != nil {
			return nil, err
		}
		rule, ok, err := router.Resolve(src)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fail("unresolved bidirectional table")
		}
		dst := strings.ToUpper(rule.TargetSchema) + "." + strings.ToUpper(rule.TargetTable)
		if dst == b.TargetOriginTable {
			return nil, fail("origin ledger cannot be a business target")
		}
		srcCols, srcKey, err := describeBidirectional(ctx, sc, src, true)
		if err != nil {
			return nil, err
		}
		dstCols, dstKey, err := describeBidirectional(ctx, tc, dst, false)
		if err != nil {
			return nil, err
		}
		if len(srcCols) != len(dstCols) || len(srcKey) == 0 || len(dstKey) == 0 {
			return nil, fail("bidirectional tables require matching complete columns and non-null database keys")
		}
		byName := map[string]oracleschema.Column{}
		for _, c := range dstCols {
			byName[c.Name] = c
		}
		spec := oraclebidir.TableSpec{Source: src, Target: dst}
		for _, c := range srcCols {
			name, ignore := rule.TargetColumn(c.Name)
			name = strings.ToUpper(name)
			dc, exists := byName[name]
			// Byte length may differ between GBK and UTF-8 for identical character
			// capacities; compare character length, type and numeric precision.
			if ignore || !exists || !oraclebidir.Supported(c.DataType) || c.DataType != dc.DataType || c.Precision != dc.Precision || c.Scale != dc.Scale || c.CharLength != dc.CharLength || c.Nullable != dc.Nullable || c.DataType == "RAW" && c.DataLength != dc.DataLength {
				return nil, fail("incompatible or unsupported bidirectional column " + src + "." + c.Name)
			}
			spec.Columns = append(spec.Columns, oraclebidir.Column{Name: c.Name, Target: name, Type: c.DataType})
		}
		mappedKey := make([]string, len(srcKey))
		for i, k := range srcKey {
			name, _ := rule.TargetColumn(k)
			mappedKey[i] = strings.ToUpper(name)
		}
		if !reflect.DeepEqual(mappedKey, dstKey) {
			return nil, fail("bidirectional database keys must map exactly")
		}
		specs = append(specs, spec)
	}
	writer, err := oraclebidir.New(target, b.LocalSite, identity, b.TargetOriginTable, specs)
	if err != nil {
		return nil, err
	}
	// Both configuration and physical incarnations are immutable across restart.
	// This also prevents adopting an old one-way checkpoint whose commit ordinals
	// did not include the ledger table.
	payload, err := json.Marshal(struct {
		Options                                    OracleBidirectionalOptions
		Source, Target, CheckpointSource, Mode     string
		Applier, CheckpointSchema, CheckpointTable string
		Specs                                      []oraclebidir.TableSpec
	}{b, identity, targetIdentity, o.SourceID, o.SnapshotMode, o.ApplierName, o.CheckpointSchema, o.CheckpointTable, specs})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "encode bidirectional binding")
	}
	hash := sha256.Sum256(payload)
	o.oracleOriginBinding = hex.EncodeToString(hash[:])
	if err := bindBidirectional(ctx, o, target, store, o.oracleOriginBinding); err != nil {
		return nil, err
	}
	return writer, nil
}

func describeBidirectional(ctx context.Context, conn *sql.Conn, table string, source bool) ([]oracleschema.Column, []string, error) {
	parts := strings.Split(table, ".")
	if len(parts) != 2 {
		return nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid bidirectional table")
	}
	cols, key, err := oracleschema.Describe(ctx, conn, parts[0], parts[1])
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "describe bidirectional table")
	}
	var triggers int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM ALL_TRIGGERS WHERE TABLE_OWNER = :1 AND TABLE_NAME = :2 AND STATUS = 'ENABLED'", parts[0], parts[1]).Scan(&triggers); err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "check bidirectional triggers")
	}
	virtual, err := oracleschema.VirtualColumns(ctx, conn, parts[0], parts[1])
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "check bidirectional virtual columns")
	}
	if triggers != 0 || len(virtual) != 0 {
		return nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bidirectional tables cannot have enabled triggers or virtual columns: " + table)
	}
	if source {
		var all string
		if err := conn.QueryRowContext(ctx, "SELECT SUPPLEMENTAL_LOG_DATA_ALL FROM V$DATABASE").Scan(&all); err != nil {
			return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "check supplemental logging")
		}
		if all != "YES" {
			var groups int
			if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM ALL_LOG_GROUPS WHERE OWNER = :1 AND TABLE_NAME = :2 AND LOG_GROUP_TYPE = 'ALL COLUMN LOGGING'", parts[0], parts[1]).Scan(&groups); err != nil {
				return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "check table supplemental logging")
			}
			if groups == 0 {
				return nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("enable ALL COLUMNS supplemental logging on " + table)
			}
		}
	}
	return cols, key, nil
}

func checkOriginTable(ctx context.Context, conn *sql.Conn, table string) error {
	cols, key, err := describeBidirectional(ctx, conn, table, false)
	if err != nil {
		return err
	}
	want := map[string]bool{"TX_ID": true, "ORIGIN_SITE": true, "PAYLOAD_HASH": true}
	if len(cols) != 3 || len(key) != 1 || key[0] != "TX_ID" {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("origin ledger requires three VARCHAR2(64 CHAR) NOT NULL columns and primary/unique key TX_ID: " + table)
	}
	for _, c := range cols {
		if !want[c.Name] || c.DataType != "VARCHAR2" || c.CharLength != 64 || c.Nullable {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid origin ledger column: " + table + "." + c.Name)
		}
	}
	return nil
}

func bindBidirectional(ctx context.Context, o *Options, db *sql.DB, store externalsource.CheckpointStore, hash string) error {
	ts := o.target()
	table := ts.quote(o.CheckpointSchema, "external_source_bidir")
	definition := " (applier_name VARCHAR2(128) PRIMARY KEY, binding_hash VARCHAR2(64) NOT NULL)"
	if ts.mysql() || sinkScheme(o.SinkURI) == "postgres" || sinkScheme(o.SinkURI) == "sqlserver" {
		definition = " (applier_name VARCHAR(128) PRIMARY KEY, binding_hash VARCHAR(64) NOT NULL)"
	}
	if _, err := db.ExecContext(ctx, ts.createTableIfMissing(table, definition)); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create bidirectional binding")
	}
	var query interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
		ExecContext(context.Context, string, ...any) (sql.Result, error)
	} = db
	var tx *sql.Tx
	if runtimeguard.HasTransactionFence(ctx) {
		var err error
		tx, err = db.BeginTx(ctx, nil)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "begin protected replay binding")
		}
		defer tx.Rollback()
		if err := runtimeguard.Protect(ctx, tx, "", []string{o.CheckpointSchema + ".external_source_bidir"}); err != nil {
			return err
		}
		query = tx
	}
	var stored string
	err := query.QueryRowContext(ctx, ts.rebind("SELECT binding_hash FROM "+table+" WHERE applier_name = ?"), o.ApplierName).Scan(&stored)
	if err == nil {
		if stored != hash {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bidirectional configuration or database incarnation changed; restore the original configuration or bootstrap a new task")
		}
		return nil
	}
	if err != sql.ErrNoRows {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load bidirectional binding")
	}
	_, found, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if found {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("cannot adopt a checkpoint without a bidirectional binding; bootstrap a new task")
	}
	if _, err := query.ExecContext(ctx, ts.rebind("INSERT INTO "+table+" (applier_name, binding_hash) VALUES (?, ?)"), o.ApplierName, hash); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save bidirectional binding")
	}
	if tx != nil {
		if err := tx.Commit(); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "commit protected replay binding")
		}
	}
	return nil
}

// checkBidirectionalMode prevents accidentally restarting a bound Oracle task
// through the ordinary safe-mode sink, even with a fresh/disabled journal.
func checkBidirectionalMode(ctx context.Context, o *Options, db *sql.DB) error {
	if o.OracleBidirectional.Enabled || sinkScheme(o.SinkURI) != config.OracleScheme && !o.target().mysql() {
		return nil
	}
	ts := o.target()
	table := ts.quote(o.CheckpointSchema, "external_source_bidir")
	var binding string
	err := db.QueryRowContext(ctx, ts.rebind("SELECT binding_hash FROM "+table+" WHERE applier_name = ?"), o.ApplierName).Scan(&binding)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		var mysqlErr *mysql.MySQLError
		// A new target has neither the checkpoint database nor its binding
		// table yet. Permission and transport errors must still fail closed.
		if ts.mysql() && errors.As(err, &mysqlErr) && (mysqlErr.Number == 1049 || mysqlErr.Number == 1146) {
			return nil
		}
		if !ts.mysql() && strings.Contains(err.Error(), "ORA-00942") {
			return nil
		}
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "check bidirectional task mode")
	}
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("this Oracle task is bound to bidirectional replication; restore --oracle-bidirectional and its original configuration")
}
