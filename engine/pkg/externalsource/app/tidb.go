// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"flag"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/externalsource/tidbcdc"
)

// TiDBOptions selects an existing native TiCDC producer, not a MySQL binlog.
type TiDBOptions struct {
	CDCURL, Changefeed, StorageDir, StateDir string
	MaxTxnBytes, MaxSpoolBytes               int64
	producerBinding                          string
}

// RegisterTiDBFlags binds TiDB's SQL preflight and native storage capture.
func (o *Options) RegisterTiDBFlags(fs *flag.FlagSet) {
	o.registerTiDBSourceFlags(fs)
	fs.StringVar(&o.SnapshotMode, "snapshot", SnapshotNone, "none: bootstrap from the peer's consistent snapshot before local writes")
	o.registerTargetFlags(fs, "tidb-applier", "tidb:cluster", envMySQLSinkURI, envMySQLTargetDSN)
}

func (o *Options) registerTiDBSourceFlags(fs *flag.FlagSet) {
	o.Source = SourceTiDB
	fs.StringVar(&o.MySQL.Address, "tidb-address", "", "TiDB SQL host:port for catalog and cluster verification")
	fs.StringVar(&o.MySQL.User, "tidb-user", "", "TiDB SQL user with SELECT on captured tables and CLUSTER_INFO")
	fs.StringVar(&o.MySQL.PasswordFile, "tidb-password-file", "", "file containing the SQL password (an empty file is accepted)")
	fs.StringVar(&o.MySQL.TLS, "tidb-tls", "", "SQL TLS: empty, verify or skip-verify")
	fs.StringVar(&o.MySQL.TLSCA, "tidb-tls-ca", "", "SQL TLS CA PEM file")
	fs.DurationVar(&o.MySQL.ReadTimeout, "tidb-read-timeout", time.Minute, "SQL preflight read timeout")
	fs.StringVar(&o.TiDB.CDCURL, "tidb-cdc-url", "", "native TiCDC v8.5.8 API http(s) endpoint")
	fs.StringVar(&o.TiDB.Changefeed, "tidb-changefeed", "", "existing changefeed ID capturing exactly mapped tables plus origin ledger")
	fs.StringVar(&o.TiDB.StorageDir, "tidb-storage-dir", "", "producer's retained local file:// directory, shared with this consumer")
	fs.StringVar(&o.TiDB.StateDir, "tidb-state-dir", "", "exclusive persistent transaction spool directory")
	fs.Int64Var(&o.TiDB.MaxTxnBytes, "tidb-max-txn-bytes", 32<<20, "whole transaction replay budget; larger transactions stop before partial apply")
	fs.Int64Var(&o.TiDB.MaxSpoolBytes, "tidb-max-spool-bytes", 1<<30, "maximum spool file size; producer files must be retained")
}

func (o *Options) validateTiDB() error {
	if !o.OracleBidirectional.Enabled || o.SnapshotMode != SnapshotNone || o.MySQL.Address == "" || o.MySQL.User == "" || o.MySQL.PasswordFile == "" || o.TiDB.CDCURL == "" || o.TiDB.Changefeed == "" || o.TiDB.StorageDir == "" || o.TiDB.StateDir == "" || o.OracleBidirectional.PDURL == "" || o.TiDB.MaxTxnBytes <= 0 || o.TiDB.MaxSpoolBytes <= 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("native TiDB requires bidirectional mode, snapshot=none, SQL credentials, CDC URL/changefeed, shared storage, exclusive state directory, PD URL and positive budgets")
	}
	return nil
}

func prepareTiDB(ctx context.Context, o *Options, target *sql.DB, mapping *externalsource.MappingConfig, router *externalsource.Router, store externalsource.TargetCheckpointStore) (_ tidbcdc.Config, _ *Capture, _ func(), err error) {
	fail := func(e error) (tidbcdc.Config, *Capture, func(), error) { return tidbcdc.Config{}, nil, nil, e }
	secret, err := os.ReadFile(o.MySQL.PasswordFile)
	if err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read TiDB SQL password file"))
	}
	tls, err := mysqlbinlog.TLSConfig(o.MySQL.TLS, o.MySQL.TLSCA, o.MySQL.Address)
	if err != nil {
		return fail(err)
	}
	db, err := mysqlbinlog.Open(o.MySQL.Address, o.MySQL.User, strings.TrimRight(string(secret), "\r\n"), tls, o.MySQL.ReadTimeout)
	if err != nil {
		return fail(err)
	}
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	var version string
	if err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "identify native TiDB source"))
	}
	if !strings.Contains(strings.ToLower(version), "tidb") {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("native TiDB source requires an actual TiDB SQL endpoint"))
	}
	identity, err := tidbcdc.ClusterIdentity(ctx, db, o.OracleBidirectional.PDURL)
	if err != nil {
		return fail(err)
	}
	producer := &tidbcdc.Producer{URL: o.TiDB.CDCURL, FeedID: o.TiDB.Changefeed, Dir: o.TiDB.StorageDir, ClusterID: strings.TrimPrefix(identity, "tidb:")}
	for _, rule := range mapping.Tables {
		producer.Tables = append(producer.Tables, rule.Source)
	}
	producer.Tables = append(producer.Tables, o.OracleBidirectional.OriginTable)
	if err := producer.Bind(ctx); err != nil {
		return fail(err)
	}
	o.TiDB.producerBinding = producer.Hash
	capture := &Capture{ExactNumbers: true}
	writer, err := preparePeerBidirectional(ctx, o, db, target, mapping, router, capture, store)
	if err != nil {
		return fail(err)
	}
	capture.atomicApply = writer.Apply
	cfg := tidbcdc.Config{Dir: o.TiDB.StorageDir, StateDir: o.TiDB.StateDir, ClusterID: producer.ClusterID, FeedID: producer.FeedID, Binding: o.oracleOriginBinding, StartTS: producer.StartTS, OriginTable: o.OracleBidirectional.OriginTable, PeerSite: o.OracleBidirectional.PeerSite, PollInterval: o.PollInterval, MaxTxnBytes: o.TiDB.MaxTxnBytes, MaxSpoolBytes: o.TiDB.MaxSpoolBytes}
	for _, source := range producer.Tables {
		cols, key, err := describeBidirectionalMySQL(ctx, db, source)
		if err != nil {
			return fail(err)
		}
		// Native CDC represents final key mutations. Without original SQL
		// order, secondary unique keys or cascades cannot be replayed safely.
		parts := strings.Split(source, ".")
		var unsupported int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND NON_UNIQUE=0 AND INDEX_NAME<>'PRIMARY'", parts[0], parts[1]).Scan(&unsupported); err != nil {
			return fail(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "check TiDB secondary unique keys"))
		}
		if unsupported != 0 {
			return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("native TiDB replay currently requires primary-key-only uniqueness: " + source))
		}
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.PARTITIONS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND PARTITION_NAME IS NOT NULL", parts[0], parts[1]).Scan(&unsupported); err != nil {
			return fail(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "check TiDB partition layout"))
		}
		if unsupported != 0 {
			return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("native TiDB storage replay currently requires unpartitioned tables: " + source))
		}
		table := tidbcdc.Table{Name: source}
		for _, c := range cols {
			isKey := false
			for _, k := range key {
				if k == c.name {
					isKey = true
				}
			}
			column := tidbcdc.Column{Name: c.name, Type: c.typ, Key: isKey, Nullable: c.nullable}
			switch c.typ {
			case "decimal":
				column.Precision = strconv.FormatInt(c.precision, 10)
				column.Scale = strconv.FormatInt(c.scale, 10)
			case "varchar", "varbinary":
				column.Precision = strconv.FormatInt(c.length, 10)
			case "datetime":
				if c.fsp > 0 {
					column.Scale = strconv.FormatInt(c.fsp, 10)
				}
			}
			table.Columns = append(table.Columns, column)
		}
		cfg.Tables = append(cfg.Tables, table)
	}
	// Verify both the producer and live cluster on every scan. The initial
	// target binding includes this producer hash before saving a checkpoint.
	cfg.Verify = func(ctx context.Context) error {
		current, err := tidbcdc.ClusterIdentity(ctx, db, o.OracleBidirectional.PDURL)
		if err != nil {
			return err
		}
		if current != identity {
			return errors.ErrExternalSourceFeed.GenWithStackByArgs("native TiDB PD cluster changed")
		}
		return producer.Verify(ctx)
	}
	_, found, err := store.Load(ctx)
	if err != nil {
		return fail(err)
	}
	if !found {
		start := externalsource.Checkpoint{Position: externalsource.Position{File: "tidb:" + cfg.ClusterID + ":" + cfg.FeedID, Offset: cfg.StartTS}, CommitSeq: 0, SourceCommitID: strconv.FormatUint(cfg.StartTS, 10)}
		if err := store.Save(ctx, start); err != nil {
			return fail(err)
		}
	}
	return cfg, capture, func() { db.Close() }, nil
}
