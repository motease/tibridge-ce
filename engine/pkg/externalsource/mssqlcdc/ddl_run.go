// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
package mssqlcdc

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
)

// DDLCaptureConfig binds a preinstalled database DDL producer and its dedicated
// CDC instances. Tables maps exact SCHEMA.TABLE names to initial instances.
// The caller owns publisher's writer lock. Control/fence must be independent
// of business tables; their initial identities are frozen under source locks.
type DDLCaptureConfig struct {
	DB                                                   *sql.DB
	SourceID, Binding, StreamID, StateDir                string
	Producer, ControlInstance, FenceTable, FenceInstance string
	Tables                                               map[string]string
	Snapshot                                             bool
	SnapshotChunkRows, MaxEntries, MaxBytes              int
	SnapshotMaxBytes, MaxRecordBytes                     int64
	PollInterval, FenceTimeout, SnapshotPause            time.Duration
}

func (c DDLCaptureConfig) codec() (*txnfile.Codec, error) {
	source := strings.Split(c.SourceID, ":")
	if len(source) != 3 || source[0] != "mssql" || source[1] == "" || source[2] == "" || !filepath.IsAbs(c.StateDir) || len(c.Tables) == 0 || len(c.Tables) > 128 || c.SnapshotChunkRows <= 0 || c.SnapshotChunkRows > 100000 || c.MaxEntries <= 0 || c.MaxEntries > 100000 || len(c.Tables) > c.MaxEntries || c.MaxBytes < 4096 || c.MaxBytes > 64<<20 || c.SnapshotMaxBytes < 65536 || c.SnapshotMaxBytes > 1<<30 || c.MaxRecordBytes < 4096 || c.MaxRecordBytes > 64<<20 || c.PollInterval <= 0 || c.FenceTimeout <= 0 || c.SnapshotPause < 0 {
		return nil, errSchema("SQL Server ordered capture needs explicit original source, bounded storage and polling settings")
	}
	valid := func(name string) bool {
		return name != "" && len(name) <= 128 && utf8.ValidString(name) && !strings.ContainsRune(name, 0)
	}
	if !valid(c.Producer) || !valid(c.ControlInstance) || !valid(c.FenceInstance) || c.ControlInstance == c.FenceInstance {
		return nil, errSchema("SQL Server ordered capture needs distinct original control and fence instances")
	}
	if _, err := oraclebidir.CommonTable(c.FenceTable); err != nil {
		return nil, err
	}
	names := map[string]bool{c.ControlInstance: true, c.FenceInstance: true}
	for table, instance := range c.Tables {
		if _, err := oraclebidir.CommonTable(table); err != nil {
			return nil, err
		}
		if table == c.FenceTable || !valid(instance) || names[instance] {
			return nil, errSchema("SQL Server ordered business capture aliases another configured object")
		}
		names[instance] = true
	}
	return txnfile.NewCodec(txnfile.Stream{SourceID: c.SourceID, ID: c.StreamID, Binding: c.Binding, SchemaEvolution: true}, c.MaxRecordBytes)
}

// Validate checks the immutable source binding and bounded capture settings
// before a caller opens a database or acquires a publisher's writer lock.
func (c DDLCaptureConfig) Validate() error { _, err := c.codec(); return err }

// RunOrderedDDL publishes one immutable frozen full copy, then original native
// ordered DDL/DML until cancellation. It never reconstructs a ready bootstrap
// from today's metadata or starts streaming through an unfinished snapshot.
func RunOrderedDDL(ctx context.Context, cfg DDLCaptureConfig, p *txnfile.LocalPublisher) (err error) {
	defer func() { err = ClassifyError(err) }()
	codec, err := cfg.codec()
	if err != nil {
		return err
	}
	if cfg.DB == nil || p == nil || p.Fingerprint() != codec.Fingerprint() || cfg.DB.Stats().MaxOpenConnections == 1 {
		return errSchema("SQL Server ordered capture requires its matching publisher and at least two source connections")
	}
	a, err := openDDLBootstrap(cfg)
	if err != nil {
		return err
	}
	defer a.close()
	ready, err := a.load(ctx)
	if err != nil {
		return err
	}
	_, public, err := p.CaptureStart(ctx)
	if err != nil {
		return err
	}
	_, tail, _, err := p.Tail(ctx)
	if err != nil {
		return err
	}
	if !ready && (public || tail.Sequence != 0) {
		return errSchema("SQL Server public capture lost its original frozen bootstrap")
	}
	if !ready {
		if err := a.materialize(ctx); err != nil {
			return err
		}
	}
	h := a.header
	journalDir := filepath.Join(cfg.StateDir, "journal")
	if tail.Sequence > h.Cursor.Sequence {
		if _, err := os.Stat(filepath.Join(journalDir, "ordered-ddl.db")); err != nil {
			return errSchema("SQL Server incremental publication lost its original ordered journal")
		}
	}
	j, err := openDDLCommitJournal(journalDir, h.Identity, cfg.MaxEntries, cfg.MaxBytes)
	if err != nil {
		return err
	}
	defer j.close()
	if err := j.pinReaderCatalogs(h.Schema, h.Catalogs); err != nil {
		return err
	}
	if tail.Sequence < h.Cursor.Sequence {
		if err := a.verifySource(ctx); err != nil {
			return err
		}
	}
	if err := a.publish(ctx, p); err != nil {
		return err
	}
	return streamOrderedDDL(ctx, cfg.DB, j, p, cfg.StreamID, cfg.PollInterval)
}
