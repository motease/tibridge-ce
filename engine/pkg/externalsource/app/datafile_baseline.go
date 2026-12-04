// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

// TenSafe modified this file for TiBridge Community Edition.

package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"os"
	"strconv"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracledatafile"
)

// The common target checkpoint holds an incomplete RMAN load's durable batch
// frontier. Scan emits the same immutable files in block/ROWID order, including
// deferred rows, independently of worker scheduling. It rereads files on resume
// but the applier skips batches already confirmed in the target.
func prepareDatafileBaseline(ctx context.Context, o *Options, db *sql.DB, exp *datafileExport,
	mapping *externalsource.MappingConfig, router *externalsource.Router, targets []datafileLoadTarget, assume bool,
) error {
	if o.BaselineOutputFile == "" {
		return emptyDatafileLoadTargets(ctx, o, db, targets, o.DatafileLoad.TruncateTargets)
	}
	if o.CheckpointSchema == "" {
		o.CheckpointSchema = "tidb_cdc"
	}
	if o.CheckpointTable == "" {
		o.CheckpointTable = "external_source_checkpoint"
	}
	store, err := newCheckpointStore(ctx, o, db)
	if err != nil {
		return err
	}
	if o.DatafileLoad.TruncateTargets {
		// Invalidate recovery before touching target contents. A failed reset cannot
		// later skip batches whose rows have already been removed.
		if err := store.Delete(ctx); err != nil {
			return err
		}
		if err := os.Remove(o.BaselineOutputFile); err != nil && !os.IsNotExist(err) {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "invalidate datafile baseline")
		}
	}
	point, found, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if !found {
		if err := emptyDatafileLoadTargets(ctx, o, db, targets, o.DatafileLoad.TruncateTargets); err != nil {
			return err
		}
	}
	identity, err := datafileBaselineIdentity(ctx, o, db, exp, mapping, router, assume)
	if err != nil {
		return err
	}
	expected := externalsource.Position{File: "datafile-load:" + identity, Offset: exp.handoff.SCN}
	if found && point.Position != expected {
		// An imported completed RMAN certificate may already carry the final SCN
		// frontier; it remains complete and must not be converted to partial work.
		imported := o.BaselineImport
		if imported == nil || imported.Certificate == nil || point != imported.Checkpoint ||
			imported.Certificate.SnapshotSCN != strconv.FormatUint(exp.handoff.SCN, 10) ||
			imported.Certificate.DBID != strconv.FormatUint(exp.handoff.DBID, 10) || imported.Certificate.Resetlogs != strconv.FormatUint(exp.handoff.Resetlogs, 10) {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("datafile baseline files, mapping or target identity changed; explicitly restart the full copy")
		}
		for _, table := range imported.Certificate.Targets {
			var id string
			if err := db.QueryRowContext(ctx, "SELECT TIDB_TABLE_ID FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", table.Schema, table.Table).Scan(&id); err != nil {
				return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "check datafile baseline target")
			}
			if id != table.TableID {
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("datafile baseline target was recreated")
			}
		}
	}
	if !found {
		if err := store.Save(ctx, externalsource.Checkpoint{Position: expected}); err != nil {
			return err
		}
	}
	o.DatafileLoad.store, o.DatafileLoad.position = store, expected
	return nil
}

func datafileBaselineIdentity(ctx context.Context, o *Options, db *sql.DB, exp *datafileExport, mapping *externalsource.MappingConfig, router *externalsource.Router, assume bool) (string, error) {
	type fileIdentity struct {
		Header         oracledatafile.Header
		Size, Modified int64
	}
	files := make([]fileIdentity, 0, len(exp.set.Files))
	for _, file := range exp.set.Files {
		info, err := os.Stat(file.Path)
		if err != nil {
			return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "identify immutable datafile copy")
		}
		files = append(files, fileIdentity{file.Header, info.Size(), info.ModTime().UnixNano()})
	}
	var ids []string
	for _, rule := range mapping.Tables {
		resolved, ok, err := router.Resolve(rule.Source)
		if err != nil {
			return "", err
		}
		if !ok {
			return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unresolved datafile baseline target")
		}
		var id string
		if err := db.QueryRowContext(ctx, "SELECT TIDB_TABLE_ID FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", resolved.TargetSchema, resolved.TargetTable).Scan(&id); err != nil {
			return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "identify datafile baseline target")
		}
		ids = append(ids, id)
	}
	zone, err := sinkTimeZone(o.SinkURI)
	if err != nil {
		return "", err
	}
	raw, err := json.Marshal(struct {
		Version    int
		Mapping    *externalsource.MappingConfig
		Export     any
		Dictionary any
		// Ordinary datafile identities include the legacy Views:null field.
		Views      any
		Files      []fileIdentity
		Targets    []string
		Assume     bool
		TimeZone   string
		BatchRows  int64
		BatchBytes int64
	}{1, mapping, exp.handoff, exp.dict, nil, files, ids, assume, zone, datafileBatchRows(exp.blocks, exp.set.BlockSize), 64 << 20})
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode datafile baseline identity")
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func datafileBatchRows(blocks int64, blockSize int) int64 {
	return max(int64(1000), blocks*int64(blockSize/11)/30000+1)
}
