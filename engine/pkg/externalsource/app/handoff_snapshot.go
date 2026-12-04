// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
//
// TenSafe modified this file for TiBridge Community Edition.

package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/sijms/go-ora/v2/network"
)

// Direct Oracle sync and the watermark handoff entry share the same new-task
// protocol. Inspect persisted intent before recovery helpers can replace S.
func prepareDirectOracleFusion(ctx context.Context, o *Options) error {
	if o.Source != SourceLogMiner || o.PrepareTargetTablesOnly || o.handoffPrepare != nil || o.OracleFusionID != "" {
		return nil
	}
	state, handed, err := loadHandoff(ctx, o)
	if err != nil {
		return err
	}
	if state.FusionID != "" {
		return configureOracleFusion(o, o, state.FusionID)
	}
	// Existing legacy streams retain their persisted protocol. They are not
	// upgraded in place, and do not acquire the new generation's guarantees.
	if handed || o.SnapshotMode != SnapshotAuto {
		return nil
	}
	ready, err := readyLogSnapshot(ctx, o, o)
	if err != nil {
		return err
	}
	if !ready {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("new Oracle full capture requires a fresh fixed SCN generation; existing watermark state must resume through its original handoff")
	}
	return nil
}

func canStartLogSnapshot(o, lo *Options, mapping *externalsource.MappingConfig) bool {
	if lo.Source != SourceLogMiner || o.SnapshotOnly || o.SnapshotMode != SnapshotAuto ||
		o.Watermark.SnapshotFrom != "" || o.Watermark.SnapshotTo != "" {
		return false
	}
	for _, rule := range mapping.Tables {
		if rule.SnapshotFrom != "" || rule.SnapshotTo != "" {
			return false
		}
	}
	return true
}

// New Oracle fusion tasks use one exact snapshot/log protocol. A durable
// intent precedes preparation and every target write; failures never fall
// through to polling. Existing watermark and log checkpoints keep their paths.
func readyLogSnapshot(ctx context.Context, o, lo *Options) (bool, error) {
	if lo.Source != SourceLogMiner || o.SnapshotOnly {
		return false, nil
	}
	db, err := openTarget(ctx, o)
	if err != nil {
		return false, err
	}
	defer db.Close()
	store, err := newCheckpointStore(ctx, o, db)
	if err != nil {
		return false, err
	}
	if _, found, err := store.Load(ctx); err != nil || found {
		return false, err
	}
	marks, err := newWatermarkStore(ctx, o.target(), db, o.CheckpointSchema, o.ApplierName)
	if err != nil {
		return false, err
	}
	values, err := marks.Load(ctx)
	if err != nil || len(values) != 0 {
		return false, err
	}
	var ext Extension
	if o.HandoffView != nil {
		ext = o.HandoffView(lo)
	}
	mapping, _, _, err := pipelineMapping(lo, ext)
	if err != nil {
		return false, err
	}
	if !canStartLogSnapshot(o, lo, mapping) {
		return false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fixed SCN Oracle fusion requires --snapshot=auto and a complete snapshot without watermark ranges")
	}
	if lo.BaseTablesOnly {
		source, err := lo.Oracle.Open(lo.Oracle.Service)
		if err != nil {
			return false, err
		}
		defer source.Close()
		if _, err := oracleCutObjects(ctx, source, lo.Oracle.PDB, mapping, true, false); err != nil {
			return false, err
		}
	}
	id := strconv.FormatInt(time.Now().UnixNano(), 36)
	if err := configureOracleFusion(lo, o, id); err != nil {
		return false, err
	}
	digest, err := fusionMappingDigest(o.MappingFile)
	if err != nil {
		return false, err
	}
	if err := saveHandoff(ctx, o, db, handoffState{Phase: "fixed-scn-v1", Source: SourceLogMiner, FusionID: id, FusionMapping: digest}); err != nil {
		return false, err
	}
	return true, nil
}

func configureOracleFusion(lo, o *Options, id string) error {
	if lo.Source != SourceLogMiner {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fixed SCN fusion must resume with its independent LogMiner, not a shared stream")
	}
	lo.OracleFusionID = id
	lo.Oracle.Flashback = string(oraclelogminer.FlashbackOn)
	lo.LogMinerContinuous = false
	lo.SnapshotMode, lo.CreateTargetTables = SnapshotAuto, o.CreateTargetTables
	// A schema change requires an explicit new generation; automatic repair
	// must not splice another baseline into this generation's buffered stream.
	lo.SchemaRecovery = schemaRecoveryOff
	lo.SchemaRecoveryFallback, lo.ViewSkipStuck = 0, 0
	if lo.SelfHealMode != "auto" && lo.RuntimePolicies == nil {
		lo.SchemaRecoveryFallback, lo.SelfHealInterval = 0, 0
		lo.ViewCatchUpLag, lo.ViewCatchUpStandbyLag, lo.ViewStandbyStall = 0, 0, 0
		lo.ViewSkipStuck = 0
	}
	lo.RowErrorDir, lo.RowErrors = "", nil
	if lo.LogMinerTxnStateDir == "" {
		base := o.HandoffVerifyDir
		if base == "" {
			base = lo.LogMinerWindowStateDir
		}
		if base == "" {
			var err error
			base, err = os.UserCacheDir()
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "locate persistent fusion state directory")
			}
		}
		key := sha256.Sum256([]byte(o.SourceID + "\x00" + o.ApplierName))
		lo.LogMinerTxnStateDir = filepath.Join(base, "oracle-fusion", hex.EncodeToString(key[:]))
	}
	return nil
}

func validateFusionCheckpoint(state handoffState, cp externalsource.Checkpoint, found bool) error {
	bad := state.FusionID == "" || state.Phase != "fixed-scn-v1" || state.Source != SourceLogMiner
	if !found {
		bad = bad || state.Checkpoint != nil
	} else {
		bad = bad || oraclelogminer.ValidateCheckpointPosition(cp.Position) != nil || oraclelogminer.CurrentSnapshot(cp.Position)
		if state.Checkpoint != nil {
			bad = bad || cp.CommitSeq < state.Checkpoint.CommitSeq
			if oraclelogminer.IsSnapshotPosition(cp.Position) {
				bad = bad || cp.Position.Offset != state.Checkpoint.Position.Offset
				initialRestart, _, _ := strings.Cut(state.Checkpoint.Position.File, "/")
				restart, _, _ := strings.Cut(cp.Position.File, "/")
				bad = bad || initialRestart != restart
			}
		} else {
			bad = bad || !oraclelogminer.IsSnapshotPosition(cp.Position)
		}
	}
	if bad {
		return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fixed SCN fusion metadata conflicts with or has lost its checkpoint; restore the same generation"))
	}
	return nil
}

// Check every pipeline before it can write. Changing the command or disabling
// handoff must not reinterpret a fusion checkpoint as an ordinary log position.
func loadFusionProtocol(ctx context.Context, o *Options, db *sql.DB, store externalsource.TargetCheckpointStore) (*handoffState, error) {
	if o.Source != SourceLogMiner && o.Source != SourceWatermark {
		return nil, nil
	}
	if o.Source == SourceWatermark && o.Watermark.Type != WatermarkOracle {
		return nil, nil
	}
	marks, err := newWatermarkStore(ctx, o.target(), db, o.CheckpointSchema, o.ApplierName)
	if err != nil {
		return nil, err
	}
	all, err := marks.Load(ctx)
	if err != nil {
		return nil, err
	}
	cp, found, err := store.Load(ctx)
	if err != nil {
		return nil, err
	}
	if found {
		if err := refuseSharedOraclePosition(cp.Position); err != nil {
			return nil, err
		}
	}
	if all[handoffKey] == "" {
		if o.OracleFusionID != "" {
			return nil, externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fixed SCN fusion protocol metadata is missing"))
		}
		return nil, nil
	}
	state, err := decodeHandoffState(all[handoffKey])
	if err != nil {
		return nil, err
	}
	if state.FusionID == "" && state.Phase != "fixed-scn-v1" {
		return nil, nil
	}
	if o.Source != SourceLogMiner || state.FusionID != o.OracleFusionID {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("resume this fixed SCN generation through Oracle fusion; changing its capture protocol requires an explicit full resynchronization")
	}
	digest, err := fusionMappingDigest(o.MappingFile)
	if err != nil {
		return nil, err
	}
	if digest != state.FusionMapping {
		return nil, externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fixed SCN fusion mapping changed; restore the mapping or explicitly resynchronize into a new generation"))
	}
	if err := validateFusionCheckpoint(state, cp, found); err != nil {
		return nil, err
	}
	return &state, nil
}

func fusionMappingDigest(path string) (string, error) {
	// Setup may infer keys or prune columns in the pipeline's in-memory
	// mapping. Bind the input configuration, including loaded View definitions,
	// so those deterministic mutations do not change identity on retry.
	mapping, err := externalsource.LoadMappingConfig(path)
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(mapping)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "identify fusion mapping")
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:]), nil
}

func bindFusionSource(ctx context.Context, o *Options, source, target *sql.DB, state *handoffState) error {
	if state == nil {
		return nil
	}
	var dbid, resetlogs uint64
	if err := source.QueryRowContext(ctx, "SELECT DBID, RESETLOGS_CHANGE# FROM V$DATABASE").Scan(&dbid, &resetlogs); err != nil {
		return classifyOracleIdentityError(err, "identify fixed SCN source")
	}
	if dbid == 0 || resetlogs == 0 {
		return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fixed SCN fusion source identity is incomplete"))
	}
	identity := fmt.Sprintf("%s\x00%s\x00%s\x00%d\x00%d", o.SourceID, o.Oracle.Service, o.Oracle.PDB, dbid, resetlogs)
	if state.FusionSource != "" && state.FusionSource != identity {
		return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fixed SCN fusion source DBID, incarnation or service changed; restore the same source"))
	}
	if state.FusionSource == "" {
		state.FusionSource = identity
		return saveHandoff(ctx, o, target, *state)
	}
	return nil
}

// A failed identity check is retried only for a transport error. The next
// pipeline attempt still verifies the live source before capturing.
func classifyOracleIdentityError(err error, action string) error {
	err = oraclelogminer.ClassifyError(err)
	if externalsource.IsFatal(err) {
		return err
	}
	if oracleIdentityConnectionError(err) {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, action)
	}
	return errors.WrapError(errors.ErrExternalSourceFeed, err, action)
}

func oracleIdentityConnectionError(err error) bool {
	var oracleErr *network.OracleError
	if errors.As(err, &oracleErr) {
		switch oracleErr.ErrCode {
		case 3113, 3114, 3135, 12170, 12541, 12564:
			return true
		}
		return false
	}
	var opErr *net.OpError
	return errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, network.ErrConnReset) || errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.EPIPE) || (errors.As(err, &opErr) && opErr.Timeout())
}

func bindFusionSnapshot(ctx context.Context, o *Options, db *sql.DB, store externalsource.TargetCheckpointStore, state *handoffState) error {
	if state == nil {
		return nil
	}
	cp, found, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if err := validateFusionCheckpoint(*state, cp, found); err != nil {
		return err
	}
	if !found {
		return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fixed SCN snapshot was not prepared"))
	}
	if state.Checkpoint == nil {
		state.Checkpoint = &cp
		return saveHandoff(ctx, o, db, *state)
	}
	return nil
}
