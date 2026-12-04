// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclefingerprint"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"go.uber.org/zap"
)

const fingerprintHealKey = "__oracle_fingerprint_heal_v1__"

type fingerprintHealRequest struct{ reason string }

func (r *fingerprintHealRequest) Error() string {
	return "Oracle fingerprint repair requested: " + r.reason
}

// RequestFingerprintRepair stops the owner pipeline. Only its supervisor may
// start the repair, after every source, View worker and target sink has joined.
func RequestFingerprintRepair(reason string) error { return &fingerprintHealRequest{reason: reason} }

type fingerprintHealState struct {
	Generation  string
	Directory   string
	Phase       string
	Mapping     string
	Checkpoint  externalsource.Checkpoint
	CompletedAt time.Time
	// Snapshot records explicit admission from an incomplete fixed-SCN
	// snapshot. Pending recovery survives disabling its initiation switch.
	Snapshot bool `json:",omitempty"`
}

func (o *Options) fingerprintHealDirectory() (string, error) {
	// Retain explicit transaction-state paths and persisted repair intents.
	// Managed tasks already have a private durable root, even when open
	// transaction spilling is disabled and the container home is read-only.
	if o.LogMinerTxnStateDir != "" {
		return o.LogMinerTxnStateDir, nil
	}
	if root := os.Getenv("TICDC_SOURCE_STATE_DIR"); root != "" {
		if !filepath.IsAbs(root) {
			return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("TICDC_SOURCE_STATE_DIR must be an absolute persistent directory")
		}
		return root, nil
	}
	root, err := os.UserCacheDir()
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "locate durable fingerprint repair directory")
	}
	return root, nil
}

func (o *Options) fingerprintLogDirectory() string {
	if o.fingerprintHeal != nil {
		return filepath.Join(o.fingerprintHeal.Directory, "log", o.fingerprintHeal.Generation)
	}
	return o.LogMinerTxnStateDir
}

func (o *Options) fingerprintBoundary() *externalsource.Checkpoint {
	if o.fingerprintHeal == nil {
		return nil
	}
	return &o.fingerprintHeal.Checkpoint
}

// Resume checks durable intent even when the switch was subsequently disabled.
// A partly written repair must never fall through into ordinary log replay.
func resumeFingerprintHeal(ctx context.Context, o *Options, mapping *externalsource.MappingConfig, router *externalsource.Router) (bool, error) {
	if o.Source != SourceLogMiner || !o.target().mysql() {
		return false, nil
	}
	db, err := openTarget(ctx, o)
	if err != nil {
		return false, err
	}
	defer db.Close()
	marks, err := newWatermarkStore(ctx, o.target(), db, o.CheckpointSchema, o.ApplierName)
	if err != nil {
		return false, err
	}
	all, err := marks.Load(ctx)
	if err != nil || all[fingerprintHealKey] == "" {
		return false, err
	}
	var state fingerprintHealState
	if err := json.Unmarshal([]byte(all[fingerprintHealKey]), &state); err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode fingerprint repair intent")
	}
	digest, err := fusionMappingDigest(o.MappingFile)
	if err != nil {
		return false, err
	}
	if state.Generation == "" || state.Directory == "" || state.Mapping != digest || state.Phase != "pending" && state.Phase != "done" {
		return false, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fingerprint repair intent does not match this task mapping")
	}
	if state.Phase == "done" {
		o.fingerprintHeal = &state
		cleanupFingerprintHeal(state)
		return false, nil
	}
	if o.OracleViewSCNClock && o.FingerprintViewReads == nil {
		return false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("SCN clock View policy cannot resume physical-View fingerprint repair; retain the checkpoint and repair state")
	}
	if !state.Snapshot && o.selfHealMode() != "auto" && o.RuntimePolicies == nil {
		return false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unfinished fingerprint repair requires --self-heal-mode=auto; target and checkpoint retained")
	}
	return true, executeFingerprintHeal(ctx, o, mapping, router, marks, state)
}

func (o *Options) runtimePolicyRevision() uint64 {
	if o.RuntimePolicies != nil {
		return o.RuntimePolicies.Current().Revision
	}
	return 0
}

// Only a rejection before durable intent may fall back to ordinary CDC.
// Pending repairs must still finish, even when their policy was disabled.
func (o *Options) rejectFingerprintHeal(err error) error {
	if !errors.Is(err, errors.ErrExternalSourceInvalidConfig) {
		return err
	}
	revision := o.runtimePolicyRevision()
	o.fingerprintHealRejected = &revision
	log.Warn("oracle fingerprint repair is unsupported; incremental capture resumes with repair disabled until policy changes or restart",
		zap.String("applier", o.ApplierName), zap.Error(externalsource.RedactError(err)))
	return &externalsource.Restart{Reason: "unsupported fingerprint repair; resume incremental capture"}
}

func beginFingerprintHeal(ctx context.Context, o *Options, mapping *externalsource.MappingConfig, router *externalsource.Router, reason string) error {
	return beginFingerprintRepair(ctx, o, mapping, router, reason, false)
}

func beginFingerprintRepair(ctx context.Context, o *Options, mapping *externalsource.MappingConfig,
	router *externalsource.Router, reason string, snapshot bool,
) error {
	reject := o.rejectFingerprintHeal
	if snapshot {
		reject = rejectSnapshotRecovery
	}
	if !snapshot && o.RuntimePolicies != nil && o.selfHealMode() == "off" {
		return &externalsource.Restart{Reason: "runtime policy disabled new repairs"}
	}
	if o.Source != SourceLogMiner || !snapshot && o.selfHealMode() != "auto" || !o.target().mysql() ||
		o.Oracle.Flashback == string(oraclelogminer.FlashbackOff) ||
		!snapshot && o.RowErrorDir != "" || o.SnapshotMode == SnapshotDatafile || o.handoffPrepare != nil {
		return reject(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"fingerprint repair requires Oracle LogMiner, flashback, a TiDB/MySQL target and no row quarantine"))
	}
	db, err := openTarget(ctx, o)
	if err != nil {
		return err
	}
	defer db.Close()
	store, err := newCheckpointStore(ctx, o, db)
	if err != nil {
		return err
	}
	cp, found, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if snapshot && (!found || !oraclefingerprint.RecoverableSnapshot(cp)) {
		return reject(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"snapshot recovery checkpoint changed before admission; target retained"))
	}
	if !snapshot && (!found || cp.Position.File != "scn" || cp.CommitSeq == 0) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("fingerprint self heal cannot run during a full snapshot")
	}
	directory, err := o.fingerprintHealDirectory()
	if err != nil {
		return err
	}
	digest, err := fusionMappingDigest(o.MappingFile)
	if err != nil {
		return err
	}
	identity := sha256.Sum256([]byte(o.SourceID + "\x00" + o.ApplierName + "\x00" + o.TargetDSN))
	state := fingerprintHealState{
		Directory: filepath.Join(directory, "fingerprint-heal", hex.EncodeToString(identity[:])),
		Phase:     "pending", Mapping: digest, Checkpoint: cp, Snapshot: snapshot,
	}
	state.Generation, err = recoveryNonce()
	if err != nil {
		return err
	}
	// Reject unsupported keys/types/target side effects before recording a
	// recovery that must finish. This preparation performs no business writes.
	probe := fingerprintRepairOptions(o, state)
	_, closeProbe, err := prepareFingerprint(ctx, &probe, db, mapping, router, newTableSource(&probe, db), store)
	if err != nil {
		return reject(err)
	}
	closeProbe()
	marks, err := newWatermarkStore(ctx, o.target(), db, o.CheckpointSchema, o.ApplierName)
	if err != nil {
		return err
	}
	if err := saveFingerprintHeal(ctx, marks, state); err != nil {
		return err
	}
	log.Info("oracle fingerprint repair starts from the durable checkpoint", zap.String("applier", o.ApplierName), zap.String("reason", reason), zap.Uint64("scn", oraclelogminer.CommitSCN(cp.CommitSeq)))
	o.RuntimePolicies.DebugLog("selfheal", "repair intent persisted", map[string]any{"applier": o.ApplierName, "reason": reason, "generation": state.Generation, "checkpoint": state.Checkpoint})
	return executeFingerprintHeal(ctx, o, mapping, router, marks, state)
}

func saveFingerprintHeal(ctx context.Context, marks *watermarkStore, state fingerprintHealState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode fingerprint repair intent")
	}
	return marks.Save(ctx, map[string]string{fingerprintHealKey: string(data)}, false)
}

func fingerprintRepairOptions(o *Options, state fingerprintHealState) Options {
	repair := *o
	repair.Source, repair.fingerprintRepair = SourceFingerprint, true
	repair.fingerprintSnapshotRecovery = state.Snapshot
	repair.FingerprintState = filepath.Join(state.Directory, state.Generation+".db")
	repair.FingerprintOnce, repair.PollInterval = true, time.Minute
	repair.Oracle.Flashback = string(oraclelogminer.FlashbackOn)
	repair.SchemaRecovery, repair.selfHeal, repair.fingerprintHeal = schemaRecoveryOff, nil, nil
	repair.CreateTargetTables, repair.OracleFusionID = false, ""
	if state.Snapshot {
		// Recover the entire image strictly, even if ordinary capture can
		// quarantine rows. A rejected row must abort this repair before its
		// completed boundary is published. Retain the original journal and
		// settings for CDC after recovery; never delete its audit records.
		repair.RowErrorDir, repair.RowErrors = "", nil
	}
	return repair
}

func executeFingerprintHeal(ctx context.Context, o *Options, mapping *externalsource.MappingConfig, router *externalsource.Router, marks *watermarkStore, state fingerprintHealState) error {
	// Reuse the production converter, sink, checkpoint loop and their shutdown
	// order. The repair source emits mapped table/View rows directly.
	o.RuntimePolicies.DebugLog("selfheal", "repair journal executing", map[string]any{"applier": o.ApplierName, "generation": state.Generation, "phase": state.Phase, "checkpoint": state.Checkpoint})
	repair := fingerprintRepairOptions(o, state)
	if _, err := runPipeline(ctx, &repair, mapping, router, mappedTables{}, nil); err != nil {
		if state.Snapshot && ctx.Err() == nil && oraclelogminer.RecoverySnapshotExpired(err) {
			// A failed scan has no replayable journal and has published no
			// writes. The next attempt rebuilds from the retained target and
			// chooses a fresh SCN after importing that baseline.
			return &snapshotRecoveryRetry{err: err}
		}
		return err
	}
	store, err := newCheckpointStore(ctx, o, marks.db)
	if err != nil {
		return err
	}
	end, found, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if !found || end.Position.File != "scn" || end.CommitSeq <= state.Checkpoint.CommitSeq {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fingerprint repair did not publish its completed LogMiner boundary")
	}
	o.RuntimePolicies.DebugLog("selfheal", "repair boundary verified", map[string]any{"applier": o.ApplierName, "generation": state.Generation, "oldCheckpoint": state.Checkpoint, "newCheckpoint": end})
	state.Phase, state.Checkpoint, state.CompletedAt = "done", end, time.Now()
	if err := saveFingerprintHeal(ctx, marks, state); err != nil {
		return err
	}
	o.fingerprintHeal = &state
	cleanupFingerprintHeal(state)
	return &externalsource.Restart{Reason: "fingerprint repair advanced the SCN; restart incremental capture"}
}

func cleanupFingerprintHeal(state fingerprintHealState) {
	if err := removeOldFingerprintHeals(state); err != nil {
		log.Warn("oracle fingerprint repair could not remove obsolete state; cleanup retries on restart", zap.Error(err))
	}
}

// The durable done marker has superseded every older repair. Keep the current
// generation and all log directories: the current log is still used by CDC.
// Never clean up pending intent, unknown files, directories or symlinks.
func removeOldFingerprintHeals(state fingerprintHealState) error {
	validGeneration := func(name string) bool {
		decoded, err := hex.DecodeString(name)
		return err == nil && len(decoded) == 16 && hex.EncodeToString(decoded) == name
	}
	if state.Phase != "done" || !validGeneration(state.Generation) {
		return nil
	}
	info, err := os.Lstat(state.Directory)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "inspect fingerprint repair directory")
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil
	}
	entries, err := os.ReadDir(state.Directory)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "list fingerprint repair generations")
	}
	for _, entry := range entries {
		name := entry.Name()
		generation := strings.TrimSuffix(name, ".db")
		if generation == name || generation == state.Generation || !validGeneration(generation) || !entry.Type().IsRegular() {
			continue
		}
		if err := os.Remove(filepath.Join(state.Directory, name)); err != nil && !os.IsNotExist(err) {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "remove obsolete fingerprint repair generation")
		}
	}
	return nil
}
