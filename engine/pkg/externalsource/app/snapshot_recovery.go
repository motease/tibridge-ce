// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
// SPDX-License-Identifier: Apache-2.0
package app

import (
	"context"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclefingerprint"
)

// Retry a failed, unpublished image through the normal supervisor backoff.
// Unlike Restart, this is not checkpoint progress and must not reset the
// configured stuck timer when the source repeatedly expires fresh snapshots.
type snapshotRecoveryRetry struct{ err error }

func (e *snapshotRecoveryRetry) Error() string {
	return "snapshot recovery image expired before completion; retry at a fresh SCN: " + e.err.Error()
}
func (e *snapshotRecoveryRetry) Unwrap() error { return e.err }
func (e *snapshotRecoveryRetry) Disposition() externalsource.Disposition {
	return externalsource.RestartFromCheckpoint
}

// Unsupported recovery needs intervention. Transient preflight failures retain
// their retry disposition so supervision can retry admission from the same SCN.
func rejectSnapshotRecovery(err error) error {
	if errors.Is(err, errors.ErrExternalSourceInvalidConfig) {
		return externalsource.RecoveryRequired(err)
	}
	return err
}

// Called only after the failed pipeline has joined. This is a one-time image
// replacement, independent of periodic self heal and of target replacement DDL.
func beginExpiredSnapshotRecovery(ctx context.Context, o *Options, mapping *externalsource.MappingConfig,
	router *externalsource.Router,
) (bool, error) {
	if !o.RecoverExpiredSnapshot || o.Source != SourceLogMiner || o.FingerprintViewReads == nil || o.SnapshotOnly ||
		o.SnapshotMode != SnapshotAuto || o.OracleFusionID != "" {
		return false, nil
	}
	db, err := openTarget(ctx, o)
	if err != nil {
		return true, err
	}
	defer db.Close()
	store, err := newCheckpointStore(ctx, o, db)
	if err != nil {
		return true, err
	}
	cp, found, err := store.Load(ctx)
	if err != nil {
		return true, err
	}
	if !found || !oraclefingerprint.RecoverableSnapshot(cp) {
		return false, nil // Streaming history loss is a different recovery.
	}
	for _, rule := range mapping.Tables {
		if !externalsource.IsRowKey(rule.Key) {
			return true, externalsource.RecoveryRequired(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"incomplete snapshot recovery requires content-key Views; checkpoint and targets retained"))
		}
	}
	return true, beginFingerprintRepair(ctx, o, mapping, router, "incomplete snapshot SCN expired", true)
}
