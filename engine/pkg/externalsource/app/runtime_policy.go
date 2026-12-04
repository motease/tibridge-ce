// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclefingerprint"
)

func (o *Options) RuntimePolicy() externalsource.RuntimePolicy {
	p := o.configuredRuntimePolicy()
	// A live policy never relaxes the fixed-SCN generation's protocol.
	// Only the owner-driven journal repair may replace its baseline.
	if o.OracleFusionID != "" && p.SelfHealMode == "legacy" {
		p.SelfHealMode, p.SelfHealIntervalMS = "off", 0
		p.ViewCatchUpLagMS, p.ViewCatchUpStandbyLagMS = 0, 0
	}
	return p
}

func (o *Options) configuredRuntimePolicy() externalsource.RuntimePolicy {
	if o.RuntimePolicies != nil {
		return o.RuntimePolicies.Current().Policy
	}
	mode := o.SelfHealMode
	if mode == "" {
		mode = "legacy"
	}
	return externalsource.RuntimePolicy{
		SnapshotSpeed: "high", SelfHealMode: mode, SelfHealIntervalMS: o.SelfHealInterval.Milliseconds(),
		LogMinerDuty: o.LogMinerDuty, LogMinerMaxDelayMS: o.LogMinerMaxDelay.Milliseconds(),
		ViewRefreshDuty: o.ViewRefreshDuty, ViewRefreshMaxDelayMS: o.ViewRefreshMaxDelay.Milliseconds(),
		ViewCatchUpLagMS: o.ViewCatchUpLag.Milliseconds(), ViewCatchUpRefreshMS: o.ViewCatchUpRefresh.Milliseconds(),
		ViewCatchUpCooldownMS: o.ViewCatchUpCooldown.Milliseconds(), ViewCatchUpStandbyLagMS: o.ViewCatchUpStandbyLag.Milliseconds(),
		ViewCatchUpStandbyCooldownMS: o.ViewCatchUpStandbyCooldown.Milliseconds(),
		ViewClockRefreshMS:           o.ViewClockRefresh.Milliseconds(), ViewVerifyEveryMS: o.ViewVerifyEvery.Milliseconds(),
		ViewRefreshBudgetMS: o.ViewRefreshBudget.Milliseconds(), ViewCatchUpBudgetMS: o.ViewCatchUpBudget.Milliseconds(), LogMinerLagMS: o.LogMinerLag.Milliseconds(),
	}
}

func (o *Options) selfHealMode() string { return o.RuntimePolicy().SelfHealMode }

func (o *Options) startRuntimePolicies(ctx context.Context) (func(), error) {
	if o.RuntimePolicies != nil {
		o.Oracle.RuntimePolicies = o.RuntimePolicies
		return func() {}, nil
	}
	// The original command and capture protocol remain fixed. The watcher
	// validates against this copy, never against concurrently mutated Options.
	original := *o
	capture := original
	if original.Source == SourceWatermark && original.Handoff == handoffAuto {
		// View watermark setup deliberately disables outer flashback. Validate
		// the actual log capture, whose flags restore the requested mode.
		logOptions, err := handoffLogOptions(&original)
		if err != nil {
			return nil, err
		}
		capture = *logOptions
	}
	if o.RuntimePolicyFile == "" {
		if o.selfHealMode() == "auto" {
			if err := capture.fingerprintAdmission(ctx, capture.CreateTargetTables); err != nil {
				return nil, err
			}
		}
		return func() {}, nil
	}
	if o.RuntimePolicyStatusFile == "" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("runtime policy requires a per process status file")
	}
	initial, admitted := true, false
	p := externalsource.NewRuntimePolicies(o.RuntimePolicyFile, o.RuntimePolicyStatusFile, o.RuntimePolicy(), func(policy externalsource.RuntimePolicy) error {
		if policy.SelfHealMode == "auto" &&
			(capture.Source != SourceLogMiner ||
				!original.target().mysql() || capture.Oracle.Flashback == "off" || original.RowErrorDir != "" || original.SnapshotMode == SnapshotDatafile || original.ObjectFailurePolicy == "isolate") {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("live SCN repair requires independent Oracle LogMiner or fusion, flashback and no row quarantine")
		}
		if policy.SelfHealMode == "auto" {
			mapping, err := externalsource.LoadMappingConfig(original.MappingFile)
			if err != nil {
				return err
			}
			if err := oraclefingerprint.ValidateMapping(mapping); err != nil {
				return err
			}
		}
		if policy.SelfHealMode == "legacy" && original.SelfHealMode != "legacy" && original.SelfHealMode != "" {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("switching to legacy recovery requires a stopped task")
		}
		if policy.SelfHealMode == "legacy" && policy.SelfHealIntervalMS > 0 && original.SchemaRecovery != schemaRecoveryFollow {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("legacy periodic repair requires schema recovery follow")
		}
		if policy.SelfHealMode == "auto" && !admitted {
			if err := capture.fingerprintAdmission(ctx, initial && capture.CreateTargetTables); err != nil {
				return err
			}
		}
		admitted = policy.SelfHealMode == "auto"
		return nil
	})
	p.SetRowQuarantine(original.RowErrorDir != "")
	if err := p.Reload(); err != nil {
		return nil, err
	}
	initial = false
	o.RuntimePolicies = p
	o.Oracle.RuntimePolicies = p
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); p.Run(runCtx) }()
	return func() { cancel(); <-done }, nil
}

func (o *Options) snapshotPacer() externalsource.SnapshotPacer {
	return externalsource.SnapshotPacer{BatchPause: o.SnapshotBatchPause, ObjectPause: o.SnapshotObjectPause, Runtime: o.RuntimePolicies}
}

func policyDuration(ms int64) time.Duration { return time.Duration(ms) * time.Millisecond }
