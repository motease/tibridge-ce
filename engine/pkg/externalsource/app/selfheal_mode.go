// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
// SPDX-License-Identifier: Apache-2.0
package app

import (
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
)

func (o *Options) completeSelfHeal() error {
	switch o.SelfHealMode {
	case "", "legacy", "auto":
	case "off":
		if o.RuntimePolicyFile != "" {
			return nil
		}
		o.SelfHealInterval, o.SchemaRecoveryFallback = 0, 0
		o.ViewCatchUpLag, o.ViewCatchUpStandbyLag, o.ViewStandbyStall = 0, 0, 0
		o.ViewSkipStuck, o.ViewVerifyEvery = 0, 0
	default:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--self-heal-mode must be off, auto or legacy")
	}
	return nil
}

// SelfHealGate captures this pipeline's lifecycle, never that of a later
// restart. An initialized applier alone is insufficient: its first incremental
// boundary must have flushed and reached the durable target checkpoint.
func (o *Options) SelfHealGate() func() bool {
	state, completed := o.healApplier, time.Time{}
	rejected := o.fingerprintHealRejected
	if o.fingerprintHeal != nil {
		completed = o.fingerprintHeal.CompletedAt
	}
	return func() bool {
		policy := o.RuntimePolicy()
		if o.OracleViewSCNClock && (o.FingerprintViewReads == nil || policy.SelfHealMode != "auto") {
			return false
		}
		if policy.SelfHealMode == "auto" && rejected != nil && *rejected == o.runtimePolicyRevision() {
			return false
		}
		cooldownUntil := time.Time{}
		if policy.SelfHealMode == "auto" && !completed.IsZero() {
			cooldownUntil = completed.Add(policyDuration(policy.ViewCatchUpCooldownMS))
		}
		if policy.SelfHealMode == "off" || state == nil || state.Load() == nil || time.Now().Before(cooldownUntil) {
			return false
		}
		_, ready := state.Load().SelfHealState()
		return ready
	}
}
