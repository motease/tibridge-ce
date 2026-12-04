// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package externalsource

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

// RuntimePolicy contains only scheduling decisions. Connection, mapping,
// identity, transaction boundaries and worker counts cannot change here.
// Durations in the file protocol are milliseconds, independent of Go's units.
type RuntimePolicy struct {
	Debug                        DebugPolicy `json:"debug,omitzero"`
	SnapshotSpeed                string      `json:"snapshot_speed"`
	SelfHealMode                 string      `json:"self_heal_mode"`
	SelfHealIntervalMS           int64       `json:"self_heal_interval_ms"`
	LogMinerDuty                 float64     `json:"logminer_duty"`
	LogMinerMaxDelayMS           int64       `json:"logminer_max_delay_ms"`
	ViewRefreshDuty              float64     `json:"view_refresh_duty"`
	ViewRefreshMaxDelayMS        int64       `json:"view_refresh_max_delay_ms"`
	ViewCatchUpLagMS             int64       `json:"view_catchup_lag_ms"`
	ViewCatchUpRefreshMS         int64       `json:"view_catchup_refresh_ms"`
	ViewCatchUpCooldownMS        int64       `json:"view_catchup_cooldown_ms"`
	ViewCatchUpStandbyLagMS      int64       `json:"view_catchup_standby_lag_ms"`
	ViewCatchUpStandbyCooldownMS int64       `json:"view_catchup_standby_cooldown_ms"`
	ViewClockRefreshMS           int64       `json:"view_clock_refresh_ms"`
	ViewVerifyEveryMS            int64       `json:"view_verify_every_ms"`
	ViewRefreshBudgetMS          int64       `json:"view_refresh_budget_ms"`
	ViewCatchUpBudgetMS          int64       `json:"view_catchup_budget_ms"`
	LogMinerLagMS                int64       `json:"logminer_lag_ms"`
}

type RuntimePolicyFile struct {
	Version  int           `json:"version"`
	Revision uint64        `json:"revision"`
	Policy   RuntimePolicy `json:"policy"`
}

// ViewClockStatus reports observed scheduling, not a completion deadline.
// LastReadAt is source-read completion; LastAppliedAt requires a target receipt.
type ViewClockStatus struct {
	View                string `json:"view"`
	State               string `json:"state"`
	ObservedAt          string `json:"observed_at"`
	PolicyRevision      uint64 `json:"policy_revision"`
	IntervalMS          int64  `json:"interval_ms"`
	FullFloorMS         int64  `json:"full_floor_ms"`
	EffectiveIntervalMS int64  `json:"effective_interval_ms"`
	EligibleAt          string `json:"eligible_at,omitempty"`
	LastAttemptAt       string `json:"last_attempt_at,omitempty"`
	LastReadAt          string `json:"last_read_at,omitempty"`
	LastAppliedAt       string `json:"last_applied_at,omitempty"`
	ReadSCN             string `json:"read_scn,omitempty"`
}

type RuntimePolicyStatus struct {
	ViewClocks        []ViewClockStatus `json:"view_clocks,omitempty"`
	RowQuarantine     bool              `json:"row_quarantine"`
	DebugSupported    bool              `json:"debug_supported"`
	PID               int               `json:"pid"`
	RequestedRevision uint64            `json:"requested_revision"`
	AppliedRevision   uint64            `json:"applied_revision"`
	AppliedAt         string            `json:"applied_at,omitempty"`
	Error             string            `json:"error,omitempty"`
}

// RuntimePolicies publishes immutable snapshots. Scheduling readers never
// mutate Options or one another's live state, including during handoff.
type RuntimePolicies struct {
	current          atomic.Pointer[RuntimePolicyFile]
	viewClocks       atomic.Pointer[[]ViewClockStatus]
	savedClocks      *[]ViewClockStatus
	path, statusPath string
	validate         func(RuntimePolicy) error
	lastHash         [32]byte
	statusDirty      bool
	status           RuntimePolicyStatus
}

func (p RuntimePolicy) Validate() error {
	bad := func() error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid runtime policy scheduling values")
	}
	if p.SnapshotSpeed != "low" && p.SnapshotSpeed != "medium" && p.SnapshotSpeed != "high" {
		return bad()
	}
	if p.SelfHealMode != "off" && p.SelfHealMode != "auto" && p.SelfHealMode != "legacy" {
		return bad()
	}
	for _, n := range []float64{p.LogMinerDuty, p.ViewRefreshDuty} {
		if math.IsNaN(n) || math.IsInf(n, 0) || n <= 0 || n > 1 {
			return bad()
		}
	}
	for _, n := range []int64{p.SelfHealIntervalMS, p.LogMinerMaxDelayMS, p.ViewRefreshMaxDelayMS, p.ViewCatchUpLagMS, p.ViewCatchUpRefreshMS, p.ViewCatchUpCooldownMS, p.ViewCatchUpStandbyLagMS, p.ViewCatchUpStandbyCooldownMS, p.ViewClockRefreshMS, p.ViewVerifyEveryMS, p.ViewRefreshBudgetMS, p.ViewCatchUpBudgetMS, p.LogMinerLagMS} {
		if n < 0 || n > int64((7*24*time.Hour)/time.Millisecond) {
			return bad()
		}
	}
	if p.ViewRefreshMaxDelayMS == 0 {
		return bad()
	}
	return nil
}

func (p RuntimePolicy) SnapshotPauses() (time.Duration, time.Duration) {
	switch p.SnapshotSpeed {
	case "low":
		return 250 * time.Millisecond, 2 * time.Second
	case "medium":
		return 75 * time.Millisecond, 500 * time.Millisecond
	default:
		return 0, 0
	}
}

func (p RuntimePolicy) SplitRows() int {
	switch p.SnapshotSpeed {
	case "low":
		return 64
	case "high":
		return 256
	default:
		return 128
	}
}

func NewRuntimePolicies(path, statusPath string, initial RuntimePolicy, validate func(RuntimePolicy) error) *RuntimePolicies {
	p := &RuntimePolicies{path: path, statusPath: statusPath, validate: validate, status: RuntimePolicyStatus{PID: os.Getpid(), DebugSupported: true}}
	p.current.Store(&RuntimePolicyFile{Version: 1, Policy: initial})
	return p
}

func (p *RuntimePolicies) Current() RuntimePolicyFile { return *p.current.Load() }

// SetViewClocks is called by the View dispatcher. The watcher owns the status
// file; callers retain no mutable aliases into its snapshot.
func (p *RuntimePolicies) SetViewClocks(clocks []ViewClockStatus) {
	old := p.viewClocks.Load()
	if old != nil && slices.Equal(*old, clocks) {
		return
	}
	copy := slices.Clone(clocks)
	p.viewClocks.Store(&copy)
}

// SetRowQuarantine is called by the owner before the watcher starts.
func (p *RuntimePolicies) SetRowQuarantine(enabled bool) { p.status.RowQuarantine = enabled }

// Reload is owned by the watcher; concurrent readers use Current only. An
// invalid or stale update leaves the entire previous policy in force.
func (p *RuntimePolicies) Reload() error {
	f, err := os.Open(p.path)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read runtime policy")
	}
	raw, err := io.ReadAll(io.LimitReader(f, 65537))
	f.Close()
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read runtime policy")
	}
	hash := sha256.Sum256(raw)
	if hash == p.lastHash {
		if p.statusDirty || p.savedClocks != p.viewClocks.Load() {
			return p.saveStatus()
		}
		return nil
	}
	var next RuntimePolicyFile
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	err = decoder.Decode(&next)
	if err == nil {
		var extra any
		if decoder.Decode(&extra) != io.EOF || len(raw) > 65536 {
			err = errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("runtime policy must be one bounded JSON document")
		}
	}
	old := p.Current()
	if err == nil && (next.Version != 1 || next.Revision == 0 || next.Revision <= old.Revision) {
		err = errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("runtime policy requires version 1 and an increasing revision")
	}
	if err == nil {
		err = next.Policy.Validate()
	}
	if err == nil && p.validate != nil {
		err = p.validate(next.Policy)
	}
	p.status.RequestedRevision = next.Revision
	p.status.Error = ""
	if err != nil {
		p.status.Error = RedactError(err).Error()
	} else {
		p.current.Store(&next)
		if next.Policy.Debug != old.Policy.Debug {
			log.Info("external source diagnostic policy changed", zap.Uint64("revision", next.Revision), zap.Any("debug", next.Policy.Debug))
		}
		p.status.AppliedRevision = next.Revision
		p.status.AppliedAt = time.Now().UTC().Format(time.RFC3339Nano)
		log.Info("external source runtime policy applied", zap.Uint64("revision", next.Revision))
	}
	p.lastHash = hash
	p.statusDirty = true
	if saveErr := p.saveStatus(); saveErr != nil {
		return saveErr
	}
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "reject runtime policy")
	}
	return nil
}

func (p *RuntimePolicies) saveStatus() error {
	clocks := p.viewClocks.Load()
	status := p.status
	if clocks != nil {
		status.ViewClocks = *clocks
	}
	data, err := json.Marshal(status)
	if err == nil {
		var f *os.File
		f, err = os.CreateTemp(filepath.Dir(p.statusPath), ".runtime-policy-*")
		if err == nil {
			defer os.Remove(f.Name())
			_, err = f.Write(data)
			if err == nil {
				err = f.Sync()
			}
			closeErr := f.Close()
			if err == nil {
				err = closeErr
			}
			if err == nil {
				err = os.Rename(f.Name(), p.statusPath)
			}
		}
	}
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "save runtime policy acknowledgment")
	}
	p.statusDirty = false
	p.savedClocks = clocks
	return nil
}

func (p *RuntimePolicies) Run(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	lastError := ""
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			err := p.Reload()
			if err == nil {
				lastError = ""
				continue
			}
			message := RedactError(err).Error()
			if message != lastError {
				log.Warn("external source runtime policy update rejected", zap.String("reason", message))
				lastError = message
			}
		}
	}
}

// WaitPolicy reevaluates a pacing decision while waiting, so a faster profile
// does not remain asleep for a previously selected long delay.
func WaitPolicy(ctx context.Context, duration func() time.Duration) error {
	start := time.Now()
	for {
		remaining := duration() - time.Since(start)
		if remaining <= 0 {
			return ctx.Err()
		}
		if err := Wait(ctx, min(remaining, 250*time.Millisecond)); err != nil {
			return err
		}
	}
}
