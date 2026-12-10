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

package externalsource

import (
	"context"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

// SupervisorConfig controls how a failed pipeline is restarted.
type SupervisorConfig struct {
	Name       string
	MinBackoff time.Duration
	MaxBackoff time.Duration
	// RetryFatal allows a caller to repair selected deterministic failures
	// before the next attempt. The caller must keep other failures fatal.
	RetryFatal func(error) bool
	// SuspendStuckTimeout keeps retrying while an external recovery is in
	// progress, without counting that wait against ErrorStuckDuration.
	SuspendStuckTimeout func(error) bool
	// ErrorStuckDuration stops restarting when failures continue without
	// checkpoint progress for this long. Zero restarts forever.
	ErrorStuckDuration time.Duration
	// RecordFault, when set, persists a non-progressing failure so its
	// first-seen time survives a process restart.
	RecordFault func(err error)
	// StuckSince returns when the same failure was first seen (durable); when
	// it returns false the in-memory timer is used as before.
	StuckSince func(err error) (time.Time, bool)
}

// Supervise runs the pipeline until ctx is done or it fails fatally. runOnce
// builds a fresh pipeline from the durable checkpoint and reports whether it
// advanced the checkpoint before it stopped. A pipeline only stops without an
// error when ctx is done.
func Supervise(ctx context.Context, cfg SupervisorConfig, runOnce func(context.Context) (bool, error)) error {
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = time.Second
	}
	if cfg.MaxBackoff < cfg.MinBackoff {
		cfg.MaxBackoff = cfg.MinBackoff
	}
	backoff := cfg.MinBackoff
	var stuckSince time.Time
	for {
		progressed, err := runOnce(ctx)
		if ctx.Err() != nil || err == nil {
			return nil
		}
		var restart *Restart
		if errors.As(err, &restart) {
			// the pipeline saved where it starts again: no failure
			log.Info("external source pipeline starts again where it saved its checkpoint",
				zap.String("applier", cfg.Name), zap.String("reason", restart.Reason))
			stuckSince, backoff = time.Time{}, cfg.MinBackoff
			timer := time.NewTimer(cfg.MinBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
			continue
		}
		if errors.Is(err, errors.ErrExternalSourcePrecisionLoss) ||
			isFatalDisposition(Classify(err)) && (cfg.RetryFatal == nil || !cfg.RetryFatal(err)) {
			return err
		}
		now := time.Now()
		// Persist a failure that made no checkpoint progress, so a restart can
		// keep counting the same stuck episode instead of starting over.
		if !progressed && cfg.RecordFault != nil {
			cfg.RecordFault(err)
		}
		if cfg.SuspendStuckTimeout != nil && cfg.SuspendStuckTimeout(err) {
			stuckSince = time.Time{}
		} else if progressed || stuckSince.IsZero() {
			stuckSince = now
			if cfg.StuckSince != nil {
				if first, ok := cfg.StuckSince(err); ok && first.Before(stuckSince) {
					stuckSince = first
				}
			}
		}
		if progressed {
			backoff = cfg.MinBackoff
		}
		if !stuckSince.IsZero() && cfg.ErrorStuckDuration > 0 && now.Sub(stuckSince) >= cfg.ErrorStuckDuration {
			return errors.Annotatef(err, "no checkpoint progress for %s", now.Sub(stuckSince).Round(time.Second))
		}
		stuckFor := time.Duration(0)
		if !stuckSince.IsZero() {
			stuckFor = now.Sub(stuckSince)
		}
		log.Warn("external source pipeline failed, restarting from the durable checkpoint",
			zap.String("applier", cfg.Name), zap.Duration("backoff", backoff),
			zap.Duration("stuckFor", stuckFor), zap.Error(RedactError(err)))
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		backoff = min(backoff*2, cfg.MaxBackoff)
	}
}
