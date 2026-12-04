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

package app

import (
	"bufio"
	"bytes"
	"context"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclediff"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"go.uber.org/zap"
)

// selfHealRecoveryCooldown spaces repeated comparison-triggered repairs.
// The pipeline lifecycle separately excludes snapshots and active repairs.
const selfHealRecoveryCooldown = 10 * time.Minute

// selfHeal re-compares the target with the source every SelfHealInterval and
// asks for a recovery of the tables that drifted (--self-heal-interval). It
// runs beside capture at a quiescent, durable target boundary. A business write
// during comparison invalidates its result; idle heartbeats do not. Busy tasks
// defer periodic drift confirmation without pausing their incremental writes.
//
// selfHeal only records a drift request and cancels the running pipeline.
// The Supervise loop selects SCN fingerprint repair or legacy schema recovery
// after all pipeline workers have joined.
type selfHeal struct {
	o *Options

	mu            sync.Mutex
	cancel        context.CancelFunc
	drifted       []string
	cooldownUntil time.Time
}

func newSelfHeal(o *Options) *selfHeal {
	return &selfHeal{o: o}
}

// setCancel registers the cancel of the pipeline run; the runOnce of the
// Supervise loop calls it at the start of a run and clearCancel after.
func (s *selfHeal) setCancel(cancel context.CancelFunc) {
	s.mu.Lock()
	s.cancel = cancel
	s.mu.Unlock()
}

func (s *selfHeal) clearCancel() {
	s.mu.Lock()
	s.cancel = nil
	s.mu.Unlock()
}

// takeDrift reports and clears a drift request for the Supervise loop.
func (s *selfHeal) takeDrift() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.drifted
	s.drifted = nil
	return d
}

// requestRecovery records a drift request and stops the running pipeline so
// the Supervise loop starts a new one that recovers the drifted targets.
func (s *selfHeal) requestRecovery(sources []string) {
	s.mu.Lock()
	s.drifted = sources
	s.cooldownUntil = time.Now().Add(selfHealRecoveryCooldown)
	cancel := s.cancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *selfHeal) inCooldown() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return time.Now().Before(s.cooldownUntil)
}

// run compares the target with the source every SelfHealInterval until ctx is
// done. One comparison never overlaps the next.
func (s *selfHeal) run(ctx context.Context, applier *externalsource.Applier) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	last := time.Now()
	previous := s.o.RuntimePolicy()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			policy := s.o.RuntimePolicy()
			if policy.SelfHealMode != previous.SelfHealMode || policy.SelfHealIntervalMS != previous.SelfHealIntervalMS {
				last = time.Now()
			}
			previous = policy
			if policy.SelfHealMode == "off" || policy.SelfHealIntervalMS <= 0 || time.Since(last) < policyDuration(policy.SelfHealIntervalMS) {
				continue
			}
			last = time.Now()
			epoch, ready := applier.SelfHealState()
			if !ready || s.inCooldown() || !s.o.SelfHealGate()() {
				continue
			}
			if err := s.check(ctx, applier, epoch); err != nil {
				log.Warn("self-heal comparison failed; it is retried after the interval",
					zap.String("applier", s.o.ApplierName), zap.Error(externalsource.RedactError(err)))
			}
		}
	}
}

// check compares the target with the source and asks for a recovery when a
// table has rows that stayed different. It reads the source as of the
// checkpoint SCN when it can, so rows the capture has not yet written are not
// mistaken for drift; without flashback it reads the
// source as it is now and lets the rechecks drop the rows still on their way.
// It repairs nothing: the owner chooses the repair protocol after stopping CDC.
func (s *selfHeal) check(ctx context.Context, applier *externalsource.Applier, epoch uint64) error {
	policy := s.o.RuntimePolicy()
	if policy.SelfHealMode == "off" {
		return nil
	}
	if now, ready := applier.SelfHealState(); !ready || now != epoch {
		return nil
	}
	checkpoint, version, ready := applier.SelfHealComparison()
	if !ready || checkpoint.CommitSeq == 0 || strings.HasPrefix(checkpoint.Position.File, "snapshot") {
		return nil
	}
	if s.o.OracleViewSCNClock {
		// The generic comparison reads the physical View and cannot freeze
		// its business clock. Quiesce through the owner, then let the pinned
		// repair scan compare actual target occurrences and journal differences.
		if policy.SelfHealMode != "auto" || s.o.FingerprintViewReads == nil {
			return nil
		}
		if _, complete := oraclelogminer.RecoverySnapshotAtCheckpoint(checkpoint); !complete {
			return nil
		}
		mapping, err := externalsource.LoadMappingConfig(s.o.MappingFile)
		if err != nil {
			return err
		}
		var sources []string
		for _, rule := range mapping.Tables {
			sources = append(sources, rule.Source)
		}
		s.requestRecovery(sources)
		return nil
	}
	target, err := s.o.DiffTarget()
	if err != nil {
		return err
	}
	var asOf uint64
	if s.o.Oracle.Flashback != string(oraclelogminer.FlashbackOff) {
		if _, complete := oraclelogminer.RecoverySnapshotAtCheckpoint(checkpoint); !complete {
			return nil // A partial SCN can still have unapplied sibling commits.
		}
		asOf = oraclelogminer.CommitSCN(checkpoint.CommitSeq)
	}
	c := oraclediff.Command{
		Mapping:            s.o.MappingFile,
		OracleAddress:      s.o.Oracle.Address,
		OracleService:      s.o.Oracle.Service,
		OracleUser:         s.o.Oracle.User,
		OraclePasswordFile: s.o.Oracle.PasswordFile,
		OraclePDB:          s.o.Oracle.PDB,
		OracleReadTimeout:  s.o.Oracle.SnapshotReadTimeout,
		TiDBAddress:        target.TiDBAddress,
		TiDBUser:           target.TiDBUser,
		TiDBPassword:       target.TiDBPassword,
		TargetURI:          target.TargetURI,
		TimeZone:           target.TimeZone,
		OutputDir:          "self-heal",
		Threads:            4,
		ChunkRows:          100000,
		Recheck:            3,
		RecheckInterval:    5 * time.Second,
		MaxDiffs:           100000,
		LOBMaxBytes:        s.o.LOBMaxBytes,
		Scope:              "full",
		Fingerprint:        string(tablediff.FingerprintOff),
		KeepLogger:         true,
		AsOfSCN:            asOf,
	}
	var stdout, stderr bytes.Buffer
	code := c.Execute(ctx, &stdout, &stderr)
	s.o.RuntimePolicies.DebugLog("selfheal", "comparison finished", map[string]any{"applier": s.o.ApplierName, "exitCode": code, "epoch": epoch, "sources": driftedSources(stdout.String())})
	switch code {
	case tablediff.ExitEqual:
		log.Info("self-heal comparison found the target equal to the source",
			zap.String("applier", s.o.ApplierName))
	case tablediff.ExitDifferent:
		if s.o.RuntimePolicy() != policy {
			return nil
		}
		if now, ready := applier.SelfHealState(); ctx.Err() != nil || !ready || now != epoch {
			return nil
		}
		if _, now, ready := applier.SelfHealComparison(); !ready || now != version {
			s.o.RuntimePolicies.DebugLog("selfheal", "comparison discarded after target writes", map[string]any{"applier": s.o.ApplierName, "checkpoint": checkpoint})
			return nil
		}
		if sources := driftedSources(stdout.String()); len(sources) > 0 {
			log.Warn("self heal comparison found persistent differences and requested repair",
				zap.String("applier", s.o.ApplierName), zap.String("mode", policy.SelfHealMode), zap.Strings("tables", sources))
			s.requestRecovery(sources)
		} else {
			log.Info("self-heal comparison found only rows still on their way; no recovery",
				zap.String("applier", s.o.ApplierName))
		}
	default:
		return errors.ErrExternalSourceDiff.GenWithStackByArgs("the self-heal comparison failed: " + stderr.String())
	}
	return nil
}

// driftedSources returns the mapping sources of the summary lines that name a
// table whose rows stayed different across the rechecks ("DIFFERENT"), apart
// from the rows that were still changing ("CHANGING") or that compare equal.
func driftedSources(summary string) []string {
	var out []string
	scan := bufio.NewScanner(strings.NewReader(summary))
	for scan.Scan() {
		line := scan.Text()
		i := strings.Index(line, ": DIFFERENT, ")
		if i < 0 {
			continue
		}
		name := line[:i]
		if j := strings.Index(name, " -> "); j > 0 {
			name = name[:j]
		}
		out = append(out, name)
	}
	return out
}
