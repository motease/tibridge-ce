// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package oraclelogminer

import (
	"context"
	"database/sql/driver"
	"fmt"
	"io"
	"net"
	"slices"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/sijms/go-ora/v2/network"
	"go.uber.org/zap"
)

// journalRedecoder reconstructs pending undecoded images even when View catch
// up is disabled. Legacy catch up shares one bounded probe across this replay.
// Without that fallback, transient failures get up to three fresh attempts with
// increasing deadlines, then return to normal checkpoint supervision. It never
// edits the outbox or advances a checkpoint.
func (m *miner) journalRedecoder(ctx context.Context, sink externalsource.TxnSink, restart uint64,
	newAsm func(uint64) *assembler, reader *lobReader,
) func(*externalsource.Txn, undecodedTxn) error {
	remaining := 30 * time.Second
	return func(txn *externalsource.Txn, again undecodedTxn) error {
		checkpoint := sink.Watermark()
		commit := txn.CommitSeq >> ordinalBits
		if len(txn.Undecoded) == 0 || txn.CommitSeq <= checkpoint.CommitSeq ||
			(remaining <= 0 && allowsUndecoded(m.cfg.SkipUndecoded, m.cfg.RuntimePolicies)) ||
			checkpoint.Position.File != positionFile || restart == 0 ||
			(!again.valid(commit) && (restart > commit || txn.CommitSeq&maxOrdinal != 0)) {
			return nil
		}
		started := time.Now()
		var candidate *externalsource.Txn
		var err error
		var observation recoveryObservation
		for attempt := 0; attempt < 3; attempt++ {
			budget := 30 * time.Second << attempt
			if allowsUndecoded(m.cfg.SkipUndecoded, m.cfg.RuntimePolicies) {
				budget = min(budget, remaining)
			}
			probe, cancel := context.WithTimeout(ctx, budget)
			if again.valid(commit) {
				candidate, observation, err = m.recoverUndecoded(probe, txn, again, newAsm, reader)
			} else {
				sub := newAsm(checkpoint.CommitSeq)
				// Never recursively defer rows or refresh dictionary metadata.
				sub.strict, sub.skipUndecoded = true, false
				sub.runtimePolicies, sub.ignoreTableDDL = nil, nil
				sub.trackStarts(0)
				// Read from the resolved log boundary, which precedes chained rows
				// and transaction STARTs. Every retry uses a fresh assembler.
				observation = recoveryObservation{startSCN: restart, scope: "legacy_archive", attempts: attempt + 1}
				candidate, err = m.redecodeUndecoded(probe, sub, restart, txn.CommitSeq, "", &observation.stats)
				if candidate != nil && !journalRecoveredTables(sub.catalog, txn.Undecoded, candidate.Rows) {
					candidate = nil
				}
				if err == nil && candidate != nil && reader != nil {
					err = reader.complete(probe, candidate)
				}
				observation.reason = recoveryFailure(ClassifyError(err))
				if candidate != nil && err == nil {
					observation.reason = "recovered"
				}
				sub.close()
			}
			cancel()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			err = ClassifyError(err)
			if err == nil || !journalRecoveryRetryable(err) || attempt == 2 ||
				allowsUndecoded(m.cfg.SkipUndecoded, m.cfg.RuntimePolicies) {
				break
			}
			log.Warn("oracle journal retries undecoded changes from the retained checkpoint",
				zap.Uint64("commitSCN", commit), zap.Int("attempt", attempt+1),
				zap.Duration("nextBudget", budget*2))
			if err := externalsource.Wait(ctx, time.Second<<attempt); err != nil {
				return err
			}
		}
		elapsed := time.Since(started)
		if err != nil || candidate == nil {
			if !allowsUndecoded(m.cfg.SkipUndecoded, m.cfg.RuntimePolicies) {
				if err == nil {
					err = errUndecodable("redo did not prove a complete unique transaction for every undecoded table")
				}
				detail := errors.WrapError(errors.ErrExternalSourceFeed, err, fmt.Sprintf(
					"journal recovery at SCN %d failed; checkpoint and journal retained", commit))
				if journalRecoveryRetryable(err) {
					return &journalReplayRetry{err: detail}
				}
				return externalsource.RecoveryRequired(detail)
			}
			// One unsuccessful probe ends retries for this replay, rather than
			// adding a timeout for every pending image of the same incident.
			remaining = 0
			log.Warn("oracle journal keeps undecoded changes after bounded recovery",
				append(observation.fields(err), zap.Uint64("commitSCN", commit), zap.Duration("elapsed", elapsed),
					zap.Bool("queryFailed", err != nil))...)
			return nil
		}
		if allowsUndecoded(m.cfg.SkipUndecoded, m.cfg.RuntimePolicies) {
			remaining -= elapsed
		}
		log.Info("oracle journal recovered undecoded changes from redo",
			append(observation.fields(nil), zap.Uint64("commitSCN", commit), zap.Duration("elapsed", elapsed),
				zap.Strings("tables", txn.Undecoded), zap.Int("rows", len(candidate.Rows)))...)
		// Keep the original delivery identity, restart position and timestamp.
		// Only the now fully decoded change image replaces its fallback marker.
		txn.Rows, txn.Undecoded = candidate.Rows, nil
		return nil
	}
}

// A wrapped connection failure must not become a deterministic feed failure.
// Keep schema, archive, decode and identity failures out of the retry path.
func journalRecoveryRetryable(err error) bool {
	d := externalsource.Classify(err)
	if d == externalsource.RetryOperation || d == externalsource.RestartFromCheckpoint {
		return true
	}
	var classified externalsource.Classifier
	if errors.As(err, &classified) {
		return false
	}
	if FaultKindOf(err) != FaultFeed {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	var oe *network.OracleError
	if errors.As(err, &oe) {
		d = externalsource.Classify(ClassifyError(oe))
		return d == externalsource.RetryOperation || d == externalsource.RestartFromCheckpoint
	}
	return false
}

type journalReplayRetry struct{ err error }

func (e *journalReplayRetry) Error() string { return e.err.Error() }
func (e *journalReplayRetry) Unwrap() error { return e.err }
func (e *journalReplayRetry) Cause() error  { return e.err }
func (e *journalReplayRetry) Disposition() externalsource.Disposition {
	return externalsource.RestartFromCheckpoint
}

func journalRecoveredTables(catalog string, tables []string, rows []externalsource.RowChange) bool {
	for _, table := range tables {
		if !slices.ContainsFunc(rows, func(row externalsource.RowChange) bool { return row.SourceTable == catalog+table }) {
			return false
		}
	}
	return true
}

func (m *miner) redecodeUndecoded(ctx context.Context, sub *assembler, restart, seq uint64, xid string, stats *miningStats) (*externalsource.Txn, error) {
	db := m.cfg.SnapshotDB
	if db == nil {
		db = m.cfg.DB
	}
	stats.stage = "connect"
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "open journal recovery connection")
	}
	defer conn.Close()
	stats.stage = "sessionFormats"
	if err := SetSessionFormats(ctx, conn); err != nil {
		return nil, err
	}
	m.limitDumps(ctx, conn)
	query, args, err := contentsQuery(m.cfg.PDB, m.cfg.Tables, m.cfg.Views, true, xid, m.objects())
	if err != nil {
		return nil, err
	}
	probe := journalTxnProbe{asm: sub, seq: seq, xid: xid}
	sub.fromSCN = restart
	if err := m.mineWindow(ctx, conn, restart, seq>>ordinalBits, query, args, nil, stats, probe.add); err != nil {
		return nil, err
	}
	return probe.finish()
}

// Old journal images do not retain the Oracle XID. Commit ordinals alone cannot
// prove identity if a newly decoded transaction changes which commits are
// tracked. Recover only a SCN with exactly one COMMIT across all redo threads,
// and only if its START was read. Ambiguous or incomplete evidence keeps the
// original fallback. The caller also requires rows for every undecoded table.
type journalTxnProbe struct {
	asm *assembler
	seq uint64
	// xid is retained for live transactions and newer journal images. Their
	// filtered replay has ordinal zero, so identity is proved by XID and SCN.
	xid       string
	commits   int
	started   bool
	candidate *externalsource.Txn
}

func (p *journalTxnProbe) add(r minedRow) error {
	if p.xid != "" && r.XID != p.xid && r.Op != opMissingSCN {
		return nil
	}
	if r.Op == opCommit && r.SCN == p.seq>>ordinalBits {
		p.commits++
		p.started = p.asm.starts[r.XID].scn != 0
	}
	txns, err := p.asm.add(r)
	p.keep(txns)
	return err
}

func (p *journalTxnProbe) keep(txns []*externalsource.Txn) {
	for _, txn := range txns {
		if txn.CommitSeq == p.seq || p.xid != "" && txn.CommitSeq>>ordinalBits == p.seq>>ordinalBits {
			p.candidate = txn
		}
	}
}

func (p *journalTxnProbe) finish() (*externalsource.Txn, error) {
	txns, err := p.asm.flush()
	if err != nil {
		return nil, err
	}
	p.keep(txns)
	if p.commits != 1 || !p.started || p.candidate == nil ||
		p.asm.csf != nil || len(p.asm.byRowID) != 0 || len(p.candidate.Undecoded) != 0 {
		return nil, nil
	}
	return p.candidate, nil
}
