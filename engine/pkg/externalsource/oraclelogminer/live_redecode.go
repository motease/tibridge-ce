// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package oraclelogminer

import (
	"context"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/sijms/go-ora/v2/network"
	"go.uber.org/zap"
)

type undecodedTxn struct {
	xid      string
	firstSCN uint64
	startSCN uint64
}

func (u undecodedTxn) valid(commit uint64) bool {
	return u.xid != "" && u.firstSCN > 0 && u.firstSCN <= commit && u.startSCN <= u.firstSCN
}

// liveRedecoder attempts to recover transient decode failures before delivery
// and journaling. All probes share thirty seconds per five minutes; the first
// failed probe exhausts that interval, so an unsupported workload cannot add a
// timeout to every transaction. Incomplete evidence retains the original image.
// A true result means the recovered image already includes LOB completion.
func (m *miner) liveRedecoder(ctx context.Context, sink externalsource.TxnSink,
	newAsm func(uint64) *assembler, reader *lobReader,
) func(*externalsource.Txn, undecodedTxn) (bool, error) {
	var resetAt time.Time
	var remaining time.Duration
	return func(txn *externalsource.Txn, again undecodedTxn) (bool, error) {
		checkpoint := sink.Watermark()
		commit := txn.CommitSeq >> ordinalBits
		if len(txn.Undecoded) == 0 || txn.CommitSeq <= checkpoint.CommitSeq ||
			!again.valid(commit) {
			return false, nil
		}
		started := time.Now()
		if !started.Before(resetAt) {
			remaining, resetAt = 30*time.Second, started.Add(5*time.Minute)
		}
		if remaining <= 0 {
			return false, nil
		}
		probe, cancel := context.WithTimeout(ctx, remaining)
		candidate, observation, err := m.recoverUndecoded(probe, txn, again, newAsm, reader)
		cancel()
		elapsed := time.Since(started)
		remaining -= elapsed
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if err != nil || candidate == nil {
			remaining = 0
			log.Warn("oracle live capture keeps undecoded changes after bounded recovery",
				append(observation.fields(err), zap.Uint64("commitSCN", commit), zap.Duration("elapsed", elapsed),
					zap.Bool("queryFailed", err != nil))...)
			return false, nil
		}
		log.Info("oracle live capture recovered undecoded changes from redo",
			append(observation.fields(nil), zap.Uint64("commitSCN", commit), zap.Duration("elapsed", elapsed),
				zap.Strings("tables", txn.Undecoded), zap.Int("rows", len(candidate.Rows)))...)
		txn.Rows, txn.Undecoded = candidate.Rows, nil
		return true, nil
	}
}

type recoveryObservation struct {
	startSCN   uint64
	scope      string
	attempts   int
	reason     string
	oracleCode int
	stats      miningStats
}

func (o recoveryObservation) fields(err error) []zap.Field {
	code := o.oracleCode
	var oe *network.OracleError
	if errors.As(err, &oe) {
		code = oe.ErrCode
	}
	return []zap.Field{
		zap.Uint64("startSCN", o.startSCN), zap.String("recoveryScope", o.scope),
		zap.Int("attempts", o.attempts), zap.String("phase", o.stats.stage),
		zap.String("reason", o.reason), zap.Int("oracleCode", code),
		zap.Uint64("readRows", o.stats.rows), zap.Duration("firstRowTime", o.stats.firstRow),
	}
}

func recoveryFailure(err error) string {
	if err == nil {
		return "incomplete_transaction"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline"
	}
	if journalRecoveryRetryable(err) {
		return "transient_query"
	}
	return string(FaultKindOf(err))
}

// recoverUndecoded first replays a transaction's own START, or its earliest
// observed change when START was not captured. Only incomplete decode evidence
// widens the range, first by its observed SCN span and then to the archive
// boundary. A connection failure or deadline retries the same range with a
// fresh assembler, within the caller's total budget. No partial image escapes.
func (m *miner) recoverUndecoded(ctx context.Context, txn *externalsource.Txn, again undecodedTxn,
	newAsm func(uint64) *assembler, reader *lobReader,
) (*externalsource.Txn, recoveryObservation, error) {
	o := recoveryObservation{startSCN: again.firstSCN, scope: "first_change"}
	if again.startSCN != 0 {
		o.startSCN, o.scope = again.startSCN, "transaction_start"
	}
	var err error
	var boundary uint64
	for attempt := 0; attempt < 3; attempt++ {
		if err := ctx.Err(); err != nil {
			o.reason = "deadline"
			return nil, o, err
		}
		probe, cancel := context.WithCancel(ctx)
		retrySameRange := err != nil && journalRecoveryRetryable(err)
		if deadline, ok := ctx.Deadline(); ok && attempt < 2 && !retrySameRange {
			cancel()
			// Reserve time while probing a new range. A transient failure
			// retries that same range with the remaining budget: repeatedly
			// halving it can cancel an otherwise affordable recovery.
			probe, cancel = context.WithTimeout(ctx, time.Until(deadline)/2)
		}
		sub := newAsm(0) // XID filtered replay has its own commit ordinal.
		sub.strict, sub.skipUndecoded = true, false
		sub.runtimePolicies, sub.ignoreTableDDL = nil, nil
		sub.trackStarts(0)
		o.attempts++
		o.stats = miningStats{}
		o.oracleCode = 0
		var candidate *externalsource.Txn
		candidate, err = m.redecodeUndecoded(probe, sub, o.startSCN, txn.CommitSeq, again.xid, &o.stats)
		o.reason = "incomplete_transaction"
		if candidate != nil && !journalRecoveredTables(sub.catalog, txn.Undecoded, candidate.Rows) {
			candidate, o.reason = nil, "missing_tables"
		}
		if err == nil && candidate != nil && reader != nil {
			o.stats.stage = "completeLOBs"
			err = reader.complete(probe, candidate)
		}
		var oe *network.OracleError
		if errors.As(err, &oe) {
			o.oracleCode = oe.ErrCode
		}
		if probe.Err() != nil {
			err = errors.WrapError(errors.ErrExternalSourceFeed, probe.Err(), "undecoded transaction recovery budget")
			candidate = nil
		}
		sub.close()
		cancel()
		if ctx.Err() != nil {
			o.reason = "deadline"
			return nil, o, ctx.Err()
		}
		if err == nil && candidate != nil {
			o.reason = "recovered"
			return candidate, o, nil
		}
		err = ClassifyError(err)
		if err != nil {
			o.reason = recoveryFailure(err)
		}
		if attempt == 2 {
			break
		}
		if err != nil && journalRecoveryRetryable(err) {
			if waitErr := externalsource.Wait(ctx, 100*time.Millisecond); waitErr != nil {
				return nil, o, waitErr
			}
			continue
		}
		if o.scope == "archive_boundary" || err != nil && FaultKindOf(err) != FaultUndecodable {
			break
		}
		if boundary == 0 {
			// Keep this metadata lookup separate from the active capture
			// cursor, and never discard a precise START before trying it.
			db := m.cfg.SnapshotDB
			if db == nil {
				db = m.cfg.DB
			}
			conn, openErr := db.Conn(ctx)
			if openErr != nil {
				o.reason = "open_connection"
				return nil, o, errors.WrapError(errors.ErrExternalSourceFeed, openErr, "open recovery boundary connection")
			}
			boundary = m.redoBoundary(ctx, conn, o.startSCN)
			conn.Close()
		}
		if boundary >= o.startSCN {
			break
		}
		if o.scope != "nearby_context" {
			// A window can begin only a few SCNs after a transaction START.
			// Double the observed span before scanning an entire archive.
			// This only chooses a probe: START/COMMIT and redo coverage still
			// prove completeness; SCN distance is not elapsed time.
			span := (txn.CommitSeq >> ordinalBits) - o.startSCN + 1
			nearby := o.startSCN - min(span, o.startSCN-boundary)
			if nearby > boundary {
				o.startSCN, o.scope = nearby, "nearby_context"
				continue
			}
		}
		o.startSCN, o.scope = boundary, "archive_boundary"
	}
	return nil, o, err
}
