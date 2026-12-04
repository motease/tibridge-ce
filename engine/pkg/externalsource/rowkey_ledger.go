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
	"math"
	"strings"
	"sync"
)

// RowKeyLedger keeps, in the target, the rows each transaction deletes from
// tables keyed by RowKeyColumn, which the builder chooses among the rows
// alike. The builder records them before it hands the events of the
// transaction over, so a replay after a restart, of transactions the
// checkpoint does not cover, deletes the same rows, written or not: an
// insert is keyed by its change and written again alike, and the target
// ends as the source whatever was written before the restart.
type RowKeyLedger interface {
	// Load returns the deletes recorded, by transaction identity.
	Load(ctx context.Context) (map[string][]string, error)
	// Record keeps the deletes of a transaction, durably.
	Record(ctx context.Context, txn string, deletes []string) error
	// Forget drops what transactions the checkpoint covers recorded.
	Forget(ctx context.Context, txns []string) error
}

// ledgerEntry names a row a transaction deletes, empty key for a delete
// that found no row.
func ledgerEntry(target *TargetTable, key string) string {
	return targetName(target) + "\x00" + key
}

// rowKeyLedger is what the builder keeps of its ledger.
type rowKeyLedger struct {
	l RowKeyLedger
	// recorded holds the deletes the ledger held when it was loaded, of
	// transactions a replay gives again.
	recorded map[string][]string
	mu       sync.Mutex
	// bySeq is keyed by target batch sequence. Several derived batches may
	// belong to the same source sequence; none may overwrite another.
	bySeq map[uint64]ledgerTxn
}

type ledgerTxn struct {
	id                 string
	sourceSeq          uint64
	retainAtCheckpoint bool
}

// SetRowKeyLedger records in l the rows transactions delete from tables
// keyed by RowKeyColumn.
func (b *Builder) SetRowKeyLedger(l RowKeyLedger) {
	b.ledger = &rowKeyLedger{l: l, bySeq: map[uint64]ledgerTxn{}}
}

// replayOf returns the deletes the ledger recorded for a transaction it
// gives again, loading the ledger first.
func (b *Builder) replayOf(ctx context.Context, rk *rowKeyTxn) error {
	l := b.ledger
	if l == nil {
		return nil
	}
	if l.recorded == nil {
		recorded, err := l.l.Load(ctx)
		if err != nil {
			return err
		}
		if recorded == nil {
			recorded = map[string][]string{}
		}
		l.recorded = recorded
	}
	if deletes, ok := l.recorded[rk.id]; ok {
		rk.replay, rk.replaying = deletes, true
		rk.legacyContent = make(map[string]bool)
		for _, entry := range deletes {
			fields := strings.Split(entry, "\x00")
			if len(fields) == 2 {
				rk.legacyContent[fields[0]] = true
			}
		}
		delete(l.recorded, rk.id)
	}
	return nil
}

// record keeps the deletes of a transaction before its events are written.
func (b *Builder) record(ctx context.Context, rk *rowKeyTxn) error {
	l := b.ledger
	if l == nil || rk == nil || len(rk.deletes) == 0 {
		return nil
	}
	if !rk.replaying {
		if err := l.l.Record(ctx, rk.id, rk.deletes); err != nil {
			return err
		}
	}
	l.mu.Lock()
	l.bySeq[rk.seq] = ledgerTxn{id: rk.id, sourceSeq: rk.sourceSeq, retainAtCheckpoint: rk.retainAtCheckpoint}
	l.mu.Unlock()
	return nil
}

// ForgetRowKeys drops from the ledger what the transactions up to seq
// recorded, which the checkpoint covers: no replay gives them again.
func (b *Builder) ForgetRowKeys(ctx context.Context, seq uint64) error {
	return b.forgetRowKeys(ctx, seq, math.MaxUint64)
}

// forgetRowKeys requires both source coverage and target completion. A new
// derived batch can reuse an already persisted source position while its
// writes are still pending.
func (b *Builder) forgetRowKeys(ctx context.Context, seq, flushed uint64) error {
	l := b.ledger
	if l == nil {
		return nil
	}
	l.mu.Lock()
	var txns []string
	selected := make(map[uint64]ledgerTxn)
	for s, txn := range l.bySeq {
		if s <= flushed && (txn.sourceSeq < seq || txn.sourceSeq == seq && !txn.retainAtCheckpoint) {
			txns = append(txns, txn.id)
			selected[s] = txn
		}
	}
	l.mu.Unlock()
	if len(txns) == 0 {
		return nil
	}
	if err := l.l.Forget(ctx, txns); err != nil {
		return err
	}
	l.mu.Lock()
	for seq, txn := range selected {
		if l.bySeq[seq] == txn {
			delete(l.bySeq, seq)
		}
	}
	l.mu.Unlock()
	return nil
}

// RowKeyGates keeps, in the target, where in its change log a source read
// each table whose target is keyed by RowKeyColumn when it copied it: the
// copy holds every change up to that point and none after, so the source
// skips the changes of the table up to it, which the stream gives again
// when it starts before the copy. The rows of such a table are alike to the
// target, which could not tell a change given again from a new one.
type RowKeyGates interface {
	// Load returns the gates, by source table.
	Load(ctx context.Context) (map[string]string, error)
	// Save keeps the gate of a table before its copy is written.
	Save(ctx context.Context, table, gate string) error
}
