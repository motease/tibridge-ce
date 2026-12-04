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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/types"
	"go.uber.org/zap"
)

// RowKeyLookup reads the keys of the rows a target table keyed by
// RowKeyColumn holds, which a change of a row of the source is applied to:
// the rows of the same content are alike, so any of them is the row.
type RowKeyLookup interface {
	// RowKeys returns the RowKeyColumn values of the rows of target whose
	// content hashes to hash, those starting with hash and '#', but those
	// deleted marks, when not nil.
	RowKeys(ctx context.Context, target *TargetTable, hash string, deleted *Tombstone) ([]string, error)
}

// RowKeyBatchLookup is a RowKeyLookup that reads the keys of many contents
// of a table at once.
type RowKeyBatchLookup interface {
	// RowKeysOf returns, by hash, the RowKeyColumn values of the rows of
	// target whose contents hash to one of hashes, but those deleted marks,
	// when not nil.
	RowKeysOf(ctx context.Context, target *TargetTable, hashes []string, deleted *Tombstone) (map[string][]string, error)
}

// Tombstone tells the rows of a target table that a soft delete marked
// deleted: those whose Column, as the target names it, holds Value. They stay
// in the table, but no change of the source applies to them again.
type Tombstone struct {
	Column, Value string
}

// tombstone returns the mark of the rows of target that rule deletes softly,
// nil when it deletes them.
func (r *ResolvedRule) tombstone(target *TargetTable) *Tombstone {
	if !r.ExchangeType.DeletesSoftly() {
		return nil
	}
	off, ok := target.ColumnOffset(normalizeIdent(r.ExchangeType.Column))
	if !ok {
		return nil
	}
	return &Tombstone{Column: target.Info.GetColumns()[off].Name.O, Value: r.ExchangeType.Values.Delete}
}

// SetRowKeyLookup lets the builder apply deletes and updates to target tables
// keyed by RowKeyColumn, whose keys it reads with l. Without one, such a
// change is refused: the table is copied whole.
func (b *Builder) SetRowKeyLookup(l RowKeyLookup) {
	b.lookup = l
	b.pending = &pendingRowKeys{
		groups: map[string]map[string]pendingRowKey{}, byTxn: map[uint64][]pendingRef{},
		identities: map[string]pendingIdentity{}, identityTxns: map[uint64][]string{},
	}
}

// RowKeyMisses returns how many deletes of rows of tables keyed by
// RowKeyColumn found no row of their content in the target.
func (b *Builder) RowKeyMisses() uint64 { return b.rowKeyMisses.Load() }

// pendingRowKeys holds the keys that transactions the sink has not written
// yet insert or delete, which a lookup of the target does not see.
type pendingRowKeys struct {
	mu sync.Mutex
	// groups holds, by target table and hash, the pending writes by key.
	groups map[string]map[string]pendingRowKey
	// byTxn holds the keys each transaction wrote, by target batch sequence.
	byTxn        map[uint64][]pendingRef
	identities   map[string]pendingIdentity
	identityTxns map[uint64][]string
}

type pendingIdentity struct {
	row RowKeyIdentity
	seq uint64
}

type pendingRowKey struct {
	insert   bool
	seq      uint64
	identity *RowKeyIdentity
}

type pendingRef struct{ group, key string }

// RowKeysWritten forgets the pending keys of the transaction of seq, which
// the sink wrote: a lookup of the target sees them now.
func (b *Builder) RowKeysWritten(seq uint64) {
	p := b.pending
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, ref := range p.byTxn[seq] {
		group := p.groups[ref.group]
		// a later transaction may have written the key again
		if w, ok := group[ref.key]; ok && w.seq == seq {
			delete(group, ref.key)
			if len(group) == 0 {
				delete(p.groups, ref.group)
			}
		}
	}
	delete(p.byTxn, seq)
	for _, key := range p.identityTxns[seq] {
		if pending, ok := p.identities[key]; ok && pending.seq == seq {
			delete(p.identities, key)
		}
	}
	delete(p.identityTxns, seq)
}

// hasPending reports whether the transaction of seq left pending keys.
func (b *Builder) hasPending(seq uint64) bool {
	p := b.pending
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.byTxn[seq]) > 0
}

// rowKeyTxn is what one transaction does to tables keyed by RowKeyColumn.
type rowKeyTxn struct {
	seq                uint64 // target batch sequence, for pending writes
	sourceSeq          uint64 // source sequence, for checkpoint coverage
	retainAtCheckpoint bool
	// id identifies the transaction alike whenever the source gives it.
	id string
	// live holds, by target table and hash, the keys of the rows of that
	// content the target holds once the transaction is written.
	live map[string][]string
	// prefetched holds, by target table and hash, what prefetchRowKeys read.
	prefetched map[string]prefetchedKeys
	// writes are the keys the transaction inserts or deletes, made pending
	// once it is built.
	writes []pendingWrite
	// deletes are the rows the transaction deletes, in its order, as
	// ledgerEntry gives them; replay holds those the ledger recorded when
	// the transaction was built before, which it deletes again.
	deletes []string
	replay  []string
	// replaying tells a transaction the ledger recorded, checked once the
	// ledger was asked.
	replaying, checked bool
	contentReplay      bool // replay a pre-migration stable-identity ledger entry
	legacyContent      map[string]bool
	known              map[string]RowKeyIdentity
	identities         map[string]RowKeyIdentity
	inputIdentities    map[string]RowKeyIdentity
	identityInputsRead map[string]bool
}

type pendingWrite struct {
	group, key string
	insert     bool
}

// rowKeyGroup names the rows of one content of a target table.
func rowKeyGroup(target *TargetTable, hash string) string {
	return targetName(target) + "\x00" + hash
}

// txnIdentity identifies a transaction alike whenever the source gives it,
// which a replay after a restart does.
func txnIdentity(txn *Txn) string {
	if txn.ID != "" {
		return txn.ID
	}
	return txn.Position.String() + "|" + txn.SourceCommitID
}

// streamRowKey is the key of the row the index-th change of a transaction
// inserts: the same whenever the transaction is replayed, apart from those
// of the snapshot, numbered from 1, and of other changes.
func streamRowKey(hash, txn string, index int) string {
	sum := sha256.Sum256([]byte(txn + "\x00" + strconv.Itoa(index)))
	return hash + "#x" + hex.EncodeToString(sum[:8])
}

// hashRow hashes a row of a table keyed by RowKeyColumn, at offset off.
func hashRow(target *TargetTable, off int, img *rowImage) (string, error) {
	hash, _, err := ManagedRowHash(target.Info.GetColumns(), off, img.datums, img.present, img.managed)
	return hash, err
}

// liveKeys returns the keys of the rows of a content of a target table once
// the changes before are written: those the target holds and the pending
// transactions insert, but those they delete.
func (b *Builder) liveKeys(ctx context.Context, rk *rowKeyTxn, target *TargetTable, hash string, deleted *Tombstone) ([]string, error) {
	group := rowKeyGroup(target, hash)
	if keys, ok := rk.live[group]; ok {
		return keys, nil
	}
	var (
		pending map[string]pendingRowKey
		held    []string
	)
	if read, ok := rk.prefetched[group]; ok {
		pending, held = read.pending, read.held
	} else {
		// The pending writes are read before the target: a write the sink
		// ends in between is in one of them.
		pending = b.pendingOf(group)
		var err error
		if target.Identities != nil {
			var rows map[string][]RowKeyIdentity
			rows, err = target.Identities.ByHash(ctx, []string{hash})
			for _, row := range rows[hash] {
				held = append(held, row.Key)
				rk.rememberIdentity(target, row)
			}
		} else {
			held, err = b.lookup.RowKeys(ctx, target, hash, deleted)
		}
		if err != nil {
			return nil, err
		}
	}
	keys := make([]string, 0, len(held)+len(pending))
	for _, k := range held {
		if w, ok := pending[k]; !ok || w.insert {
			keys = append(keys, k)
		}
	}
	for k, w := range pending {
		if w.identity != nil {
			rk.rememberIdentity(target, *w.identity)
		}
		if w.insert && !slices.Contains(held, k) {
			keys = append(keys, k)
		}
	}
	// A token-keyed update need not look up its old content first.
	for _, w := range rk.writes {
		if w.group != group {
			continue
		}
		if w.insert {
			if !slices.Contains(keys, w.key) {
				keys = append(keys, w.key)
			}
		} else {
			keys = slices.DeleteFunc(keys, func(key string) bool { return key == w.key })
		}
	}
	slices.Sort(keys)
	rk.live[group] = keys
	return keys, nil
}

// pendingOf copies the pending writes of a group.
func (b *Builder) pendingOf(group string) map[string]pendingRowKey {
	p := b.pending
	p.mu.Lock()
	defer p.mu.Unlock()
	pending := make(map[string]pendingRowKey, len(p.groups[group]))
	for k, w := range p.groups[group] {
		pending[k] = w
	}
	return pending
}

// prefetchedKeys are the pending writes and the target keys of a group,
// read as liveKeys reads them.
type prefetchedKeys struct {
	pending map[string]pendingRowKey
	held    []string
}

// prefetchRowKeys reads at once, by target table, the keys of the contents
// that the deletes and updates of a transaction look up in tables keyed by
// RowKeyColumn, as liveKeys would one query each: the pending writes first,
// then the target. A transaction that changes many rows of a View, as the
// rename of a joined row does, would otherwise wait for a query per row.
// Rows it cannot hash here are looked up one by one.
func (b *Builder) prefetchRowKeys(ctx context.Context, rk *rowKeyTxn, txn *Txn) error {
	batch, ok := b.lookup.(RowKeyBatchLookup)
	if !ok {
		return nil
	}
	type lookups struct {
		target  *TargetTable
		deleted *Tombstone
		hashes  []string
		seen    map[string]bool
	}
	var order []*lookups
	byTable := map[string]*lookups{}
	for i := range txn.Rows {
		row := &txn.Rows[i]
		if row.Op == OpInsert || row.Op == OpDelete && keyed(row.Before) {
			continue
		}
		rule, ok, err := b.router.Resolve(row.SourceTable)
		if err != nil || !ok {
			continue
		}
		target, err := b.tables.Get(ctx, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			continue
		}
		off, rowKey := RowKeyOffset(target)
		if !rowKey {
			continue
		}
		pre, err := b.image(target, rule, row.Before, nil)
		if err != nil {
			continue
		}
		pre.present[off] = true
		if requireFullImage(target, pre, "before") != nil {
			continue
		}
		hash, err := hashRow(target, off, pre)
		if err != nil {
			continue
		}
		name := targetName(target)
		l := byTable[name]
		if l == nil {
			l = &lookups{target: target, deleted: rule.tombstone(target), seen: map[string]bool{}}
			byTable[name] = l
			order = append(order, l)
		}
		if !l.seen[hash] {
			l.seen[hash] = true
			l.hashes = append(l.hashes, hash)
		}
	}
	for _, l := range order {
		if len(l.hashes) < 2 {
			continue
		}
		pending := make(map[string]map[string]pendingRowKey, len(l.hashes))
		for _, hash := range l.hashes {
			group := rowKeyGroup(l.target, hash)
			pending[group] = b.pendingOf(group)
		}
		var held map[string][]string
		var err error
		if l.target.Identities != nil {
			var rows map[string][]RowKeyIdentity
			rows, err = l.target.Identities.ByHash(ctx, l.hashes)
			held = make(map[string][]string, len(rows))
			for hash, identities := range rows {
				for _, row := range identities {
					held[hash] = append(held[hash], row.Key)
					rk.rememberIdentity(l.target, row)
				}
			}
		} else {
			held, err = batch.RowKeysOf(ctx, l.target, l.hashes, l.deleted)
		}
		if err != nil {
			return err
		}
		if rk.prefetched == nil {
			rk.prefetched = map[string]prefetchedKeys{}
		}
		for _, hash := range l.hashes {
			group := rowKeyGroup(l.target, hash)
			rk.prefetched[group] = prefetchedKeys{pending: pending[group], held: held[hash]}
		}
	}
	return nil
}

// insertRowKey keys a row a change inserts into a table keyed by
// RowKeyColumn: a snapshot row by its number among those of its content, a
// changed row by the change.
func (b *Builder) insertRowKey(rk *rowKeyTxn, target *TargetTable, off int, img *rowImage, index int, snapshot bool) error {
	if img.present[off] {
		if contentRowKeys(target) && migratedLegacyReplay(target) && rk != nil && rk.legacyContent[targetName(target)] {
			key, _ := img.datums[off].ToString()
			hash, err := hashRow(target, off, img)
			if err != nil {
				return err
			}
			img.datums[off] = types.NewStringDatum(MigratedContentRowKey(hash, key, key))
		}
		return nil
	}
	if snapshot || rk == nil {
		if err := b.setRowKey(target, img); err != nil || b.lookup == nil {
			return err
		}
		key, _ := img.datums[off].ToString()
		b.noteInsert(rk, target, key[:32], key)
		return nil
	}
	hash, err := hashRow(target, off, img)
	if err != nil {
		return err
	}
	key := streamRowKey(hash, rk.id, index)
	if contentRowKeys(target) && migratedLegacyReplay(target) && rk.legacyContent[targetName(target)] {
		key = MigratedContentRowKey(hash, key, key)
	}
	img.datums[off] = types.NewStringDatum(key)
	img.present[off] = true
	b.noteInsert(rk, target, hash, key)
	return nil
}

// noteInsert records that the transaction inserts key.
func (b *Builder) noteInsert(rk *rowKeyTxn, target *TargetTable, hash, key string) {
	if rk == nil {
		return
	}
	group := rowKeyGroup(target, hash)
	if keys, ok := rk.live[group]; ok && !slices.Contains(keys, key) {
		rk.live[group] = append(keys, key)
		slices.Sort(rk.live[group])
	}
	rk.writes = append(rk.writes, pendingWrite{group: group, key: key, insert: true})
}

// deleteRowKey keys a row a change deletes from a table keyed by
// RowKeyColumn: a row of its content the target holds, the first by key. It
// reports false when there is none. A transaction the ledger recorded
// deletes the rows it chose then, whatever the target holds now: a replay
// after a restart applies every transaction as it was applied before.
func (b *Builder) deleteRowKey(ctx context.Context, rk *rowKeyTxn, target *TargetTable, off int, img *rowImage, hash string,
	deleted *Tombstone,
) (bool, error) {
	group := rowKeyGroup(target, hash)
	var key string
	if rk.replaying {
		if len(rk.replay) == 0 {
			return false, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(fmt.Sprintf(
				"%s: transaction %s deletes more rows than the row key ledger recorded", targetName(target), rk.id))
		}
		entry := rk.replay[0]
		rk.replay = rk.replay[1:]
		table, recorded, _ := strings.Cut(entry, "\x00")
		if table != targetName(target) || recorded != "" && !strings.HasPrefix(recorded, hash+"#") {
			return false, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(fmt.Sprintf(
				"%s: transaction %s deletes other rows than the row key ledger recorded (%s)", targetName(target), rk.id, entry))
		}
		rk.deletes = append(rk.deletes, entry)
		if recorded == "" {
			return false, nil
		}
		key = recorded
		if keys, ok := rk.live[group]; ok {
			rk.live[group] = slices.DeleteFunc(slices.Clone(keys), func(k string) bool { return k == key })
		}
	} else {
		keys, err := b.liveKeys(ctx, rk, target, hash, deleted)
		if err != nil {
			return false, err
		}
		if len(keys) == 0 {
			rk.deletes = append(rk.deletes, ledgerEntry(target, ""))
			if b.rowKeyMisses.Add(1) <= 10 {
				log.Warn("the target holds no row of the content a source change deletes; the change is skipped, "+
					"and a comparison (sync-cmp) shows and repairs the difference",
					zap.String("table", targetName(target)), zap.String("hash", hash), zap.Uint64("commitSeq", rk.seq))
			}
			return false, nil
		}
		key = keys[0]
		rk.live[group] = keys[1:]
		rk.deletes = append(rk.deletes, ledgerEntry(target, key))
	}
	img.datums[off] = types.NewStringDatum(key)
	img.present[off] = true
	rk.writes = append(rk.writes, pendingWrite{group: group, key: key})
	return true, nil
}

// rowKeyRow applies a change of a row of a table keyed by RowKeyColumn, at
// offset off: a delete removes a row of its content, an update removes a
// row of its old content and inserts its new one. The old content of an
// update is no row the source deleted: it is deleted even under a soft
// delete, which marks only the rows the source deletes; its new content is
// labeled an update.
func (b *Builder) rowKeyRow(ctx context.Context, rk *rowKeyTxn, tc *tableChanges, rule *ResolvedRule, row *RowChange, off, index int) error {
	if b.lookup == nil {
		return rowKeyChange(tc.target, row.Op)
	}
	if !rk.checked {
		rk.checked = true
		if err := b.replayOf(ctx, rk); err != nil {
			return err
		}
	}
	var pre, post *rowImage
	var err error
	if row.Op == OpUpdate {
		if post, err = b.image(tc.target, rule, row.After, nil); err != nil {
			return err
		}
	}
	if pre, err = b.image(tc.target, rule, row.Before, post); err != nil {
		return err
	}
	// the row is found by all its values; the key is the target's
	pre.present[off] = true
	if err := requireFullImage(tc.target, pre, fmt.Sprintf("%s before", row.Op)); err != nil {
		return err
	}
	hash, err := hashRow(tc.target, off, pre)
	if err != nil {
		return err
	}
	if post != nil {
		if post, err = b.image(tc.target, rule, row.After, pre); err != nil {
			return err
		}
		post.datums[off], post.present[off] = types.Datum{}, false
		after, err := hashRow(tc.target, off, post)
		if err != nil {
			return err
		}
		if after == hash {
			// the row keeps its content
			return nil
		}
		if err := b.checkRowBytes(tc.target, post); err != nil {
			return err
		}
	}
	found, err := b.deleteRowKey(ctx, rk, tc.target, off, pre, hash, rule.tombstone(tc.target))
	if err != nil {
		return err
	}
	if found {
		if post != nil && b.moveRowKeys && (rule.ExchangeType != nil || len(rule.IgnoreTargetColumns) != 0) {
			post.replaces = tc.replacementOrigin(pre)
		}
		if err := tc.apply(OpDelete, pre, nil); err != nil {
			return err
		}
		if post != nil {
			tc.harden(pre)
		}
	}
	if post == nil {
		return nil
	}
	if err := b.insertRowKey(rk, tc.target, off, post, index, false); err != nil {
		return err
	}
	if err := tc.apply(OpInsert, nil, post); err != nil {
		return err
	}
	if ch := tc.byKey[handleKey(tc.target, post)]; ch.op == OpInsert {
		ch.updated = true
	}
	return nil
}

// pend makes the writes of a built transaction pending until the sink
// writes it.
func (b *Builder) pend(rk *rowKeyTxn) {
	if rk == nil || len(rk.writes) == 0 {
		return
	}
	p := b.pending
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, w := range rk.writes {
		group := p.groups[w.group]
		if group == nil {
			group = map[string]pendingRowKey{}
			p.groups[w.group] = group
		}
		pending := pendingRowKey{insert: w.insert, seq: rk.seq}
		if row, ok := rk.identities[identityKeyForName(w.group, w.key)]; ok {
			pending.identity = &row
		}
		group[w.key] = pending
		p.byTxn[rk.seq] = append(p.byTxn[rk.seq], pendingRef{group: w.group, key: w.key})
	}
	for key, row := range rk.identities {
		p.identities[key] = pendingIdentity{row: row, seq: rk.seq}
		p.identityTxns[rk.seq] = append(p.identityTxns[rk.seq], key)
	}
}

// RowHash hashes a row of a source table as the builder keys it in its
// target table keyed by RowKeyColumn, for a stage that keys the rows it
// writes itself, as a View applier keys the rows of a View without a key of
// its rows: it writes them with their keys, which the builder keeps.
func (b *Builder) RowHash(source string, cols []Column) (string, error) {
	return b.RowHashContext(context.Background(), source, cols)
}

// RowHashContext bounds target metadata loading by the caller's context.
func (b *Builder) RowHashContext(ctx context.Context, source string, cols []Column) (string, error) {
	rule, ok, err := b.router.Resolve(source)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve %s", source))
	}
	target, err := b.tables.Get(ctx, rule.TargetSchema, rule.TargetTable)
	if err != nil {
		return "", err
	}
	return b.rowHashForTarget(target, rule, cols)
}

// RowHashWithTable uses metadata already loaded under the caller's target
// transaction. It performs no catalog queries through another connection.
func (b *Builder) RowHashWithTable(source string, cols []Column, target *TargetTable) (string, error) {
	rule, ok, err := b.router.Resolve(source)
	if err != nil {
		return "", err
	}
	if !ok || target == nil || target.Info == nil ||
		!strings.EqualFold(rule.TargetSchema, target.Info.TableName.Schema) || !strings.EqualFold(rule.TargetTable, target.Info.TableName.Table) {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("row hash requires the mapped target definition")
	}
	return b.rowHashForTarget(target, rule, cols)
}

func (b *Builder) rowHashForTarget(target *TargetTable, rule *ResolvedRule, cols []Column) (string, error) {
	off, ok := RowKeyOffset(target)
	if !ok {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"%s is not keyed by %s", targetName(target), RowKeyColumn))
	}
	img, err := b.image(target, rule, cols, nil)
	if err != nil {
		return "", err
	}
	return hashRow(target, off, img)
}

// keyed reports whether a change of a table keyed by RowKeyColumn names
// the row key: a stage that keys its rows itself deletes a row by its key.
func keyed(cols []Column) bool {
	for _, c := range cols {
		if strings.EqualFold(c.Name, RowKeyColumn) && !c.Null {
			return true
		}
	}
	return false
}
