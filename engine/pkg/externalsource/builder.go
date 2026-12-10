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
	"fmt"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

// TableSource resolves target table definitions.
type TableSource interface {
	Get(ctx context.Context, schema, table string) (*TargetTable, error)
	Invalidate(schema, table string)
}

// Builder turns committed source transactions into TiCDC DMLEvents.
//
// Within one transaction, changes of the same row are collapsed to their net
// effect. Key-changing updates become delete + insert, except explicit key
// replacements with target-owned columns: capable sinks receive one paired
// change so they can preserve those columns atomically across the move.
//
// A table's changes are split into events of at most splitRows row changes,
// or splitBytes bytes, so a huge source transaction becomes several TiDB
// transactions, as TiCDC does with transaction-atomicity=none, instead of one
// that exceeds the write timeout, max_allowed_packet or the TiDB transaction
// size limit.
type Builder struct {
	rowErrors       *RowErrors
	router          *Router
	tables          TableSource
	conv            *Converter
	drift           SchemaDriftPolicy
	splitRows       int
	RuntimePolicies *RuntimePolicies
	splitBytes      int64
	// maxRowBytes bounds the values of a written row.
	maxRowBytes int64
	ignored     uint64
	// rowKeys counts, by target table and row hash, the rows of the same
	// content written to a table keyed by RowKeyColumn, since the last
	// RowKeyGroup of the table.
	rowKeys             map[string]map[uint64]uint32
	identitySnapshotSeq uint64
	// lookup reads the keys of the rows of such tables, to which deletes
	// and updates apply; pending holds those of the transactions the sink
	// has not written yet.
	lookup       RowKeyLookup
	pending      *pendingRowKeys
	rowKeyMisses atomic.Uint64
	// ledger records the rows transactions delete from such tables.
	ledger      *rowKeyLedger
	moveRowKeys bool
}

// SetRowKeyMoves enables atomic explicit key replacements for a sink that
// can copy target-owned columns from the old row inside its transaction.
func (b *Builder) SetRowKeyMoves(enabled bool) { b.moveRowKeys = enabled }

// NewBuilder creates a builder. splitRows caps the row changes of one event,
// 0 keeps every table's changes of a transaction in one event.
func NewBuilder(router *Router, tables TableSource, conv *Converter, drift SchemaDriftPolicy, splitRows int) *Builder {
	if drift == "" {
		drift = SchemaDriftBlock
	}
	return &Builder{router: router, tables: tables, conv: conv, drift: drift, splitRows: splitRows}
}

// SetByteLimits ends an event once its rows reach splitBytes, and stops a row
// whose values exceed maxRowBytes, which TiDB rejects when it is larger than
// its txn-entry-size-limit; 0 disables either limit.
func (b *Builder) SetByteLimits(splitBytes, maxRowBytes int64) {
	b.splitBytes, b.maxRowBytes = splitBytes, maxRowBytes
}

// IgnoredColumns returns how many source column values were dropped by the
// ignore-additive drift policy.
func (b *Builder) IgnoredColumns() uint64 { return b.ignored }

type rowImage struct {
	datums  []types.Datum
	present []bool
	upsert  bool
	// overwriteInsert is set only on direct snapshot/materialized inserts.
	// Internal inserts from key moves must retain strict sequence validation.
	overwriteInsert bool
	replaces        *rowImage
	identity        *RowKeyIdentity
	preserveLabel   bool
	// managed reports the platform-managed columns, which a row hash
	// leaves out; nil when the rule has none.
	managed func(name string) bool
}

type netChange struct {
	op   OpType
	pre  *rowImage
	post *rowImage
	// hard deletes the row even under a soft delete: the old row an update
	// replaced, as one that changed the key of a row, or the content of a
	// row keyed by its content.
	hard bool
	// updated labels an insert as an update: the new content of such a row.
	updated bool
	// updateOrigin tracks the original row of a split identity update so a
	// later delete can preserve its final deletion state.
	updateOrigin *rowImage
}

type tableChanges struct {
	rule            *ResolvedRule
	initialSnapshot bool
	target          *TargetTable
	order           []string
	byKey           map[string]*netChange
}

// Build converts one transaction into DMLEvents, one per target table unless
// the table has more than splitRows changes. A transaction whose rows are all
// filtered out yields no events.
func (b *Builder) Build(ctx context.Context, txn *Txn) ([]*commonEvent.DMLEvent, error) {
	return b.build(ctx, txn, txn.CommitSeq)
}

// build uses seq for target write ordering, keeping txn's source identity
// and sequence for replay and ledger retention.
func (b *Builder) build(ctx context.Context, txn *Txn, seq uint64) (result []*commonEvent.DMLEvent, err error) {
	ctx, finish := b.rowErrors.BeginBatch(ctx)
	defer func() {
		if e := finish(); e != nil {
			result, err = nil, e
		}
	}()
	txn, err = b.filterNullRows(ctx, txn)
	if err != nil {
		return nil, err
	}
	tables := make(map[string]*tableChanges)
	var tableOrder []string
	var rk *rowKeyTxn
	if b.lookup != nil {
		rk = &rowKeyTxn{seq: seq, sourceSeq: txn.CommitSeq, retainAtCheckpoint: txn.RetainRowKeysAtCheckpoint, id: txnIdentity(txn), live: map[string][]string{}}
		if !txn.Snapshot {
			rk.checked = true
			if err := b.replayOf(ctx, rk); err != nil {
				return nil, err
			}
			if err := b.prefetchRowKeys(ctx, rk, txn); err != nil {
				return nil, err
			}
		}
	}
	for i := range txn.Rows {
		row := &txn.Rows[i]
		rule, ok, err := b.router.Resolve(row.SourceTable)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		key := rule.TargetSchema + "." + rule.TargetTable
		tc, ok := tables[key]
		if !ok {
			target, err := b.tables.Get(ctx, rule.TargetSchema, rule.TargetTable)
			if err != nil {
				return nil, err
			}
			if err := rule.ValidateTargetContext(ctx, target); err != nil {
				return nil, err
			}
			tc = &tableChanges{target: target, rule: rule, initialSnapshot: txn.Snapshot && txn.InitialSnapshot, byKey: make(map[string]*netChange)}
			tables[key] = tc
			tableOrder = append(tableOrder, key)
		}
		if tc.target.Identities != nil && rk == nil {
			if b.pending == nil {
				b.pending = &pendingRowKeys{
					groups: map[string]map[string]pendingRowKey{}, byTxn: map[uint64][]pendingRef{},
					identities: map[string]pendingIdentity{}, identityTxns: map[uint64][]string{},
				}
			}
			rk = &rowKeyTxn{seq: seq, sourceSeq: txn.CommitSeq, retainAtCheckpoint: txn.RetainRowKeysAtCheckpoint, id: txnIdentity(txn), live: map[string][]string{}}
		}
		if tc.target.Identities != nil {
			if err := b.prepareIdentityInputs(ctx, rk, tc.target, txn); err != nil {
				return nil, err
			}
		}
		if err := b.addRow(ctx, rk, tc, rule, row, i, txn); err != nil {
			if errors.ErrExternalSourceSchemaDrift.Equal(err) {
				// Reload the target definition next time: the operator may
				// be fixing the target table.
				b.tables.Invalidate(rule.TargetSchema, rule.TargetTable)
				return nil, &DriftError{Source: row.SourceTable, err: err}
			}
			return nil, err
		}
	}

	// the rows it deletes are recorded before it is written
	if rk != nil && rk.replaying && len(rk.replay) != 0 {
		return nil, RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row key replay did not consume all recorded selections"))
	}
	if err := b.rowErrors.Flush(); err != nil {
		return nil, err
	}
	if err := b.record(ctx, rk); err != nil {
		return nil, err
	}
	b.pend(rk)
	events := make([]*commonEvent.DMLEvent, 0, len(tableOrder))
	splitRows := b.splitRows
	if b.RuntimePolicies != nil {
		splitRows = b.RuntimePolicies.Current().Policy.SplitRows()
	}
	for _, key := range tableOrder {
		tc := tables[key]
		if err := b.setExchangeValues(tc); err != nil {
			return nil, err
		}
		events = append(events, buildEvents(tc, seq, splitRows, b.splitBytes)...)
	}
	if txn.Snapshot {
		b.identitySnapshotSeq = max(b.identitySnapshotSeq, txn.CommitSeq)
	}
	return events, nil
}

func (b *Builder) addRow(ctx context.Context, rk *rowKeyTxn, tc *tableChanges, rule *ResolvedRule, row *RowChange,
	index int, txn *Txn,
) error {
	snapshot := txn.Snapshot
	off, rowKey := RowKeyOffset(tc.target)
	if rowKey && contentRowKeys(tc.target) && rk != nil && rk.replaying && len(rk.replay) != 0 {
		fields := strings.Split(rk.replay[0], "\x00")
		if len(fields) == 5 && fields[0] == targetName(tc.target) {
			if !migratedLegacyReplay(tc.target) {
				return RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("legacy stable-key replay requires its completed content-key migration; original ledger is retained"))
			}
			rk.contentReplay = true
			defer func() { rk.contentReplay = false }()
			return b.addIdentityRow(ctx, rk, tc, rule, row, off, index, snapshot)
		}
	}
	if rowKey && tc.target.Identities != nil && !(contentRowKeys(tc.target) && rk != nil && rk.legacyContent[targetName(tc.target)]) {
		return b.addIdentityRow(ctx, rk, tc, rule, row, off, index, snapshot)
	}
	explicitMove := b.moveRowKeys && row.Op == OpUpdate && len(row.Before) > 0 &&
		(!rowKey || keyed(row.Before) && keyed(row.After))
	if rowKey && row.Op != OpInsert && !(row.Op == OpDelete && keyed(row.Before)) && !explicitMove {
		return b.rowKeyRow(ctx, rk, tc, rule, row, off, index)
	}
	switch row.Op {
	case OpInsert:
		post, err := b.image(tc.target, rule, row.After, nil)
		if err != nil {
			return err
		}
		if rowKey {
			if row.RowKeyGroup {
				// no row before shares the contents of the rows from here
				delete(b.rowKeys, targetName(tc.target))
			}
			if err := b.insertRowKey(rk, tc.target, off, post, index, snapshot); err != nil {
				return err
			}
		}
		if err := requireFullImage(tc.target, post, "insert after"); err != nil {
			return err
		}
		if err := b.checkRowBytes(tc.target, post); err != nil {
			return err
		}
		post.upsert = row.Upsert && !snapshot
		post.overwriteInsert = !rowKey && (snapshot || row.Upsert)
		if post.overwriteInsert {
			prev := tc.byKey[handleKey(tc.target, post)]
			if prev != nil && prev.op == OpInsert && prev.post.overwriteInsert {
				if err := b.recordInsertConflict(ctx, txn, row, tc, prev.post, post); err != nil {
					return err
				}
				// Keep the original insertion's deletion and classification semantics.
				post.upsert = prev.post.upsert
				prev.post = post
				return nil
			}
		}
		return tc.apply(OpInsert, nil, post)
	case OpDelete:
		pre, err := b.image(tc.target, rule, row.Before, nil)
		if err != nil {
			return err
		}
		if err := requireHandleKey(tc.target, pre, "delete before"); err != nil {
			return err
		}
		return tc.apply(OpDelete, pre, nil)
	case OpUpdate:
		post, err := b.image(tc.target, rule, row.After, nil)
		if err != nil {
			return err
		}
		if err := requireFullImage(tc.target, post, "update after"); err != nil {
			// A compressed after image leaves out the columns that did not
			// change; a complete before image holds their values.
			before, berr := b.image(tc.target, rule, row.Before, nil)
			if berr != nil || len(row.Before) == 0 || requireFullImage(tc.target, before, "update before") != nil {
				return err
			}
			if post, err = b.image(tc.target, rule, row.After, before); err != nil {
				return err
			}
		}
		// The before image may carry only key/changed columns. Missing
		// columns are taken from the after image: they did not change.
		pre := post
		if len(row.Before) > 0 {
			pre, err = b.image(tc.target, rule, row.Before, post)
			if err != nil {
				return err
			}
		}
		if err := requireHandleKey(tc.target, pre, "update before"); err != nil {
			return err
		}
		if err := b.checkRowBytes(tc.target, post); err != nil {
			return err
		}
		if handleKey(tc.target, pre) != handleKey(tc.target, post) {
			if explicitMove && (rule.ExchangeType != nil || len(rule.IgnoreTargetColumns) != 0) {
				post.replaces = tc.replacementOrigin(pre)
			}
			// the source replaced the row, not deleted it
			if err := tc.apply(OpDelete, pre, nil); err != nil {
				return err
			}
			tc.harden(pre)
			if err := tc.apply(OpInsert, nil, post); err != nil {
				return err
			}
			if explicitMove {
				tc.byKey[handleKey(tc.target, post)].updated = true
			}
			return nil
		}
		return tc.apply(OpUpdate, pre, post)
	default:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("%s: unsupported operation %s", row.SourceTable, row.Op))
	}
}

// image converts source columns into a full-width target row. When base is
// not nil, columns absent from the source image are copied from it.
func (b *Builder) image(target *TargetTable, rule *ResolvedRule, cols []Column, base *rowImage) (*rowImage, error) {
	width := len(target.Info.GetColumns())
	img := &rowImage{datums: make([]types.Datum, width), present: make([]bool, width)}
	if rule.ExchangeType != nil || len(rule.IgnoreTargetColumns) > 0 {
		img.managed = rule.TargetManaged
	}
	if base != nil {
		copy(img.datums, base.datums)
		copy(img.present, base.present)
	}
	var missing []string
	for _, c := range cols {
		name, ignore := rule.TargetColumn(c.Name)
		if ignore {
			continue
		}
		off, ok := target.ColumnOffset(name)
		if !ok {
			missing = append(missing, c.Name)
			continue
		}
		col := target.Info.GetColumns()[off]
		if rule.TargetManaged(col.Name.O) {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("%s: source column %s maps to platform-managed column %s", rule.Source, c.Name, col.Name.O))
		}
		if !c.Null && target.UTCText[name] {
			c.Value += " +00:00"
		}
		d, err := b.conv.TableDatum(targetName(target), col, c)
		if err != nil {
			return nil, err
		}
		img.datums[off] = d
		img.present[off] = true
	}
	if len(missing) > 0 {
		for _, c := range cols {
			if !c.Key {
				continue
			}
			for _, name := range missing {
				if name == c.Name {
					return nil, errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(
						fmt.Sprintf("%s: key column %s does not exist in the target table", targetName(target), name))
				}
			}
		}
		if b.drift != SchemaDriftIgnoreAdditive {
			sort.Strings(missing)
			return nil, errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(
				fmt.Sprintf("%s: source columns %s do not exist in the target table", targetName(target), strings.Join(missing, ",")))
		}
		b.ignored += uint64(len(missing))
	}
	for i, col := range target.Info.GetColumns() {
		if rule.TargetManaged(col.Name.O) {
			img.present[i] = true
		}
	}
	return img, nil
}

// setRowKey gives an inserted row of a table keyed by RowKeyColumn its key:
// a hash of its other values as the target holds them, so that every source
// writes the same key for a row, and the number of the rows of the same
// content written before it.
func (b *Builder) setRowKey(target *TargetTable, img *rowImage) error {
	off, ok := RowKeyOffset(target)
	if !ok || img.present[off] {
		return nil
	}
	hash, id, err := ManagedRowHash(target.Info.GetColumns(), off, img.datums, img.present, img.managed)
	if err != nil {
		return err
	}
	name := targetName(target)
	if b.rowKeys == nil {
		b.rowKeys = map[string]map[uint64]uint32{}
	}
	if b.rowKeys[name] == nil {
		b.rowKeys[name] = map[uint64]uint32{}
	}
	b.rowKeys[name][id]++
	img.datums[off] = types.NewStringDatum(RowKey(hash, b.rowKeys[name][id]))
	img.present[off] = true
	return nil
}

// rowKeyChange refuses a change of a row of a table keyed by RowKeyColumn,
// which is copied whole.
func rowKeyChange(target *TargetTable, op OpType) error {
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
		"%s has no key of its rows (%s): it is copied whole, and a %s cannot be applied to it; take a new snapshot",
		targetName(target), RowKeyColumn, op))
}

// checkRowBytes stops a row larger than maxRowBytes before TiDB rejects it on
// every write.
func (b *Builder) checkRowBytes(target *TargetTable, img *rowImage) error {
	if b.maxRowBytes <= 0 {
		return nil
	}
	var n int64
	for i := range img.datums {
		switch img.datums[i].Kind() {
		case types.KindNull:
		case types.KindString, types.KindBytes, types.KindBinaryLiteral, types.KindMysqlBit:
			n += int64(len(img.datums[i].GetBytes()))
		default:
			n += 8
		}
	}
	if n <= b.maxRowBytes {
		return nil
	}
	var key []string
	for _, id := range target.Info.GetOrderedHandleKeyColumnIDs() {
		off := target.idOffsets[id]
		s, err := img.datums[off].ToString()
		if err != nil || len(s) > 64 {
			s = "?"
		}
		key = append(key, target.Info.GetColumns()[off].Name.O+"="+s)
	}
	return errors.ErrExternalSourceConvertValue.GenWithStackByArgs(fmt.Sprintf(
		"%s: the row %s holds %d bytes, over the limit of %d bytes (--max-row-bytes); "+
			"raise it with the txn-entry-size-limit of TiDB, or ignore the large columns",
		targetName(target), strings.Join(key, ","), n, b.maxRowBytes))
}

func requireFullImage(target *TargetTable, img *rowImage, what string) error {
	var missing []string
	for i, col := range target.Info.GetColumns() {
		if !img.present[i] && !col.IsGenerated() {
			missing = append(missing, col.Name.O)
		}
	}
	if len(missing) > 0 {
		return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(fmt.Sprintf(
			"%s: %s image lacks target columns %s; the source must emit full row images "+
				"(GoldenGate: ADD TRANDATA ... ALLCOLS and NOCOMPRESSUPDATES/GETUPDATEBEFORES; "+
				"LogMiner: ALTER TABLE ... ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS; PostgreSQL: ALTER TABLE ... REPLICA IDENTITY FULL)",
			targetName(target), what, strings.Join(missing, ",")))
	}
	return nil
}

func requireHandleKey(target *TargetTable, img *rowImage, what string) error {
	for _, id := range target.Info.GetOrderedHandleKeyColumnIDs() {
		off, ok := target.idOffsets[id]
		if !ok {
			continue
		}
		if !img.present[off] {
			col := target.Info.GetColumns()[off]
			return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(
				fmt.Sprintf("%s: %s image lacks handle key column %s", targetName(target), what, col.Name.O))
		}
	}
	return nil
}

func handleKey(target *TargetTable, img *rowImage) string {
	var sb strings.Builder
	for _, id := range target.Info.GetOrderedHandleKeyColumnIDs() {
		off := target.idOffsets[id]
		d := img.datums[off]
		s, err := d.ToString()
		if err != nil {
			s = fmt.Sprintf("%v", d.GetValue())
		}
		fmt.Fprintf(&sb, "%d:%d:%s|", off, len(s), s)
	}
	return sb.String()
}

// apply merges a row change into the per-transaction net change of its key.
func (tc *tableChanges) apply(op OpType, pre, post *rowImage) error {
	var key string
	if op == OpInsert {
		key = handleKey(tc.target, post)
	} else {
		key = handleKey(tc.target, pre)
	}
	prev, ok := tc.byKey[key]
	if !ok {
		tc.byKey[key] = &netChange{op: op, pre: pre, post: post}
		tc.order = append(tc.order, key)
		return nil
	}
	switch {
	case prev.op == OpDelete && op == OpInsert:
		prev.op, prev.post = OpUpdate, post
	case prev.op == OpInsert && op == OpUpdate:
		post.upsert = prev.post.upsert
		post.overwriteInsert = prev.post.overwriteInsert
		post.replaces = prev.post.replaces
		prev.post = post
	case prev.op == OpUpdate && op == OpUpdate:
		prev.post = post
	case prev.op == OpInsert && op == OpDelete:
		if prev.post.upsert {
			// A materialized upsert may have replaced a preexisting row.
			prev.op, prev.pre, prev.post = OpDelete, pre, nil
			break
		}
		// Inserted and deleted inside the same transaction: no net change.
		prev.op, prev.pre, prev.post = 0, nil, nil
	case prev.op == OpUpdate && op == OpDelete:
		prev.op, prev.post = OpDelete, nil
	case prev.op == 0 && op == OpInsert:
		prev.op, prev.pre, prev.post = OpInsert, nil, post
	default:
		return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(fmt.Sprintf(
			"%s: invalid change sequence on one row: %s after %s", targetName(tc.target), op, prev.op))
	}
	return nil
}

// harden has the net delete of the row of pre, an old row an update
// replaced, delete it even under a soft delete, which marks only the rows
// the source deleted.
func (tc *tableChanges) harden(pre *rowImage) {
	if ch := tc.byKey[handleKey(tc.target, pre)]; ch.op == OpDelete {
		ch.hard = true
	}
}

// replacementOrigin follows updates folded within this transaction, so an
// A -> B -> C change carries A's target-owned values directly to C.
func (tc *tableChanges) replacementOrigin(pre *rowImage) *rowImage {
	if old := tc.byKey[handleKey(tc.target, pre)]; old != nil && old.op == OpInsert && !old.post.upsert {
		return old.post.replaces
	}
	return pre
}

func targetName(t *TargetTable) string {
	return t.Info.TableName.Schema + "." + t.Info.TableName.Table
}

// buildEvents turns the net changes of one table into events of at most
// splitRows row changes, and of about splitBytes bytes, each; 0 disables either
// limit.
func buildEvents(tc *tableChanges, commitSeq uint64, splitRows int, splitBytes int64) []*commonEvent.DMLEvent {
	info := tc.target.Info
	moves := map[string]*rowImage{}
	skip := map[string]bool{}
	for key, ch := range tc.byKey {
		if ch.op != OpInsert || ch.post.replaces == nil {
			continue
		}
		pre := ch.post.replaces
		oldKey := handleKey(tc.target, pre)
		if old := tc.byKey[oldKey]; old != nil && old.op == OpDelete && old.hard {
			moves[key], skip[oldKey] = pre, true
		}
	}
	capacity := len(tc.order)
	if splitRows > 0 && capacity > splitRows {
		capacity = splitRows
	}
	var (
		events []*commonEvent.DMLEvent
		ev     *commonEvent.DMLEvent
		rows   *chunk.Chunk
		// hard tells an event that deletes its rows under a soft delete
		hard          bool
		preserveLabel bool
		identities    []RowKeyIdentity
	)
	appendRow := func(img *rowImage) {
		for i := range img.datums {
			rows.AppendDatum(i, &img.datums[i])
		}
		// The sink compares it with max_allowed_packet to choose how to
		// execute the event.
		ev.ApproximateSize += types.EstimatedMemUsage(img.datums, 1)
	}
	flush := func() {
		if ev != nil && ev.Length > 0 {
			ev.SetRows(rows)
			ev.TableInfoVersion = info.GetUpdateTS()
			if len(identities) != 0 {
				ev.ExternalWrite.ApplyRowKeyState = tc.target.Identities.Apply(append([]RowKeyIdentity(nil), identities...))
			}
			if contentRowKeys(tc.target) && ev.ExternalWrite != nil {
				ev.ExternalWrite.ApplyRowKeyState = tc.target.Identities.Apply(nil)
				ev.ExternalWrite.RowKeyStateOnly = true
			}
			events = append(events, ev)
		}
		ev = nil
		identities = nil
	}
	for _, key := range tc.order {
		ch := tc.byKey[key]
		if ch.op == 0 || skip[key] {
			continue
		}
		move := moves[key] != nil
		keepLabel := ch.post != nil && ch.post.preserveLabel
		if ev != nil && preserveLabel != keepLabel {
			flush()
		}
		classifyUpsert := !move && !keepLabel && ch.op == OpInsert && ch.post.upsert && tc.rule != nil && tc.rule.ExchangeType != nil
		if ev != nil && (ev.ExternalWrite != nil && ev.ExternalWrite.MoveRowKey) != move {
			flush()
		}
		if ev != nil && (ev.ExternalWrite != nil && ev.ExternalWrite.UpsertColumn != "") != classifyUpsert {
			flush()
		}
		if ev != nil && ch.op == OpDelete && ch.hard != hard {
			flush()
		}
		if ev == nil {
			preserveLabel = keepLabel
			ev = commonEvent.NewDMLEvent(tc.target.DispatcherID, info.TableName.TableID, commitSeq, commitSeq, info)
			if tc.rule != nil {
				ev.ExternalWrite = tc.rule.writeOptions()
				if ev.ExternalWrite != nil {
					ev.ExternalWrite.MoveRowKey = move
					if preserveLabel && tc.rule.ExchangeType != nil {
						ev.ExternalWrite.IgnoreColumns[strings.ToLower(tc.rule.ExchangeType.Column)] = true
					}
					ev.ExternalWrite.KeyedUpsert = HasSecondaryUniqueKey(tc.target)
				}
				hard = ch.op == OpDelete && ch.hard
				if hard && ev.ExternalWrite != nil && ev.ExternalWrite.SoftDeleteColumn != "" {
					ev.ExternalWrite.HardDelete = true
				}
				if ev.ExternalWrite != nil && ev.ExternalWrite.SoftDeleteColumn != "" {
					off, _ := tc.target.ColumnOffset(normalizeIdent(ev.ExternalWrite.SoftDeleteColumn))
					ev.ExternalWrite.SoftDeleteColumn = info.GetColumns()[off].Name.O
				}
				if classifyUpsert && !preserveLabel {
					x := tc.rule.ExchangeType
					off, _ := tc.target.ColumnOffset(normalizeIdent(x.Column))
					ev.ExternalWrite.UpsertColumn = info.GetColumns()[off].Name.O
					ev.ExternalWrite.UpsertUpdateValue = x.Values.Update
					ev.ExternalWrite.UpsertDeleteValue = x.Values.Delete
				}
			}
			rows = chunk.NewChunkWithCapacity(info.GetFieldSlice(), capacity)
		}
		if ch.post != nil && ch.post.identity != nil {
			identities = append(identities, *ch.post.identity)
		} else if ch.pre != nil && ch.pre.identity != nil {
			row := *ch.pre.identity
			row.Deleted = true
			identities = append(identities, row)
		}
		switch {
		case move:
			appendRow(moves[key])
			appendRow(ch.post)
			ev.RowTypes = append(ev.RowTypes, common.RowTypeUpdate, common.RowTypeUpdate)
		case ch.op == OpInsert:
			appendRow(ch.post)
			ev.RowTypes = append(ev.RowTypes, common.RowTypeInsert)
		case ch.op == OpDelete:
			appendRow(ch.pre)
			ev.RowTypes = append(ev.RowTypes, common.RowTypeDelete)
		case ch.op == OpUpdate:
			appendRow(ch.pre)
			appendRow(ch.post)
			ev.RowTypes = append(ev.RowTypes, common.RowTypeUpdate, common.RowTypeUpdate)
		}
		ev.Length++
		if (splitRows > 0 && int(ev.Length) >= splitRows) || (splitBytes > 0 && ev.ApproximateSize >= splitBytes) {
			flush()
		}
	}
	flush()
	return events
}

// DriftError is a schema drift between the rows of one source table and its
// target table.
type DriftError struct {
	// Source is the source table of the rows, as they name it.
	Source string
	err    error
}

func (e *DriftError) Error() string { return e.err.Error() }

// Unwrap returns the ErrExternalSourceSchemaDrift error.
func (e *DriftError) Unwrap() error { return e.err }

// Cause is Unwrap for github.com/pingcap/errors.
func (e *DriftError) Cause() error { return e.err }

// DriftSource returns the source table whose rows drifted from its target,
// when err is a DriftError.
func DriftSource(err error) (string, bool) {
	var d *DriftError
	if !errors.As(err, &d) {
		return "", false
	}
	return d.Source, true
}
