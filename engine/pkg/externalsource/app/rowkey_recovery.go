// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package app

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"go.uber.org/zap"
)

func stableRowKeyRecoveryRequested(o *Options, mapping *externalsource.MappingConfig, ext Extension, recovery *schemaRecovery) (bool, error) {
	if recovery == nil || !recovery.pending || checkRowKeyIdentityReset(mapping.Tables) == nil {
		return false, nil
	}
	fail := func(reason string) (bool, error) {
		return false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("stable row identity recovery: " + reason + "; targets and checkpoint are retained")
	}
	if o.Source != SourceLogMiner {
		return fail("only private Oracle LogMiner has a certified recovery snapshot adapter")
	}
	if _, ok := ext.(mappedTables); !ok {
		return fail("View baseline and historical evaluation recovery are not certified")
	}
	if o.Oracle.Flashback == string(oraclelogminer.FlashbackOff) || o.SnapshotMode == SnapshotDatafile || o.handoff != nil || o.handoffPrepare != nil {
		return fail("current-read, datafile and handoff recovery are not certified")
	}
	if o.LogMinerTxnStateDir == "" {
		return fail("durable in-flight transaction capture requires --logminer-txn-state-dir")
	}
	for _, table := range mapping.Tables {
		if table.ExchangeType == nil || !externalsource.IsRowKey(table.Key) {
			return fail("all mapped objects must use stable row identities")
		}
	}
	return true, nil
}

type rowKeyRecovery struct {
	store      *rowKeyRecoveryStore
	objects    []*targetRowKeyIdentities
	byTarget   map[string]*targetRowKeyIdentities
	source     func(context.Context, oraclelogminer.Config, externalsource.Checkpoint, externalsource.TxnSink) error
	completed  chan struct{}
	builder    *externalsource.Builder
	formal     externalsource.TransactionalCheckpointStore
	ledgerName string
	recovery   *schemaRecovery
}

func recoveryNonce() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "allocate row identity recovery owner")
	}
	return hex.EncodeToString(bytes[:]), nil
}

func beginRowKeyRecovery(ctx context.Context, o *Options, db *sql.DB, mapping *externalsource.MappingConfig,
	builder *externalsource.Builder, formal externalsource.TargetCheckpointStore, recovery *schemaRecovery,
) (*rowKeyRecovery, error) {
	transactional, ok := formal.(externalsource.TransactionalCheckpointStore)
	if !ok {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("row identity recovery requires transactional checkpoints")
	}
	objects := orderedRowKeyIdentities(o)
	if len(objects) != len(mapping.Tables) {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("row identity recovery needs a distinct existing row-key target for every mapping")
	}
	store, err := newRowKeyRecoveryStore(ctx, db, o)
	if err != nil {
		return nil, err
	}
	worker, err := recoveryNonce()
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(mapping)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "sign row identity recovery mapping")
	}
	signature := sha256.New()
	signature.Write(encoded)
	signature.Write([]byte("\x00" + o.SourceID))
	for _, object := range objects {
		signature.Write([]byte("\x00" + object.object + "\x00" + object.signature))
	}
	fingerprint := hex.EncodeToString(signature.Sum(nil))
	if _, err := newTargetRowKeyLedger(db, o.target(), o.CheckpointSchema, o.ApplierName, false).Load(ctx); err != nil {
		return nil, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "begin row identity recovery")
	}
	defer tx.Rollback()
	state, found, err := store.loadTx(ctx, tx, true)
	if err != nil {
		return nil, err
	}
	previous := state
	if found && state.Phase != "done" && time.Now().Unix()-state.UpdatedUnix < 60 {
		return nil, errors.ErrExternalSourceCapture.GenWithStackByArgs("row identity recovery is held by another worker; waiting for its lease")
	}
	if found && state.Phase != "done" && state.Signature != fingerprint {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("row identity recovery mapping or schema changed; retain its original plan and targets")
	}
	if !found || state.Phase == "done" {
		old, exists, err := transactional.LoadTx(ctx, tx)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery has no original checkpoint")
		}
		id, err := recoveryNonce()
		if err != nil {
			return nil, err
		}
		state = rowKeyRecoveryState{ID: id, Holder: worker, Signature: fingerprint, Phase: "old", Old: old}
		// Only a complete SCN window denotes an exact database image. Pending
		// replay choices mean business writes may already be ahead of it.
		state.SnapshotStart, state.SamePoint = oraclelogminer.RecoverySnapshotAtCheckpoint(old)
		if state.SamePoint {
			ledger := o.target().quote(o.CheckpointSchema, "external_source_row_key_deletes")
			var one int
			query := o.target().firstRow("(SELECT 1 AS present FROM " + ledger + " WHERE applier_name = ?) pending_keys")
			// The normal builder's ledger is created before this transaction.
			err := tx.QueryRowContext(ctx, o.target().rebind(query), o.ApplierName).Scan(&one)
			if err != nil && err != sql.ErrNoRows {
				return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "check pending row identity replays")
			}
			if err == nil {
				state.SamePoint = false
				state.SnapshotStart = externalsource.Checkpoint{}
			}
		}
	}
	state.Holder, state.UpdatedUnix = worker, time.Now().Unix()
	if state.Revision == ^uint64(0) {
		return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery state revision exhausted")
	}
	state.Revision++
	payload, err := encodeRowKeyRecovery(state)
	if err != nil {
		return nil, err
	}
	if found {
		t := o.TargetSQL()
		query := "UPDATE " + store.table + " SET " + t.QuoteName("job_id") + " = ?, " +
			t.QuoteName("holder") + " = ?, " + t.QuoteName("phase") + " = ?, " +
			t.QuoteName("payload") + " = ? WHERE " + t.QuoteName("applier_name") + " = ? AND " +
			t.QuoteName("job_id") + " = ? AND " + t.QuoteName("holder") + " = ?"
		result, err := tx.ExecContext(ctx, t.Rebind(query), state.ID, state.Holder, state.Phase, payload, o.ApplierName, previous.ID, previous.Holder)
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "claim row identity recovery")
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery owner changed while claiming it")
		}
	} else if err := store.putState(ctx, tx, state, true); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "commit row identity recovery fence")
	}
	store.id, store.holder = state.ID, worker
	r := &rowKeyRecovery{store: store, objects: objects, byTarget: make(map[string]*targetRowKeyIdentities), builder: builder, formal: transactional, recovery: recovery, source: oraclelogminer.Run, completed: make(chan struct{})}
	ledgerID := sha256.Sum256([]byte(o.ApplierName + "\x00" + state.ID))
	r.ledgerName = "rowkey-recovery-" + hex.EncodeToString(ledgerID[:])
	for _, object := range objects {
		object.SetRecoveryGuard(store.guardWrites)
		r.byTarget[rowKeyIdentityName(object.rule.TargetSchema, object.rule.TargetTable)] = object
	}
	ledger := newTargetRowKeyLedger(db, o.target(), o.CheckpointSchema, r.ledgerName, false)
	ledger.recovery = store
	builder.SetRowKeyLedger(ledger)
	log.Info("external source row identity recovery claimed",
		zap.String("applier", o.ApplierName), zap.String("recoveryID", state.ID),
		zap.String("phase", state.Phase), zap.Bool("sameCheckpointImage", state.SamePoint))
	return r, nil
}

func recoveryRowID(n uint64) string { return fmt.Sprintf("%020d", n) }

func (r *rowKeyRecovery) phase(ctx context.Context, phase string) error {
	return r.store.withState(ctx, func(_ *sql.Tx, state *rowKeyRecoveryState) error {
		state.Phase = phase
		return nil
	})
}

// stageTargets copies only business values and identities. Platform values
// remain in the original business rows and are never copied to a different ID.
func (r *rowKeyRecovery) stageTargets(ctx context.Context) error {
	if err := r.store.withState(ctx, func(tx *sql.Tx, state *rowKeyRecoveryState) error {
		state.OldRows = 0
		return r.store.clearRows(ctx, tx, "old")
	}); err != nil {
		return err
	}
	for _, object := range r.objects {
		cursor := ""
		var live uint64
		for {
			records, next, err := r.targetBatch(ctx, object, cursor)
			if err != nil {
				return err
			}
			if len(records) == 0 {
				break
			}
			if err := r.store.withState(ctx, func(tx *sql.Tx, state *rowKeyRecoveryState) error {
				for _, record := range records {
					if err := r.store.putRow(ctx, tx, "old", object.object, record.Identity.Key, record); err != nil {
						return err
					}
					state.OldRows++
				}
				return nil
			}); err != nil {
				return err
			}
			for _, record := range records {
				if !record.Identity.Deleted {
					live++
				}
			}
			cursor = next
		}
		var indexed uint64
		query := "SELECT COUNT(*) FROM " + object.targetName() + " t"
		var args []any
		if object.rule.ExchangeType.DeletesSoftly() {
			query += " WHERE (" + object.marker() + " IS NULL OR " + object.marker() + " <> ?)"
			args = append(args, object.rule.ExchangeType.Values.Delete)
		}
		if err := object.db.QueryRowContext(ctx, object.t.Rebind(query), args...).Scan(&indexed); err != nil {
			return object.wrap(err, "check complete")
		}
		if live != indexed {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(object.targetName() + ": target rows or identity metadata are missing; restore them before identity-preserving recovery")
		}
	}
	return r.phase(ctx, "snapshot")
}

func (r *rowKeyRecovery) targetBatch(ctx context.Context, object *targetRowKeyIdentities, cursor string) ([]rowKeyRecoveryRecord, string, error) {
	columns := object.target.Info.GetColumns()
	var selected []int
	var expressions []string
	for i, col := range columns {
		if col.IsGenerated() || object.rule.TargetManaged(col.Name.O) {
			continue
		}
		selected = append(selected, i)
		expression := object.targetCol(col.Name.O)
		if object.t.MySQL() && col.GetType() == mysql.TypeFloat {
			expression = "CAST(" + expression + " AS DOUBLE)"
		}
		expressions = append(expressions, expression)
	}
	expressions = append(expressions, object.targetCol(object.key), "NULL", "0")
	marker := "0"
	var args []any
	if object.rule.ExchangeType.DeletesSoftly() {
		marker = "CASE WHEN " + object.marker() + " = ? THEN 1 ELSE 0 END"
		args = append(args, object.rule.ExchangeType.Values.Delete)
	}
	expressions = append(expressions, marker)
	query := "SELECT " + strings.Join(expressions, ", ") + " FROM " + object.targetName() + " t"
	if cursor != "" {
		query += " WHERE " + object.targetCol(object.key) + " > ?"
		args = append(args, cursor)
	}
	query += " ORDER BY " + object.targetCol(object.key)
	rows, err := object.db.QueryContext(ctx, object.t.Rebind(object.t.FirstRows(query, rowKeyIdentityBatch)), args...)
	if err != nil {
		return nil, "", object.wrap(err, "stage")
	}
	defer rows.Close()
	var records []rowKeyRecoveryRecord
	for rows.Next() {
		values := make([]any, len(selected)+4)
		ptrs := make([]any, len(values))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, "", object.wrap(err, "scan recovery")
		}
		var business []externalsource.Column
		var key string
		for i, index := range selected {
			column, err := rowKeyTargetColumn(columns[index], values[i], object.t.MySQL())
			if err != nil {
				return nil, "", err
			}
			if strings.EqualFold(column.Name, object.key) {
				key = column.Value
			} else {
				business = append(business, column)
			}
		}
		base := len(selected)
		text := func(v any) string {
			if bytes, ok := v.([]byte); ok {
				return string(bytes)
			}
			return fmt.Sprint(v)
		}
		identity := externalsource.RowKeyIdentity{Key: key, Token: text(values[base]), Hash: text(values[base+1]), Deleted: text(values[base+2]) == "1"}
		image, err := r.builder.RecoveryImage(ctx, object.rule.Source, business, true)
		if err != nil {
			return nil, "", err
		}
		if object.ContentKeys() {
			identity.Token, identity.Deleted = key, text(values[base+3]) == "1"
			identity.Hash, _, _ = strings.Cut(key, "#")
		}
		records = append(records, rowKeyRecoveryRecord{Source: object.rule.Source, Identity: identity, Image: image, Eligible: !identity.Deleted && identity.Hash == image.Hash})
		cursor = key
	}
	return records, cursor, rows.Err()
}

func planRecoveryRow(state rowKeyRecoveryState, object string, entry rowKeyRecoveryEntry, previous *rowKeyRecoveryEntry) (rowKeyRecoveryRecord, bool) {
	record := entry.Record
	if state.SamePoint && previous != nil && previous.Record.Eligible && !previous.Record.Identity.Deleted &&
		previous.Record.Image.Hash == record.Image.Hash && slices.Equal(previous.Record.Image.Columns, record.Image.Columns) {
		record.Identity, record.Op = previous.Record.Identity, 0
		return record, true
	}
	sum := sha256.Sum256([]byte(state.ID + "\x00" + object + "\x00" + entry.ID))
	key := record.Image.Hash + "#r" + hex.EncodeToString(sum[:12])
	record.Identity = externalsource.RowKeyIdentity{Key: key, Token: key, Hash: record.Image.Hash}
	record.Op = externalsource.OpInsert
	return record, false
}

func (r *rowKeyRecovery) plan(ctx context.Context) error {
	// No business writes are admitted until the complete plan is frozen. An
	// interrupted planning pass may discard only its own temporary choices.
	if err := r.store.withState(ctx, func(tx *sql.Tx, state *rowKeyRecoveryState) error {
		for _, kind := range []string{"plan", "want"} {
			if err := r.store.clearRows(ctx, tx, kind); err != nil {
				return err
			}
		}
		query := "UPDATE " + r.store.rows + " SET " + r.store.o.TargetSQL().QuoteName("is_done") + " = 0 WHERE " + r.store.o.TargetSQL().QuoteName("job_id") + " = ? AND " + r.store.o.TargetSQL().QuoteName("row_kind") + " = 'old'"
		if _, err := tx.ExecContext(ctx, r.store.o.target().rebind(query), state.ID); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "reset unfinished row identity plan")
		}
		state.Planned, state.Completed = 0, 0
		return nil
	}); err != nil {
		return err
	}
	state, _, err := r.store.load(ctx)
	if err != nil {
		return err
	}
	var sourceRows, oldRows uint64
	for _, object := range r.objects {
		cursor := ""
		for {
			entries, err := r.store.readRows(ctx, "new", object.object, cursor, rowKeyIdentityBatch)
			if err != nil {
				return err
			}
			if len(entries) == 0 {
				break
			}
			for _, entry := range entries {
				sourceRows++
				record := entry.Record
				if record.Source != object.rule.Source {
					return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery snapshot object changed")
				}
				old, matched := rowKeyRecoveryEntry{}, false
				if state.SamePoint {
					old, matched, err = r.store.match(ctx, object.object, record.Image)
					if err != nil {
						return err
					}
				}
				var previous *rowKeyRecoveryEntry
				if matched {
					previous = &old
				}
				record, matched = planRecoveryRow(state, object.object, entry, previous)
				if err := r.store.withState(ctx, func(tx *sql.Tx, state *rowKeyRecoveryState) error {
					if matched {
						if err := r.store.markRow(ctx, tx, "old", object.object, old.ID); err != nil {
							return err
						}
					}
					state.Planned++
					if err := r.store.putRow(ctx, tx, "plan", object.object, recoveryRowID(state.Planned), record); err != nil {
						return err
					}
					return r.store.putRow(ctx, tx, "want", object.object, record.Identity.Key, record)
				}); err != nil {
					return err
				}
				cursor = entry.ID
			}
		}
		cursor = ""
		for {
			entries, err := r.store.readRows(ctx, "old", object.object, cursor, rowKeyIdentityBatch)
			if err != nil {
				return err
			}
			if len(entries) == 0 {
				break
			}
			for _, entry := range entries {
				oldRows++
				cursor = entry.ID
				if entry.Record.Source != object.rule.Source {
					return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery original object changed")
				}
				if entry.Record.Identity.Deleted {
					continue
				}
				if _, wanted, err := r.store.row(ctx, "want", object.object, entry.ID); err != nil {
					return err
				} else if wanted {
					continue
				}
				record := entry.Record
				record.Op, record.Identity.Deleted = externalsource.OpDelete, true
				record.Identity.Hash = record.Image.Hash
				if err := r.store.withState(ctx, func(tx *sql.Tx, state *rowKeyRecoveryState) error {
					state.Planned++
					return r.store.putRow(ctx, tx, "plan", object.object, recoveryRowID(state.Planned), record)
				}); err != nil {
					return err
				}
			}
		}
	}
	if sourceRows != state.NewRows || oldRows != state.OldRows {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery staging is incomplete; no business plan is admitted")
	}
	return r.phase(ctx, "apply")
}

func (r *rowKeyRecovery) completePlan(ctx context.Context, tx *sql.Tx, object, id string) error {
	state, found, err := r.store.loadTx(ctx, tx, true)
	if err != nil {
		return err
	}
	if !found || state.Phase != "apply" {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery plan is not being applied")
	}
	query := "SELECT " + r.store.names("is_done") + " FROM " + r.store.rows
	target, isSQL := r.store.o.target().(sqlTarget)
	sqlServer := isSQL && target.kind == targetTSQL
	if sqlServer {
		query += " WITH (UPDLOCK,HOLDLOCK)"
	}
	query += " WHERE " + r.store.names("job_id") + " = ? AND " + r.store.names("row_kind") + " = ? AND " +
		r.store.names("object_id") + " = ? AND " + r.store.names("row_id") + " = ?"
	if !sqlServer {
		query += " FOR UPDATE"
	}
	var done int
	if err := tx.QueryRowContext(ctx, r.store.o.TargetSQL().Rebind(query), state.ID, "plan", rowKeyRecoveryIndex(object), id).Scan(&done); err != nil {
		return r.store.wrap(err, "read applied plan progress")
	}
	// A lost COMMIT reply can replay this same business event after the plan
	// already committed. The job lock serializes progress; do not count twice.
	if done == 1 {
		return nil
	}
	if done != 0 {
		return r.store.fail("invalid applied plan progress")
	}
	if err := r.store.markRow(ctx, tx, "plan", object, id); err != nil {
		return err
	}
	state.Completed++
	return r.store.putState(ctx, tx, state, false)
}

func (r *rowKeyRecovery) applyPlan(ctx context.Context, sink externalsource.DMLSink) error {
	seq := uint64(1)
	// Retire first, also respecting unique constraints in physical-delete mode.
	for _, deleting := range []bool{true, false} {
		for _, object := range r.objects {
			cursor := ""
			for {
				entries, err := r.store.readRows(ctx, "plan", object.object, cursor, rowKeyIdentityBatch)
				if err != nil {
					return err
				}
				if len(entries) == 0 {
					break
				}
				for _, entry := range entries {
					cursor = entry.ID
					if entry.Done || (entry.Record.Op == externalsource.OpDelete) != deleting {
						continue
					}
					if entry.Record.Op == 0 {
						if err := r.store.withState(ctx, func(tx *sql.Tx, state *rowKeyRecoveryState) error {
							if err := r.store.markRow(ctx, tx, "plan", object.object, entry.ID); err != nil {
								return err
							}
							state.Completed++
							return nil
						}); err != nil {
							return err
						}
						continue
					}
					change := externalsource.RowKeyRecoveryChange{Source: entry.Record.Source, Identity: entry.Record.Identity, Image: entry.Record.Image, Op: entry.Record.Op}
					event, err := r.builder.RecoveryEvent(ctx, change, seq)
					seq++
					if err != nil {
						return err
					}
					applyIdentity := event.ExternalWrite.ApplyRowKeyState
					event.ExternalWrite.ApplyRowKeyState = func(ctx context.Context, tx *sql.Tx) error {
						if applyIdentity != nil {
							if err := applyIdentity(ctx, tx); err != nil {
								return err
							}
						}
						return r.completePlan(ctx, tx, object.object, entry.ID)
					}
					if err := flushRecoveryEvent(ctx, sink, event); err != nil {
						return err
					}
				}
			}
		}
	}
	return r.store.withState(ctx, func(_ *sql.Tx, state *rowKeyRecoveryState) error {
		if state.Completed != state.Planned {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery has unfinished plan batches")
		}
		state.Phase = "verify"
		return nil
	})
}

func flushRecoveryEvent(ctx context.Context, sink externalsource.DMLSink, event *commonEvent.DMLEvent) error {
	done := make(chan struct{})
	event.AddPostFlushFunc(sync.OnceFunc(func() { close(done) }))
	sink.AddDMLEvent(event)
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (r *rowKeyRecovery) verify(ctx context.Context) error {
	state, _, err := r.store.load(ctx)
	if err != nil {
		return err
	}
	var count uint64
	for _, object := range r.objects {
		cursor := ""
		for {
			actual, next, err := r.targetBatch(ctx, object, cursor)
			if err != nil {
				return err
			}
			if len(actual) == 0 {
				break
			}
			for _, record := range actual {
				if record.Identity.Deleted {
					continue
				}
				want, found, err := r.store.row(ctx, "want", object.object, record.Identity.Key)
				if err != nil {
					return err
				}
				left, err := encodeRowKeyRecovery(record.Image.Columns)
				if err != nil {
					return err
				}
				right, err := encodeRowKeyRecovery(want.Image.Columns)
				if err != nil {
					return err
				}
				if !found || left != right || record.Identity != want.Identity {
					return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(object.targetName() + ": reconciled target does not match the complete snapshot plan")
				}
				count++
			}
			cursor = next
		}
	}
	if count != state.NewRows {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("row identity recovery snapshot multiplicity is incomplete")
	}
	return nil
}

func waitRecoveryFlush(ctx context.Context, applier *externalsource.Applier) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for applier.Flushed() < applier.AppliedSeq() {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
		}
	}
	return nil
}
