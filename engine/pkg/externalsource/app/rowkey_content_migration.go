// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// initializeContentKeys binds directly to the business table. The only upgrade
// work supported here is finishing an already sealed legacy rename plan. Its
// rows contain every original and destination key, so no identity lookup or
// object generation is needed. Ordinary restarts perform no key rewrites.
func (s *targetRowKeyIdentities) initializeContentKeys(ctx context.Context, _ *externalsource.Router, _ externalsource.TableSource) error {
	exists, err := targetExists(ctx, s.o.target(), s.db, &externalsource.ResolvedRule{TargetSchema: s.o.CheckpointSchema, TargetTable: "external_source_row_key_recovery"})
	if err != nil || !exists {
		return err
	}
	options := *s.o
	store := &rowKeyRecoveryStore{db: s.db, o: &options, table: s.t.Quote(options.CheckpointSchema, "external_source_row_key_recovery"), rows: s.t.Quote(options.CheckpointSchema, "external_source_row_key_recovery_rows")}
	state, found, err := store.load(ctx)
	if err != nil {
		return err
	}
	if found && state.Phase != "done" && !s.o.rowKeyRecovery {
		return store.fail("unfinished recovery must resume before normal capture")
	}
	options.ApplierName = "content-key-" + s.object
	state, found, err = store.load(ctx)
	if err != nil || !found {
		return err
	}
	if state.Signature != s.signature {
		return store.fail("content key migration schema changed; retain its original plan")
	}
	if state.Phase == "content-plan" {
		// The old plan was still reading the retired identity index. Guessing the
		// missing tokens would corrupt explicit View keys and duplicate choices.
		return externalsource.RecoveryRequired(store.fail("unsealed legacy key migration cannot be resumed from business keys alone; complete the original migration before upgrading"))
	}
	s.SetMigratedReplay()
	if state.Phase == "done" && state.Cursor == "clean" {
		return nil
	}
	store.id, store.holder = state.ID, state.Holder
	holder, err := recoveryNonce()
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return s.wrap(err, "claim sealed key migration of")
	}
	defer tx.Rollback()
	state, found, err = store.loadTx(ctx, tx, true)
	if err != nil {
		return err
	}
	if !found {
		return store.fail("sealed content migration disappeared")
	}
	state.Holder = holder
	if err := store.putState(ctx, tx, state, false); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return s.wrap(err, "claim sealed key migration of")
	}
	store.holder = holder
	for {
		state, found, err := store.load(ctx)
		if err != nil {
			return err
		}
		if !found {
			return store.fail("sealed content migration disappeared")
		}
		switch state.Phase {
		case "content-hide", "content-write":
			entries, err := store.readRows(ctx, "content", s.object, state.Cursor, rowKeyIdentityBatch)
			if err != nil {
				return err
			}
			if err := store.withState(ctx, func(tx *sql.Tx, current *rowKeyRecoveryState) error {
				if current.Phase != state.Phase || current.Cursor != state.Cursor {
					return store.fail("key rename cursor changed")
				}
				if len(entries) == 0 {
					if current.Completed != current.Planned {
						return store.fail("key rename count differs from sealed plan")
					}
					if current.Phase == "content-hide" {
						current.Phase, current.Cursor, current.Completed = "content-write", "", 0
					} else {
						current.Phase, current.Cursor = "content-publish", ""
					}
					return nil
				}
				if err := s.renameContentBatch(ctx, tx, entries, current.Phase == "content-hide"); err != nil {
					return err
				}
				current.Cursor = entries[len(entries)-1].ID
				current.Completed += uint64(len(entries))
				return nil
			}); err != nil {
				return err
			}
		case "content-publish":
			if err := store.withState(ctx, func(tx *sql.Tx, current *rowKeyRecoveryState) error {
				if current.Phase != state.Phase || current.Completed != current.Planned {
					return store.fail("key publication is incomplete")
				}
				if err := s.convertContentLedger(ctx, tx); err != nil {
					return err
				}
				current.Phase = "done"
				return nil
			}); err != nil {
				return err
			}
		case "done":
			return store.withState(ctx, func(tx *sql.Tx, current *rowKeyRecoveryState) error {
				current.Cursor = "clean"
				return store.clearRows(ctx, tx, "content")
			})
		default:
			return store.fail("unknown content key migration phase")
		}
	}
}

func contentTemporaryKey(object, key string) string {
	sum := sha256.Sum256([]byte(object + "\x00" + key))
	return "~m" + hex.EncodeToString(sum[:30])
}

func (s *targetRowKeyIdentities) renameContentBatch(ctx context.Context, tx *sql.Tx, entries []rowKeyRecoveryEntry, hide bool) error {
	col := s.quoteTarget(s.key)
	var cases, marks []string
	var args, keys []any
	for _, entry := range entries {
		row := entry.Record.Identity
		if row.Key != entry.ID || row.Token != externalsource.MigratedContentRowKey(row.Hash, entry.Record.ContentToken, row.Key) {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("content key migration plan is inconsistent")
		}
		before, after := contentTemporaryKey(s.object, row.Key), row.Token
		if hide {
			before, after = row.Key, before
		}
		cases, marks = append(cases, "WHEN ? THEN ?"), append(marks, "?")
		args, keys = append(args, before, after), append(keys, before)
	}
	assignments := []string{col + " = CASE " + col + " " + strings.Join(cases, " ") + " ELSE " + col + " END"}
	// Explicitly retain timestamps and other target-owned values during the
	// one-time key rewrite, including MySQL ON UPDATE timestamp columns.
	for _, column := range s.target.Info.GetColumns() {
		if column.IsGenerated() || strings.EqualFold(column.Name.O, s.key) {
			continue
		}
		name := s.quoteTarget(column.Name.O)
		assignments = append(assignments, name+" = "+name)
	}
	query := "UPDATE " + s.targetName() + " SET " + strings.Join(assignments, ", ") + " WHERE " + col + " IN (" + strings.Join(marks, ", ") + ")"
	result, err := tx.ExecContext(ctx, s.t.Rebind(query), append(args, keys...)...)
	if err != nil {
		return s.wrap(err, "rename content keys of")
	}
	n, err := result.RowsAffected()
	if err != nil {
		return s.wrap(err, "count content key renames of")
	}
	if n != int64(len(entries)) {
		return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(s.targetName() + ": content key migration found missing or concurrently changed rows"))
	}
	return nil
}

func (s *targetRowKeyIdentities) convertContentLedger(ctx context.Context, tx *sql.Tx) error {
	table := s.t.Quote(s.o.CheckpointSchema, "external_source_row_key_deletes")
	rows, err := tx.QueryContext(ctx, s.t.Rebind("SELECT txn_id, deletes FROM "+table+" WHERE applier_name = ?"), s.o.ApplierName)
	if err != nil {
		return s.wrap(err, "read migration replay choices of")
	}
	type replacement struct{ id, payload string }
	var changes []replacement
	for rows.Next() {
		var id, payload string
		if err := rows.Scan(&id, &payload); err != nil {
			rows.Close()
			return s.wrap(err, "scan migration replay choices of")
		}
		var entries []string
		if err := json.Unmarshal([]byte(payload), &entries); err != nil {
			rows.Close()
			return s.wrap(err, "decode migration replay choices of")
		}
		changed := false
		for i, entry := range entries {
			fields := strings.Split(entry, "\x00")
			if len(fields) != 2 && len(fields) != 5 && !(len(fields) == 6 && fields[5] == "C1") {
				rows.Close()
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("unrecognized row key replay format; migration retains the original ledger")
			}
			if fields[0] != s.target.Info.TableName.Schema+"."+s.target.Info.TableName.Table || len(fields) != 2 || fields[1] == "" {
				continue
			}
			hash, _, ok := strings.Cut(fields[1], "#")
			if !ok || len(hash) != 32 {
				rows.Close()
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("legacy replay key has no content hash")
			}
			entries[i], changed = fields[0]+"\x00"+externalsource.MigratedContentRowKey(hash, fields[1], fields[1]), true
		}
		if changed {
			data, err := json.Marshal(entries)
			if err != nil {
				rows.Close()
				return s.wrap(err, "encode migrated replay choices of")
			}
			changes = append(changes, replacement{id, string(data)})
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return s.wrap(err, "read migration replay choices of")
	}
	for _, change := range changes {
		if _, err := tx.ExecContext(ctx, s.t.Rebind("UPDATE "+table+" SET deletes = ? WHERE applier_name = ? AND txn_id = ?"), change.payload, s.o.ApplierName, change.id); err != nil {
			return s.wrap(err, "migrate replay choices of")
		}
	}
	return nil
}
