// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package externalsource

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/types"
)

func (b *Builder) observeIdentitySnapshot(ctx context.Context, txn *Txn) error {
	if txn.CommitSeq <= b.identitySnapshotSeq {
		return nil
	}
	for _, change := range txn.Rows {
		if change.Op != OpInsert || keyed(change.After) {
			continue
		}
		rule, ok, err := b.router.Resolve(change.SourceTable)
		if err != nil {
			return err
		}
		if !ok || rule.ExchangeType == nil {
			continue
		}
		target, err := b.tables.Get(ctx, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return err
		}
		if target.Identities == nil {
			continue
		}
		image, err := b.image(target, rule, change.After, nil)
		if err != nil {
			return err
		}
		if change.RowKeyGroup {
			delete(b.rowKeys, targetName(target))
		}
		if err := b.setRowKey(target, image); err != nil {
			return err
		}
	}
	b.identitySnapshotSeq = txn.CommitSeq
	return nil
}

func identityKeyForName(group, key string) string {
	name, _, _ := strings.Cut(group, "\x00")
	return name + "\x00key\x00" + key
}

func identityKey(target *TargetTable, kind, value string) string {
	return targetName(target) + "\x00" + kind + "\x00" + value
}

func (rk *rowKeyTxn) rememberIdentity(target *TargetTable, row RowKeyIdentity) {
	if rk.known == nil {
		rk.known = map[string]RowKeyIdentity{}
	}
	rk.known[identityKey(target, "key", row.Key)] = row
}

func (b *Builder) prepareIdentityInputs(ctx context.Context, rk *rowKeyTxn, target *TargetTable, txn *Txn) error {
	name := targetName(target)
	if rk.identityInputsRead[name] {
		return nil
	}
	if rk.identityInputsRead == nil {
		rk.identityInputsRead = map[string]bool{}
		rk.inputIdentities = map[string]RowKeyIdentity{}
	}
	rk.identityInputsRead[name] = true
	if !rk.checked {
		rk.checked = true
		if err := b.replayOf(ctx, rk); err != nil {
			return err
		}
	}
	if rk.replaying {
		return nil
	}
	if contentRowKeys(target) {
		if err := b.prefetchContentTokens(ctx, rk, target, txn); err != nil {
			return err
		}
	}
	// A refresh may exchange tokens; capture their owners before changing any.
	for _, change := range txn.Rows {
		if change.Op != OpUpdate && change.Op != OpDelete || !keyed(change.Before) {
			continue
		}
		rule, ok, err := b.router.Resolve(change.SourceTable)
		if err != nil {
			return err
		}
		if !ok || !strings.EqualFold(rule.TargetSchema, target.Info.TableName.Schema) || !strings.EqualFold(rule.TargetTable, target.Info.TableName.Table) {
			continue
		}
		for _, col := range change.Before {
			if !strings.EqualFold(col.Name, RowKeyColumn) || col.Null {
				continue
			}
			key := identityKey(target, "token", col.Value)
			if _, ok := rk.inputIdentities[key]; ok {
				continue
			}
			row, found, err := b.findIdentity(ctx, rk, target, col.Value)
			if err != nil {
				return err
			}
			if found {
				rk.inputIdentities[key] = row
			}
		}
	}
	return nil
}

func (b *Builder) findIdentity(ctx context.Context, rk *rowKeyTxn, target *TargetTable, token string) (RowKeyIdentity, bool, error) {
	key := identityKey(target, "token", token)
	if row, ok := rk.identities[key]; ok {
		return row, !row.Deleted, nil
	}
	b.pending.mu.Lock()
	pending, ok := b.pending.identities[key]
	b.pending.mu.Unlock()
	if ok {
		return pending.row, !pending.row.Deleted, nil
	}
	if row, read := rk.known[key]; read {
		return row, row.Key != "" && !row.Deleted, nil
	}
	row, found, err := target.Identities.Lookup(ctx, token)
	if found {
		rk.rememberIdentity(target, row)
	}
	return row, found, err
}

func (b *Builder) noteIdentity(rk *rowKeyTxn, target *TargetTable, row RowKeyIdentity) {
	if rk.identities == nil {
		rk.identities = map[string]RowKeyIdentity{}
	}
	rk.identities[identityKey(target, "token", row.Token)] = row
	rk.identities[identityKey(target, "key", row.Key)] = row
	rk.rememberIdentity(target, row)
}

func (b *Builder) releaseIdentity(rk *rowKeyTxn, target *TargetTable, row RowKeyIdentity) {
	group := rowKeyGroup(target, row.Hash)
	if keys, ok := rk.live[group]; ok {
		rk.live[group] = slices.DeleteFunc(slices.Clone(keys), func(key string) bool { return key == row.Key })
	}
	rk.writes = append(rk.writes, pendingWrite{group: group, key: row.Key})
	row.Deleted = true
	tokenKey := identityKey(target, "token", row.Token)
	if current, ok := rk.identities[tokenKey]; ok && current.Key != row.Key {
		rk.identities[identityKey(target, "key", row.Key)] = row
		rk.rememberIdentity(target, row)
	} else {
		b.noteIdentity(rk, target, row)
	}
}

func (b *Builder) claimIdentity(rk *rowKeyTxn, target *TargetTable, row RowKeyIdentity) {
	b.noteIdentity(rk, target, row)
	b.noteInsert(rk, target, row.Hash, row.Key)
}

func (b *Builder) selectIdentity(ctx context.Context, rk *rowKeyTxn, target *TargetTable, token, hash string) (RowKeyIdentity, bool, bool, error) {
	if !rk.checked {
		rk.checked = true
		if err := b.replayOf(ctx, rk); err != nil {
			return RowKeyIdentity{}, false, false, err
		}
	}
	if rk.replaying {
		if len(rk.replay) == 0 {
			return RowKeyIdentity{}, false, false, RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(targetName(target) + ": row identity replay exceeds its recorded selections"))
		}
		entry := rk.replay[0]
		fields := strings.Split(entry, "\x00")
		if !identityReplayFormat(fields, contentRowKeys(target)) || fields[0] != targetName(target) || !identityReplayToken(fields, token, rk.contentReplay) || hash != "" && fields[3] != hash ||
			(fields[4] != "0" && fields[4] != "1") {
			return RowKeyIdentity{}, false, false, RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(targetName(target) + ": incompatible row identity replay; drain pending transactions with the previous engine before migration"))
		}
		rk.replay = rk.replay[1:]
		rk.deletes = append(rk.deletes, entry)
		row := RowKeyIdentity{Key: fields[1], Token: fields[2], Hash: fields[3]}
		return row, row.Key != "", fields[4] == "1", nil
	}
	var row RowKeyIdentity
	var found, unique bool
	if token != "" {
		key := identityKey(target, "token", token)
		if input, ok := rk.inputIdentities[key]; ok {
			row, found = input, true
			delete(rk.inputIdentities, key)
		} else {
			var err error
			row, found, err = b.findIdentity(ctx, rk, target, token)
			if err != nil {
				return row, false, false, err
			}
		}
		unique = found
	} else {
		keys, err := b.liveKeys(ctx, rk, target, hash, nil)
		if err != nil {
			return row, false, false, err
		}
		if len(keys) != 0 {
			row, found = rk.known[identityKey(target, "key", keys[0])]
			if !found {
				return row, false, false, RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(targetName(target) + ": row identity lookup returned a key without its current content"))
			}
			unique = len(keys) == 1
		}
	}
	if !found {
		return row, false, false, RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(targetName(target) + ": row identity missing; compare and repair the target before resuming"))
	}
	proof := "0"
	if unique {
		proof = "1"
	}
	rk.deletes = append(rk.deletes, identityReplayEntry(target, row, proof))
	return row, found, unique, nil
}

func (b *Builder) insertIdentity(ctx context.Context, rk *rowKeyTxn, tc *tableChanges, post *rowImage, off, index int, snapshot, group bool) error {
	hash, err := hashRow(tc.target, off, post)
	if err != nil {
		return err
	}
	var token string
	if post.present[off] {
		token, _ = post.datums[off].ToString()
	}
	var row RowKeyIdentity
	var found bool
	replayed := rk.replaying && !snapshot
	keepLabel := false
	if replayed {
		if len(rk.replay) == 0 {
			return RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(targetName(tc.target) + ": row identity insert replay exceeds its recorded selections"))
		}
		fields := strings.Split(rk.replay[0], "\x00")
		if !identityReplayFormat(fields, contentRowKeys(tc.target)) || fields[0] != targetName(tc.target) || fields[3] != hash || !identityReplayToken(fields, token, rk.contentReplay) ||
			(fields[4] != "I0" && fields[4] != "I1" && fields[4] != "I2") {
			return RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(targetName(tc.target) + ": incompatible row identity insert replay"))
		}
		rk.deletes = append(rk.deletes, rk.replay[0])
		rk.replay = rk.replay[1:]
		row = RowKeyIdentity{Key: fields[1], Token: fields[2], Hash: fields[3]}
		token, found, keepLabel = row.Token, fields[4] != "I0", fields[4] == "I1"
	} else if token != "" {
		row, found, err = b.findIdentity(ctx, rk, tc.target, token)
		if err != nil {
			return err
		}
	} else if snapshot {
		if group {
			delete(b.rowKeys, targetName(tc.target))
		}
		if err := b.setRowKey(tc.target, post); err != nil {
			return err
		}
		ordinal, _ := post.datums[off].ToString()
		_, number, _ := strings.Cut(ordinal, "#")
		n, _ := strconv.Atoi(number)
		keys, err := b.liveKeys(ctx, rk, tc.target, hash, nil)
		if err != nil {
			return err
		}
		if n > 0 && n <= len(keys) {
			row, found = rk.known[identityKey(tc.target, "key", keys[n-1])]
		}
		if !found {
			row.Key = streamRowKey(hash, "snapshot|"+rk.id+"|"+number, index)
		}
	}
	if !found {
		if row.Key == "" {
			row.Key = streamRowKey(hash, rk.id, index)
		}
		if contentRowKeys(tc.target) && !replayed && token != "" {
			row.Key = MigratedContentRowKey(hash, token, row.Key)
		}
		if token == "" {
			token = row.Key
		}
	} else {
		post.upsert = true
		post.preserveLabel = row.Hash == hash
		if replayed {
			post.preserveLabel = keepLabel
		}
		if token == "" {
			token = row.Token
		}
	}
	row.Token, row.Hash, row.Deleted = token, hash, false
	if rk.contentReplay {
		row.Key = MigratedContentRowKey(hash, row.Token, row.Key)
	}
	if !snapshot && !replayed {
		proof := "I0"
		if found {
			proof = "I2"
			if post.preserveLabel {
				proof = "I1"
			}
		}
		rk.deletes = append(rk.deletes, identityReplayEntry(tc.target, row, proof))
	}
	post.datums[off], post.present[off] = types.NewStringDatum(row.Key), true
	post.identity = &row
	if err := requireFullImage(tc.target, post, "insert after"); err != nil {
		return err
	}
	if err := b.checkRowBytes(tc.target, post); err != nil {
		return err
	}
	b.claimIdentity(rk, tc.target, row)
	return tc.apply(OpInsert, nil, post)
}

func (b *Builder) addIdentityRow(ctx context.Context, rk *rowKeyTxn, tc *tableChanges, rule *ResolvedRule, change *RowChange, off, index int, snapshot bool) error {
	if change.Op == OpInsert {
		post, err := b.image(tc.target, rule, change.After, nil)
		if err != nil {
			return err
		}
		post.upsert = change.Upsert && !snapshot
		return b.insertIdentity(ctx, rk, tc, post, off, index, snapshot, change.RowKeyGroup)
	}
	if change.Op != OpDelete && change.Op != OpUpdate {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("%s: unsupported operation %s", change.SourceTable, change.Op))
	}
	var post *rowImage
	var err error
	if change.Op == OpUpdate {
		post, err = b.image(tc.target, rule, change.After, nil)
		if err != nil {
			return err
		}
	}
	pre, err := b.image(tc.target, rule, change.Before, post)
	if err != nil {
		return err
	}
	var token, hash string
	if keyed(change.Before) {
		token, _ = pre.datums[off].ToString()
	} else {
		pre.present[off] = true
		if err := requireFullImage(tc.target, pre, "before"); err != nil {
			return err
		}
		hash, err = hashRow(tc.target, off, pre)
		if err != nil {
			return err
		}
	}
	var afterToken, afterHash string
	if post != nil {
		post, err = b.image(tc.target, rule, change.After, pre)
		if err != nil {
			return err
		}
		if keyed(change.After) {
			afterToken, _ = post.datums[off].ToString()
		}
		post.present[off] = true
		if err := requireFullImage(tc.target, post, "update after"); err != nil {
			return err
		}
		afterHash, err = hashRow(tc.target, off, post)
		if err != nil {
			return err
		}
		if hash != "" && hash == afterHash {
			return nil
		}
		if err := b.checkRowBytes(tc.target, post); err != nil {
			return err
		}
	}
	old, found, unique, err := b.selectIdentity(ctx, rk, tc.target, token, hash)
	if err != nil {
		return err
	}
	stableKey := old.Key
	if rk.contentReplay && found {
		old.Key = MigratedContentRowKey(old.Hash, old.Token, old.Key)
	}
	if found {
		pre.datums[off], pre.present[off] = types.NewStringDatum(old.Key), true
		pre.identity = &old
		b.releaseIdentity(rk, tc.target, old)
	}
	if post == nil {
		if !found {
			return nil
		}
		if ch := tc.byKey[handleKey(tc.target, pre)]; ch != nil && ch.op == OpInsert && !ch.post.upsert && ch.updateOrigin != nil {
			if origin := tc.byKey[handleKey(tc.target, ch.updateOrigin)]; origin != nil && origin.op == OpDelete {
				origin.hard = false
			}
		}
		return tc.apply(OpDelete, pre, nil)
	}
	if found && unique {
		post.preserveLabel = old.Hash == afterHash
		if afterToken == "" && (!contentRowKeys(tc.target) || rk.contentReplay) {
			afterToken = identityToken(afterHash, stableKey)
		}
		next := RowKeyIdentity{Key: old.Key, Token: afterToken, Hash: afterHash}
		if rk.contentReplay {
			next.Key = MigratedContentRowKey(afterHash, afterToken, stableKey)
			if len(afterToken) == 62 && strings.HasPrefix(afterToken, afterHash+"#c") && afterToken[46:] == next.Key[46:] {
				next.Key = afterToken
			}
		} else if contentRowKeys(tc.target) {
			next.Key = changedContentRowKey(afterHash, afterToken, old.Key)
			if rk.replaying && afterToken == "" {
				next.Token = ""
			}
			next, err = b.contentUpdateChoice(rk, tc.target, next)
			if err != nil {
				return err
			}
			if next.Token == "" {
				next.Token = next.Key
			}
		}
		post.datums[off], post.present[off] = types.NewStringDatum(next.Key), true
		post.identity = &next
		b.claimIdentity(rk, tc.target, next)
		if contentRowKeys(tc.target) && next.Key != old.Key {
			origin, updated := tc.replacementOrigin(pre), true
			if previous := tc.byKey[handleKey(tc.target, pre)]; previous != nil && previous.op == OpInsert && !previous.post.upsert {
				origin, updated = previous.updateOrigin, previous.updated
			}
			if origin != nil && origin.identity != nil && origin.identity.Hash == afterHash {
				post.preserveLabel = true
			}
			if b.moveRowKeys {
				post.replaces = origin
			}
			if err := tc.apply(OpDelete, pre, nil); err != nil {
				return err
			}
			tc.harden(pre)
			if err := tc.apply(OpInsert, nil, post); err != nil {
				return err
			}
			if ch := tc.byKey[handleKey(tc.target, post)]; ch.op == OpInsert {
				ch.updated, ch.updateOrigin = updated, origin
			}
			return nil
		}
		return tc.apply(OpUpdate, pre, post)
	}
	var origin *rowImage
	updated := true
	if found {
		origin = pre
		if ch := tc.byKey[handleKey(tc.target, pre)]; ch != nil && ch.op == OpInsert && !ch.post.upsert {
			origin, updated = ch.updateOrigin, ch.updated
		}
		if err := tc.apply(OpDelete, pre, nil); err != nil {
			return err
		}
		tc.harden(pre)
	}
	post.datums[off], post.present[off] = types.Datum{}, afterToken != ""
	if afterToken != "" {
		post.datums[off] = types.NewStringDatum(afterToken)
	}
	if err := b.insertIdentity(ctx, rk, tc, post, off, index, false, false); err != nil {
		return err
	}
	if ch := tc.byKey[handleKey(tc.target, post)]; ch.op == OpInsert {
		ch.updated, ch.updateOrigin = updated, origin
	}
	return nil
}
