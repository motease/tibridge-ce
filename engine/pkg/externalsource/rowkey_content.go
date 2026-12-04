// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package externalsource

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

func contentRowKeys(target *TargetTable) bool {
	store, ok := target.Identities.(interface{ ContentKeys() bool })
	return ok && store.ContentKeys()
}

func contentTokenPrefix(hash, token string) string {
	sum := sha256.Sum256([]byte(token))
	return hash + "#c" + hex.EncodeToString(sum[:6])
}

// MigratedContentRowKey is deterministic even if the last business COMMIT was
// acknowledged but its source checkpoint was not. Different retained duplicate
// identities keep different keys, including rows carrying a DELETE marker.
func MigratedContentRowKey(hash, token, identity string) string {
	sum := sha256.Sum256([]byte(identity))
	return contentTokenPrefix(hash, token) + hex.EncodeToString(sum[:8])
}

func changedContentRowKey(hash, token, before string) string {
	if token == before && strings.HasPrefix(before, hash+"#") {
		return before
	}
	if token == "" && len(before) > 32 && before[32] == '#' {
		return hash + before[32:]
	}
	if len(before) == 62 && strings.HasPrefix(before[32:], "#c") {
		return contentTokenPrefix(hash, token) + before[46:]
	}
	return MigratedContentRowKey(hash, token, before)
}

func identityReplayFormat(fields []string, content bool) bool {
	return len(fields) == 5 || content && len(fields) == 6 && fields[5] == "C1"
}

func identityReplayToken(fields []string, token string, migrated bool) bool {
	return token == "" || token == fields[2] || len(fields) == 6 && fields[5] == "C1" && token == fields[1] || migrated && token == MigratedContentRowKey(fields[3], fields[2], fields[1])
}

func (b *Builder) contentUpdateChoice(rk *rowKeyTxn, target *TargetTable, next RowKeyIdentity) (RowKeyIdentity, error) {
	if !rk.replaying {
		rk.deletes = append(rk.deletes, identityReplayEntry(target, next, "U"))
		return next, nil
	}
	if len(rk.replay) == 0 {
		return next, RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(targetName(target) + ": content key replay lost its update destination"))
	}
	entry := rk.replay[0]
	fields := strings.Split(entry, "\x00")
	if len(fields) != 6 || fields[5] != "C1" || fields[0] != targetName(target) || fields[3] != next.Hash || fields[4] != "U" || !identityReplayToken(fields, next.Token, false) {
		return next, RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(targetName(target) + ": content key update differs from its frozen destination"))
	}
	rk.replay = rk.replay[1:]
	rk.deletes = append(rk.deletes, entry)
	return RowKeyIdentity{Key: fields[1], Token: fields[2], Hash: fields[3]}, nil
}

func identityReplayEntry(target *TargetTable, row RowKeyIdentity, proof string) string {
	fields := []string{targetName(target), row.Key, row.Token, row.Hash, proof}
	if contentRowKeys(target) {
		fields = append(fields, "C1")
	}
	return strings.Join(fields, "\x00")
}

// LookupBatch shares the legacy hash-range query across explicit View tokens.
// The token discriminator is carried in the business key, so retained deleted
// rows and another generation of the same result never need an identity table.
func (s *SQLRowKeyIdentityStore) LookupBatch(ctx context.Context, tokens []string) (map[string]RowKeyIdentity, error) {
	var hashes []string
	seen := make(map[string]bool)
	for _, token := range tokens {
		hash, _, _ := strings.Cut(token, "#")
		if !seen[hash] {
			hashes = append(hashes, hash)
			seen[hash] = true
		}
	}
	rows, err := s.contentKeysByHash(ctx, hashes)
	if err != nil {
		return nil, err
	}
	out := make(map[string]RowKeyIdentity, len(tokens))
	byKey, byPrefix := make(map[string]RowKeyIdentity), make(map[string]RowKeyIdentity)
	ambiguous := make(map[string]bool)
	for _, group := range rows {
		for _, row := range group {
			byKey[row.Key] = row
			if len(row.Key) != 62 || row.Key[32:34] != "#c" {
				continue
			}
			prefix := row.Key[:46]
			if previous, exists := byPrefix[prefix]; exists && previous.Key != row.Key {
				ambiguous[prefix] = true
			}
			byPrefix[prefix] = row
		}
	}
	for _, token := range tokens {
		hash, _, _ := strings.Cut(token, "#")
		prefix := contentTokenPrefix(hash, token)
		row, exact := byKey[token]
		alias, encoded := byPrefix[prefix]
		if ambiguous[prefix] || exact && encoded && row.Key != alias.Key {
			return nil, RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(s.config.TargetTable + ": multiple business rows share a content token"))
		}
		if !exact && !encoded {
			continue
		}
		if !exact {
			row = alias
		}
		row.Token = token
		out[token] = row
	}
	return out, nil
}

func (s *SQLRowKeyIdentityStore) lookupContentKey(ctx context.Context, key string) (RowKeyIdentity, bool, error) {
	live, args := s.live()
	col := "t." + s.config.KeyColumn
	hash, _, _ := strings.Cut(key, "#")
	prefix := contentTokenPrefix(hash, key)
	query := "SELECT " + col + " FROM " + s.config.TargetTable + " t WHERE (" + col + " = ? OR (" + col + " >= ? AND " + col + " < ?))" + live
	rows, err := s.config.DB.QueryContext(ctx, s.config.SQL.Rebind(query), append([]any{key, prefix, prefix + "g"}, args...)...)
	if err != nil {
		return RowKeyIdentity{}, false, s.wrap(err, "read business key of")
	}
	defer rows.Close()
	var row RowKeyIdentity
	if !rows.Next() {
		return row, false, s.wrap(rows.Err(), "read business key of")
	}
	if err := rows.Scan(&row.Key); err != nil {
		return row, false, s.wrap(err, "scan business key of")
	}
	row.Token = key
	row.Hash, _, _ = strings.Cut(row.Key, "#")
	if rows.Next() {
		return row, false, s.wrap(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("multiple business rows share a content token"), "read business key of")
	}
	if err := rows.Err(); err != nil {
		return row, false, s.wrap(err, "read business key of")
	}
	return row, true, nil
}

func (s *SQLRowKeyIdentityStore) contentKeysByHash(ctx context.Context, hashes []string) (map[string][]RowKeyIdentity, error) {
	out := make(map[string][]RowKeyIdentity, len(hashes))
	live, liveArgs := s.live()
	col := "t." + s.config.KeyColumn
	for start := 0; start < len(hashes); start += rowKeyIdentitySQLBatch {
		batch := hashes[start:min(start+rowKeyIdentitySQLBatch, len(hashes))]
		ranges, args := make([]string, len(batch)), make([]any, 0, 2*len(batch)+len(liveArgs))
		for i, hash := range batch {
			ranges[i] = "(" + col + " >= ? AND " + col + " < ?)"
			args = append(args, hash+"#", hash+"$")
		}
		query := "SELECT " + col + " FROM " + s.config.TargetTable + " t WHERE (" + strings.Join(ranges, " OR ") + ")" + live + " ORDER BY " + col
		rows, err := s.config.DB.QueryContext(ctx, s.config.SQL.Rebind(query), append(args, liveArgs...)...)
		if err != nil {
			return nil, s.wrap(err, "read business keys of")
		}
		for rows.Next() {
			var key string
			if err := rows.Scan(&key); err != nil {
				rows.Close()
				return nil, s.wrap(err, "scan business keys of")
			}
			hash, _, _ := strings.Cut(key, "#")
			out[hash] = append(out[hash], RowKeyIdentity{Key: key, Token: key, Hash: hash})
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, s.wrap(err, "read business keys of")
		}
	}
	return out, nil
}

// Two-field pre-25 replay records keep their original keys. Only a completed
// legacy rename plan used the encoded destinations for those records.
func migratedLegacyReplay(target *TargetTable) bool {
	if store, ok := target.Identities.(interface{ MigratedReplay() bool }); ok {
		return store.MigratedReplay()
	}
	return true
}
