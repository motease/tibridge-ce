// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package externalsource

import (
	"context"
	"strings"
)

func (b *Builder) prefetchContentTokens(ctx context.Context, rk *rowKeyTxn, target *TargetTable, txn *Txn) error {
	batch, ok := target.Identities.(interface {
		LookupBatch(context.Context, []string) (map[string]RowKeyIdentity, error)
	})
	if !ok {
		return nil
	}
	seen := make(map[string]bool)
	var tokens []string
	for _, change := range txn.Rows {
		rule, matched, err := b.router.Resolve(change.SourceTable)
		if err != nil {
			return err
		}
		if !matched || !strings.EqualFold(rule.TargetSchema, target.Info.TableName.Schema) || !strings.EqualFold(rule.TargetTable, target.Info.TableName.Table) {
			continue
		}
		columns := change.Before
		if change.Op == OpInsert {
			columns = change.After
		}
		for _, column := range columns {
			if !strings.EqualFold(column.Name, RowKeyColumn) || column.Null || seen[column.Value] {
				continue
			}
			seen[column.Value] = true
			tokens = append(tokens, column.Value)
		}
	}
	if len(tokens) == 0 {
		return nil
	}
	if rk.known == nil {
		rk.known = make(map[string]RowKeyIdentity)
	}
	var read []string
	b.pending.mu.Lock()
	for _, token := range tokens {
		key := identityKey(target, "token", token)
		if pending, found := b.pending.identities[key]; found {
			rk.known[key] = pending.row
		} else {
			read = append(read, token)
		}
	}
	b.pending.mu.Unlock()
	rows, err := batch.LookupBatch(ctx, read)
	if err != nil {
		return err
	}
	for _, token := range read {
		row := rows[token]
		rk.known[identityKey(target, "token", token)] = row
		if row.Key != "" {
			rk.rememberIdentity(target, row)
		}
	}
	return nil
}
