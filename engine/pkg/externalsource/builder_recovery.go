// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package externalsource

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
)

// RowKeyRecoveryImage holds target-normalized business values. Raw values may
// contain arbitrary bytes; a persistent recovery plan must preserve them exactly.
type RowKeyRecoveryImage struct {
	Columns []Column
	Hash    string
}

// RowKeyRecoveryChange applies a recovery plan's already chosen identity.
// KEEP decisions do not produce changes; the caller leaves those rows untouched.
type RowKeyRecoveryChange struct {
	Source   string
	Identity RowKeyIdentity
	Image    RowKeyRecoveryImage
	Op       OpType
}

// RecoveryImage normalizes a complete business image without allocating an ID
// or changing the builder's pending state. targetColumns bypasses source column
// renaming for values already read from the target or persisted in a plan.
func (b *Builder) RecoveryImage(ctx context.Context, source string, columns []Column, targetColumns bool) (RowKeyRecoveryImage, error) {
	target, rule, off, err := b.recoveryTable(ctx, source)
	if err != nil {
		return RowKeyRecoveryImage{}, err
	}
	img, err := b.recoveryImage(target, rule, off, columns, targetColumns)
	if err != nil {
		return RowKeyRecoveryImage{}, err
	}
	hash, err := hashRow(target, off, img)
	if err != nil {
		return RowKeyRecoveryImage{}, err
	}
	result := RowKeyRecoveryImage{Hash: hash}
	for i, col := range target.Info.GetColumns() {
		if i == off || col.IsGenerated() || rule.TargetManaged(col.Name.O) {
			continue
		}
		d := &img.datums[i]
		value := Column{Name: col.Name.O, Null: d.IsNull(), Raw: true, Bits: col.GetType() == mysql.TypeBit}
		if !value.Null {
			value.Value, err = d.ToString()
			if err != nil {
				return RowKeyRecoveryImage{}, errors.WrapError(errors.ErrExternalSourceConvertValue, err, "normalize recovery image of "+targetName(target))
			}
			if col.GetType() == mysql.TypeString && col.GetCharset() != charset.CharsetBin {
				value.Value = strings.TrimRight(value.Value, " ")
			}
		}
		result.Columns = append(result.Columns, value)
	}
	return result, nil
}

func (b *Builder) recoveryTable(ctx context.Context, source string) (*TargetTable, *ResolvedRule, int, error) {
	rule, ok, err := b.router.Resolve(source)
	if err != nil {
		return nil, nil, 0, err
	}
	if !ok || rule.ExchangeType == nil {
		return nil, nil, 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(source + ": row identity recovery requires exchange_type")
	}
	target, err := b.tables.Get(ctx, rule.TargetSchema, rule.TargetTable)
	if err != nil {
		return nil, nil, 0, err
	}
	off, ok := RowKeyOffset(target)
	if !ok {
		return nil, nil, 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(source + ": row identity recovery requires " + RowKeyColumn)
	}
	if err := rule.ValidateTargetContext(ctx, target); err != nil {
		return nil, nil, 0, err
	}
	return target, rule, off, nil
}

func (b *Builder) recoveryImage(target *TargetTable, rule *ResolvedRule, off int, columns []Column, targetColumns bool) (*rowImage, error) {
	mapped := *rule
	if targetColumns {
		mapped.columns, mapped.ignore = nil, nil
	}
	seen := make(map[int]bool, len(columns))
	for _, value := range columns {
		name, ignored := mapped.TargetColumn(value.Name)
		if ignored {
			continue
		}
		index, found := target.ColumnOffset(name)
		if !found {
			if targetColumns {
				return nil, errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(targetName(target) + ": unknown recovery column " + value.Name)
			}
			continue
		}
		col := target.Info.GetColumns()[index]
		if index == off || col.IsGenerated() || rule.TargetManaged(col.Name.O) || seen[index] {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(targetName(target) + ": recovery image contains a duplicate or non-business column " + value.Name)
		}
		seen[index] = true
	}
	img, err := b.image(target, &mapped, columns, nil)
	if err != nil {
		return nil, err
	}
	// Completeness and hashes exclude the identity, but ordinary full-image
	// validation still expects its slot to be present.
	img.present[off] = true
	if err := requireFullImage(target, img, "recovery"); err != nil {
		return nil, err
	}
	if err := b.checkRowBytes(target, img); err != nil {
		return nil, err
	}
	return img, nil
}

// RecoveryEvent builds one replayable write without looking up or reselecting
// an identity. The caller commits its plan progress through the same target
// transaction as this event's ApplyRowKeyState callback.
func (b *Builder) RecoveryEvent(ctx context.Context, change RowKeyRecoveryChange, seq uint64) (*commonEvent.DMLEvent, error) {
	identity := change.Identity
	fail := func(reason string) (*commonEvent.DMLEvent, error) {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(change.Source + ": " + reason)
	}
	if change.Op != OpInsert && change.Op != OpUpdate && change.Op != OpDelete {
		return fail("unsupported row identity recovery operation")
	}
	if seq == 0 || identity.Key == "" || len(identity.Key) > 64 || identity.Token == "" || len(identity.Token) > 64 {
		return fail("row identity recovery requires a nonzero sequence and a valid fixed key and token")
	}
	hashBytes, err := hex.DecodeString(identity.Hash)
	if err != nil || len(hashBytes) != 16 {
		return fail("row identity recovery requires a valid content hash")
	}
	if change.Op != OpDelete && identity.Deleted {
		return fail("a live recovery row cannot have a retired identity")
	}
	target, rule, off, err := b.recoveryTable(ctx, change.Source)
	if err != nil {
		return nil, err
	}
	if target.Identities == nil {
		return fail("row identity recovery requires an initialized identity store")
	}
	width := len(target.Info.GetColumns())
	keyImage := &rowImage{datums: make([]types.Datum, width), present: make([]bool, width), managed: rule.TargetManaged}
	keyImage.datums[off], keyImage.present[off] = types.NewStringDatum(identity.Key), true
	var pre, post *rowImage
	if change.Op == OpDelete {
		identity.Deleted = true
		keyImage.identity = &identity
		pre = keyImage
	} else {
		post, err = b.recoveryImage(target, rule, off, change.Image.Columns, true)
		if err != nil {
			return nil, err
		}
		hash, err := hashRow(target, off, post)
		if err != nil {
			return nil, err
		}
		if hash != identity.Hash || change.Image.Hash != "" && change.Image.Hash != hash {
			return fail("recovery image does not match its recorded identity hash")
		}
		post.datums[off], post.present[off], post.identity = types.NewStringDatum(identity.Key), true, &identity
		if err := b.checkRowBytes(target, post); err != nil {
			return nil, err
		}
		if change.Op == OpUpdate {
			pre = keyImage
		}
	}
	tc := &tableChanges{target: target, rule: rule, byKey: make(map[string]*netChange)}
	if err := tc.apply(change.Op, pre, post); err != nil {
		return nil, err
	}
	if err := b.setExchangeValues(tc); err != nil {
		return nil, err
	}
	events := buildEvents(tc, seq, 1, 0)
	if len(events) != 1 || events[0].Len() != 1 {
		return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(fmt.Sprintf("%s: recovery change did not produce exactly one target write", change.Source))
	}
	return events[0], nil
}
