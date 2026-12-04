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
	"database/sql"
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
)

// ExchangeType writes operation labels into a target column, included when
// automatically creating a new target table.
// A nil SoftDelete defaults to true; an explicit false keeps physical deletes.
type ExchangeType struct {
	Column     string             `json:"column"`
	Values     ExchangeTypeValues `json:"values,omitempty"`
	SoftDelete *bool              `json:"soft_delete,omitempty"`
}

type ExchangeTypeValues struct {
	Insert  string `json:"insert"`
	Update  string `json:"update"`
	Delete  string `json:"delete"`
	History string `json:"history"`
}

func (x *ExchangeType) DeletesSoftly() bool {
	return x != nil && (x.SoftDelete == nil || *x.SoftDelete)
}

func (t TableRule) validateExchange() error {
	fail := func(reason string) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(t.Source + ": " + reason)
	}
	seen := map[string]bool{}
	for _, col := range t.IgnoreTargetColumns {
		key := normalizeIdent(col)
		if key == "" || seen[key] {
			return fail("ignore_target_columns contains an empty or duplicate column")
		}
		seen[key] = true
	}
	if x := t.ExchangeType; x != nil {
		if x.Column == "" {
			x.Column = "exchange_type"
		}
		x.Column = strings.TrimSpace(x.Column)
		if x.Column == "" {
			return fail("exchange_type.column is empty")
		}
		if seen[normalizeIdent(x.Column)] {
			return fail("exchange_type.column cannot be in ignore_target_columns")
		}
		defaults := []string{"INSERT", "UPDATE", "DELETE", "ADDHIS"}
		values := []*string{&x.Values.Insert, &x.Values.Update, &x.Values.Delete, &x.Values.History}
		labels := map[string]bool{}
		for i, value := range values {
			if *value == "" {
				*value = defaults[i]
			}
			if strings.TrimSpace(*value) == "" || labels[*value] {
				return fail("exchange_type values must be nonempty and distinct")
			}
			labels[*value] = true
		}
		seen[normalizeIdent(x.Column)] = true
	}
	for _, dst := range t.Columns {
		if seen[normalizeIdent(dst)] {
			return fail("columns cannot map to exchange_type or ignore_target_columns")
		}
	}
	if seen[normalizeIdent(RowKeyColumn)] {
		return fail("exchange_type.column and ignore_target_columns cannot be " + RowKeyColumn)
	}
	return nil
}

// TargetManaged identifies columns not supplied by source images.
func (r *ResolvedRule) TargetManaged(name string) bool {
	if r.ExchangeType != nil && strings.EqualFold(strings.TrimSpace(name), strings.TrimSpace(r.ExchangeType.Column)) {
		return true
	}
	for _, col := range r.IgnoreTargetColumns {
		if strings.EqualFold(strings.TrimSpace(name), strings.TrimSpace(col)) {
			return true
		}
	}
	return false
}

// ValidateTarget checks platform-owned columns before either writing or comparing.
func (r *ResolvedRule) ValidateTarget(t *TargetTable) error {
	if r.ExchangeType == nil && len(r.IgnoreTargetColumns) == 0 {
		return nil
	}
	fail := func(reason string) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(r.Source + ": " + reason)
	}
	names := append([]string(nil), r.IgnoreTargetColumns...)
	if r.ExchangeType != nil {
		names = append(names, r.ExchangeType.Column)
	}
	for _, name := range names {
		off, ok := t.ColumnOffset(normalizeIdent(name))
		if !ok {
			// Ignore lists may include optional platform columns such as
			// data_upload_ts. They do not create columns on new target tables.
			if r.ExchangeType == nil || !strings.EqualFold(name, r.ExchangeType.Column) {
				continue
			}
			return fail(fmt.Sprintf("target column %s does not exist; create it on the platform", name))
		}
		col := t.Info.GetColumns()[off]
		if t.Info.IsHandleKey(col.ID) {
			return fail("a platform-managed column cannot be part of the row key")
		}
		if r.ExchangeType != nil && strings.EqualFold(strings.TrimSpace(name), strings.TrimSpace(r.ExchangeType.Column)) && col.IsGenerated() {
			return fail("exchange_type.column cannot be generated")
		}
	}
	if r.ExchangeType != nil {
		if _, rowKey := RowKeyOffset(t); rowKey && r.ExchangeType.DeletesSoftly() && HasSecondaryUniqueKey(t) {
			return fail("stable row identities with soft deletes cannot use secondary unique constraints that would require deleting retained tombstones")
		}
		off, _ := t.ColumnOffset(normalizeIdent(r.ExchangeType.Column))
		col := t.Info.GetColumns()[off]
		labels := exchangeLabels(r.ExchangeType)
		conv := NewConverter(BinaryRaw)
		conv.ExactNumbers = true
		values := make([]types.Datum, len(labels))
		for i, label := range labels {
			d, err := conv.TableDatum(targetName(t), col, Column{Name: col.Name.O, Value: label})
			if err != nil {
				return err
			}
			values[i] = d
			for j := 0; j < i; j++ {
				cmp, err := d.Compare(types.StrictContext, &values[j], collate.GetCollatorWithCollate(true, col.GetCollate()))
				if err != nil {
					return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "compare exchange_type labels")
				}
				if cmp == 0 {
					return fail(fmt.Sprintf("target column %s: exchange_type labels %q and %q compare equal after conversion", col.Name.O, labels[j], label))
				}
			}
		}
	}
	if t.Target == nil && r.ExchangeType.DeletesSoftly() && HasSecondaryUniqueKey(t) {
		return ValidateExchangeUniqueColumns(t.Info, r.writeOptions().IgnoreColumns, strings.ToLower(r.ExchangeType.Column))
	}
	return nil
}

func exchangeLabels(x *ExchangeType) []string {
	return []string{x.Values.Insert, x.Values.Update, x.Values.Delete, x.Values.History}
}

// ValidateTargetContext also checks comparison semantics on a real MySQL target.
// Successful results belong to this loaded schema and are discarded on reload.
func (r *ResolvedRule) ValidateTargetContext(ctx context.Context, t *TargetTable) error {
	if err := r.ValidateTarget(t); err != nil || r.ExchangeType == nil || t.db == nil {
		return err
	}
	x := r.ExchangeType
	key := fmt.Sprintf("%q/%q", x.Column, exchangeLabels(x))
	t.exchangeMu.Lock()
	defer t.exchangeMu.Unlock()
	if t.exchangeChecked[key] {
		return nil
	}
	if x.DeletesSoftly() && HasSecondaryUniqueKey(t) {
		var trigger string
		err := t.db.QueryRowContext(ctx, "SELECT TRIGGER_NAME FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA = ? AND EVENT_OBJECT_TABLE = ? AND ACTION_TIMING = 'BEFORE' AND EVENT_MANIPULATION IN ('INSERT','UPDATE') LIMIT 1", t.Info.TableName.Schema, t.Info.TableName.Table).Scan(&trigger)
		if err == nil {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(targetName(t) + ": cannot predict unique values changed by BEFORE trigger " + trigger)
		}
		if err != sql.ErrNoRows {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
	}
	off, _ := t.ColumnOffset(normalizeIdent(x.Column))
	col := t.Info.GetColumns()[off]
	expr, err := ExchangeColumnCast(col, "?")
	if err != nil {
		return err
	}
	var fields, comparisons []string
	var args []any
	for i, value := range exchangeLabels(x) {
		name := common.QuoteName(fmt.Sprintf("v%d", i))
		fields = append(fields, expr+" AS "+name)
		args = append(args, value)
		for j := 0; j < i; j++ {
			comparisons = append(comparisons, name+" <=> "+common.QuoteName(fmt.Sprintf("v%d", j)))
		}
	}
	var duplicate bool
	if err := t.db.QueryRowContext(ctx, "SELECT "+strings.Join(comparisons, " OR ")+" FROM (SELECT "+strings.Join(fields, ",")+") AS labels", args...).Scan(&duplicate); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if duplicate {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(targetName(t) + "." + col.Name.O + ": exchange_type labels compare equal in the target database")
	}
	if t.exchangeChecked == nil {
		t.exchangeChecked = map[string]bool{}
	}
	t.exchangeChecked[key] = true
	return nil
}

func (r *ResolvedRule) writeOptions() *commonEvent.ExternalWriteOptions {
	if r.ExchangeType == nil && len(r.IgnoreTargetColumns) == 0 {
		return nil
	}
	o := &commonEvent.ExternalWriteOptions{IgnoreColumns: map[string]bool{}}
	for _, col := range r.IgnoreTargetColumns {
		o.IgnoreColumns[strings.ToLower(strings.TrimSpace(col))] = true
	}
	if r.ExchangeType.DeletesSoftly() {
		o.SoftDeleteColumn, o.SoftDeleteValue = r.ExchangeType.Column, r.ExchangeType.Values.Delete
	}
	return o
}

func (b *Builder) setExchangeValues(tc *tableChanges) error {
	if tc.rule == nil || tc.rule.ExchangeType == nil {
		return nil
	}
	x := tc.rule.ExchangeType
	off, _ := tc.target.ColumnOffset(normalizeIdent(x.Column))
	for _, ch := range tc.byKey {
		if ch.op == 0 || ch.post == nil {
			continue
		}
		if ch.pre != nil && ch.pre.identity != nil && ch.post.identity != nil && ch.pre.identity.Hash == ch.post.identity.Hash {
			ch.post.preserveLabel = true
		}
		value := x.Values.Insert
		if ch.op == OpUpdate || ch.updated {
			value = x.Values.Update
		}
		if tc.initialSnapshot {
			value = x.Values.History
		}
		d, err := b.conv.TableDatum(targetName(tc.target), tc.target.Info.GetColumns()[off], Column{Name: x.Column, Value: value})
		if err != nil {
			return err
		}
		ch.post.datums[off] = d
	}
	return nil
}

// HasSecondaryUniqueKey reports constraints that can collide with a different
// row identity. A MySQL ON DUPLICATE KEY UPDATE must not consume such a row.
func HasSecondaryUniqueKey(t *TargetTable) bool {
	handle := t.Info.GetOrderedHandleKeyColumnIDs()
	if len(handle) == 0 {
		return false
	}
	for _, index := range t.Info.GetIndices() {
		if !index.Unique {
			continue
		}
		full := map[int64]bool{}
		for _, c := range index.Columns {
			if c.Length <= 0 {
				full[t.Info.GetColumns()[c.Offset].ID] = true
			}
		}
		// A prefix of a handle column is not the complete identity.
		for _, id := range handle {
			if !full[id] {
				return true
			}
		}
	}
	return false
}
