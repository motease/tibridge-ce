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

// TiBridge CE contributions by TenSafe.

package sqltarget

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"go.uber.org/zap"
)

// planColumn is one upstream column the sink writes.
type planColumn struct {
	// chunkIdx is the offset of the column in a row change.
	chunkIdx int
	ft       *types.FieldType
	src      ir.Column
	// bind is the type the value is bound as: the upstream type, or text
	// that the target parses when the rows carry the target types.
	bind ir.Type
	// dstIdx is the offset of the column in the target table.
	dstIdx int
}

// tablePlan maps the rows of one upstream table version to a target table.
type tablePlan struct {
	target *TargetTable
	// cols are the written columns; key are offsets in cols of the handle
	// key.
	cols []planColumn
	key  []int
	// dstCols and dstKey are the same columns as target offsets.
	dstCols []int
	dstKey  []int
	// extraKeys are the other unique keys of the target, as offsets in
	// cols. A replayed row may collide on them with a newer row; replace
	// mode deletes such rows first, as MySQL REPLACE does.
	extraKeys [][]int
	// uniqueChunk are the row offsets of every column of a unique key
	// upstream: an update that changes one of them deletes the old row
	// first, so that two rows can swap unique values.
	uniqueChunk []int
}

func targetName(schema, table string) string {
	return schema + "." + table
}

// buildPlan matches an upstream table with its target table and checks
// that the target table keeps every row of it. The error lists every
// mismatch at once, so that the operator can fix the target in one go.
func buildPlan(ctx context.Context, d Dialect, q Querier, ti *common.TableInfo, carrierIsTarget bool, names ...string) (*tablePlan, error) {
	mask, err := ti.TargetColumnMask(names)
	if err != nil {
		return nil, err
	}
	schema, name := ti.GetTargetSchemaName(), ti.GetTargetTableName()
	target, err := d.LoadTable(ctx, q, schema, name)
	if err != nil {
		return nil, err
	}
	if target == nil {
		return nil, errors.ErrSQLTargetTable.GenWithStackByArgs(targetName(schema, name),
			"the table does not exist in "+d.Name()+"; create it")
	}
	columns := ti.GetColumns()
	src, offsets := ir.FromTiDBTable(schema, name, columns, ti.GetOrderedHandleKeyColumnIDs())
	if len(src.HandleKey) == 0 {
		return nil, errors.ErrSQLTargetTable.GenWithStackByArgs(targetName(schema, name),
			"the upstream table has no primary key or NOT NULL unique key")
	}

	var problems []string
	plan := &tablePlan{target: target}
	matched := make([]bool, len(target.Columns))
	srcToCol := make(map[int]int, len(src.Columns))
	for i, col := range src.Columns {
		if mask[strings.ToLower(col.Name)] {
			continue
		}
		dstIdx := matchColumn(target, col.Name)
		if dstIdx < 0 {
			problems = append(problems, fmt.Sprintf("column %s is missing", col.Name))
			continue
		}
		matched[dstIdx] = true
		dst := &target.Columns[dstIdx]
		if dst.Generated {
			if !col.Generated {
				problems = append(problems, fmt.Sprintf("column %s is generated in the target but not upstream", dst.Name))
			}
			continue
		}
		bind := col.Type
		if carrierIsTarget {
			// The carrier holds the value as the target parses it, but
			// for bits, whose carrier holds their number.
			if col.Type.Kind != ir.KindBit {
				bind = ir.Type{Kind: ir.KindString}
			}
		} else {
			if ok, reason := ir.Assignable(col.Type, dst.Type); !ok {
				problems = append(problems, fmt.Sprintf("column %s %s cannot hold upstream %s: %s",
					dst.Name, dst.TypeName, col.Type.SourceName, reason))
			}
			if col.Nullable && !dst.Nullable {
				problems = append(problems, fmt.Sprintf("column %s is NOT NULL but upstream allows NULL", dst.Name))
			}
		}
		srcToCol[i] = len(plan.cols)
		plan.cols = append(plan.cols, planColumn{
			chunkIdx: offsets[i],
			ft:       &columns[offsets[i]].FieldType,
			src:      col,
			bind:     bind,
			dstIdx:   dstIdx,
		})
		plan.dstCols = append(plan.dstCols, dstIdx)
	}
	for i, dst := range target.Columns {
		if !matched[i] && !dst.Nullable && !dst.HasDefault && !dst.Generated && !dst.Identity {
			problems = append(problems, fmt.Sprintf("column %s has no upstream column, no default and is NOT NULL", dst.Name))
		}
	}
	for _, uk := range target.UniqueKeys {
		for _, i := range uk {
			if mask[strings.ToLower(target.Columns[i].Name)] {
				problems = append(problems, "downstream-maintained column belongs to target unique key: "+target.Columns[i].Name)
			}
		}
	}
	for _, k := range src.HandleKey {
		c, ok := srcToCol[k]
		if !ok {
			// The column is missing or generated; reported above.
			continue
		}
		plan.key = append(plan.key, c)
		plan.dstKey = append(plan.dstKey, plan.cols[c].dstIdx)
	}
	if len(plan.key) == len(src.HandleKey) && !hasUniqueKey(target, plan.dstKey) {
		names := make([]string, 0, len(plan.dstKey))
		for _, k := range plan.dstKey {
			names = append(names, target.Columns[k].Name)
		}
		problems = append(problems, fmt.Sprintf("no primary key or unique index on exactly (%s)", strings.Join(names, ", ")))
	}
	if len(problems) > 0 {
		return nil, errors.ErrSQLTargetTable.GenWithStackByArgs(targetName(target.Schema, target.Name), strings.Join(problems, "; "))
	}
	plan.uniqueChunk = uniqueOffsets(ti)
	colOf := make(map[int]int, len(plan.cols))
	for i, c := range plan.cols {
		colOf[c.dstIdx] = i
	}
	// Every unique index counts, partial or filtered ones too: any of them
	// rejects a replayed row.
	uniques := target.UniqueKeys
	if len(target.Indexes) > 0 {
		uniques = nil
		for _, idx := range target.Indexes {
			if idx.Unique && !idx.Disabled && len(idx.Columns) > 0 {
				uniques = append(uniques, idx.Columns)
			}
		}
	}
	for _, uk := range uniques {
		if sameColumns(uk, plan.dstKey) {
			continue
		}
		key := make([]int, 0, len(uk))
		for _, d := range uk {
			c, ok := colOf[d]
			if !ok {
				// A key on columns the sink does not write cannot
				// collide with a replayed row differently than now.
				key = nil
				break
			}
			key = append(key, c)
		}
		if key != nil {
			plan.extraKeys = append(plan.extraKeys, key)
		}
	}
	return plan, nil
}

// matchColumn finds a column by its exact name, or else by its only
// case-insensitive match.
func matchColumn(t *TargetTable, name string) int {
	found := -1
	for i := range t.Columns {
		if t.Columns[i].Name == name {
			return i
		}
		if strings.EqualFold(t.Columns[i].Name, name) {
			if found >= 0 {
				return -1
			}
			found = i
		}
	}
	return found
}

func hasUniqueKey(t *TargetTable, key []int) bool {
	for _, uk := range t.UniqueKeys {
		if sameColumns(uk, key) {
			return true
		}
	}
	return false
}

// sameColumns reports whether two keys have the same columns in any order.
func sameColumns(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	x := append([]int(nil), a...)
	y := append([]int(nil), b...)
	sort.Ints(x)
	sort.Ints(y)
	for i := range x {
		if x[i] != y[i] {
			return false
		}
	}
	return true
}

// uniqueOffsets returns the row offsets of every column of the handle key and
// of every unique index upstream.
func uniqueOffsets(ti *common.TableInfo) []int {
	seen := make(map[int]struct{})
	for _, id := range ti.GetOrderedHandleKeyColumnIDs() {
		seen[ti.MustGetColumnOffsetByID(id)] = struct{}{}
	}
	for _, idx := range ti.GetIndices() {
		if !idx.Unique && !idx.Primary {
			continue
		}
		for _, ic := range idx.Columns {
			if off, ok := ti.GetColumnOffsetByName(ic.Name.O); ok {
				seen[off] = struct{}{}
			}
		}
	}
	out := make([]int, 0, len(seen))
	for off := range seen {
		out = append(out, off)
	}
	sort.Ints(out)
	return out
}

// uniqueChanged reports whether an update changes a unique column.
func (p *tablePlan) uniqueChanged(pre, post *chunk.Row, columns []*model.ColumnInfo) bool {
	for _, off := range p.uniqueChunk {
		ft := &columns[off].FieldType
		a := ir.TiDBValue(pre, off, ft)
		b := ir.TiDBValue(post, off, ft)
		if a.Null != b.Null || a.Binary != b.Binary || a.Text != b.Text || !bytes.Equal(a.Bytes, b.Bytes) {
			return true
		}
	}
	return false
}

// TargetWriteError carries the destination and phase of a failed DML event.
// Column is present when binding or the target error identifies it.
type TargetWriteError struct {
	Schema, Table, Column string
	Snapshot              bool
	err                   error
}

func (e *TargetWriteError) Error() string { return e.err.Error() }
func (e *TargetWriteError) Unwrap() error { return e.err }
func (e *TargetWriteError) Cause() error  { return e.err }
func (e *TargetWriteError) Format(s fmt.State, verb rune) {
	fmt.Fprintf(s, fmt.FormatString(s, verb), e.err)
}

// bindRow binds the columns at offsets of cols in row.
func (p *tablePlan) bindRow(d Dialect, row *chunk.Row, cols []int, snapshot bool) ([]any, error) {
	args := make([]any, 0, len(cols))
	for _, c := range cols {
		pc := &p.cols[c]
		v := ir.TiDBValue(row, pc.chunkIdx, pc.ft)
		dst := &p.target.Columns[pc.dstIdx]
		arg, err := d.Bind(pc.bind, v, dst)
		if err != nil {
			return nil, &TargetWriteError{Schema: p.target.Schema, Table: p.target.Name, Column: dst.Name, Snapshot: snapshot,
				err: errors.WrapError(errors.ErrSQLTargetConvertValue, err,
					fmt.Sprintf("table %s column %s", targetName(p.target.Schema, p.target.Name), dst.Name))}
		}
		args = append(args, arg)
	}
	return args, nil
}

type planKey struct {
	tableID  int64
	updateTS uint64
}

// planCache shares table plans between the writers. Upstream DDL clears it;
// failed writes retain guarded plans so target drift cannot reset admission.
type planCache struct {
	ignoreTargetColumns map[string][]string
	validate            func(*TargetTable) error
	carrierIsTarget     bool
	// auto, when set, creates or completes a target table that cannot take
	// the rows of an upstream table no DDL announced.
	auto *autoDDL

	mu    sync.Mutex
	plans map[planKey]*tablePlan
}

func newPlanCache(carrierIsTarget bool) *planCache {
	return &planCache{carrierIsTarget: carrierIsTarget, plans: make(map[planKey]*tablePlan)}
}

func (c *planCache) get(ctx context.Context, d Dialect, q Querier, ti *common.TableInfo) (*tablePlan, error) {
	key := planKey{tableID: ti.TableName.TableID, updateTS: ti.GetUpdateTS()}
	c.mu.Lock()
	p, ok := c.plans[key]
	c.mu.Unlock()
	if ok {
		return p, nil
	}
	p, err := buildPlan(ctx, d, q, ti, c.carrierIsTarget, c.ignoreTargetColumns[ti.TableName.Schema+"."+ti.TableName.Table]...)
	if err != nil && c.auto != nil && !c.carrierIsTarget && errors.ErrSQLTargetTable.Equal(err) {
		stmts, ferr := c.auto.followTable(ctx, ti)
		if ferr != nil {
			return nil, ferr
		}
		log.Info("SQL target created or changed a table for its rows",
			zap.String("table", ti.GetTargetSchemaName()+"."+ti.GetTargetTableName()), zap.Strings("statements", stmts))
		p, err = buildPlan(ctx, d, q, ti, c.carrierIsTarget, c.ignoreTargetColumns[ti.TableName.Schema+"."+ti.TableName.Table]...)
	}
	if err == nil && c.validate != nil {
		err = c.validate(p.target)
	}
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	// Concurrent initial loads must converge on one catalog expectation.
	if cached, ok := c.plans[key]; ok {
		p = cached
	} else {
		c.plans[key] = p
	}
	c.mu.Unlock()
	return p, nil
}

func (c *planCache) clear() {
	c.mu.Lock()
	c.plans = make(map[planKey]*tablePlan)
	c.mu.Unlock()
}

// Retain guarded plans after a failed batch. Relearning the target after a
// transient error would silently accept an intervening, incompatible DDL.
// Explicit upstream DDL still clears the cache through clear.
func (c *planCache) clearAfterWriteError() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, plan := range c.plans {
		if plan.target.VerifyWrite == nil {
			delete(c.plans, key)
		}
	}
}
