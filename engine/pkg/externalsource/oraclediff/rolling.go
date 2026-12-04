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

package oraclediff

import (
	"fmt"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/types"
)

// rollingSlice chooses the chunks of a job for this run of a rolling
// comparison, and sets where the next one starts, as tablediff does
// (tablediff/rolling.go).
func (r *runner) rollingSlice(j *job, bounds []types.Datum, texts []string) error {
	cur := r.o.Cursors[j.result.Source]
	n := r.o.Rolling
	if len(bounds) == 0 {
		next := tablediff.RollingCursor{Runs: (cur.Runs + 1) % n}
		j.result.Rolling = &next
		if cur.Runs%n != 0 {
			j.result.NotDue = true
			j.chunks = nil
			return nil
		}
		j.result.Slice = "whole"
		j.chunks = chunks(nil)
		return nil
	}
	per := (len(bounds) + 1 + n - 1) / n
	first := 0
	var lo *types.Datum
	if cur.Key != "" {
		lead := j.scan.cols[j.scan.keys[0]]
		d, _, err := lead.oracleDatum(j.scan.oracleConv, externalsource.Column{Name: lead.source, Value: cur.Key})
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceDiff, err, "rolling cursor of "+j.result.Source)
		}
		lo = &d
		for first < len(bounds) {
			c, err := compareDatums(&bounds[first], lo)
			if err != nil {
				return err
			}
			if c > 0 {
				break
			}
			first++
		}
	}
	last := first + per - 1
	var cs []chunk
	prev := lo
	for i := first; i < len(bounds) && i < last; i++ {
		cs = append(cs, chunk{lo: prev, hi: &bounds[i]})
		prev = &bounds[i]
	}
	next := tablediff.RollingCursor{}
	if last < len(bounds) {
		cs = append(cs, chunk{lo: prev, hi: &bounds[last]})
		next.Key, next.Bounds = texts[last], texts
	} else {
		cs = append(cs, chunk{lo: prev})
	}
	j.chunks = cs
	j.result.Rolling = &next
	from, to := "the start", "the end"
	if cur.Key != "" {
		from = cur.Key
	}
	if next.Key != "" {
		to = next.Key
	}
	j.result.Slice = fmt.Sprintf("keys from %s up to %s", from, to)
	return nil
}

// rollingBounds returns the chunk boundaries a rolling round keeps for a
// table (tablediff.RollingCursor), converted; none at the start of a round.
func (r *runner) rollingBounds(t *table, source string) ([]types.Datum, []string, error) {
	cur := r.o.Cursors[source]
	if cur.Key == "" || len(cur.Bounds) == 0 {
		return nil, nil, nil
	}
	lead := t.cols[t.keys[0]]
	bounds := make([]types.Datum, len(cur.Bounds))
	for i, text := range cur.Bounds {
		d, _, err := lead.oracleDatum(t.oracleConv, externalsource.Column{Name: lead.source, Value: text})
		if err != nil {
			return nil, nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "rolling bounds of "+source)
		}
		bounds[i] = d
	}
	return bounds, cur.Bounds, nil
}

// moveRolling moves the cursors of the tables compared equal, or not due.
func moveRolling(cursors map[string]tablediff.RollingCursor, results []*Result) {
	for _, res := range results {
		if res.Rolling != nil && (res.NotDue || res.Equal()) {
			cursors[res.Source] = *res.Rolling
		}
	}
}
