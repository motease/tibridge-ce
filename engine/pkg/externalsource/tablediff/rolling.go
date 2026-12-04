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

package tablediff

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/types"
)

// A rolling comparison spreads the comparison of every row over Rolling
// runs: each run compares the chunks that follow the cursor of a table, as
// many as one Rolling-th of them, and moves the cursor to where it stopped,
// back to the start after the last chunk. The cursor is a key, so the runs
// cover the table whatever the chunks are by then. A table that cannot be
// split is compared whole once every Rolling runs.

// RollingFile, in the output directory, keeps the cursors by mapping
// source.
const RollingFile = "rolling-cursors.json"

// RollingCursor is where the next rolling comparison of a table starts:
// the source text of the leading key, empty for the start, and the runs
// since the last whole comparison of a table that cannot be split. Bounds
// are the chunk boundaries the first run of a round split the table at,
// which the other runs of the round reuse instead of reading the key index
// whole again; the cursor is a key, so bounds that moved since only change
// the sizes of the parts.
type RollingCursor struct {
	Key    string   `json:"key,omitempty"`
	Runs   int      `json:"runs,omitempty"`
	Bounds []string `json:"bounds,omitempty"`
}

// rollingBounds returns the chunk boundaries a rolling round keeps for a
// table, converted; none at the start of a round.
func (r *runner) rollingBounds(t *table, source string) ([]types.Datum, []string, error) {
	cur := r.o.Cursors[source]
	if cur.Key == "" || len(cur.Bounds) == 0 {
		return nil, nil, nil
	}
	lead := t.cols[t.keys[0]]
	bounds := make([]types.Datum, len(cur.Bounds))
	for i, text := range cur.Bounds {
		d, err := lead.datum(t.sourceConv, sql.NullString{String: text, Valid: true}, true)
		if err != nil {
			return nil, nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "rolling bounds of "+source)
		}
		bounds[i] = d
	}
	return bounds, cur.Bounds, nil
}

// rollingSlice chooses the chunks of a job for this run of a rolling
// comparison, and sets where the next one starts.
func (r *runner) rollingSlice(j *job, bounds []types.Datum, texts []string) error {
	cur := r.o.Cursors[j.result.Source]
	n := r.o.Rolling
	if len(bounds) == 0 {
		// one chunk: whole, once every n runs
		next := RollingCursor{Runs: (cur.Runs + 1) % n}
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
	// first is the index of the first bound above the cursor
	first := 0
	var lo *types.Datum
	if cur.Key != "" {
		lead := j.scan.cols[j.scan.keys[0]]
		d, err := lead.datum(j.scan.sourceConv, sql.NullString{String: cur.Key, Valid: true}, true)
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
	// the chunks from the cursor: up to bounds[first], then on
	last := first + per - 1
	var cs []chunk
	prev := lo
	for i := first; i < len(bounds) && i < last; i++ {
		cs = append(cs, chunk{lo: prev, hi: &bounds[i]})
		prev = &bounds[i]
	}
	next := RollingCursor{}
	if last < len(bounds) {
		cs = append(cs, chunk{lo: prev, hi: &bounds[last]})
		next.Key, next.Bounds = texts[last], texts
	} else {
		// to the end of the table; the next run starts again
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

// LoadRolling reads the cursors in dir; none when the file is missing.
func LoadRolling(dir string) (map[string]RollingCursor, error) {
	path := filepath.Join(dir, RollingFile)
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return map[string]RollingCursor{}, nil
	}
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read "+path)
	}
	cursors := map[string]RollingCursor{}
	if err := json.Unmarshal(data, &cursors); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read "+path)
	}
	return cursors, nil
}

// MoveRolling moves the cursors of the tables compared equal, or not due,
// and keeps the others where they were, so that a slice that differs is
// compared again.
func MoveRolling(cursors map[string]RollingCursor, results []*Result) {
	for _, res := range results {
		if res.Rolling != nil && (res.NotDue || res.Equal()) {
			cursors[res.Source] = *res.Rolling
		}
	}
}

// SaveRolling writes the cursors in dir.
func SaveRolling(dir string, cursors map[string]RollingCursor) error {
	data, err := json.MarshalIndent(cursors, "", "  ")
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceDiff, err, "write "+RollingFile)
	}
	path := filepath.Join(dir, RollingFile)
	if err := os.WriteFile(path+".tmp", data, 0o644); err != nil {
		return errors.WrapError(errors.ErrExternalSourceDiff, err, "write "+path)
	}
	return errors.WrapError(errors.ErrExternalSourceDiff, os.Rename(path+".tmp", path), "write "+path)
}
