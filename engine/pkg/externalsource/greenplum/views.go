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

package greenplum

import (
	"context"
	"fmt"
	"hash/fnv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"go.uber.org/zap"
)

// viewRow is a row of a View as its last refresh read it.
type viewRow struct {
	hash uint64
	key  []string
}

// viewRows are the rows of a View by the text of their keys.
type viewRows map[string]viewRow

// viewState is the state of a View refreshed as a whole.
type viewState struct {
	// rows are those of the last refresh; nil when the applier has not
	// read the View since it started, and the target may hold rows that the
	// View no longer has.
	rows viewRows
	next time.Time
}

// fingerprint returns the key of a View row as text, its key values, and a
// hash of its values.
func fingerprint(t *Table, cols []externalsource.Column) (string, []string, uint64) {
	h := fnv.New64a()
	key := make([]string, len(t.Key))
	for _, c := range cols {
		v := c.Value
		if c.Null {
			v = "\x01"
		}
		_, _ = h.Write([]byte(v))
		_, _ = h.Write([]byte{0})
		for i, k := range t.Key {
			if c.Name == k {
				key[i] = v
			}
		}
	}
	return strings.Join(key, "\x00"), key, h.Sum64()
}

// refreshViews refreshes the Views refreshed as a whole that are due.
func (p *poller) refreshViews(ctx context.Context) error {
	for _, t := range p.tables {
		state := p.views[t.Source]
		if state == nil || time.Now().Before(state.next) {
			continue
		}
		if err := p.refreshView(ctx, t, state); err != nil {
			return err
		}
		state.next = time.Now().Add(p.cfg.ViewRefreshInterval)
	}
	return nil
}

// refreshView reads a View in one statement, under one distributed
// snapshot, and writes the rows that differ from its last refresh: new and
// changed rows are written whole, and the keys the View no longer returns
// are deleted. The first refresh after a start writes every row, and
// deletes the target rows of keys that the View does not have.
func (p *poller) refreshView(ctx context.Context, t *Table, state *viewState) error {
	start := time.Now()
	names := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		names[i] = quoteIdent(c.Name)
	}
	rr := p.conn.ExecParams(ctx, "SELECT "+strings.Join(names, ", ")+" FROM "+t.quoted(), nil, nil, nil, []int16{0})
	fields := rr.FieldDescriptions()
	rows := make(viewRows, len(state.rows))
	var (
		batch          []externalsource.RowChange
		written, total int
	)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		p.seq++
		if _, err := p.sink.Apply(ctx, &externalsource.Txn{CommitSeq: p.seq, Position: queryPosition(p.seq), Rows: batch}); err != nil {
			return err
		}
		written += len(batch)
		batch = nil
		return nil
	}
	for rr.NextRow() {
		cols, err := rowColumns(t, fields, rr.Values(), p.baseTypes)
		if err != nil {
			_, _ = rr.Close()
			return err
		}
		total++
		if p.cfg.ViewMaxRows > 0 && total > p.cfg.ViewMaxRows {
			_, _ = rr.Close()
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"View %s has more than %d rows, which --view-whole-max-rows allows a View refreshed as a whole",
				t.Source, p.cfg.ViewMaxRows))
		}
		text, key, hash := fingerprint(t, cols)
		if _, dup := rows[text]; dup {
			_, _ = rr.Close()
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"View %s returns two rows of key %s=%s; the key of its mapping rule must identify its rows",
				t.Source, strings.Join(t.Key, ","), strings.Join(key, ",")))
		}
		rows[text] = viewRow{hash: hash, key: key}
		if old, ok := state.rows[text]; ok && old.hash == hash {
			continue
		}
		batch = append(batch, externalsource.RowChange{SourceTable: t.Source, Op: externalsource.OpInsert, After: cols})
		if len(batch) >= p.cfg.SnapshotBatchRows {
			if err := flush(); err != nil {
				_, _ = rr.Close()
				return err
			}
		}
	}
	if _, err := rr.Close(); err != nil {
		return err
	}
	deleted := 0
	for text, old := range state.rows {
		if _, ok := rows[text]; ok {
			continue
		}
		batch = append(batch, deleteRow(t, old.key))
		deleted++
		if len(batch) >= p.cfg.SnapshotBatchRows {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if state.rows == nil {
		n, err := p.deleteStaleTargetRows(ctx, t, rows)
		if err != nil {
			return err
		}
		deleted += n
	}
	state.rows = rows
	log.Info("greenplum View refreshed", zap.String("view", t.Source), zap.Int("rows", total),
		zap.Int("rowsWritten", written-deleted), zap.Int("keysDeleted", deleted),
		zap.Duration("duration", time.Since(start).Round(time.Millisecond)))
	return nil
}

// deleteStaleTargetRows deletes the target rows of a View whose keys the
// View does not have. The target keys print in the format of the target,
// which can differ from that of Greenplum, so a key not found by its text
// is only a candidate: the coordinator tells whether the View has it.
func (p *poller) deleteStaleTargetRows(ctx context.Context, t *Table, rows viewRows) (int, error) {
	if p.cfg.TargetKeys == nil {
		return 0, nil
	}
	deleted := 0
	var after []string
	for {
		keys, err := p.cfg.TargetKeys.Keys(ctx, t, after, p.cfg.SnapshotBatchRows)
		if err != nil || len(keys) == 0 {
			return deleted, err
		}
		after = keys[len(keys)-1]
		var candidates [][]string
		for _, key := range keys {
			if _, ok := rows[strings.Join(key, "\x00")]; !ok {
				candidates = append(candidates, key)
			}
		}
		if len(candidates) == 0 {
			continue
		}
		missing, err := p.missingKeys(ctx, t, candidates)
		if err != nil || len(missing) == 0 {
			if err != nil {
				return deleted, err
			}
			continue
		}
		batch := make([]externalsource.RowChange, len(missing))
		for i, key := range missing {
			batch[i] = deleteRow(t, key)
		}
		p.seq++
		if _, err := p.sink.Apply(ctx, &externalsource.Txn{CommitSeq: p.seq, Position: queryPosition(p.seq), Rows: batch}); err != nil {
			return deleted, err
		}
		deleted += len(missing)
	}
}

// deleteRow is the delete of the row of a key.
func deleteRow(t *Table, key []string) externalsource.RowChange {
	before := make([]externalsource.Column, len(t.Key))
	for i, name := range t.Key {
		before[i] = externalsource.Column{Name: name, Value: key[i], Key: true}
		if key[i] == "\x01" {
			before[i] = externalsource.Column{Name: name, Null: true, Key: true}
		}
	}
	return externalsource.RowChange{SourceTable: t.Source, Op: externalsource.OpDelete, Before: before}
}

// checkViews fails when a View was replaced or dropped: its rows follow
// another definition, which the target table may not fit.
func (p *poller) checkViews(ctx context.Context) error {
	for _, t := range p.tables {
		if !t.View {
			continue
		}
		definition, err := postgreslogical.ViewDefinition(ctx, p.conn, t.OID)
		if err != nil {
			return err
		}
		if definition != t.Definition {
			what := "replaced"
			if definition == "" {
				what = "dropped"
			}
			return errSchema(fmt.Sprintf("View %s was %s; with its definition back the applier resumes, "+
				"to follow the new one, fit the target table and take a new snapshot", t.Source, what))
		}
	}
	return nil
}

// viewStates starts the state of the Views refreshed as a whole: from the
// rows of a snapshot, or empty after a restart.
func viewStates(tables []*Table, snapshot map[string]viewRows, interval time.Duration) map[string]*viewState {
	states := make(map[string]*viewState)
	for _, t := range tables {
		if !t.Whole {
			continue
		}
		state := &viewState{}
		if rows, ok := snapshot[t.Source]; ok {
			state.rows, state.next = rows, time.Now().Add(interval)
		}
		states[t.Source] = state
	}
	return states
}
