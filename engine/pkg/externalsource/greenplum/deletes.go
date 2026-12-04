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
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// TargetKeys reads the keys of the target rows of a table, for the delete
// scan of ModeQuery.
type TargetKeys interface {
	// Keys returns up to limit keys of the target rows of t after the key
	// after (nil from the first), in the order of the target key. A key
	// holds the values of t.Key as source text: a bytea value in hex.
	Keys(ctx context.Context, t *Table, after []string, limit int) ([][]string, error)
}

// deleteScan finds the target rows whose source rows were deleted, which
// ModeQuery does not read otherwise. It pages through the keys of the
// target, asks the coordinator which of them no longer exist, and applies
// their deletes in the order of the polls. The target page is read before
// the source is asked, so a row the scan deletes was deleted in the source
// after the target had it; a row inserted again later has a newer
// incremental value, and the next poll, which comes after the delete,
// writes it again.
type deleteScan struct {
	keys     TargetKeys
	interval time.Duration
	// rows is the most keys checked between two polls, so that a scan of
	// large tables does not hold the polls back.
	rows int
	// table and after are where the scan goes on; next is when the next
	// round starts, once a round went over every table.
	table   int
	after   []string
	next    time.Time
	deleted int64
	checked int64
	started time.Time
}

// scanDeletes goes on with the delete scan for up to rows keys.
func (p *poller) scanDeletes(ctx context.Context) error {
	s := p.deletes
	if s == nil || time.Now().Before(s.next) {
		return nil
	}
	if s.table == 0 && s.after == nil {
		s.started, s.checked, s.deleted = time.Now(), 0, 0
	}
	for budget := s.rows; budget > 0; {
		t := p.tables[s.table]
		var keys [][]string
		var err error
		if !t.Whole {
			// a View refreshed as a whole deletes its own rows
			keys, err = s.keys.Keys(ctx, t, s.after, min(budget, p.cfg.SnapshotBatchRows))
		}
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			s.table, s.after = s.table+1, nil
			if s.table == len(p.tables) {
				log.Info("greenplum delete scan finished a round", zap.Int64("keysChecked", s.checked),
					zap.Int64("rowsDeleted", s.deleted), zap.Duration("duration", time.Since(s.started).Round(time.Millisecond)))
				s.table, s.next = 0, time.Now().Add(s.interval)
				return nil
			}
			continue
		}
		missing, err := p.missingKeys(ctx, t, keys)
		if err != nil {
			return err
		}
		if len(missing) > 0 {
			rows := make([]externalsource.RowChange, len(missing))
			for i, key := range missing {
				before := make([]externalsource.Column, len(t.Key))
				for j, name := range t.Key {
					before[j] = externalsource.Column{Name: name, Value: key[j], Key: true}
				}
				rows[i] = externalsource.RowChange{SourceTable: t.Source, Op: externalsource.OpDelete, Before: before}
			}
			p.seq++
			if _, err := p.sink.Apply(ctx, &externalsource.Txn{CommitSeq: p.seq, Position: queryPosition(p.seq), Rows: rows}); err != nil {
				return err
			}
			s.deleted += int64(len(missing))
		}
		s.checked += int64(len(keys))
		budget -= len(keys)
		s.after = keys[len(keys)-1]
	}
	return nil
}

// missingKeys returns the keys of which the table has no row. The keys,
// in the text of the target, are given to Greenplum as arrays of the key
// types: it prints them as it prints the keys of the rows it finds by them,
// which are compared in that text. The rows are found by "key = ANY(array)"
// through the planner of PostgreSQL, which looks the keys up in the index of
// the key on every segment; GPORCA, and any join, scan the whole table for
// every page of keys.
func (p *poller) missingKeys(ctx context.Context, t *Table, keys [][]string) ([][]string, error) {
	arrays := keyArrays(t, keys)
	printed, err := query(ctx, p.conn, printedKeysStatement(t), arrays...)
	if err != nil {
		return nil, err
	}
	if len(printed) != len(keys) {
		return nil, errors.ErrExternalSourceFeed.GenWithStackByArgs(fmt.Sprintf(
			"the delete scan gave %d keys of %s and got %d back", len(keys), t.Source, len(printed)))
	}
	if err := p.usePostgresPlanner(ctx, true); err != nil {
		return nil, err
	}
	rows, err := query(ctx, p.conn, existingKeysStatement(t), arrays...)
	if resetErr := p.usePostgresPlanner(ctx, false); err == nil {
		err = resetErr
	}
	if err != nil {
		return nil, err
	}
	exist := make(map[string]bool, len(rows))
	for _, r := range rows {
		exist[strings.Join(r, "\x00")] = true
	}
	var missing [][]string
	for i, r := range printed {
		if !exist[strings.Join(r, "\x00")] {
			missing = append(missing, keys[i])
		}
	}
	return missing, nil
}

// usePostgresPlanner turns GPORCA off for the statements of the delete scan,
// or back to the setting of the session, on a server that has it.
func (p *poller) usePostgresPlanner(ctx context.Context, on bool) error {
	if p.orca == nil {
		rows, err := query(ctx, p.conn, "SELECT count(*) FROM pg_settings WHERE name = 'optimizer'")
		if err != nil {
			return err
		}
		has := rows[0][0] == "1"
		p.orca = &has
	}
	if !*p.orca {
		return nil
	}
	stmt := "RESET optimizer"
	if on {
		stmt = "SET optimizer = off"
	}
	return p.conn.Exec(ctx, stmt).Close()
}

// keyArrays returns, for every key column, an array literal of the values
// of the keys.
func keyArrays(t *Table, keys [][]string) []string {
	arrays := make([]string, len(t.Key))
	for j, name := range t.Key {
		var b strings.Builder
		b.WriteByte('{')
		for i, key := range keys {
			if i > 0 {
				b.WriteByte(',')
			}
			v := key[j]
			if t.columnOIDs[name] == oidBytea {
				// the target prints bytes in hex
				v = `\x` + v
			}
			b.WriteByte('"')
			b.WriteString(strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(v))
			b.WriteByte('"')
		}
		b.WriteByte('}')
		arrays[j] = b.String()
	}
	return arrays
}

// printedKeysStatement prints the keys of keyArrays as Greenplum prints the
// key columns, in their order.
func printedKeysStatement(t *Table) string {
	params := make([]string, len(t.Key))
	for j := range t.Key {
		params[j] = "$" + strconv.Itoa(j+1) + "::" + t.keyTypes[j] + "[]"
	}
	return "SELECT * FROM unnest(" + strings.Join(params, ", ") + ")"
}

// existingKeysStatement selects the keys of the rows whose key columns are
// each among those of keyArrays: the rows of the keys, and with a key of
// several columns other rows too, which the comparison leaves out.
func existingKeysStatement(t *Table) string {
	names := make([]string, len(t.Key))
	conds := make([]string, len(t.Key))
	for j, name := range t.Key {
		names[j] = quoteIdent(name)
		conds[j] = names[j] + " = ANY($" + strconv.Itoa(j+1) + "::" + t.keyTypes[j] + "[])"
	}
	return "SELECT " + strings.Join(names, ", ") + " FROM " + t.quoted() + " WHERE " + strings.Join(conds, " AND ")
}
