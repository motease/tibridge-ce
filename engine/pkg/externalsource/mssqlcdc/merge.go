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

package mssqlcdc

import (
	"context"
	"fmt"
	"strconv"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// readWindow reads the changes of every captured table in (from, to], merges
// them into transactions by commit LSN and applies them in commit order. A
// transaction of more than MaxTxnRows rows is applied in parts whose
// positions stay at the window start, so a restart replays the whole window.
// It ends with a heartbeat at to when no transaction committed there, unless
// heartbeat is false: a capture instance switch at to must happen first. It
// returns the last CommitSeq and how many transactions it applied.
func readWindow(ctx context.Context, cfg *Config, from, to LSN, seq uint64, f *flow, commits []commit, heartbeat bool) (uint64, int, error) {
	times := make(map[LSN]string, len(commits))
	for _, c := range commits {
		times[c.lsn] = c.time
	}
	readers := make([]*changeReader, 0, len(cfg.Tables))
	defer func() {
		for _, r := range readers {
			r.close()
		}
	}()
	// Every reader holds a result set on its own connection while the window
	// is merged.
	for _, t := range cfg.Tables {
		begin := cfg.joinFrom(t, from)
		if begin.Compare(to) >= 0 {
			continue
		}
		r, err := newChangeReader(ctx, cfg, t, begin, to)
		if err != nil {
			return seq, 0, err
		}
		readers = append(readers, r)
	}
	var (
		emitted int
		last    LSN
		txn     struct {
			open      bool
			lsn       LSN
			rows      []externalsource.RowChange
			size      int
			parts     int
			wholeCost int
		}
	)
	apply := func(final bool) error {
		seq++
		t := &externalsource.Txn{
			CommitSeq:      seq,
			Position:       StreamPosition(cfg.DatabaseID, from),
			SourceCommitID: txn.lsn.String(),
			CommitTime:     times[txn.lsn],
			Rows:           txn.rows,
			// a restart reads the window again, the parts of a transaction
			// alike
			ID: txn.lsn.String() + "/" + strconv.Itoa(txn.parts),
		}
		if final {
			t.Position = StreamPosition(cfg.DatabaseID, txn.lsn)
		}
		if err := cfg.gate(t); err != nil {
			return err
		}
		if err := f.apply(ctx, t, txn.size); err != nil {
			return err
		}
		last = txn.lsn
		txn.rows, txn.size, txn.wholeCost = nil, 0, 0
		if final {
			emitted++
			txn.open, txn.parts = false, 0
		} else {
			txn.parts++
		}
		return nil
	}
	for {
		var r *changeReader
		for _, candidate := range readers {
			if candidate.cur == nil {
				continue
			}
			if r == nil || less(candidate.cur, r.cur) {
				r = candidate
			}
		}
		if r == nil {
			break
		}
		if txn.open && r.cur.lsn != txn.lsn {
			if err := apply(true); err != nil {
				return seq, emitted, err
			}
		}
		if !txn.open {
			txn.open, txn.lsn = true, r.cur.lsn
		}
		row, size, err := nextRow(r)
		if err != nil {
			return seq, emitted, err
		}
		rowBytes := size + rowCost + 64*(len(row.Before)+len(row.After))
		if cfg.WholeTxnRows > 0 && len(txn.rows)+1 > cfg.WholeTxnRows || cfg.WholeTxnBytes > 0 && txn.wholeCost+rowBytes > cfg.WholeTxnBytes {
			return seq, emitted, errPositionLost("SQL Server transaction exceeds whole-transaction budget; no partial transaction was published")
		}
		if cfg.CompleteTxnBytes > 0 {
			size += len(row.SourceTable) + 64
			for _, cols := range [][]externalsource.Column{row.Before, row.After} {
				for _, col := range cols {
					size += len(col.Name) + 32
				}
			}
		}
		if cfg.CompleteTxnBytes > 0 && (txn.size+size+256*(len(txn.rows)+1) > cfg.CompleteTxnBytes ||
			cfg.MaxTxnRows > 0 && len(txn.rows) >= cfg.MaxTxnRows) {
			return seq, emitted, errPositionLost("complete transaction exceeds shared capture limit; increase the configured transaction budget")
		}
		txn.rows = append(txn.rows, row)
		txn.size += size
		txn.wholeCost += rowBytes
		if cfg.CompleteTxnBytes == 0 && cfg.MaxTxnRows > 0 && len(txn.rows) >= cfg.MaxTxnRows {
			if err := apply(false); err != nil {
				return seq, emitted, err
			}
		}
	}
	if txn.open {
		if err := apply(true); err != nil {
			return seq, emitted, err
		}
	}
	if heartbeat && last.Compare(to) < 0 {
		// The checkpoint passes commits that changed no captured table.
		seq++
		if err := f.apply(ctx, &externalsource.Txn{CommitSeq: seq, Position: StreamPosition(cfg.DatabaseID, to)}, 0); err != nil {
			return seq, emitted, err
		}
	}
	return seq, emitted, nil
}

// nextRow turns the current change of r into a row change and advances it;
// an update pairs its before image with the following after image.
func nextRow(r *changeReader) (externalsource.RowChange, int, error) {
	c := r.cur
	row := externalsource.RowChange{SourceTable: r.t.source()}
	size := c.size
	switch c.op {
	case opInsert:
		row.Op, row.After = externalsource.OpInsert, c.cols
	case opDelete:
		row.Op, row.Before = externalsource.OpDelete, c.cols
	case opUpdateBefore:
		if err := r.advance(); err != nil {
			return row, 0, err
		}
		after := r.cur
		if after == nil || after.op != opUpdateAfter || after.lsn != c.lsn || after.seqval != c.seqval {
			return row, 0, errPositionLost(fmt.Sprintf(
				"change table %s holds an update of %s without its after image", r.t.CaptureInstance, r.t))
		}
		row.Op, row.Before, row.After = externalsource.OpUpdate, c.cols, after.cols
		size += after.size
	default:
		return row, 0, errPositionLost(fmt.Sprintf(
			"change table %s holds operation %d of %s, which no fn_cdc_get_all_changes row uses", r.t.CaptureInstance, c.op, r.t))
	}
	return row, size, r.advance()
}
