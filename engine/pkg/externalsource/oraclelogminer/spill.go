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

package oraclelogminer

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"io"
	"os"
	"path/filepath"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// defaultSpillRows bounds the in-memory tail of one open transaction. Rows
// beyond it are spilled to a temporary file, so a transaction can grow without
// bounding memory. The spill is a pure memory optimization: a restart re-mines
// the transaction from redo, never from the spill file.
const defaultSpillRows = 20000

// spilledRow is one row of an open transaction, spillable to disk. UndoneAt is
// the SCN of the rollback that reversed the row, 0 when the row stands.
type spilledRow struct {
	Row      externalsource.RowChange `json:"row"`
	RowID    string                   `json:"row_id"`
	SCN      uint64                   `json:"scn"`
	UndoneAt uint64                   `json:"undone_at,omitempty"`
}

// persistedSpilledRow uses the same byte-safe row encoding as the journal.
// Spill files are temporary and are never used for restart recovery.
type persistedSpilledRow struct {
	Rows     journalRows `json:"rows"`
	RowID    string      `json:"row_id"`
	SCN      uint64      `json:"scn"`
	UndoneAt uint64      `json:"undone_at,omitempty"`
}

// txnSpillFile is one transaction's append-only spill file: each record is a
// 4-byte big-endian length prefix followed by the JSON of a persistedSpilledRow.
type txnSpillFile struct {
	path string
	w    *os.File
	bw   *bufio.Writer
}

func (f *txnSpillFile) append(r spilledRow) error {
	data, err := json.Marshal(persistedSpilledRow{Rows: journalRows{r.Row}, RowID: r.RowID, SCN: r.SCN, UndoneAt: r.UndoneAt})
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle transaction spill row")
	}
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(data)))
	if _, err := f.bw.Write(n[:]); err != nil {
		return err
	}
	_, err = f.bw.Write(data)
	return err
}

func (f *txnSpillFile) readAll() ([]spilledRow, error) {
	if err := f.bw.Flush(); err != nil {
		return nil, err
	}
	rf, err := os.Open(f.path)
	if err != nil {
		return nil, err
	}
	defer rf.Close()
	var out []spilledRow
	for {
		var n [4]byte
		if _, err := io.ReadFull(rf, n[:]); err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
		data := make([]byte, binary.BigEndian.Uint32(n[:]))
		if _, err := io.ReadFull(rf, data); err != nil {
			return nil, err
		}
		var r persistedSpilledRow
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode Oracle transaction spill row")
		}
		if len(r.Rows) != 1 {
			return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("Oracle transaction spill record requires one row")
		}
		out = append(out, spilledRow{Row: r.Rows[0], RowID: r.RowID, SCN: r.SCN, UndoneAt: r.UndoneAt})
	}
	return out, nil
}

func (f *txnSpillFile) close() {
	if f.bw != nil {
		_ = f.bw.Flush()
	}
	if f.w != nil {
		_ = f.w.Close()
	}
	_ = os.Remove(f.path)
}

// txnRows is the bounded-memory sequence of one open transaction's rows. The
// last spillRows rows stay in hot memory; older rows are spilled to a file.
// Mutations that reach past the hot tail materialize the sequence, mutate, and
// restore it: the common case (append, and fills/undo on the tail) never
// touches disk.
type txnRows struct {
	spillRows int
	dir       string
	file      *txnSpillFile
	hot       []spilledRow
	spilled   int
}

func newTxnRows(spillRows int) *txnRows {
	if spillRows <= 0 {
		spillRows = defaultSpillRows
	}
	return &txnRows{spillRows: spillRows}
}

// newTxnRowsFrom rebuilds a txnRows from its four aligned slices, as the
// journal restores an open transaction.
func newTxnRowsFrom(rows []externalsource.RowChange, rowIDs []string, scns, undoneAt []uint64, spillRows int) (*txnRows, error) {
	t := newTxnRows(spillRows)
	s := make([]spilledRow, len(rows))
	for i := range rows {
		ua := uint64(0)
		if i < len(undoneAt) {
			ua = undoneAt[i]
		}
		s[i] = spilledRow{Row: rows[i], RowID: rowIDs[i], SCN: scns[i], UndoneAt: ua}
	}
	if err := t.restoreRows(s); err != nil {
		t.close()
		return nil, err
	}
	return t, nil
}

func (t *txnRows) append(row externalsource.RowChange, rowID string, scn uint64) error {
	t.hot = append(t.hot, spilledRow{Row: row, RowID: rowID, SCN: scn})
	if t.spillRows > 0 && len(t.hot) > t.spillRows {
		return t.flushOldest()
	}
	return nil
}

func (t *txnRows) flushOldest() error {
	if t.file == nil {
		if err := t.open(); err != nil {
			return err
		}
	}
	if err := t.file.append(t.hot[0]); err != nil {
		return err
	}
	t.hot = t.hot[1:]
	t.spilled++
	return nil
}

func (t *txnRows) open() error {
	dir, err := os.MkdirTemp("", "ticdc-logminer-txn-")
	if err != nil {
		return err
	}
	path := filepath.Join(dir, "txn.spill")
	f, err := os.Create(path)
	if err != nil {
		_ = os.RemoveAll(dir)
		return err
	}
	t.dir = dir
	t.file = &txnSpillFile{path: path, w: f, bw: bufio.NewWriterSize(f, 1<<20)}
	return nil
}

func (t *txnRows) len() int { return t.spilled + len(t.hot) }

// snapshot materializes the full sequence in order, spilled first then hot.
func (t *txnRows) snapshot() ([]spilledRow, error) {
	out := make([]spilledRow, 0, t.len())
	if t.file != nil {
		sp, err := t.file.readAll()
		if err != nil {
			return nil, err
		}
		out = append(out, sp...)
	}
	out = append(out, t.hot...)
	return out, nil
}

// restoreRows replaces the sequence with rows, closing the old spill file and
// re-spilling the prefix so hot stays bounded.
func (t *txnRows) restoreRows(rows []spilledRow) error {
	t.reset()
	t.hot = append(t.hot, rows...)
	for len(t.hot) > t.spillRows {
		if err := t.flushOldest(); err != nil {
			return err
		}
	}
	return nil
}

func (t *txnRows) reset() {
	if t.file != nil {
		t.file.close()
		t.file = nil
	}
	if t.dir != "" {
		_ = os.RemoveAll(t.dir)
		t.dir = ""
	}
	t.hot = nil
	t.spilled = 0
}

func (t *txnRows) close() { t.reset() }
