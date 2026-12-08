// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package externalsource

import (
	"bytes"
	"encoding/gob"
	"io"
)

// EncodeBufferedTxn writes a single gob stream in row batches. The first
// value is a Txn, as in the original buffer format. Any following values
// contain only additional rows of that same commit.
func EncodeBufferedTxn(txn *Txn) (blocks [][]byte, size int64, err error) {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	rows := txn.Rows
	for {
		n := bufferedRowCount(rows)
		if len(blocks) == 0 {
			header := *txn
			header.Rows = rows[:n]
			err = enc.Encode(&header)
		} else {
			err = enc.Encode(rows[:n])
		}
		if err != nil {
			return nil, 0, err
		}
		blocks = append(blocks, buf.Bytes())
		size += int64(buf.Len())
		buf = bytes.Buffer{}
		rows = rows[n:]
		if len(rows) == 0 {
			return blocks, size, nil
		}
	}
}

func bufferedRowCount(rows []RowChange) int {
	const batchBytes = 4 << 20
	size := 0
	for i, row := range rows {
		size += 256 + len(row.SourceTable)
		for _, cols := range [][]Column{row.Before, row.After} {
			for _, col := range cols {
				size += 64 + len(col.Name) + len(col.Value)
			}
		}
		if size >= batchBytes {
			return i + 1
		}
	}
	return len(rows)
}

// DecodeBufferedTxn also accepts existing single-value gob records. The
// reader must end at the record boundary, not at the end of the whole queue.
func DecodeBufferedTxn(r io.Reader) (*Txn, error) {
	dec := gob.NewDecoder(r)
	var txn Txn
	if err := dec.Decode(&txn); err != nil {
		return nil, err
	}
	for {
		var rows []RowChange
		switch err := dec.Decode(&rows); err {
		case nil:
			txn.Rows = append(txn.Rows, rows...)
		case io.EOF:
			return &txn, nil
		default:
			return nil, err
		}
	}
}
