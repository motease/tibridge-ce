// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0
package oraclediff

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/types"
)

// This is disposable scratch, never a recovery journal. A new attempt rereads
// the live target and the complete source before deciding what remains missing.
type rowKeySpool struct {
	file   *os.File
	buffer *bufio.Writer
}

func rowKeySpoolError(err error) error {
	return errors.WrapError(errors.ErrExternalSourceDiff, err, "stage snapshot row payloads")
}

func (rk *rowKeyCompare) spillMissing(value string) error {
	if rk.spool == nil {
		f, err := os.CreateTemp(rk.spillDir, "row-payload-*")
		if err != nil {
			return rowKeySpoolError(err)
		}
		rk.spool = &rowKeySpool{file: f, buffer: bufio.NewWriterSize(f, 128<<10)}
	}
	return rowKeySpoolError(json.NewEncoder(rk.spool.buffer).Encode(value))
}

func (rk *rowKeyCompare) sealMissing() error {
	if rk.spool == nil {
		return nil
	}
	if err := rk.spool.buffer.Flush(); err != nil {
		return rowKeySpoolError(err)
	}
	_, err := rk.spool.file.Seek(0, io.SeekStart)
	return rowKeySpoolError(err)
}

func (rk *rowKeyCompare) closeMissing() {
	if rk.spool != nil {
		rk.spool.file.Close()
		os.Remove(rk.spool.file.Name())
		rk.spool = nil
	}
}

func (rk *rowKeyCompare) missingLiteral(row []types.Datum) (string, error) {
	t := rk.t
	lits := make([]string, len(row))
	for k, c := range t.cols {
		lit, err := literal(c.target, row[k])
		if err != nil {
			return "", err
		}
		lits[k] = lit
	}
	lits[len(t.cols)] = quoteString(row[len(t.cols)].GetString())
	if t.exchange != nil {
		label := t.exchange.Values.Insert
		if rk.history {
			label = t.exchange.Values.History
		}
		lits = append(lits, quoteString(label))
	}
	return "(" + strings.Join(lits, ", ") + ")", nil
}

func (rk *rowKeyCompare) eachMissingBatch(ctx context.Context, write func([]string) error) error {
	var decoder *json.Decoder
	if rk.spool != nil {
		decoder = json.NewDecoder(bufio.NewReaderSize(rk.spool.file, 128<<10))
	}
	batch := make([]string, 0, rowKeyBatch)
	bytes := 0
	flush := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(batch) != 0 {
			if err := write(batch); err != nil {
				return err
			}
		}
		clear(batch)
		batch, bytes = batch[:0], 0
		return nil
	}
	for i := 0; i < rk.missingRows; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var value string
		var err error
		if decoder != nil {
			err = decoder.Decode(&value)
		} else if i < len(rk.missing) {
			value, err = rk.missingLiteral(rk.missing[i])
		} else {
			return errors.ErrExternalSourceDiff.GenWithStackByArgs("incomplete staged snapshot rows")
		}
		if err != nil {
			return rowKeySpoolError(err)
		}
		if len(batch) != 0 && (len(batch) == rowKeyBatch || bytes+len(value) > 8<<20) {
			if err := flush(); err != nil {
				return err
			}
		}
		batch = append(batch, value)
		bytes += len(value)
	}
	return flush()
}
