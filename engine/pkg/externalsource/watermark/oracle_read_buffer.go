// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package watermark

import (
	"bufio"
	"context"
	"encoding/gob"
	"io"
	"os"
	"path/filepath"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

const oracleReadMemory = 8 << 20

type oracleReadRow struct {
	Columns []externalsource.Column
	Mark    string
}

// oracleReadBuffer preserves one query's order, binary values and watermark
// without retaining its connection across callbacks. Small reads need no file
// or serialization. Larger reads spill sequentially, without rerunning the SQL
// or changing its statement snapshot. This is scratch data, never a checkpoint.
type oracleReadBuffer struct {
	rows  []oracleReadRow
	bytes int64
	limit int64 // zero uses oracleReadMemory
	count int64
	file  *os.File
	out   *bufio.Writer
	enc   *gob.Encoder
}

func (b *oracleReadBuffer) append(cols []externalsource.Column, mark string) error {
	row := oracleReadRow{Columns: cols, Mark: mark}
	// Include slice growth and column/string headers, not just payload bytes.
	size := int64(128 + len(mark) + len(cols)*128)
	for _, c := range cols {
		size += int64(len(c.Name)) + int64(len(c.Value))
	}
	limit := b.limit
	if limit == 0 {
		limit = oracleReadMemory
	}
	if b.file == nil && b.bytes+size <= limit {
		b.rows = append(b.rows, row)
		b.bytes += size
		b.count++
		return nil
	}
	if b.file == nil {
		if err := b.spill(); err != nil {
			return err
		}
	}
	if err := b.encode(row); err != nil {
		return err
	}
	b.count++
	return nil
}

func (b *oracleReadBuffer) spill() error {
	dir := os.Getenv("TICDC_SOURCE_STATE_DIR")
	if dir == "" {
		cache, err := os.UserCacheDir()
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "locate Oracle read buffer directory")
		}
		dir = filepath.Join(cache, "ticdc")
	}
	if !filepath.IsAbs(dir) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("TICDC_SOURCE_STATE_DIR must be an absolute persistent directory")
	}
	dir = filepath.Join(dir, "watermark-reads")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "create Oracle read buffer directory")
	}
	file, err := os.CreateTemp(dir, "read-*")
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "create Oracle read buffer")
	}
	b.file = file
	// Unix keeps this open inode until Close/process exit, including a crash.
	// Windows may refuse unlinking an open file; close also removes its name.
	_ = os.Remove(file.Name())
	b.out = bufio.NewWriterSize(file, 256<<10)
	b.enc = gob.NewEncoder(b.out)
	for i := range b.rows {
		if err := b.encode(b.rows[i]); err != nil {
			return err
		}
		b.rows[i] = oracleReadRow{}
	}
	b.rows, b.bytes = nil, 0
	return nil
}

func (b *oracleReadBuffer) encode(row oracleReadRow) error {
	if err := b.enc.Encode(row); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "write Oracle read buffer")
	}
	return nil
}

func (b *oracleReadBuffer) replay(ctx context.Context, fn func([]externalsource.Column, string) error) error {
	var decoder *gob.Decoder
	if b.file != nil {
		if err := b.out.Flush(); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "flush Oracle read buffer")
		}
		if _, err := b.file.Seek(0, io.SeekStart); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "rewind Oracle read buffer")
		}
		decoder = gob.NewDecoder(bufio.NewReaderSize(b.file, 256<<10))
	}
	for i := int64(0); i < b.count; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var row oracleReadRow
		if decoder == nil {
			row, b.rows[i] = b.rows[i], oracleReadRow{}
		} else if err := decoder.Decode(&row); err != nil {
			// Even EOF is an error before the known row count: never accept a
			// truncated scan and advance its watermark past missing rows.
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle read buffer")
		}
		if err := fn(row.Columns, row.Mark); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (b *oracleReadBuffer) close() {
	b.rows = nil
	if b.file != nil {
		_ = b.file.Close()
		_ = os.Remove(b.file.Name())
		b.file = nil
	}
}
