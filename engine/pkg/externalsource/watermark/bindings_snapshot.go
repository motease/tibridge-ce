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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package watermark

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// BindingSnapshotStore streams independently compressed table images. The
// store publishes a complete manifest only after every new part is durable.
// A false value in tables reuses that table's published image; true rewrites
// it. Omitted tables are removed. Journal records retain their old encoding.
type BindingSnapshotStore interface {
	LoadSnapshot(ctx context.Context, upTo uint64,
		image func(table string, r io.Reader) error, journal func([]byte) error,
	) (found bool, err error)
	ReplaceSnapshot(ctx context.Context, seq uint64, tables map[string]bool,
		encode func(table string, w io.Writer) error,
	) (BindingSnapshotStats, error)
}

type BindingSnapshotStats struct {
	Bytes, Parts                                                   int64
	EncodeDuration, WriteDuration, CommitDuration, CleanupDuration time.Duration
}

type bindingHeader struct {
	Version int      `json:"version"`
	Columns []string `json:"columns"`
}

type bindingRecord struct {
	// Byte strings preserve binary keys/values that are not valid UTF-8.
	Key    []byte   `json:"key"`
	Values [][]byte `json:"values"`
	Flags  []uint8  `json:"flags"`
}

func bindingFlags(c externalsource.Column) uint8 {
	var f uint8
	if c.Null {
		f |= flagNull
	}
	if c.Key {
		f |= flagKey
	}
	if c.Raw {
		f |= flagRaw
	}
	if c.Bits {
		f |= flagBits
	}
	return f
}

func bindingColumn(name, value string, flags uint8) externalsource.Column {
	return externalsource.Column{Name: name, Value: value, Null: flags&flagNull != 0,
		Key: flags&flagKey != 0, Raw: flags&flagRaw != 0, Bits: flags&flagBits != 0}
}

// A table header stores column names once. Each following JSON record is one
// row, so neither encoding nor recovery needs a second complete JSON image.
func encodeBindingTable(ctx context.Context, dst io.Writer, rows map[string][]externalsource.Column, progress *bindingProgress) error {
	return encodeBindingRows(ctx, dst, func(visit func(string, []externalsource.Column) error) error {
		for key, cols := range rows {
			if err := visit(key, cols); err != nil {
				return err
			}
		}
		return nil
	}, progress)
}

func encodeBindingRows(ctx context.Context, dst io.Writer, each func(func(string, []externalsource.Column) error) error, progress *bindingProgress) error {
	header := bindingHeader{Version: 2}
	z, err := gzip.NewWriterLevel(dst, gzip.BestSpeed)
	if err != nil {
		return err
	}
	defer z.Close()
	buffer := bufio.NewWriterSize(z, 64<<10)
	encoder := json.NewEncoder(buffer)
	wroteHeader := false
	err = each(func(key string, cols []externalsource.Column) error {
		if !wroteHeader {
			for _, c := range bindingsOf(cols) {
				header.Columns = append(header.Columns, c.Name)
			}
			header.Columns = append(header.Columns, rowHashColumn)
			if err := encoder.Encode(header); err != nil {
				return err
			}
			wroteHeader = true
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(cols) > len(header.Columns) {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("inconsistent binding columns")
		}
		record := bindingRecord{Key: []byte(key), Values: make([][]byte, len(cols)), Flags: make([]uint8, len(cols))}
		for i, c := range cols {
			if c.Name != header.Columns[i] {
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("inconsistent binding column order")
			}
			record.Values[i], record.Flags[i] = []byte(c.Value), bindingFlags(c)
		}
		if err := encoder.Encode(record); err != nil {
			return err
		}
		if progress != nil {
			progress.rows.Add(1)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !wroteHeader {
		if err := encoder.Encode(header); err != nil {
			return err
		}
	}
	if err := buffer.Flush(); err != nil {
		return err
	}
	return z.Close()
}

func decodeBindingTable(src io.Reader) (map[string][]externalsource.Column, error) {
	z, err := gzip.NewReader(src)
	if err != nil {
		return nil, err
	}
	defer z.Close()
	decoder := json.NewDecoder(z)
	var header bindingHeader
	if err := decoder.Decode(&header); err != nil {
		return nil, err
	}
	if header.Version != 2 {
		return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("unsupported binding table version")
	}
	rows := map[string][]externalsource.Column{}
	for {
		var record bindingRecord
		if err := decoder.Decode(&record); err != nil {
			if err == io.EOF {
				return rows, nil
			}
			return nil, err
		}
		if len(record.Values) > len(header.Columns) || len(record.Flags) != len(record.Values) {
			return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid binding row")
		}
		key := string(record.Key)
		if _, exists := rows[key]; exists {
			return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("duplicate binding key")
		}
		cols := make([]externalsource.Column, len(record.Values))
		for i, value := range record.Values {
			cols[i] = bindingColumn(header.Columns[i], string(value), record.Flags[i])
		}
		rows[key] = cols
	}
}
