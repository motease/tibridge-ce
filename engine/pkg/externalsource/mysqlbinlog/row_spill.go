// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"encoding/gob"
	"io"
	"os"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

type binlogRowSpill struct {
	file *os.File
	path string
	enc  *gob.Encoder
	rows int
}

func (g *group) spillRows() error {
	if g.spill == nil {
		f, err := os.CreateTemp("", "tibridge-binlog-rows-*")
		if err != nil {
			return err
		}
		// Unix releases the file even if the process is killed mid-transaction.
		g.spill = &binlogRowSpill{file: f, enc: gob.NewEncoder(f)}
		if err := os.Remove(f.Name()); err != nil {
			g.spill.path = f.Name()
		}
	}
	if err := g.spill.enc.Encode(g.rows); err != nil {
		return err
	}
	g.spill.rows += len(g.rows)
	g.rows, g.size = nil, 0
	return nil
}

func (g *group) restoreSpill() error {
	defer g.closeSpill()
	if _, err := g.spill.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	dec := gob.NewDecoder(g.spill.file)
	rows := make([]externalsource.RowChange, 0, g.spill.rows+len(g.rows))
	for len(rows) < g.spill.rows {
		// Decode directly into the unused (zeroed) tail.
		batch := rows[len(rows):]
		if err := dec.Decode(&batch); err != nil {
			return err
		}
		if len(batch) == 0 || len(batch) > g.spill.rows-len(rows) {
			return errUnsupported("invalid MySQL transaction spill row count")
		}
		rows = append(rows, batch...)
	}
	g.rows = append(rows, g.rows...)
	return nil
}

func (g *group) closeSpill() {
	if g.spill != nil {
		f := g.spill.file
		_ = f.Close()
		if g.spill.path != "" {
			_ = os.Remove(g.spill.path)
		}
		g.spill = nil
	}
}
