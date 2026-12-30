// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Oracle has two frontiers: the last completely applied commit SCN and
// the oldest redo a restart still needs for an open transaction. Advancing
// the former alone does not make it safe to change the mining predicate.
type miningJoin struct {
	j         *externalsource.TableJoin
	warm      map[string]uint64
	through   map[string]uint64
	lastWrite uint64
}

func oracleJoinName(source string) (string, error) {
	owner, table, err := SplitTable(source)
	return owner + "." + table, err
}

func completeWindow(r externalsource.JoinReceipt) bool {
	return r.Position.File == positionFile && r.Position.Offset > 0 && r.End&maxOrdinal == heartbeatOrder && r.Position.Offset <= (r.End>>ordinalBits)+1
}

// The discovery goroutine owns the spare session until shutdown, including
// when a prepared handoff never commits. Only the mining loop updates reader.
type joinReaders struct {
	reader    *lobReader
	assembler *assembler
	existing  *sql.Conn
	spare     *sql.Conn
}

func (j *joinReaders) close() {
	if j.spare != nil {
		j.spare.Close()
	}
}

func (j *joinReaders) prepare(ctx context.Context, one Config) (func(), error) {
	lobs, extra, err := (&miner{cfg: one}).prepareLOBs(ctx)
	if err != nil {
		return nil, err
	}
	// Fusion tracks every transaction start before warm-up, so a table
	// read by key at commit can reuse that history. A regular reader may
	// not have retained the starts needed to decode its first LOB update.
	for _, lt := range lobs {
		if !one.Fusion || lt.mode != lobRead || extra == nil || j.assembler == nil {
			if extra != nil {
				extra.conn.Close()
			}
			return nil, fmt.Errorf("LOB capture requires a fixed-SCN reader and a commit-time key")
		}
	}
	if extra == nil {
		return func() {}, nil
	}
	conn := j.existing
	if conn == nil {
		if j.spare == nil {
			j.spare = extra.conn
		}
		conn = j.spare
	}
	if conn != extra.conn {
		extra.conn.Close()
	}
	return func() {
		j.reader.conn = conn
		maps.Copy(j.reader.tables, extra.tables)
		// Install the decoder and the commit-time read plan together on
		// the mining goroutine, only after ownership is durable.
		if len(lobs) > 0 {
			if j.assembler.lobs == nil {
				j.assembler.lobs = map[string]*lobTable{}
			}
			maps.Copy(j.assembler.lobs, lobs)
		}
	}, nil
}

func (m *miner) watchJoin(ctx context.Context, cfg *Config, asm *assembler, reader *lobReader, last uint64) (*miningJoin, func(), error) {
	j := cfg.LiveJoin
	if j == nil {
		return nil, func() {}, nil
	}
	h := &miningJoin{j: j, warm: map[string]uint64{}, through: map[string]uint64{}, lastWrite: last}
	for _, r := range j.Replay {
		name, err := oracleJoinName(r.Rule.Source)
		if err != nil || !completeWindow(r) || r.Instance != name {
			return nil, nil, errPositionLost("invalid Oracle table handoff")
		}
		h.through[asm.catalog+name] = r.End
	}
	if j.Worker() {
		return h, func() {}, nil
	}
	initial := *cfg
	readers := joinReaders{reader: reader, existing: reader.conn, assembler: asm}
	stop := j.Watch(ctx, func(ctx context.Context, r externalsource.JoinReceipt) (externalsource.JoinInstall, error) {
		name, err := oracleJoinName(r.Rule.Source)
		if err != nil || r.Instance != name || !completeWindow(r) {
			return nil, fmt.Errorf("invalid LogMiner boundary")
		}
		one := initial
		one.Tables = []string{name}
		one.IgnoreColumns = map[string][]string{name: r.Rule.IgnoreColumns}
		install, err := readers.prepare(ctx, one)
		if err != nil {
			return nil, err
		}
		return func(r externalsource.JoinReceipt) {
			install()
			delete(h.warm, name)
			h.through[asm.catalog+name] = r.End
			cfg.Tables = append(cfg.Tables, name)
			m.cfg.Tables = cfg.Tables
			asm.tracked[name] = struct{}{}
		}, nil
	})
	return h, func() { stop(); readers.close() }, nil
}

// While waiting, observe redo for the new table without adding it to
// the original assembler. Only the temporary worker may emit its rows.
func (h *miningJoin) observe(r minedRow) bool {
	if h == nil || len(h.warm) == 0 {
		return false
	}
	name := strings.ToUpper(r.Owner + "." + r.Table)
	if last, ok := h.warm[name]; ok {
		h.warm[name] = max(last, r.SCN)
		return true
	}
	return false
}

func (h *miningJoin) tick(m *miner, lo uint64) error {
	if h == nil {
		return nil
	}
	cp := h.j.Persisted()
	if cp.Position.File != positionFile {
		return nil
	}
	if h.j.Worker() {
		if cp.CommitSeq >= h.lastWrite && completeWindow(externalsource.JoinReceipt{End: cp.CommitSeq, Position: cp.Position}) {
			name, err := oracleJoinName(m.cfg.Tables[0])
			if err != nil {
				return err
			}
			return h.j.Offer(cp, name)
		}
		return nil
	}
	return h.j.Claim(func(r externalsource.JoinReceipt) bool {
		if !completeWindow(r) || lo == 0 {
			return false
		}
		last, ok := h.warm[r.Instance]
		if !ok {
			tables := append([]string(nil), m.cfg.Tables...)
			for name := range h.warm {
				tables = append(tables, name)
			}
			tables = append(tables, r.Instance)
			query, args, err := contentsQuery(m.cfg.PDB, tables, m.cfg.Views, m.queryStarts, "", nil)
			if err != nil {
				return false
			}
			if m.cfg.Fusion {
				query = fusionQuery(query)
			}
			m.query, m.args = query, args
			last = lo - 1
			h.warm[r.Instance] = last
		}
		return last < r.Position.Offset
	})
}
func (h *miningJoin) beforeApply(tx *externalsource.Txn) error {
	if h == nil {
		return nil
	}
	if h.j.Worker() {
		if err := h.j.Withdraw(); err != nil {
			return err
		}
		h.lastWrite = max(h.lastWrite, tx.CommitSeq)
	} else if len(h.through) > 0 {
		rows := tx.Rows[:0]
		for _, row := range tx.Rows {
			if tx.CommitSeq > h.through[row.SourceTable] {
				rows = append(rows, row)
			}
		}
		tx.Rows = rows
	}
	return nil
}
