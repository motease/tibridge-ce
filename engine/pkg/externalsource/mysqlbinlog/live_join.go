// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

func joinCursor(p externalsource.Position, server string) (gate, bool) {
	s, file, pos, err := ParseStreamPosition(p)
	return gate{file: file, pos: pos}, err == nil && s == server && file != "" && pos >= 4
}

func (a *assembler) joinCovered(r externalsource.JoinReceipt) bool {
	if a.group != nil {
		return false
	}
	g, ok := joinCursor(r.Position, a.server)
	if !ok {
		return false
	}
	floor := gate{file: a.file, pos: a.end}
	if a.joinFloor != nil {
		schema, name, err := SplitTable(r.Instance)
		if err != nil {
			return false
		}
		key := a.captured.key(schema, name)
		if prior, exists := a.joinFloor[key]; exists {
			floor = prior
		} else {
			a.joinFloor[key] = floor
		}
	}
	return coversJoin(g, floor)
}

func coversJoin(end, floor gate) bool {
	order, err := comparePhysicalFiles(floor.file, end.file)
	return err == nil && (order < 0 || order == 0 && floor.pos <= end.pos)
}

// Filter before splitting/spilling a transaction. a.end still denotes the
// preceding complete group, even when the current group has several parts.
func (a *assembler) copiedByWorker(t *Table) bool {
	g, ok := a.joined[t]
	if !ok {
		return false
	}
	order, err := comparePhysicalFiles(a.file, g.file)
	if err == nil && (order < 0 || order == 0 && a.end < g.pos) {
		return true
	}
	delete(a.joined, t)
	return false
}

func (a *assembler) watchJoin(ctx context.Context, cfg *Config) (func(), error) {
	j := cfg.LiveJoin
	if j == nil {
		return func() {}, nil
	}
	a.joined = make(map[*Table]gate)
	a.joinFloor = map[string]gate{}
	a.lastWorkerWrite = gate{file: a.file, pos: a.end}
	for _, r := range j.Replay {
		g, ok := joinCursor(r.Position, a.server)
		if !ok {
			return nil, errPositionLost("MySQL table handoff belongs to a different server")
		}
		if _, err := comparePhysicalFiles(a.file, g.file); err != nil {
			return nil, err
		}
		schema, name, err := SplitTable(r.Rule.Source)
		if err != nil {
			return nil, err
		}
		t := a.captured.get(schema, name)
		if t == nil {
			return nil, errPositionLost("missing joined MySQL relation")
		}
		a.joined[t] = g
	}
	return j.Watch(ctx, func(ctx context.Context, r externalsource.JoinReceipt) (externalsource.JoinInstall, error) {
		tables, err := DescribeTables(ctx, cfg.DB, []string{r.Rule.Source})
		if err != nil {
			return nil, err
		}
		t := tables[0]
		if !strings.EqualFold(t.String(), r.Instance) {
			return nil, fmt.Errorf("MySQL table identity changed")
		}
		if cfg.History != nil {
			cursor, ok := joinCursor(j.Persisted().Position, cfg.ServerUUID)
			if !ok {
				return nil, fmt.Errorf("waiting for parent snapshot")
			}
			if err := cfg.History.Save(ctx, cursor.file, cursor.pos, tables); err != nil {
				return nil, err
			}
		}
		return func(r externalsource.JoinReceipt) {
			delete(a.joinFloor, a.captured.key(t.Schema, t.Name))
			a.captured.tables[a.captured.key(t.Schema, t.Name)] = t
			a.captured.schemas[a.captured.fold(t.Schema)] = true
			a.joined[t], _ = joinCursor(r.Position, a.server)
			cfg.Tables = append(cfg.Tables, t)
		}, nil
	}), nil
}

func (a *assembler) joinTick(cfg *Config) error {
	j := cfg.LiveJoin
	if j == nil || a.group != nil {
		return nil
	}
	cp := j.Persisted()
	g, ok := joinCursor(cp.Position, a.server)
	if !ok {
		return nil
	}
	if j.Worker() {
		if coversJoin(g, a.lastWorkerWrite) {
			return j.Offer(cp, cfg.Tables[0].String())
		}
		return nil
	}
	return j.Claim(a.joinCovered)
}
