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
	"sort"
	"time"

	"github.com/pingcap/log"
	"go.uber.org/zap"
)

// CaptureState tells what a capture instance is to the source, as
// Config.Captures publishes it.
type CaptureState string

const (
	// CaptureReading instances hold changes the source reads, or reads again
	// after a restart from its checkpoint: they must be kept.
	CaptureReading CaptureState = "reading"
	// CaptureNext instances are the ones a table moves to at their start:
	// they must be kept.
	CaptureNext CaptureState = "next"
	// CaptureReleased instances were replaced by a newer one, and the
	// checkpoint passed the switch: the source never reads them again.
	CaptureReleased CaptureState = "released"
	// CaptureWaiting marks a table whose added columns need a new capture
	// instance while both slots are taken; it carries no instance.
	CaptureWaiting CaptureState = "waiting"
)

// CaptureUse is a capture instance of a captured table, or a slot it waits
// for.
type CaptureUse struct {
	// Table is SCHEMA.TABLE as the server names it.
	Table string
	// Instance is the capture instance; empty for CaptureWaiting.
	Instance string
	State    CaptureState
	// StartLSN is the start of the instance.
	StartLSN LSN
	// Detail names the instances that take both slots, for CaptureWaiting.
	Detail string
}

// waitRetryInterval is how often a table waiting for a free capture instance
// slot tries again.
const waitRetryInterval = 30 * time.Second

// releasedInstance is a capture instance a table no longer needs. Its start
// tells it from an instance enabled later under the same name.
type releasedInstance struct {
	table    *Table
	instance string
	start    LSN
}

// release records that t no longer needs the capture instance that started
// at start, which Captures publishes until it is gone.
func (cfg *Config) release(t *Table, instance string, start LSN) {
	for _, r := range cfg.released {
		if r.instance == instance && r.start == start {
			return
		}
	}
	cfg.released = append(cfg.released, releasedInstance{table: t, instance: instance, start: start})
	log.Info("mssql cdc released a capture instance it no longer reads; it still writes every change of the table "+
		"until it is disabled with sys.sp_cdc_disable_table, by a scheduler that knows no other reader needs it, or by a DBA",
		zap.Stringer("table", t), zap.String("captureInstance", instance))
}

// publishCaptures tells Config.Captures every capture instance the tables
// need, those they released and the slots they wait for. Released instances
// that are gone are forgotten.
func publishCaptures(ctx context.Context, cfg *Config) error {
	if cfg.Captures == nil {
		return nil
	}
	starts, err := instanceStarts(ctx, cfg)
	if err != nil {
		return err
	}
	var uses []CaptureUse
	add := func(t *Table, instance string, state CaptureState) {
		uses = append(uses, CaptureUse{Table: t.String(), Instance: instance, State: state, StartLSN: starts[instance]})
	}
	for _, t := range cfg.Tables {
		if t.CaptureInstance != "" {
			add(t, t.CaptureInstance, CaptureReading)
		}
		if t.switching != nil {
			add(t, t.switching.instance, CaptureNext)
		}
		if t.waiting != "" {
			uses = append(uses, CaptureUse{Table: t.String(), State: CaptureWaiting, Detail: t.waiting})
		}
	}
	// A replaced instance stays needed until the checkpoint passed the
	// switch. Replaced and released instances count while they exist: one
	// enabled later under the same name starts later.
	for _, r := range cfg.retiring {
		if starts[r.instance] == r.start {
			add(r.table, r.instance, CaptureReading)
		}
	}
	kept := cfg.released[:0]
	for _, r := range cfg.released {
		if start, ok := starts[r.instance]; ok && start == r.start {
			add(r.table, r.instance, CaptureReleased)
			kept = append(kept, r)
		}
	}
	cfg.released = kept
	return cfg.Captures(ctx, dedupeUses(uses))
}

// captureNeed orders the states of an instance listed twice: the one that
// keeps it wins.
var captureNeed = map[CaptureState]int{CaptureReading: 3, CaptureNext: 2, CaptureReleased: 1, CaptureWaiting: 0}

// dedupeUses sorts the uses by table and instance and keeps one of each,
// in the state that keeps it.
func dedupeUses(uses []CaptureUse) []CaptureUse {
	sort.SliceStable(uses, func(i, j int) bool {
		if uses[i].Table != uses[j].Table {
			return uses[i].Table < uses[j].Table
		}
		if uses[i].Instance != uses[j].Instance {
			return uses[i].Instance < uses[j].Instance
		}
		return captureNeed[uses[i].State] > captureNeed[uses[j].State]
	})
	out := uses[:0]
	for i, u := range uses {
		if i > 0 && u.Table == uses[i-1].Table && u.Instance == uses[i-1].Instance {
			continue
		}
		out = append(out, u)
	}
	return out
}

// instanceStarts reads the start LSN of every capture instance of the
// database.
func instanceStarts(ctx context.Context, cfg *Config) (map[string]LSN, error) {
	rows, err := cfg.DB.QueryContext(ctx, "SELECT capture_instance, start_lsn FROM cdc.change_tables")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	starts := make(map[string]LSN)
	for rows.Next() {
		var (
			name string
			b    []byte
		)
		if err := rows.Scan(&name, &b); err != nil {
			return nil, err
		}
		lsn, err := LSNFromBytes(b)
		if err != nil {
			return nil, err
		}
		starts[name] = lsn
	}
	return starts, rows.Err()
}

// retryWaiting tries again, every waitRetryInterval, to follow the columns
// ADD added to the tables that wait for a free capture instance slot, and to
// move the tables read without them to an instance another reader enabled;
// from is the position of the stream.
func retryWaiting(ctx context.Context, cfg *Config, from LSN) error {
	if time.Since(cfg.lastWaitRetry) < waitRetryInterval {
		return nil
	}
	cfg.lastWaitRetry = time.Now()
	for _, t := range cfg.Tables {
		if t.switching != nil {
			continue
		}
		var err error
		switch {
		case t.waiting != "":
			err = followAdd(ctx, cfg, t)
		case t.lacking:
			err = followPassively(ctx, cfg, t, from)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
