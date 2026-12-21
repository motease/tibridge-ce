// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mssqlcdc

import (
	"context"
	"fmt"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

func (cfg *Config) joinFrom(t *Table, from LSN) LSN {
	if floor, ok := cfg.joined[t]; ok && floor.Compare(from) > 0 {
		return floor
	}
	return from
}

// The parent checkpoint may precede creation of the new capture instance.
// Only the new reader starts at its own durable CDC boundary.
func (cfg *Config) restoreJoined(start LSN) error {
	if cfg.LiveJoin == nil {
		return nil
	}
	cfg.joined = make(map[*Table]LSN)
	for _, r := range cfg.LiveJoin.Replay {
		lsn, err := StreamingLSN(r.Position, cfg.DatabaseID)
		if err != nil {
			return err
		}
		// An ADD COLUMN transition may have legitimately retired this instance.
		if start.Compare(lsn) >= 0 {
			continue
		}
		var found bool
		for _, t := range cfg.Tables {
			if t.CaptureInstance == r.Instance {
				cfg.joined[t] = lsn
				found = true
				break
			}
		}
		if !found {
			return errPositionLost("joined SQL Server capture instance changed")
		}
	}
	return nil
}

func (cfg *Config) watchJoin(ctx context.Context) func() {
	j := cfg.LiveJoin
	return j.Watch(ctx, func(ctx context.Context, r externalsource.JoinReceipt) (externalsource.JoinInstall, error) {
		tables, err := DescribeBaseTables(ctx, cfg.DB, []string{r.Rule.Source})
		if err != nil {
			return nil, err
		}
		if _, err = EnsureCapture(ctx, cfg.DB, tables, false); err != nil {
			return nil, err
		}
		t := tables[0]
		if t.CaptureInstance != r.Instance {
			return nil, fmt.Errorf("SQL Server capture instance changed")
		}
		lsn, err := StreamingLSN(r.Position, cfg.DatabaseID)
		if err != nil {
			return nil, err
		}
		if err := checkValidity(ctx, cfg.DB, tables, lsn); err != nil {
			return nil, err
		}
		return func(r externalsource.JoinReceipt) {
			cfg.joined[t], _ = StreamingLSN(r.Position, cfg.DatabaseID)
			cfg.Tables = append(cfg.Tables, t)
			SizePool(cfg.DB, len(cfg.Tables))
			cfg.joinPublish = true
		}, nil
	})
}

func (cfg *Config) joinTick(ctx context.Context, from LSN) error {
	j := cfg.LiveJoin
	if j == nil {
		return nil
	}
	cp := j.Persisted()
	p, err := StreamingLSN(cp.Position, cfg.DatabaseID)
	if err != nil || p.IsZero() {
		return nil
	}
	if j.Worker() {
		t := cfg.Tables[0]
		if p == from && t.switching == nil && t.waiting == "" && t.CaptureInstance != "" {
			return j.Offer(cp, t.CaptureInstance)
		}
		return nil
	}
	if err := j.Claim(func(r externalsource.JoinReceipt) bool {
		lsn, err := StreamingLSN(r.Position, cfg.DatabaseID)
		return err == nil && lsn.Compare(from) >= 0
	}); err != nil {
		return err
	}
	if cfg.joinPublish {
		if err := publishCaptures(ctx, cfg); err != nil {
			return err
		}
		cfg.joinPublish = false
	}
	return nil
}
