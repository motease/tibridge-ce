// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package externalsource

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestLiveJoinFence(t *testing.T) {
	for _, engine := range []string{"mysql", "oracle", "mssql"} {
		t.Run(engine, func(t *testing.T) {
			root := t.TempDir()
			id := "add_0123456789abcdef01234567"
			wmap := &MappingConfig{Tables: []TableRule{{Source: "s.t", TargetSchema: "d", TargetTable: "t"}}}
			worker, err := OpenTableJoin(root, id, engine, wmap)
			if err != nil {
				t.Fatal(err)
			}
			parent, err := OpenTableJoin(root, "", engine, &MappingConfig{})
			if err != nil {
				t.Fatal(err)
			}
			installed := 0
			parent.PrepareRoute = func(context.Context, TableRule) (func(), error) { return func() { installed++ }, nil }
			stop := parent.Watch(context.Background(), func(_ context.Context, r JoinReceipt) (JoinInstall, error) {
				return func(got JoinReceipt) {
					if got.End != 30 {
						t.Error("claimed stale checkpoint")
					}
				}, nil
			})
			defer stop()
			cp := Checkpoint{Position: Position{File: "native", Offset: 10}, CommitSeq: 20}
			if err := worker.Offer(cp, "instance"); err != nil {
				t.Fatal(err)
			}
			until := time.Now().Add(3 * time.Second)
			for !parent.Pending() && time.Now().Before(until) {
				time.Sleep(10 * time.Millisecond)
			}
			if !parent.Pending() {
				t.Fatal("offer was not discovered")
			}
			claim := func() {
				parent.next = time.Time{}
				if err := parent.Claim(func(r JoinReceipt) bool { return r.Position.Offset >= 12 }); err != nil {
					t.Fatal(err)
				}
			}
			claim()
			if installed != 0 {
				t.Fatal("early claim")
			}
			if err := worker.Withdraw(); err != nil {
				t.Fatal(err)
			}
			claim()
			cp.CommitSeq = 30
			cp.Position.Offset = 12
			if err := worker.Offer(cp, "instance"); err != nil {
				t.Fatal(err)
			}
			claim()
			claim()
			if installed != 1 {
				t.Fatalf("installations: %d", installed)
			}
			if err := worker.Withdraw(); !errors.Is(err, ErrTableJoined) {
				t.Fatal("writer not fenced", err)
			}
			if _, err := OpenTableJoin(root, id, engine, wmap); !errors.Is(err, ErrTableJoined) {
				t.Fatal("worker restarted")
			}
			m := &MappingConfig{}
			for i := 0; i < 2; i++ {
				recovery, err := OpenTableJoin(root, "", engine, m)
				if err != nil || len(m.Tables) != 1 || len(recovery.Replay) != 1 {
					t.Fatal("failed idempotent recovery", err)
				}
			}
			m.Tables[0].TargetTable = "other"
			if _, err := OpenTableJoin(root, "", engine, m); err == nil {
				t.Fatal("changed destination accepted")
			}
		})
	}
}
