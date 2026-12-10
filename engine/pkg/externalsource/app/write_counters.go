// Copyright 2026 TenSafe, Inc.

package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/sink/writecounter"
	"go.uber.org/zap"
)

func (o *Options) startWriteCounters(ctx context.Context, db *sql.DB) (func(), error) {
	mysql := o.target().mysql()
	if !mysql {
		t, ok := o.target().(sqlTarget)
		if !ok || t.kind != targetPostgres {
			return nil, fmt.Errorf("committed write counters require a PostgreSQL or MySQL-compatible target")
		}
	}
	started := time.Now().UTC()
	if o.WriteCountersSince != "" {
		var err error
		started, err = time.Parse(time.RFC3339Nano, o.WriteCountersSince)
		if err != nil || started.After(time.Now()) {
			return nil, fmt.Errorf("committed write counter start must be a past RFC3339 timestamp")
		}
	}
	if err := writecounter.Start(ctx, db, o.CheckpointSchema, o.ApplierName, mysql, started); err != nil {
		return nil, fmt.Errorf("initialize committed write counters: %w", err)
	}
	report := func(parent context.Context) {
		ctx, cancel := context.WithTimeout(parent, 3*time.Second)
		defer cancel()
		snapshot, err := writecounter.Read(ctx, db, o.CheckpointSchema, o.ApplierName, mysql)
		if err == nil {
			var raw []byte
			raw, err = json.Marshal(snapshot)
			if err == nil {
				temp := o.WriteCountersFile + ".tmp"
				err = os.WriteFile(temp, raw, 0600)
				if err == nil {
					err = os.Rename(temp, o.WriteCountersFile)
				}
			}
		}
		if err != nil && ctx.Err() == nil {
			log.Warn("could not publish committed write counters", zap.Error(err))
		}
	}
	run, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		report(run)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-run.Done():
				return
			case <-ticker.C:
				report(run)
			}
		}
	}()
	return func() {
		cancel()
		<-done
		report(context.Background())
	}, nil
}
