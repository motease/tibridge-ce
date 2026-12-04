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

package app

import (
	"context"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/snapshotstatus"
	"github.com/pingcap/ticdc/pkg/externalsource/watermark"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// prepareObjects runs prepare for the objects 0..n-1, named by name, on as
// many sessions at once as the snapshot reads with (--snapshot-concurrency),
// so that an object slow to describe, count or check does not hold back the
// others: the preparation takes as long as its slowest object, not as all of
// them. PostgreSQL prepares its catalog entries sequentially. The
// first error stops them all.
func prepareObjects(ctx context.Context, o *Options, d watermark.Dialect, router *externalsource.Router,
	mapping *externalsource.MappingConfig, what string, n int, name func(int) string,
	prepare func(ctx context.Context, i int) error,
) error {
	if n == 0 {
		return nil
	}
	workers := max(1, o.SnapshotConcurrency)
	if _, postgres := d.(*watermark.Postgres); postgres {
		workers = 1
	}
	if router != nil && mapping != nil {
		// Resolve keeps the rules of auto-mapped tables: resolved here,
		// they are only read by the objects prepared at once.
		for _, r := range mapping.Tables {
			_, _, _ = router.Resolve(r.Source)
		}
	}
	var (
		mu      sync.Mutex
		slowest string
		longest time.Duration
		began   = time.Now()
		// started tells when each object began, done how many ended
		started = make([]time.Time, n)
		done    int
	)
	// status is the state of the preparation (snapshotstatus): the object
	// prepared longest is the one still prepared longest, or once none is,
	// the one that took longest.
	status := func() snapshotstatus.Status {
		mu.Lock()
		defer mu.Unlock()
		p := &snapshotstatus.Prepare{Step: what, Objects: n, Done: done, Concurrency: workers,
			Slowest: slowest, SlowestSeconds: longest.Seconds()}
		var first time.Time
		for i, at := range started {
			if !at.IsZero() && (first.IsZero() || at.Before(first)) {
				p.Slowest, first = name(i), at
			}
		}
		if !first.IsZero() {
			p.SlowestSeconds = time.Since(first).Seconds()
		}
		return snapshotstatus.Status{Source: "watermark", Phase: snapshotstatus.PhasePreparing, Prepare: p, Objects: n,
			Workers: workers, StartedAt: snapshotstatus.Stamp(began), LastProgressAt: snapshotstatus.Stamp(began)}
	}
	snapshotstatus.Log(status())
	stop := make(chan struct{})
	ticking := make(chan struct{})
	go func() {
		defer close(ticking)
		ticker := time.NewTicker(snapshotstatus.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				snapshotstatus.Log(status())
			}
		}
	}()
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(workers)
	for i := 0; i < n; i++ {
		g.Go(func() error {
			start := time.Now()
			mu.Lock()
			started[i] = start
			mu.Unlock()
			err := prepare(gctx, i)
			took := time.Since(start)
			mu.Lock()
			started[i] = time.Time{}
			done++
			if took > longest {
				slowest, longest = name(i), took
			}
			mu.Unlock()
			return err
		})
	}
	err := g.Wait()
	close(stop)
	<-ticking
	if err != nil {
		return err
	}
	snapshotstatus.Log(status())
	log.Info("watermark applier prepared its objects", zap.String("step", what), zap.Int("objects", n),
		zap.Int("concurrency", workers), zap.Duration("elapsed", time.Since(began).Round(time.Millisecond)),
		zap.String("slowestObject", slowest), zap.Duration("slowestElapsed", longest.Round(time.Millisecond)))
	return nil
}
