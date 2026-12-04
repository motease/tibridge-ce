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
	"context"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

type bindingProgress struct {
	rows, tables atomic.Int64
}

// prepareBases uses the same budget as the subsequent View snapshot. The
// phases do not overlap, so configuring N snapshot workers never starts 2N
// base reads. A failed read cancels its peers before this method returns.
func (r *runner) prepareBases(ctx context.Context, stage string,
	read func(context.Context, Dialect, *state, *bindingProgress) error,
) error {
	workers := max(1, min(r.cfg.SnapshotParallel.Workers, len(r.tables)))
	progress := &bindingProgress{}
	stop := progress.report(ctx, stage, workers, len(r.tables))
	defer stop()
	jobs := make(chan *state, len(r.tables))
	for _, t := range r.tables {
		jobs <- t
	}
	close(jobs)
	group, ctx := errgroup.WithContext(ctx)
	for range workers {
		group.Go(func() error {
			for t := range jobs {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := read(ctx, r.d, t, progress); err != nil {
					return err
				}
				progress.tables.Add(1)
			}
			return nil
		})
	}
	return group.Wait()
}

// report emits one bounded summary for the whole preparation phase, including
// while a source is still waiting for its first row. It never resembles a
// snapshot-write event consumed by the management service.
func (p *bindingProgress) report(ctx context.Context, stage string, workers, tables int) func() {
	start := time.Now()
	log.Info("watermark View capture prepares its base tables", zap.String("stage", stage),
		zap.Int("workers", workers), zap.Int("tables", tables))
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(tableProgressInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-ticker.C:
				elapsed := time.Since(start)
				rows := p.rows.Load()
				log.Info("watermark View capture preparation progress", zap.String("stage", stage),
					zap.Int64("rowsRead", rows), zap.Int64("tablesDone", p.tables.Load()),
					zap.Int("tables", tables), zap.Int("workers", workers),
					zap.Float64("rowsPerSecond", float64(rows)/elapsed.Seconds()), zap.Duration("duration", elapsed.Round(time.Second)))
			}
		}
	}()
	return func() { close(done); <-stopped }
}
