// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"sort"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// parallelSnapshot assigns whole objects or proven key ranges to pinned readers.
// Only publication is serialized: the sink and flow need not be thread safe,
// and global sequence numbers reflect actual submission order. Each reader
// retains at most one batch while waiting for the common flow budget. An
// interrupted parallel copy always reconciles from a fresh task snapshot;
// table/key progress is diagnostic, never a promise that earlier objects ended.
func parallelSnapshot(ctx context.Context, cfg *Config, readers []*sql.Conn, pos position, seq uint64, f *flow) (uint64, error) {
	tables := append([]*Table(nil), cfg.snapshotTables()...)
	sort.Slice(tables, func(i, j int) bool { return tables[i].String() < tables[j].String() })
	jobs, err := planSnapshotJobs(ctx, readers[0], cfg, tables)
	if err != nil {
		return seq, err
	}
	pending := make(chan snapshotJob, len(jobs))
	for _, job := range jobs {
		pending <- job
	}
	close(pending)
	serial := make(chan struct{}, 1)
	var rowsRead int64
	publish := func(ctx context.Context, txn *externalsource.Txn, size int) error {
		select {
		case serial <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		defer func() { <-serial }()
		if err := ctx.Err(); err != nil {
			return err
		}
		if seq >= ^uint64(0)-1 {
			return errUnsupported("MySQL snapshot publication sequence overflow")
		}
		seq++
		txn.CommitSeq = seq
		if err := f.apply(ctx, txn, size); err != nil {
			return err
		}
		rowsRead += int64(len(txn.Rows))
		return nil
	}
	group, workCtx := errgroup.WithContext(ctx)
	started := time.Now()
	log.Info("mysql snapshot parallel copy started", zap.Int("workers", len(readers)), zap.Int("objects", len(tables)), zap.Int("jobs", len(jobs)))
	for _, conn := range readers {
		group.Go(func() error {
			previous := -1
			for job := range pending {
				index := job.index
				if err := workCtx.Err(); err != nil {
					return err
				}
				if previous >= 0 && previous != index {
					if err := cfg.SnapshotPacer.BetweenObjects(workCtx); err != nil {
						return err
					}
				}
				previous = index
				c := &copier{
					cfg: cfg, conn: conn, pos: pos, table: tables[index], index: index,
					publish: publish, predicate: job.predicate, start: started, lastLogged: started, total: tables[index].Rows,
				}
				if err := c.copy(workCtx, nil); err != nil {
					return err
				}
			}
			return nil
		})
	}
	// Cancellation joins queries and publishers before the caller rolls back
	// any reader or persists the completion boundary.
	err = group.Wait()
	if err == nil {
		log.Info("mysql snapshot parallel copy finished", zap.Int("workers", len(readers)), zap.Int("objects", len(tables)),
			zap.Int64("rows", rowsRead), zap.Duration("duration", time.Since(started)))
	}
	return seq, err
}
