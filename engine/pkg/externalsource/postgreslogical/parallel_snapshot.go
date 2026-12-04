// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgreslogical

import (
	"context"
	"strconv"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

func snapshotObjects(cfg Config) []Table {
	if len(cfg.Snapshot) > 0 {
		return cfg.Snapshot
	}
	return cfg.Tables
}

// Open and import every worker before the exporting replication session is
// released. The coordinator's transaction retains all DDL locks until every
// worker finishes; no independent current snapshot may substitute for this one.
func openSnapshotReaders(ctx context.Context, cfg Config, snapshotID string) (readers []*pgconn.PgConn, err error) {
	jobs := cfg.snapshotJobs
	if jobs == nil {
		jobs = wholeSnapshotJobs(cfg)
	}
	workers := min(cfg.SnapshotWorkers, len(jobs))
	if workers <= 1 {
		return nil, nil
	}
	defer func() {
		if err != nil {
			closeSnapshotReaders(readers)
		}
	}()
	for i := 0; i < workers; i++ {
		config := cfg.Conn.Copy()
		config.RuntimeParams["application_name"] += "-snapshot-" + strconv.Itoa(i+1)
		conn, e := pgconn.ConnectConfig(ctx, config)
		if e != nil {
			return readers, errors.WrapError(errors.ErrExternalSourceFeed, e, "connect PostgreSQL snapshot reader")
		}
		readers = append(readers, conn)
		if e := conn.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT "+quoteLiteral(snapshotID)).Close(); e != nil {
			return readers, errors.WrapError(errors.ErrExternalSourceFeed, e, "import parallel PostgreSQL snapshot")
		}
	}
	return readers, nil
}

func closeSnapshotReaders(readers []*pgconn.PgConn) {
	for _, conn := range readers {
		_ = conn.Close(context.Background())
	}
}

// snapshotSerialSink is the sole submission point for concurrent reader
// batches. Sink transformations need not be concurrency-safe, and checkpoint
// sequence numbers must reflect submission order across all initial objects.
// No extra buffered row queue is added: a slow sink backpressures the workers.
type snapshotSerialSink struct {
	externalsource.TxnSink
	gate chan struct{}
	seq  uint64
	lsn  pglogrepl.LSN
}

func (s *snapshotSerialSink) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	select {
	case s.gate <- struct{}{}:
	case <-ctx.Done():
		return false, ctx.Err()
	}
	defer func() { <-s.gate }()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if s.lsn <= 1 || s.seq >= uint64(s.lsn)-1 {
		return false, errUnsupported("parallel PostgreSQL snapshot batch sequence reaches its WAL boundary")
	}
	s.seq++
	txn.CommitSeq = s.seq
	return s.TxnSink.Apply(ctx, txn)
}

func parallelSnapshot(ctx context.Context, cfg Config, readers []*pgconn.PgConn, baseTypes map[uint32]uint32,
	boundary pglogrepl.LSN, sink externalsource.TxnSink,
) error {
	jobs := cfg.snapshotJobs
	if jobs == nil {
		jobs = wholeSnapshotJobs(cfg)
	}
	// A bounded metadata queue lets a fast reader take another range instead
	// of waiting for a statically assigned object's slow slices. Row batches
	// remain worker-local and are backpressured at the serial sink.
	pending := make(chan snapshotJob, len(jobs))
	for _, job := range jobs {
		pending <- job
	}
	close(pending)
	serial := &snapshotSerialSink{TxnSink: sink, gate: make(chan struct{}, 1), seq: 1, lsn: boundary}
	group, workCtx := errgroup.WithContext(ctx)
	started := time.Now()
	log.Info("postgres snapshot parallel copy started", zap.Int("workers", len(readers)), zap.Int("objects", len(snapshotObjects(cfg))),
		zap.Int("jobs", len(jobs)), zap.Stringer("streamFrom", boundary))
	for _, conn := range readers {
		group.Go(func() error {
			previous := uint32(0)
			for job := range pending {
				if err := workCtx.Err(); err != nil {
					return err
				}
				if previous != 0 && previous != job.table.OID {
					if err := cfg.SnapshotPacer.BetweenObjects(workCtx); err != nil {
						return err
					}
				}
				worker := cfg
				worker.Snapshot, worker.snapshotRange = []Table{job.table}, job.span
				worker.viewSnapshotRange = job.values
				if err := snapshot(workCtx, conn, worker, baseTypes, 1, boundary, serial); err != nil {
					return err
				}
				previous = job.table.OID
			}
			if err := conn.Exec(workCtx, "COMMIT").Close(); err != nil {
				return errors.WrapError(errors.ErrExternalSourceFeed, err, "finish parallel PostgreSQL snapshot reader")
			}
			return nil
		})
	}
	// Every query is joined before callers can close readers or acknowledge the
	// streaming boundary; one failure cancels the other readers and their waits.
	err := group.Wait()
	if err == nil {
		log.Info("postgres snapshot parallel copy finished", zap.Int("workers", len(readers)), zap.Int("objects", len(snapshotObjects(cfg))), zap.Int("jobs", len(jobs)),
			zap.Uint64("batches", serial.seq-1), zap.Duration("duration", time.Since(started)), zap.Stringer("streamFrom", boundary))
	}
	return err
}
