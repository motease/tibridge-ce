// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgreslogical

import (
	"context"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"go.uber.org/zap"
)

type snapshotJob struct {
	table  Table
	span   *snapshotBlockRange
	values *snapshotValueRange
}

// These are physical ranges of row versions in ONE imported MVCC snapshot,
// never logical row identities or resumable checkpoints. The final range is
// open ended: relation size is a planning hint, not a visibility boundary.
type snapshotBlockRange struct {
	lower, upper int64 // upper == 0 means unbounded
}

func (r snapshotBlockRange) predicate() string {
	p := fmt.Sprintf("ctid >= '(%d,0)'::pg_catalog.tid", r.lower)
	if r.upper > 0 {
		p += fmt.Sprintf(" AND ctid < '(%d,0)'::pg_catalog.tid", r.upper)
	}
	return p
}

func wholeSnapshotJobs(cfg Config) []snapshotJob {
	jobs := make([]snapshotJob, 0, len(snapshotObjects(cfg)))
	for _, table := range snapshotObjects(cfg) {
		jobs = append(jobs, snapshotJob{table: table})
	}
	return jobs
}

// planSnapshotJobs runs on the importing coordinator, with all DDL guards
// already held. Heap planning only reads catalog/size metadata and admits
// childless logged heaps without RLS. Views delegate their logical proof and
// bounded query planning to the adapter; inheritance remains a whole job.
func planSnapshotJobs(ctx context.Context, conn *pgconn.PgConn, cfg Config, snapshotID string) ([]snapshotJob, error) {
	whole := wholeSnapshotJobs(cfg)
	if cfg.SnapshotSlices <= 1 {
		return whole, nil
	}
	jobs := make([]snapshotJob, 0, len(whole))
	reasons := map[string]int{}
	sliced := 0
	valueSliced := 0
	views := map[uint32]bool{}
	for _, v := range cfg.Views {
		views[v.Table.OID] = true
	}
	for _, job := range whole {
		if _, ok := cfg.snapshotViewQueries[job.table.OID]; ok {
			jobs = append(jobs, job)
			reasons["prepared View query requires a whole read"]++
			continue
		}
		if views[job.table.OID] && cfg.PlanViewSnapshot != nil {
			plan, reason, err := cfg.PlanViewSnapshot(ctx, snapshotID, job.table, cfg.SnapshotSlices)
			if err != nil {
				return nil, err
			}
			if plan != nil {
				if err := plan.validate(cfg.SnapshotSlices); err != nil {
					return nil, err
				}
				for i := 0; i < len(plan.Bounds)+2; i++ {
					jobs = append(jobs, snapshotJob{table: job.table, values: &snapshotValueRange{plan: plan, index: i}})
				}
				valueSliced++
			} else {
				jobs = append(jobs, job)
				reasons[reason]++
			}
			continue
		}
		ranges, reason, err := planSnapshotRanges(ctx, conn, job.table, cfg.SnapshotSlices)
		if err != nil {
			return nil, err
		}
		if len(ranges) == 0 {
			jobs = append(jobs, job)
			reasons[reason]++
			continue
		}
		sliced++
		for _, span := range ranges {
			jobs = append(jobs, snapshotJob{table: job.table, span: &span})
		}
	}
	log.Info("postgres snapshot planned ranges", zap.Int("objects", len(whole)), zap.Int("slicedObjects", sliced+valueSliced), zap.Int("valueSlicedObjects", valueSliced),
		zap.Int("jobs", len(jobs)), zap.Int("maxSlices", cfg.SnapshotSlices), zap.Any("wholeReasons", reasons))
	return jobs, nil
}

func planSnapshotRanges(ctx context.Context, conn *pgconn.PgConn, table Table, slices int) ([]snapshotBlockRange, string, error) {
	if serverMajor(conn.ParameterStatus("server_version")) < 14 {
		return nil, "requires PostgreSQL 14 for TID range scans", nil
	}
	rows, err := query(ctx, conn, `SELECT c.relkind::text, c.relpersistence::text,
 c.relrowsecurity OR c.relforcerowsecurity, c.relhassubclass OR c.relispartition OR
 EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid),
 COALESCE(a.amname, ''), c.oid = $2::oid
 FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_am a ON a.oid=c.relam WHERE c.oid=$1::regclass`,
		table.quoted(), strconv.FormatUint(uint64(table.OID), 10))
	if err != nil {
		return nil, "", err
	}
	if len(rows) != 1 || rows[0][5] != "t" {
		return nil, "", errUnsupported("snapshot relation identity changed before planning ranges")
	}
	r := rows[0]
	if r[0] != "r" || r[1] != "p" || r[2] != "f" || r[3] != "f" || r[4] != "heap" {
		return nil, "not a childless logged heap without RLS", nil
	}
	rows, err = query(ctx, conn, `SELECT pg_catalog.pg_relation_size($1::regclass) / current_setting('block_size')::bigint`, table.quoted())
	if err != nil {
		return nil, "", err
	}
	blocks, err := strconv.ParseInt(rows[0][0], 10, 64)
	if err != nil || blocks < 0 || blocks > 1<<32-1 {
		return nil, "", errUnsupported("snapshot relation returned an invalid heap block count")
	}
	n := min(int64(slices), blocks)
	if n <= 1 {
		return nil, "fewer than two heap blocks", nil
	}
	ranges := make([]snapshotBlockRange, 0, n)
	for i := int64(0); i < n; i++ {
		span := snapshotBlockRange{lower: blocks * i / n}
		if i+1 < n {
			span.upper = blocks * (i + 1) / n
		}
		ranges = append(ranges, span)
	}
	return ranges, "", nil
}
