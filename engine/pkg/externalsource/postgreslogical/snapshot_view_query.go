// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgreslogical

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// SnapshotViewQuery is a trusted adapter's proven full-result query for one
// mapped View. The reader has already imported the common exported snapshot.
// Enter verifies that boundary and installs the query's session profile; its
// returned function restores the reader before another object can use it.
// Neither this query nor its snapshot identifier is a restart checkpoint.
type SnapshotViewQuery struct {
	Table Table
	Query string
	Enter func(context.Context, *pgconn.PgConn) (func(context.Context) error, error)
}

// SnapshotViewQueryFactory runs only for a new consistent copy, under source
// DDL guards while the supplied logical-slot snapshot remains exported. It
// must return immutable queries and a release function (also on partial
// failure). All readers are joined before release, including on error.
// setup bounds preparation; lifetime lasts through capture. In particular,
// long-lived target guard transactions must not inherit setup cancellation.
// Interrupted-copy reconciliation remains the ResumeSnapshot owner's job.
type SnapshotViewQueryFactory func(setup, lifetime context.Context, snapshot string) (map[uint32]SnapshotViewQuery, func(), error)

func validateSnapshotViewQueries(cfg Config) error {
	objects := make(map[uint32]Table)
	views := make(map[uint32]Table)
	for _, t := range snapshotObjects(cfg) {
		objects[t.OID] = t
	}
	for _, v := range cfg.Views {
		views[v.Table.OID] = v.Table
	}
	for oid, q := range cfg.snapshotViewQueries {
		if oid == 0 || oid != q.Table.OID || objects[oid] != q.Table || views[oid] != q.Table ||
			strings.TrimSpace(q.Query) == "" || q.Enter == nil {
			return errUnsupported("prepared snapshot query must identify a guarded mapped View and its reader session")
		}
	}
	return nil
}
