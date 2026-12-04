// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
)

// readOnlyGTIDSeed is an ephemeral exclusion set, not a persisted checkpoint
// or a physical snapshot. Start capture with auto-position before reading the
// snapshot; keep all later complete GTIDs until the window owner reconciles.
type readOnlyGTIDSeed struct {
	server   string
	executed gomysql.GTIDSet
}

func readGTIDSeed(ctx context.Context, db *sql.DB, expectedServer string) (*readOnlyGTIDSeed, error) {
	var server, executed, purged string
	if err := db.QueryRowContext(ctx, "SELECT @@server_uuid,@@GLOBAL.gtid_executed,@@GLOBAL.gtid_purged").Scan(&server, &executed, &purged); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if err := checkCheckpointServer(expectedServer, server); err != nil {
		return nil, err
	}
	set, err := parseWatermark(executed)
	if err != nil {
		return nil, err
	}
	if err := validateGTIDSeed(set, executed, purged); err != nil {
		return nil, err
	}
	return &readOnlyGTIDSeed{server: server, executed: set}, nil
}

// Run this again on the exact connection that will issue the GTID dump.
// The server must also reject any purge racing the subsequent dump command.
func validateGTIDSeed(seed gomysql.GTIDSet, executed, purged string) error {
	if seed == nil {
		return errUnsupported("GTID capture is missing its seed")
	}
	current, err := parseWatermark(executed)
	if err != nil {
		return err
	}
	removed, err := parseWatermark(purged)
	if err != nil {
		return err
	}
	if !current.Contain(seed) {
		return errPositionLost("GTID capture seed is not contained by the source executed set; source identity or history changed")
	}
	if !seed.Contain(removed) {
		return errPositionLost("GTID capture requires transactions already purged from the source")
	}
	return nil
}
