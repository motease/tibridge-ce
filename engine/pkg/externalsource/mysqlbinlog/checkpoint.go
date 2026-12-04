// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// ValidateCheckpoint checks a standalone capture before its View preparation
// can read results or change state. Run repeats the checks at execution time.
// An interrupted consistent snapshot deliberately establishes a new boundary:
// its target reconciliation does not require the expired old Binlog file.
func ValidateCheckpoint(ctx context.Context, db *sql.DB, server string, checkpoint externalsource.Position, consistent bool) error {
	pos, err := decodePosition(checkpoint)
	if err != nil {
		return err
	}
	if err := checkCheckpointServer(pos.server, server); err != nil {
		return err
	}
	if pos.consistent && !consistent {
		return errUnsupported("an interrupted consistent snapshot requires --mysql-consistent-snapshot; it cannot use legacy resume")
	}
	if pos.consistent && pos.snapshot != nil && consistent {
		return nil
	}
	return checkBinlogFile(ctx, db, pos.file, pos.pos)
}

// ValidateOceanBaseCheckpoint checks the instance UUID and retained position on the same connection.
func ValidateOceanBaseCheckpoint(ctx context.Context, db *sql.DB, server string, checkpoint externalsource.Position) error {
	pos, err := decodePosition(checkpoint)
	if err != nil {
		return err
	}
	if err := checkCheckpointServer(pos.server, server); err != nil {
		return err
	}
	if pos.consistent {
		return errUnsupported("an OceanBase checkpoint cannot resume a MySQL consistent snapshot")
	}
	return checkOceanBaseBinlogFile(ctx, db, server, pos.file, pos.pos)
}

func checkOceanBaseBinlogFile(ctx context.Context, db *sql.DB, expected, file string, offset uint32) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return errors.WrapError(errors.ErrMySQLConnectionError, err, "connect dedicated OceanBase Binlog instance")
	}
	defer conn.Close()
	var actual string
	if err := conn.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&actual); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if err := checkCheckpointServer(expected, actual); err != nil {
		return err
	}
	return checkBinlogFile(ctx, conn, file, offset)
}

func checkCheckpointServer(expected, actual string) error {
	if expected == "" || actual == "" || expected != actual {
		return errPositionLost(fmt.Sprintf("the checkpoint belongs to server_uuid %s, but the source is %s; checkpoint retained; restore the original source or perform an explicit reconciled rebuild", expected, actual))
	}
	return nil
}
