// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0

package oraclelogminer

import (
	"context"
	"database/sql"
	"strconv"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleslice"
	"github.com/sijms/go-ora/v2/network"
	"go.uber.org/zap"
)

// copySnapshotPages bounds the SQL itself, not just the rows fetched from a
// full View cursor. Equal values stay in one page (including duplicates),
// NULLs in their own slice. The existing slice checkpoint is published only
// after every page succeeds; a restart replays an incomplete slice.
func copySnapshotPages(ctx context.Context, conn *sql.Conn, plan *oracleslice.Plan, slice int,
	scn uint64, asIs bool, pageRows int64, first int, read func(string, []string) (bool, error),
) error {
	lo, hasLo, hi, hasHi, null := plan.Range(slice)
	if null {
		where, args := plan.Where(slice, first)
		_, err := read(where, args)
		return err
	}
	driver := *plan
	if !asIs {
		// PageEnd must not use current base rows to bound a historical View:
		// a deleted driver value could otherwise silently omit snapshot rows.
		driver.Driver += " AS OF SCN " + strconv.FormatUint(scn, 10)
	}
	after := false
	for {
		end, more, err := oracleslice.PageEnd(ctx, conn, &driver, lo, hasLo, after, hi, hasHi, pageRows)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "read fixed SCN snapshot page boundary")
		}
		if !more {
			return nil
		}
		where, args := plan.PageWhere(lo, hasLo, after, end, first)
		delivered, err := read(where, args)
		if err != nil {
			var oracleError *network.OracleError
			if !delivered && errors.As(err, &oracleError) && oracleError.ErrCode == 1652 && pageRows > 1 {
				pageRows = max(1, pageRows/2)
				log.Warn("oracle snapshot reduces source page after temporary space exhaustion",
					zap.String("driver", plan.Driver), zap.String("column", plan.Column),
					zap.Int("slice", slice), zap.Int64("pageRows", pageRows), zap.Uint64("scn", scn))
				continue
			}
			return err
		}
		lo, hasLo, after = end, true, true
	}
}
