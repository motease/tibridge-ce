// Copyright 2026 TenSafe, Inc.

package oraclelogminer

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
)

const snapshotClockFormat = "2006-01-02 15:04:05"

func freezeSnapshotClock(ctx context.Context, conn *sql.Conn, object SnapshotTable) (SnapshotTable, error) {
	if object.SnapshotClockQuery == "" {
		return object, nil
	}
	if object.ClockMarker == "" || !strings.Contains(object.SnapshotClockQuery, object.ClockMarker) {
		return object, errUnsupported("invalid snapshot clock template for " + object.Name)
	}
	var stamp string
	if err := conn.QueryRowContext(ctx, "SELECT TO_CHAR(SYSDATE, 'YYYY-MM-DD HH24:MI:SS') FROM DUAL").Scan(&stamp); err != nil {
		return object, errors.WrapError(errors.ErrExternalSourceFeed, err, "capture snapshot source clock")
	}
	if _, err := time.Parse(snapshotClockFormat, stamp); err != nil {
		return object, errUnsupported("invalid source snapshot clock for " + object.Name)
	}
	object.Query = strings.ReplaceAll(object.SnapshotClockQuery, object.ClockMarker, "TO_DATE('"+stamp+"', 'YYYY-MM-DD HH24:MI:SS')")
	object.queryRequired = true
	return object, nil
}

func resumeSnapshotQuery(object SnapshotTable, plan objectPlan) (SnapshotTable, error) {
	if object.NoSlicesReason != "" && plan.Slices != nil {
		return object, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("snapshot slices have no stable clock proof for " + object.Name + "; explicitly restart the full snapshot")
	}
	if object.SnapshotClockQuery != "" || plan.ClockTemplate != "" {
		if plan.ClockTemplate != object.SnapshotClockQuery || plan.Query == "" || strings.Contains(plan.Query, object.ClockMarker) {
			return object, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("snapshot clock proof is missing or changed for " + object.Name + "; explicitly restart the full snapshot")
		}
		object.Query, object.queryRequired = plan.Query, true
	} else if plan.Query != "" {
		object.Query = plan.Query
	}
	return object, nil
}
