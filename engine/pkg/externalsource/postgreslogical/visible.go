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

package postgreslogical

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

// invisibleXIDs counts the transactions of the xids $1 that a new snapshot
// does not show: those it lists in progress, and those at or after its xmax,
// the transaction after the last one that completed, which a snapshot does
// not list. An xid of pgoutput is the low 32 bits of a txid; its txid is the
// one within 2^31 of the xmax of the snapshot.
const invisibleXIDs = `SELECT count(*) FROM (SELECT txid_current_snapshot() AS s) q, unnest($1::bigint[]) AS x,
  LATERAL (SELECT ((x - txid_snapshot_xmax(q.s)) % 4294967296 + 4294967296) % 4294967296 AS d) r
  WHERE NOT txid_visible_in_snapshot(txid_snapshot_xmax(q.s) + CASE WHEN r.d >= 2147483648 THEN r.d - 4294967296 ELSE r.d END, q.s)`

// slotSyncState returns the synchronous state and the application name of
// the walsender that streams the slot $1.
const slotSyncState = `SELECT r.sync_state, r.application_name FROM pg_catalog.pg_replication_slots s
  JOIN pg_catalog.pg_stat_replication r ON r.pid = s.active_pid WHERE s.slot_name = $1`

// WaitVisible waits until the transactions of xids are visible to new
// snapshots. Logical decoding sends a transaction once its commit record is
// flushed, and PostgreSQL shows the transaction to other sessions only after
// that, once the commit has waited for the synchronous standbys: a read of
// the source in between misses the transaction. The applier streaming the
// slot must not be a synchronous standby itself, whose commits would wait
// for the applier while it waits for them.
func WaitVisible(ctx context.Context, conn *pgconn.PgConn, slot string, xids []uint32) error {
	list := make([]string, 0, len(xids))
	for _, xid := range xids {
		if xid != 0 {
			list = append(list, strconv.FormatUint(uint64(xid), 10))
		}
	}
	if len(list) == 0 {
		return nil
	}
	arg := "{" + strings.Join(list, ",") + "}"
	var checked time.Time
	start := time.Now()
	for pause := time.Millisecond; ; pause = min(2*pause, 100*time.Millisecond) {
		rows, err := query(ctx, conn, invisibleXIDs, arg)
		if err != nil {
			return err
		}
		if len(rows) == 1 && rows[0][0] == "0" {
			return nil
		}
		if waited := time.Since(start); waited >= time.Second && time.Since(checked) >= 10*time.Second {
			checked = time.Now()
			if err := checkNotSyncStandby(ctx, conn, slot); err != nil {
				return err
			}
			if waited >= 10*time.Second {
				log.Warn("waiting for transactions that logical decoding sent to become visible, "+
					"their commits wait for synchronous standbys",
					zap.String("slot", slot), zap.Int("transactions", len(list)), zap.Duration("waited", waited.Round(time.Second)))
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
}

// checkNotSyncStandby fails when the walsender of slot serves as a
// synchronous standby.
func checkNotSyncStandby(ctx context.Context, conn *pgconn.PgConn, slot string) error {
	rows, err := query(ctx, conn, slotSyncState, slot)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if r[0] == "sync" || r[0] == "quorum" {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"the replication slot %s is streamed to a synchronous standby (sync_state %s, application_name %s): "+
					"PostgreSQL shows a transaction to other sessions only after the applier confirms it, and the applier "+
					"reads the source only once it sees the transaction; leave the applier out of synchronous_standby_names",
				slot, r[0], r[1]))
		}
	}
	return nil
}
