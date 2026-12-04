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

package oraclelogminer

import (
	"context"
	"database/sql"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/sijms/go-ora/v2/network"
	"go.uber.org/zap"
)

// standbySnapshotPending keeps snapshot initialization waiting for archive
// coverage rather than dropping the lookback or publishing an unsafe position.
type standbySnapshotPending struct{ err error }

func (e *standbySnapshotPending) Error() string { return e.err.Error() }
func (e *standbySnapshotPending) Unwrap() error { return e.err }
func (e *standbySnapshotPending) Cause() error  { return e.err }

// Archive times do not need TIMESTAMP_TO_SCN, whose mapping can lag ADG apply.
// First anchor each enabled thread to an available archive beginning at/before
// the snapshot. The earliest anchor FIRST_TIME is <= the snapshot's time.
// Then choose a log starting at least lookback BEFORE that time, on EVERY
// thread. Its FIRST_CHANGE# is a conservative replay start, not a snapshot SCN.
// Actual redo continuity is still checked by the miner before it advances.
const standbySnapshotReplaySQL = `WITH archives AS (
  SELECT THREAD#, FIRST_CHANGE#, FIRST_TIME FROM V$ARCHIVED_LOG
   WHERE RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE)
     AND NAME IS NOT NULL AND DELETED = 'NO' AND STATUS = 'A'
     AND FIRST_CHANGE# > 0 AND FIRST_CHANGE# <= :1
     AND NEXT_CHANGE# > FIRST_CHANGE# AND FIRST_TIME IS NOT NULL
), anchors AS (
  SELECT THREAD#, MAX(FIRST_CHANGE#) FIRST_SCN FROM archives GROUP BY THREAD#
), anchor_time AS (
  SELECT MIN(a.FIRST_TIME) AT_TIME FROM archives a
    JOIN anchors b ON a.THREAD# = b.THREAD# AND a.FIRST_CHANGE# = b.FIRST_SCN
    JOIN V$THREAD t ON a.THREAD# = t.THREAD# AND t.ENABLED <> 'DISABLED'
), starts AS (
  SELECT a.THREAD#, MAX(a.FIRST_CHANGE#) START_SCN
    FROM archives a CROSS JOIN anchor_time r
   WHERE a.FIRST_TIME <= r.AT_TIME - (:2 / 86400)
   GROUP BY a.THREAD#
)
SELECT COUNT(*), COUNT(s.START_SCN), MIN(s.START_SCN)
  FROM V$THREAD t LEFT JOIN starts s ON t.THREAD# = s.THREAD#
 WHERE t.ENABLED <> 'DISABLED'`

func standbySnapshotLookback(ctx context.Context, conn *sql.Conn, snapshot uint64, lookback time.Duration,
	back uint64, mappingErr error,
) (uint64, error) {
	if mappingErr == nil && back > 0 && back < snapshot {
		return back, nil
	}
	var oe *network.OracleError
	if mappingErr != nil && (!errors.As(mappingErr, &oe) || oe.ErrCode != 8180 && oe.ErrCode != 8181) {
		return 0, errors.WrapError(errors.ErrExternalSourceFeed, mappingErr, "map standby snapshot replay lookback")
	}
	var threads, covered int
	var start sql.NullInt64
	seconds := int64(lookback / time.Second)
	if lookback%time.Second != 0 {
		seconds++
	}
	if err := conn.QueryRowContext(ctx, standbySnapshotReplaySQL, snapshot, seconds).
		Scan(&threads, &covered, &start); err != nil {
		return 0, errors.WrapError(errors.ErrExternalSourceFeed, err, "find standby archive snapshot replay boundary")
	}
	if threads == 0 || covered != threads || !start.Valid || start.Int64 <= 0 || uint64(start.Int64) >= snapshot {
		return 0, &standbySnapshotPending{err: errors.ErrExternalSourceFeed.GenWithStackByArgs(
			"standby archives do not yet provide the requested snapshot replay lookback on every enabled thread")}
	}
	log.Warn("oracle logminer uses an archived log boundary for the standby snapshot replay lookback",
		zap.Uint64("snapshotSCN", snapshot), zap.Int64("restartSCN", start.Int64), zap.Duration("lookback", lookback))
	return uint64(start.Int64), nil
}
