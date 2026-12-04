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

package oraclelogminer

import (
	"context"
	"database/sql"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// watermarkReportInterval is how often a capture logs its positions.
const watermarkReportInterval = 15 * time.Second

// watermarks are the positions a LogMiner capture tracks, logged so an operator
// can see how far each stage is and how far the readable redo still reaches.
//
// The four positions answer different questions and move independently:
//
//   - ReadSCN: how far the redo is certainly written and readable (the log is
//     completely readable up to here).
//   - MinedSCN: how far the collection was durably persisted (the journal).
//   - CommitSCN: how far transactions were emitted in commit order.
//   - AckSCN: how far the target acknowledged the applied rows.
//
// LogLowSCN is the physical boundary: the lowest SCN whose redo is still
// readable, which bounds how far back a restart can reach.
type watermarks struct {
	ReadSCN   uint64
	MinedSCN  uint64
	CommitSCN uint64
	AckSCN    uint64
	LogLowSCN uint64
}

func (w watermarks) fields() []zap.Field {
	return []zap.Field{
		zap.Uint64("readSCN", w.ReadSCN),
		zap.Uint64("minedSCN", w.MinedSCN),
		zap.Uint64("commitSCN", w.CommitSCN),
		zap.Uint64("ackSCN", w.AckSCN),
		zap.Uint64("logLowSCN", w.LogLowSCN),
	}
}

func (w watermarks) log() {
	log.Info("oracle logminer watermarks", w.fields()...)
}

// recoverable reports whether a restart can still reach the collection
// position: either nothing is persisted yet, the boundary is unknown, or the
// position is at or above the lowest readable redo.
func (w watermarks) recoverable() bool {
	return w.MinedSCN == 0 || w.LogLowSCN == 0 || w.MinedSCN >= w.LogLowSCN
}

// reportWatermarks logs the capture positions at most every interval. A failed
// read of the redo boundary is not fatal: the next interval retries.
func (m *miner) reportWatermarks(ctx context.Context, sink externalsource.TxnSink, readSCN uint64) {
	if time.Since(m.lastReport) < watermarkReportInterval {
		return
	}
	m.lastReport = time.Now()
	w := watermarks{
		ReadSCN:   readSCN,
		MinedSCN:  m.lastMinedSCN,
		CommitSCN: m.lastCommitSCN,
		AckSCN:    sink.Watermark().CommitSeq >> ordinalBits,
	}
	if low, err := m.lowestReadableSCN(ctx); err == nil {
		w.LogLowSCN = low
	} else {
		log.Debug("oracle logminer cannot read the redo boundary", zap.Error(err))
	}
	w.log()
	if !w.recoverable() {
		log.Warn("oracle logminer collection position is below the lowest readable redo; a restart may not be able to resume",
			zap.Uint64("minedSCN", w.MinedSCN), zap.Uint64("logLowSCN", w.LogLowSCN))
	}
}

// lowestReadableSCN is the lowest SCN whose redo is still readable: the first
// change of the oldest archived or online log of the current incarnation,
// within the last hour. An open but idle thread can hold a current log for days
// while the archives of the other threads are gone, so the last hour bounds
// what a restart can reliably reach.
func (m *miner) lowestReadableSCN(ctx context.Context) (uint64, error) {
	var low sql.NullInt64
	err := m.conn.QueryRowContext(ctx, `WITH LOGS AS (
SELECT FIRST_CHANGE#, FIRST_TIME FROM V$ARCHIVED_LOG
 WHERE STANDBY_DEST = 'NO' AND DELETED = 'NO' AND STATUS = 'A'
   AND RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE)
UNION ALL
SELECT L.FIRST_CHANGE#, L.FIRST_TIME FROM V$LOG L JOIN V$THREAD T ON T.THREAD# = L.THREAD#
 WHERE L.STATUS = 'CURRENT' AND T.STATUS = 'OPEN')
SELECT MIN(FIRST_CHANGE#) FROM LOGS WHERE FIRST_TIME >= (SELECT MAX(FIRST_TIME) FROM LOGS) - 1/24`).Scan(&low)
	if err != nil {
		return 0, err
	}
	if !low.Valid || low.Int64 <= 0 {
		return 0, nil
	}
	return uint64(low.Int64), nil
}
