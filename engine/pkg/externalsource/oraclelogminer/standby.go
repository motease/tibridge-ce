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
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	go_ora "github.com/sijms/go-ora/v2"
	"go.uber.org/zap"
)

// queryRower is a *sql.DB or *sql.Conn.
type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// CheckWritable refuses a database open read only, as a physical standby of
// Active Data Guard is: LogMiner reads the dictionary of the database only
// where it can write (ORA-01300), and the redo threads of the primary that
// the standby lists have no instance there, which the capture would wait for
// forever. It refuses before any snapshot is read. A user that cannot read
// V$DATABASE is left to LogMiner.
func CheckWritable(ctx context.Context, db queryRower) error {
	var role, mode, name sql.NullString
	err := db.QueryRowContext(ctx, "SELECT DATABASE_ROLE, OPEN_MODE, DB_UNIQUE_NAME FROM V$DATABASE").Scan(&role, &mode, &name)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Warn("oracle logminer cannot tell whether the database is writable, as LogMiner needs",
			zap.Error(err))
		return nil
	}
	if role.String != "PHYSICAL STANDBY" && !strings.HasPrefix(mode.String, "READ ONLY") {
		return nil
	}
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
		"Oracle database %s is a %s open %s: LogMiner cannot capture its changes there, as it needs a writable "+
			"database (ORA-01300); mine without the dictionary there (--logminer-dictionary none), connect the capture to "+
			"the primary database, or capture the tables and Views with the watermark source, which only reads them",
		name.String, strings.ToLower(role.String), strings.ToLower(mode.String)))
}

// standbyStallGaps is how many of the last intervals between the moves of
// the SCN a standby can be mined up to StandbyStall keeps.
const standbyStallGaps = 6

// StandbyStall tracks how long the SCN a physical standby can be mined up
// to (standbySCN) has stood still while its capture runs: the capture mines
// archived logs only, and an idle instance of the primary archives late, as
// late as ARCHIVE_LAG_TARGET lets it. It keeps the last intervals between
// the moves of that SCN, across restarts of the capture, so that a consumer
// tells an archive that is late from one that is due (Threshold). It is safe
// for concurrent use.
type StandbyStall struct {
	mu    sync.Mutex
	armed bool
	scn   uint64
	since time.Time
	// moved holds once the SCN moved since the capture started: the
	// interval to its next move is one between two archives.
	moved bool
	gaps  []time.Duration
}

// Start arms s as the capture begins to mine: the time it stood still counts
// from now. The intervals of an earlier capture stay.
func (s *StandbyStall) Start(now time.Time) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.armed, s.scn, s.since, s.moved = true, 0, now, false
}

// Stop disarms s as the capture stops.
func (s *StandbyStall) Stop() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.armed = false
}

// Observe records the SCN the standby can be mined up to now; 0, while a
// thread has no archived log, moves nothing.
func (s *StandbyStall) Observe(scn uint64, now time.Time) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.armed || scn <= s.scn {
		return
	}
	// the first SCN seen after a start is no move: it was there before
	if s.scn != 0 {
		if s.moved {
			s.gaps = append(s.gaps, now.Sub(s.since))
			if len(s.gaps) > standbyStallGaps {
				s.gaps = s.gaps[len(s.gaps)-standbyStallGaps:]
			}
		}
		s.moved = true
	}
	s.scn, s.since = scn, now
}

// For returns how long the SCN the standby can be mined up to has not moved,
// 0 while no capture runs.
func (s *StandbyStall) For(now time.Time) time.Duration {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.armed {
		return 0
	}
	return now.Sub(s.since)
}

// Threshold returns how long the SCN may stand still before its next archive
// is late: one and a half times the usual interval between its moves, the
// median of the last ones, which an idle night or an outage does not
// stretch, and at least least.
func (s *StandbyStall) Threshold(least time.Duration) time.Duration {
	usual := s.Usual()
	return max(least, usual+usual/2)
}

// Usual returns the median of the last intervals between the moves of the
// SCN, 0 before one was seen.
func (s *StandbyStall) Usual() time.Duration {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	gaps := slices.Clone(s.gaps)
	s.mu.Unlock()
	if len(gaps) == 0 {
		return 0
	}
	slices.Sort(gaps)
	return gaps[len(gaps)/2]
}

// waitForStandbyStart waits for archives, apply and flashback reads to cover
// the first SCN to mine. A handover or restart can be ahead of these bounds
// without having lost redo. Once mining begins, Run still rejects a bound
// that moves behind its next SCN.
func (m *miner) waitForStandbyStart(ctx context.Context, startSCN uint64) error {
	if !m.standby {
		return nil
	}
	waiting := false
	for {
		cur, err := m.currentSCN(ctx)
		if err != nil {
			return err
		}
		if cur != 0 && cur >= startSCN {
			if waiting {
				log.Info("oracle logminer standby reached the capture start SCN",
					zap.Uint64("startSCN", startSCN), zap.Uint64("currentSCN", cur))
			}
			return nil
		}
		if !waiting {
			log.Warn("oracle logminer waits for standby archives and readable rows to reach the capture start SCN",
				zap.Uint64("startSCN", startSCN), zap.Uint64("currentSCN", cur), zap.Int("redoThreads", m.threads))
			waiting = true
		}
		if err := sleep(ctx, m.cfg.PollInterval); err != nil {
			return err
		}
	}
}

// standbyFlashbackSQL finds the highest SCN at or below :1 that the database
// maps to a time: down from :1 in doubling steps to one it maps, then by
// halves. 0 when none is mapped.
const standbyFlashbackSQL = `DECLARE
  hi NUMBER := :1; lo NUMBER; step NUMBER := 1024; m NUMBER;
  FUNCTION mapped(s NUMBER) RETURN BOOLEAN IS t TIMESTAMP;
  BEGIN t := SCN_TO_TIMESTAMP(s); RETURN TRUE;
  EXCEPTION WHEN OTHERS THEN IF SQLCODE = -8181 THEN RETURN FALSE; END IF; RAISE; END;
BEGIN
  IF mapped(hi) THEN :2 := hi; RETURN; END IF;
  lo := hi - step;
  WHILE lo > 0 AND NOT mapped(lo) LOOP hi := lo; step := step * 2; lo := lo - step; END LOOP;
  IF lo <= 0 THEN :2 := 0; RETURN; END IF;
  WHILE hi - lo > 1 LOOP
    m := TRUNC((lo + hi) / 2);
    IF mapped(m) THEN lo := m; ELSE hi := m; END IF;
  END LOOP;
  :2 := lo;
END;`

// standbyFlashbackSCN returns the highest SCN at or below scn that a physical
// standby reads as of: a flashback query of a later SCN fails with ORA-08181
// although the standby applied it. Such a standby maps SCNs to times only up
// to an SCN it moves on every few minutes (as SCN_TO_TIMESTAMP tells), and
// reads as of that SCN at the latest. 0 when it maps none at or below scn.
func standbyFlashbackSCN(ctx context.Context, conn execer, scn uint64) (uint64, error) {
	var limit int64
	if _, err := conn.ExecContext(ctx, standbyFlashbackSQL, int64(scn), go_ora.Out{Dest: &limit}); err != nil {
		return 0, err
	}
	return uint64(max(limit, 0)), nil
}

// execer is a *sql.DB or *sql.Conn.
type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// isStandby tells whether the database is a physical standby.
func isStandby(ctx context.Context, db queryRower) (bool, error) {
	var role sql.NullString
	if err := db.QueryRowContext(ctx, "SELECT DATABASE_ROLE FROM V$DATABASE").Scan(&role); err != nil {
		return false, err
	}
	return role.String == "PHYSICAL STANDBY", nil
}
