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
	"database/sql/driver"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	go_ora "github.com/sijms/go-ora/v2"
	"github.com/sijms/go-ora/v2/network"
	"go.uber.org/zap"
)

// Stream is the pool of the continuous LogMiner session that tails a capture
// once it caught up (Config.Stream).
type Stream struct {
	DB     *sql.DB
	dialer *streamDialer
}

// OpenStream opens the pool of the continuous session on a go-ora URL, which
// must fetch one row per round trip and set no read timeout: the session
// waits in its query for redo, and a fetch returns once it holds all its
// rows.
func OpenStream(url string, policies ...*externalsource.RuntimePolicies) (*Stream, error) {
	connector, ok := go_ora.NewConnector(url).(*go_ora.OracleConnector)
	if !ok {
		return nil, fmt.Errorf("go-ora returned no Oracle connector")
	}
	d := &streamDialer{conns: map[net.Conn]struct{}{}, d: net.Dialer{Timeout: 10 * time.Second}}
	connector.Dialer(d)
	var driverConnector driver.Connector = connector
	if len(policies) > 0 && policies[0] != nil {
		driverConnector = &debugOracleConnector{Connector: connector, policies: policies[0], secret: debugURLPassword(url)}
	}
	db := sql.OpenDB(driverConnector)
	// A session holds LogMiner state; it is never reused.
	db.SetMaxIdleConns(0)
	return &Stream{DB: db, dialer: d}, nil
}

// Close closes the pool and breaks its sessions.
func (s *Stream) Close() error {
	s.dialer.closeAll()
	return s.DB.Close()
}

// streamDialer remembers the network connections of the continuous sessions:
// a session that waits for redo answers a cancel only when redo comes, so
// its connection is closed instead.
type streamDialer struct {
	mu    sync.Mutex
	conns map[net.Conn]struct{}
	d     net.Dialer
}

func (d *streamDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := d.d.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.conns[conn] = struct{}{}
	d.mu.Unlock()
	return &streamConn{Conn: conn, d: d}, nil
}

func (d *streamDialer) closeAll() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for c := range d.conns {
		_ = c.Close()
		delete(d.conns, c)
	}
}

type streamConn struct {
	net.Conn
	d *streamDialer
}

func (c *streamConn) Close() error {
	c.d.mu.Lock()
	delete(c.d.conns, c.Conn)
	c.d.mu.Unlock()
	return c.Conn.Close()
}

const (
	continuousLogMinerPLSQL = `BEGIN SYS.DBMS_LOGMNR.START_LOGMNR(STARTSCN => :1,
  OPTIONS => SYS.DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG + SYS.DBMS_LOGMNR.NO_ROWID_IN_STMT + SYS.DBMS_LOGMNR.CONTINUOUS_MINE); END;`
	// streamBehind is how far behind the redo a continuous session may
	// read, or hold commits, before windows, which fetch many rows per round
	// trip, catch up.
	streamBehind = 30 * time.Second
	// streamRetry is how long windows mine after a continuous session fell
	// behind before another one starts.
	streamRetry = time.Minute
	// streamQuiet is how long after its last transaction a continuous
	// session moves the checkpoint every MaxDelay; later once a minute.
	streamQuiet = time.Minute
)

// streams reports whether a capture that caught up tails the redo with a
// continuous session: CONTINUOUS_MINE is gone from Oracle 19c, and the redo
// of several threads is merged by SCN, which the proofs of tail do not cover.
func (m *miner) streams(now time.Time) bool {
	return m.cfg.Stream != nil && m.threads == 1 && !m.noStream && !now.Before(m.streamAfter)
}

// tailEnd is where windows go on after a continuous session.
type tailEnd struct {
	// lo is the SCN windows mine from.
	lo uint64
	// fresh says that windows mine again from the restart position of the
	// last heartbeat, with a new assembler that covers covered.
	fresh   bool
	covered uint64
}

// tail mines from lo, up to which windows read every row and completed every
// commit, with one continuous LogMiner session, which reads each redo record
// once: a window reads the current redo log from its start. Commits are held
// until the session proves that it read every row up to their SCN, then
// completed in SCN order and followed by a heartbeat. A row proves it when it
// was written after the redo up to an SCN observed lag earlier (scnClock
// proven), as windows only mine that redo. While no rows come, a window over
// the unproven SCNs proves that the session read every stable row up to
// them when it finds no other (assembler stable): every commit, so the
// commits are complete, as the changes of a transaction come before its
// commit, and every start, which the restart position keeps.
// tail returns when ctx is done, or with an error, or when the session falls
// behind: windows then mine again from the last heartbeat.
func (m *miner) tail(ctx context.Context, lo uint64, asm *assembler, clock *scnClock,
	apply func([]*externalsource.Txn) error, beat func(hi uint64) error, report func(hi uint64),
) (tailEnd, error) {
	conn, err := m.cfg.Stream.DB.Conn(ctx)
	if err != nil {
		return tailEnd{}, err
	}
	defer conn.Close()
	if err := SetSessionFormats(ctx, conn); err != nil {
		return tailEnd{}, err
	}
	m.limitDumps(ctx, conn)
	if _, err := conn.ExecContext(ctx, continuousLogMinerPLSQL, lo); err != nil {
		if ctx.Err() != nil {
			return tailEnd{}, nil
		}
		var oe *network.OracleError
		if errors.As(err, &oe) && oe.ErrCode == 44609 {
			log.Info("oracle logminer has no continuous sessions from Oracle 19c on, windows mine on")
		} else {
			log.Warn("oracle logminer cannot start a continuous session, windows mine on", zap.Uint64("startSCN", lo), zap.Error(err))
		}
		m.noStream = true
		return tailEnd{lo: lo}, nil
	}
	asm.fromSCN = lo
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rowsCh := make(chan minedRow, 4096)
	done := make(chan error, 1)
	go func() {
		done <- func() error {
			log.Info("oracle logminer executes contents query", zap.Uint64("startSCN", lo), zap.Bool("continuous", true),
				zap.String("querySignature", contentsQuerySignature(m.query)))
			rows, err := conn.QueryContext(sctx, m.query, m.args...)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				r, err := scanRow(rows)
				if err != nil {
					return err
				}
				select {
				case rowsCh <- r:
				case <-sctx.Done():
					return sctx.Err()
				}
			}
			if err := rows.Err(); err != nil {
				return err
			}
			return fmt.Errorf("the continuous LogMiner session started at SCN %d ended", lo)
		}()
	}()
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			cancel()
			m.cfg.Stream.dialer.closeAll()
			<-done
		}
	}
	defer stop()

	var (
		// covered is the SCN up to which every row was read and every
		// commit completed; beaten the one of the last heartbeat.
		covered, beaten = lo - 1, lo - 1
		// delivered holds the SCNs of the stable rows read above covered,
		// which a window over them counts again.
		delivered []uint64
		// history keeps the current SCNs of the last minute.
		history              []scnSample
		lastRow, lastTxn     time.Time
		lastBeat, confirmAt  = time.Now(), time.Time{}
		lastSCN              uint64
		proof                string
		released             bool
		rows, txns, confirms int
	)
	// Windows completed transactions just before.
	lastTxn = time.Now()
	log.Info("oracle logminer tails the redo with a continuous session", zap.Uint64("startSCN", lo))
	defer func() {
		log.Info("oracle logminer continuous session stopped", zap.Uint64("coveredSCN", covered),
			zap.Int("rows", rows), zap.Int("transactions", txns), zap.Int("confirmWindows", confirms))
	}()
	advance := func(p uint64) error {
		if p <= covered {
			return nil
		}
		covered = p
		i := 0
		for i < len(delivered) && delivered[i] <= covered {
			i++
		}
		delivered = delivered[i:]
		completed, err := asm.release(covered)
		if err != nil {
			return err
		}
		if len(completed) != 0 {
			released, lastTxn = true, time.Now()
			txns += len(completed)
		}
		return apply(completed)
	}
	// A heartbeat moves the checkpoint over what is covered, and flushes a
	// stage that groups transactions: at most every poll, and every second
	// without new commits, like windows.
	heartbeat := func(now time.Time, force bool) error {
		if covered <= beaten || (!force && (now.Sub(lastBeat) < m.cfg.PollInterval ||
			!released && now.Sub(lastBeat) < time.Second)) {
			return nil
		}
		if err := beat(covered); err != nil {
			return err
		}
		if m.journal != nil {
			if err := m.saveJournal(asm, covered); err != nil {
				return err
			}
		}
		report(covered)
		beaten, lastBeat, released = covered, now, false
		return nil
	}
	// passed reports whether the database passed scn streamBehind ago.
	passed := func(now time.Time, scn uint64) bool {
		for _, s := range history {
			if s.scn >= scn {
				return now.Sub(s.at) > streamBehind
			}
		}
		return false
	}
	ticker := time.NewTicker(m.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return tailEnd{}, nil
		case err := <-done:
			stopped = true
			if ctx.Err() != nil {
				return tailEnd{}, nil
			}
			return tailEnd{}, err
		case r := <-rowsCh:
			now := time.Now()
			stable := asm.stable(r)
			if r.SCN <= covered && stable {
				// A commit read late would sort below the heartbeat that
				// covered it and be skipped. The change of a transaction
				// that has not committed yet joins it, and the next
				// heartbeat restarts mining from it.
				if r.Op == opCommit || r.Op == opRollback {
					log.Error("oracle logminer continuous session read a commit it proved read",
						zap.Uint64("scn", r.SCN), zap.Int("operation", r.Op), zap.String("xid", r.XID),
						zap.String("timestamp", r.Timestamp), zap.String("proof", proof))
					return tailEnd{}, errPositionLost(fmt.Sprintf(
						"the continuous LogMiner session read a commit at SCN %d after it proved that it read every row up to SCN %d: "+
							"the log writer wrote it later than --logminer-lag after its SCN; raise --logminer-lag", r.SCN, covered))
				}
				log.Warn("oracle logminer continuous session read a change later than --logminer-lag after its SCN",
					zap.Uint64("scn", r.SCN), zap.Uint64("coveredSCN", covered), zap.Int("operation", r.Op),
					zap.String("xid", r.XID), zap.String("timestamp", r.Timestamp), zap.String("proof", proof))
			}
			rows++
			lastRow, lastSCN = now, r.SCN
			// The row proves only earlier SCNs. Apply their barriers before
			// translating this row with the resulting decoder.
			p := clock.proven(r.SCN)
			if p > covered {
				proof = fmt.Sprintf("a row of SCN %d (operation %d, xid %s) proved %d", r.SCN, r.Op, r.XID, p)
			}
			if err := advance(p); err != nil {
				return tailEnd{}, err
			}
			if err := asm.consume(r); err != nil {
				return tailEnd{}, err
			}
			if stable {
				delivered = append(delivered, r.SCN)
			}
			if err := heartbeat(now, false); err != nil {
				return tailEnd{}, err
			}
		case now := <-ticker.C:
			cur, err := m.currentSCN(ctx)
			if err != nil {
				return tailEnd{}, err
			}
			var safe uint64
			if cur != 0 {
				clock.observe(now, cur-1)
				history = append(history, scnSample{at: now, scn: cur - 1})
				for len(history) > 1 && now.Sub(history[1].at) > 2*streamBehind {
					history = history[1:]
				}
				safe = min(clock.safe(now), cur-1)
			}
			// Reopen the SELECT at the same safe restart SCN to widen its
			// predicate. No reader process or original table is stopped.
			if m.cfg.LiveJoin.Pending() {
				stop()
				if err := heartbeat(now, true); err != nil {
					return tailEnd{}, err
				}
				return tailEnd{lo: asm.restartSCN(covered + 1), fresh: true, covered: covered}, nil
			}
			// Windows wait for a redo thread that is not open, and catch up
			// with a session that fell behind.
			if cur == 0 || len(asm.pending) != 0 && passed(now, covered+1) || now.Sub(lastRow) < time.Second && passed(now, lastSCN) {
				stop()
				if err := heartbeat(now, true); err != nil {
					return tailEnd{}, err
				}
				restart := asm.restartSCN(covered + 1)
				log.Warn("oracle logminer continuous session fell behind the redo, or a redo thread is not open; windows go on",
					zap.Uint64("coveredSCN", covered), zap.Uint64("restartSCN", restart), zap.Uint64("currentSCN", cur),
					zap.Int("heldCommits", len(asm.pending)))
				m.streamAfter = now.Add(streamRetry)
				return tailEnd{lo: restart, fresh: true, covered: covered}, nil
			}
			if safe > covered && now.Sub(lastRow) >= m.cfg.PollInterval && !now.Before(confirmAt) && m.confirmDue(now, asm, safe, lastBeat, lastTxn, lastRow) {
				start := time.Now()
				found := 0
				err := m.mine(ctx, m.conn, covered+1, safe, m.query, m.args, nil, func(r minedRow) error {
					if asm.stable(r) {
						found++
					}
					return nil
				})
				switch {
				case errors.Is(err, errLogOverwritten):
					// The window can lack rows: it proves nothing.
					found = -1
				case err != nil:
					return tailEnd{}, err
				}
				confirms++
				read := 0
				for _, scn := range delivered {
					if scn > covered && scn <= safe {
						read++
					}
				}
				if found == read {
					proof = fmt.Sprintf("window [%d, %d] found %d stable rows, read %d", covered+1, safe, found, read)
					if err := advance(safe); err != nil {
						return tailEnd{}, err
					}
				}
				confirmAt = time.Now().Add(m.cfg.pause(time.Since(start)))
			}
			if err := heartbeat(now, false); err != nil {
				return tailEnd{}, err
			}
		}
	}
}

// confirmDue reports whether a quiet continuous session mines a window to
// prove that it read every row up to safe: when that completes every held
// commit and no row came for MaxDelay, as a later row proves it without a
// window, which reads the redo log from its start; or to move the checkpoint
// every MaxDelay after transactions, which lets a stage hold refreshes until
// a heartbeat, and once a minute later.
func (m *miner) confirmDue(now time.Time, asm *assembler, safe uint64, lastBeat, lastTxn, lastRow time.Time) bool {
	if len(asm.pending) != 0 {
		for _, r := range asm.pending {
			if r.SCN > safe {
				return false
			}
		}
		return now.Sub(lastRow) >= max(m.cfg.MaxDelay, m.cfg.PollInterval)
	}
	if now.Sub(lastTxn) < streamQuiet {
		return now.Sub(lastBeat) >= max(m.cfg.MaxDelay, m.cfg.PollInterval)
	}
	return now.Sub(lastBeat) >= time.Minute
}
