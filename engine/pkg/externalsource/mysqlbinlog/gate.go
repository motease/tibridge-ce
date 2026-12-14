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

package mysqlbinlog

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// gate is the binlog position a table keyed by row hash was copied at: the
// copy holds the transactions that end there or before, and none after.
type gate struct {
	file     string
	pos      uint32
	seal     string
	clock    *ReadClock
	coverage string
}

func (g gate) String() string { return fmt.Sprintf("%s:%d", g.file, g.pos) }

func parseGate(s string) (gate, error) {
	file, pos, ok := strings.Cut(s, ":")
	n, err := strconv.ParseUint(pos, 10, 32)
	if !ok || file == "" || err != nil {
		return gate{}, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(fmt.Sprintf("invalid row key copy gate %q", s))
	}
	return gate{file: file, pos: uint32(n)}, nil
}

// covers reports whether a transaction that ends at file:pos is in the
// copy. Binlog files of a server are named in order.
func (g gate) covers(file string, pos uint32) bool {
	return file < g.file || file == g.file && pos <= g.pos
}

// loadGates reads the gates of the tables keyed by row hash.
func (cfg *Config) loadGates(ctx context.Context) error {
	cfg.gates = map[string]gate{}
	if cfg.Gates == nil || len(cfg.RowKeyTables) == 0 {
		return nil
	}
	saved, err := cfg.Gates.Load(ctx)
	if err != nil {
		return err
	}
	for table, s := range saved {
		if !cfg.RowKeyTables[table] {
			continue
		}
		g, err := parseGate(s)
		if err != nil {
			return err
		}
		cfg.gates[table] = g
	}
	return nil
}

// gate drops the changes of tables keyed by row hash that their copy holds,
// which a stream that starts before the copy gives again.
func (cfg *Config) gate(txn *externalsource.Txn) error {
	if len(cfg.gates) == 0 || len(txn.Rows) == 0 {
		return nil
	}
	p, err := decodePosition(txn.Position)
	if err != nil {
		return err
	}
	rows := txn.Rows[:0]
	for _, row := range txn.Rows {
		if g, ok := cfg.gates[row.SourceTable]; ok {
			if g.covers(p.file, p.pos) {
				continue
			}
			// the stream passed the copy
			delete(cfg.gates, row.SourceTable)
		}
		rows = append(rows, row)
	}
	txn.Rows = rows
	return nil
}

// copyGated copies a table whose target is keyed by row hash as of one
// binlog position, the gate the stream skips its changes up to
// (SnapshotGate). The gate is kept before the rows are written; a resumed
// snapshot copies the table again, from a new gate.
func (c *copier) copyGated(ctx context.Context, query string) error {
	t := c.table
	pos, end, err := SnapshotGate(ctx, c.cfg.DB, c.conn, t.quoted(), c.cfg.LockWait)
	if err != nil {
		return err
	}
	defer end()
	g, err := parseGate(pos)
	if err != nil {
		return err
	}
	log.Info("mysql snapshot copies a table keyed by row hash as of a binlog position, which the stream skips its changes up to",
		zap.Stringer("table", t), zap.Stringer("gate", g))
	if c.cfg.Gates != nil {
		if err := c.cfg.Gates.Save(ctx, t.source(), g.String()); err != nil {
			return err
		}
	}
	c.cfg.gates[t.source()] = g
	return c.copyWhole(ctx, c.conn, query)
}

// SnapshotGate begins on conn a consistent snapshot that reads the table
// quoted as of one binlog position, the gate, FILE:POS, that a stream skips
// the changes of the table up to: a read lock on the table, taken on another
// connection of db and held for a moment, waits until no transaction that
// wrote it is committing, and the snapshot taken under it holds the
// transactions that end at the position read there, and none after. end
// ends the snapshot without changing the session default isolation level. The
// caller owns an idle conn; errors clean up any transaction started here.
func SnapshotGate(ctx context.Context, db *sql.DB, conn *sql.Conn, quoted string, lockWait time.Duration) (position string, end func(), err error) {
	return snapshotGate(ctx, db, conn, quoted, lockWait, nil, nil)
}

// prepare validates and locks all read-side metadata before the short write
// barrier is released. quoted is a generated list of quoted table names.
func snapshotGate(ctx context.Context, db *sql.DB, conn *sql.Conn, quoted string, lockWait time.Duration,
	prepare func(*sql.Conn) error,
	seal func(string, uint32, string) error,
) (position string, end func(), err error) {
	end = func() {}
	lock, err := db.Conn(ctx)
	if err != nil {
		return "", end, errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	defer lock.Close()
	if _, err := lock.ExecContext(ctx, fmt.Sprintf("SET SESSION lock_wait_timeout = %d", max(1, int(lockWait.Seconds())))); err != nil {
		return "", end, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if _, err := lock.ExecContext(ctx, "LOCK TABLES "+quoted+" READ"); err != nil {
		if errors.Is(ClassifyError(err), errors.ErrExternalSourceInvalidConfig) {
			return "", end, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
				"LOCK TABLES failed: a table keyed by row hash is read under a read lock held for a moment; grant the capture user LOCK TABLES")
		}
		return "", end, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	locked := true
	unlock := func() {
		if !locked {
			return
		}
		locked = false
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := lock.ExecContext(cleanup, "UNLOCK TABLES"); err != nil {
			// ending the session releases the lock
			_ = lock.Raw(func(any) error { return driver.ErrBadConn })
		}
	}
	defer unlock()
	end, err = beginSnapshotRead(ctx, conn)
	if err != nil {
		return "", end, err
	}
	defer func() {
		if err != nil {
			end()
		}
	}()
	if prepare != nil {
		if err = prepare(lock); err != nil {
			return "", end, err
		}
	}
	file, pos, coverage, err := binlogStatus(ctx, lock)
	if err != nil {
		return "", end, err
	}
	if seal != nil {
		if err = seal(file, pos, coverage); err != nil {
			return "", end, err
		}
	}
	unlock()
	return gate{file: file, pos: pos}.String(), end, nil
}

// beginSnapshotRead starts a read view while its caller owns the write barrier.
func beginSnapshotRead(ctx context.Context, conn *sql.Conn) (end func(), err error) {
	end = func() {}
	// WITH CONSISTENT SNAPSHOT is ignored outside REPEATABLE READ. Apply it
	// only to the next transaction, preserving the borrowed session default.
	if _, err := conn.ExecContext(ctx, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"); err != nil {
		return end, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if _, err := conn.ExecContext(ctx, "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"); err != nil {
		// The next-transaction override or the transaction may still exist.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return end, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	var once sync.Once
	end = func() {
		once.Do(func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if _, err := conn.ExecContext(cleanup, "ROLLBACK"); err != nil {
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			}
		})
	}
	return end, nil
}
