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

package mssqlcdc

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// gateLayout is the layout of a gate, the server time a table keyed by row
// hash was copied at, and of the commit times of the change tables.
const (
	gateLayout   = "2006-01-02 15:04:05.9999999"
	commitLayout = "2006-01-02 15:04:05.999"
	// gateQuiet is how long the table is held without commits on either
	// side of the gate: far longer than the 3.33 ms DATETIME steps of the
	// commit times.
	gateQuiet = 30 * time.Millisecond
)

// gates holds, by source table, the server time tables keyed by row hash
// were copied at: the copy holds the transactions that committed before.
type gates struct {
	mu sync.Mutex
	m  map[string]time.Time
}

// loadGates reads the gates of the tables keyed by row hash.
func (cfg *Config) loadGates(ctx context.Context) error {
	cfg.gates = &gates{m: map[string]time.Time{}}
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
		at, err := time.Parse(gateLayout, s)
		if err != nil {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(fmt.Sprintf("invalid row key copy gate %q", s))
		}
		cfg.gates.m[table] = at
	}
	return nil
}

// gate drops the changes of tables keyed by row hash that their copy holds,
// which the stream, from the LSN taken before the copy, gives again.
func (cfg *Config) gate(txn *externalsource.Txn) error {
	g := cfg.gates
	if g == nil || len(txn.Rows) == 0 {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.m) == 0 {
		return nil
	}
	committed, err := time.Parse(commitLayout, txn.CommitTime)
	if err != nil {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(fmt.Sprintf(
			"commit time %q of transaction %s, which the copy gates of tables keyed by row hash need", txn.CommitTime, txn.SourceCommitID))
	}
	rows := txn.Rows[:0]
	for _, row := range txn.Rows {
		if at, ok := g.m[row.SourceTable]; ok {
			if !committed.After(at) {
				continue
			}
			// the stream passed the copy
			delete(g.m, row.SourceTable)
		}
		rows = append(rows, row)
	}
	txn.Rows = rows
	return nil
}

// beginGated begins, on conn, a SNAPSHOT transaction that a copy of a table
// keyed by row hash reads, and keeps its gate (SnapshotGate). end ends the
// transaction. A database that does not allow snapshot isolation copies the
// table as other tables, and the stream may give its changes during the
// copy again.
func beginGated(ctx context.Context, cfg *Config, conn *sql.Conn, t *Table) (end func(), err error) {
	gate, end, err := SnapshotGate(ctx, cfg.DB, conn, t.quoted())
	if err != nil {
		return end, err
	}
	if gate == "" {
		log.Warn("mssql snapshot copies a table keyed by row hash without a gate: the database does not allow snapshot isolation, "+
			"so the changes the stream gives during the copy may be copied twice; ALTER DATABASE ... SET ALLOW_SNAPSHOT_ISOLATION ON "+
			"and take a new snapshot, or compare and repair the table with sync-cmp --fix", zap.Stringer("table", t))
		return end, nil
	}
	at, err := time.Parse(gateLayout, gate)
	if err != nil {
		return end, err
	}
	log.Info("mssql snapshot copies a table keyed by row hash in a snapshot taken at a server time, the gate the stream skips its "+
		"changes up to", zap.Stringer("table", t), zap.String("gate", gate))
	if cfg.Gates != nil {
		if err := cfg.Gates.Save(ctx, t.source(), gate); err != nil {
			return end, err
		}
	}
	cfg.gates.mu.Lock()
	cfg.gates.m[t.source()] = at
	cfg.gates.mu.Unlock()
	return end, nil
}

// SnapshotGate begins on conn a SNAPSHOT transaction that reads the table
// quoted as of a server time, the gate that a stream skips the changes of
// the table up to: a shared lock on the table, held for a moment by another
// connection of db, waits until no transaction that wrote it is committing
// and keeps others from committing, and the snapshot taken under it holds the
// transactions that committed before the server time read in its middle, and
// none after; the change tables tell when each transaction committed. It
// returns no gate, and begins nothing, when the database does not allow
// snapshot isolation. end ends the transaction.
func SnapshotGate(ctx context.Context, db *sql.DB, conn *sql.Conn, quoted string) (gate string, end func(), err error) {
	end = func() {}
	var state int
	if err := conn.QueryRowContext(ctx, "SELECT snapshot_isolation_state FROM sys.databases WHERE database_id = DB_ID()").Scan(&state); err != nil {
		return "", end, err
	}
	if state != 1 {
		return "", end, nil
	}
	lock, err := db.Conn(ctx)
	if err != nil {
		return "", end, err
	}
	defer lock.Close()
	tx, err := lock.BeginTx(ctx, nil)
	if err != nil {
		return "", end, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "SELECT TOP (0) 1 FROM "+quoted+" WITH (TABLOCK, HOLDLOCK)"); err != nil {
		return "", end, err
	}
	if _, err := conn.ExecContext(ctx, "SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRANSACTION"); err != nil {
		return "", end, err
	}
	end = func() {
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), "IF @@TRANCOUNT > 0 COMMIT; SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
	}
	// the first read takes the snapshot
	if _, err := conn.ExecContext(ctx, "DECLARE @n INT; SELECT TOP (1) @n = 1 FROM "+quoted); err != nil {
		return "", end, err
	}
	if err := externalsource.Wait(ctx, gateQuiet); err != nil {
		return "", end, err
	}
	var at time.Time
	if err := tx.QueryRowContext(ctx, "SELECT SYSDATETIME()").Scan(&at); err != nil {
		return "", end, err
	}
	if err := externalsource.Wait(ctx, gateQuiet); err != nil {
		return "", end, err
	}
	if err := tx.Rollback(); err != nil {
		return "", end, err
	}
	at = time.Date(at.Year(), at.Month(), at.Day(), at.Hour(), at.Minute(), at.Second(), at.Nanosecond(), time.UTC)
	return at.Format(gateLayout), end, nil
}
