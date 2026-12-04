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
	"os"
	"strings"
	"sync/atomic"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// gates holds, by source table, the LSN tables keyed by row hash were
// copied at: the copy holds the transactions that commit before it.
type gates struct{ m map[string]pglogrepl.LSN }

// loadGates reads the gates of the tables keyed by row hash.
func (cfg *Config) loadGates(ctx context.Context) error {
	cfg.gates = &gates{m: map[string]pglogrepl.LSN{}}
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
		lsn, err := pglogrepl.ParseLSN(s)
		if err != nil {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(fmt.Sprintf("invalid row key copy gate %q", s))
		}
		cfg.gates.m[table] = lsn
	}
	return nil
}

// gate drops the changes of tables keyed by row hash that their copy holds,
// which the stream, from the consistent point of the slot before the copy,
// gives again.
func (cfg *Config) gate(txn *externalsource.Txn) error {
	if cfg.gates == nil || len(cfg.gates.m) == 0 || len(txn.Rows) == 0 {
		return nil
	}
	commit, err := pglogrepl.ParseLSN(txn.SourceCommitID)
	if err != nil {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(fmt.Sprintf("commit LSN %q of a transaction", txn.SourceCommitID))
	}
	rows := txn.Rows[:0]
	for _, row := range txn.Rows {
		if g, ok := cfg.gates.m[row.SourceTable]; ok {
			if commit < g {
				continue
			}
			// the stream passed the copy
			delete(cfg.gates.m, row.SourceTable)
		}
		rows = append(rows, row)
	}
	txn.Rows = rows
	return nil
}

// exportSnapshot creates a temporary slot whose snapshot a copy of a table
// keyed by row hash reads (ExportSnapshot). It returns the snapshot, valid
// while the connection it closes with done stays idle, and keeps the gate
// before the rows are written.
func (c *snapshotCopy) exportSnapshot(t Table) (snapshot string, done func(), err error) {
	snapshot, lsn, done, err := ExportSnapshot(c.ctx, c.cfg.Conn)
	if err != nil {
		return "", nil, err
	}
	gate, _ := pglogrepl.ParseLSN(lsn)
	name := SourceName(c.cfg.Database, t)
	log.Info("postgres snapshot copies a table keyed by row hash in an exported snapshot, whose consistent point the stream skips its changes up to",
		zap.Stringer("table", t), zap.Stringer("gate", gate))
	if c.cfg.Gates != nil {
		if err := c.cfg.Gates.Save(c.ctx, name, gate.String()); err != nil {
			done()
			return "", nil, err
		}
	}
	c.cfg.gates.m[name] = gate
	return snapshot, done, nil
}

// exports numbers the temporary slots of ExportSnapshot.
var exports atomic.Uint64

// ExportSnapshot creates a temporary slot whose exported snapshot holds the
// transactions that commit before the consistent point of the slot, which a
// stream gives those after: the gate, an LSN, a stream skips the changes of
// a table read in the snapshot up to. The snapshot is valid while the
// replication connection that done closes stays idle; a transaction takes
// it with SET TRANSACTION SNAPSHOT.
func ExportSnapshot(ctx context.Context, cfg *pgconn.Config) (snapshot, gate string, done func(), err error) {
	replCfg := cfg.Copy()
	replCfg.RuntimeParams["replication"] = "database"
	conn, err := pgconn.ConnectConfig(ctx, replCfg)
	if err != nil {
		return "", "", nil, err
	}
	done = func() { _ = conn.Close(context.WithoutCancel(ctx)) }
	// a comparison exports snapshots of several tables at once
	slot := fmt.Sprintf("ticdc_rowkey_%d_%d", os.Getpid(), exports.Add(1))
	res, err := pglogrepl.CreateReplicationSlot(ctx, conn, slot, "pgoutput", pglogrepl.CreateReplicationSlotOptions{
		Temporary: true, Mode: pglogrepl.LogicalReplication, SnapshotAction: "EXPORT_SNAPSHOT",
	})
	if err != nil {
		done()
		return "", "", nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
			"create a temporary replication slot for a read of a table keyed by row hash; it needs a free slot of max_replication_slots")
	}
	lsn, err := pglogrepl.ParseLSN(res.ConsistentPoint)
	if err != nil || strings.ContainsAny(res.SnapshotName, "'\\") {
		done()
		return "", "", nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid exported snapshot " + res.SnapshotName)
	}
	return res.SnapshotName, lsn.String(), done, nil
}
