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

// Package greenplum captures Greenplum tables, from Greenplum 6 on: an
// initial snapshot, read through the coordinator, then their changes, in
// one of two modes.
//
// ModeWAL decodes the WAL of every primary segment, as the CDC design of
// the Greenplum community does: a logical replication slot of the
// test_decoding plugin on each segment, in utility mode, streamed in
// parallel. The rows of a key stay on one segment, so its changes arrive in
// order, and the segments are applied as they arrive.
//
// ModeQuery reads the rows whose incremental column grew, as the JDBC
// sources of Flink and SeaTunnel do. It needs nothing of the cluster but
// SELECT, and captures neither deletes nor append-only gaps.
//
// Both resume from a durable checkpoint in the target: the slots, or the
// watermarks, move only over what the checkpoint covers.
package greenplum

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
)

// Checkpoint positions. The offset of a streaming position is the commit
// sequence of the transaction; the slots, or the watermarks, hold where
// each segment, or table, resumes.
const (
	walPositionFile           = "gp-wal"
	queryPositionFile         = "gp-query"
	walSnapshotPositionFile   = "gp-snapshot-wal"
	querySnapshotPositionFile = "gp-snapshot-query"
)

func walPosition(seq uint64) externalsource.Position {
	return externalsource.Position{File: walPositionFile, Offset: seq}
}

func queryPosition(seq uint64) externalsource.Position {
	return externalsource.Position{File: queryPositionFile, Offset: seq}
}

// SnapshotPosition is the checkpoint position of a new capture that takes a
// snapshot first.
func SnapshotPosition(mode Mode) externalsource.Position {
	if mode == ModeQuery {
		return externalsource.Position{File: querySnapshotPositionFile}
	}
	return externalsource.Position{File: walSnapshotPositionFile}
}

// StreamPosition is the checkpoint position of a new capture without a
// snapshot.
func StreamPosition(mode Mode) externalsource.Position {
	if mode == ModeQuery {
		return queryPosition(0)
	}
	return walPosition(0)
}

// Config configures a Greenplum source.
type Config struct {
	Mode Mode
	// Conn connects to the database of the tables on the coordinator.
	Conn    *pgconn.Config
	Version Version
	Tables  []*Table
	// Segments are the primary segments, and SegmentConns connect to them
	// in utility mode by content (ModeWAL).
	Segments     []Segment
	SegmentConns map[int]*pgconn.Config
	// Slot names the slot of the capture on every segment (ModeWAL).
	Slot string
	// Resync keeps the segments whose slots were lost, which ModeWAL
	// synchronizes again from new slots; nil stops the capture instead.
	// TargetKeys reads the keys of their target rows.
	Resync SlotResync
	// StatusInterval is how often the segments confirm the applied
	// position to their slots, and ReceiveTimeout fails a segment that
	// stays silent.
	StatusInterval time.Duration
	ReceiveTimeout time.Duration
	// Watermarks keeps the watermarks of ModeQuery, which polls every
	// PollInterval, reading again PollLookback of a time column.
	Watermarks   *WatermarkStore
	PollInterval time.Duration
	PollLookback time.Duration
	// DeleteScanInterval, when not 0, is how often ModeQuery starts a scan
	// of the target keys for rows deleted in the source, checking up to
	// DeleteScanRows keys between two polls; TargetKeys reads them.
	DeleteScanInterval time.Duration
	DeleteScanRows     int
	TargetKeys         TargetKeys
	// ViewRefreshInterval is how often ModeQuery refreshes the Views
	// without an incremental column as a whole, of at most ViewMaxRows rows
	// (0 does not bound them).
	ViewRefreshInterval time.Duration
	ViewMaxRows         int
	// SnapshotWorkers splits of the tables are copied at a time, in
	// transactions of SnapshotBatchRows rows; a poll reads pages of as many
	// rows. SnapshotFromSegments splits the tables that are not REPLICATED
	// by segment, read on Segments in utility mode through SegmentConns.
	// SnapshotProgress, when set, keeps how far the snapshot got, which a
	// restart resumes from.
	SnapshotWorkers      int
	SnapshotBatchRows    int
	SnapshotFromSegments bool
	SnapshotProgress     SnapshotProgress
	SnapshotPacer        externalsource.SnapshotPacer
	// Progress is how often the snapshot logs how far it got.
	Progress time.Duration
}

// persisted is implemented by a sink that knows which checkpoint is durable:
// only what it covers may be confirmed to a slot, or saved as a watermark.
type persisted interface {
	Persisted() externalsource.Checkpoint
}

// Run copies the tables when start is a snapshot position, then captures
// their changes until ctx is done or an error occurs.
func Run(ctx context.Context, cfg Config, start externalsource.Checkpoint, sink externalsource.TxnSink) (err error) {
	defer func() { err = postgreslogical.ClassifyError(err) }()
	if cfg.StatusInterval <= 0 {
		cfg.StatusInterval = 10 * time.Second
	}
	if cfg.ReceiveTimeout <= 0 {
		cfg.ReceiveTimeout = 5 * time.Minute
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 5 * time.Second
	}
	if cfg.SnapshotBatchRows <= 0 {
		cfg.SnapshotBatchRows = 1000
	}
	if cfg.ViewRefreshInterval <= 0 {
		cfg.ViewRefreshInterval = time.Minute
	}
	durable, ok := sink.(persisted)
	if !ok {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the Greenplum sink cannot tell its durable checkpoint")
	}
	snapshotFile, streamFile := walSnapshotPositionFile, walPositionFile
	if cfg.Mode == ModeQuery {
		snapshotFile, streamFile = querySnapshotPositionFile, queryPositionFile
	}
	conn, err := pgconn.ConnectConfig(ctx, cfg.Conn)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	baseTypes, err := postgreslogical.DomainBaseTypes(ctx, conn)
	if err != nil {
		return err
	}

	seq := start.CommitSeq
	var (
		marks     map[string]string
		viewsRead map[string]viewRows
	)
	switch start.Position.File {
	case snapshotFile:
		var snapshotMarks map[string]string
		if seq, snapshotMarks, viewsRead, err = snapshot(ctx, cfg, cfg.Tables, baseTypes, seq, start.Position, sink,
			durable); err != nil {
			return err
		}
		seq++
		if cfg.Mode == ModeQuery {
			marks = make(map[string]string, len(cfg.Tables))
			for _, t := range cfg.Tables {
				if !t.Whole {
					marks[t.Source] = snapshotMarks[t.Source]
				}
			}
		}
		// The end of the snapshot, which the stream starts after.
		end := &externalsource.Txn{CommitSeq: seq, Position: externalsource.Position{File: streamFile, Offset: seq}}
		if _, err := sink.Apply(ctx, end); err != nil {
			return err
		}
	case streamFile:
	default:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"checkpoint position %s was not written by the Greenplum source in --gp-cdc-mode=%s", start.Position, cfg.Mode))
	}
	if cfg.Mode == ModeQuery {
		p := &poller{
			cfg: cfg, conn: conn, tables: cfg.Tables, baseTypes: baseTypes, sink: sink, durable: durable,
			store: cfg.Watermarks, seq: seq, saved: map[string]string{},
			views: viewStates(cfg.Tables, viewsRead, cfg.ViewRefreshInterval),
		}
		if cfg.DeleteScanInterval > 0 {
			p.deletes = &deleteScan{keys: cfg.TargetKeys, interval: cfg.DeleteScanInterval, rows: max(cfg.DeleteScanRows, 1)}
		}
		if marks != nil {
			// saved once the end of the snapshot is durable
			p.marks = marks
			for source, mark := range marks {
				p.pending = append(p.pending, pendingMark{seq: seq, source: source, mark: mark})
			}
		} else {
			if p.marks, err = cfg.Watermarks.Load(ctx); err != nil {
				return err
			}
			for k, v := range p.marks {
				p.saved[k] = v
			}
		}
		return p.run(ctx)
	}
	return streamResyncing(ctx, cfg, conn, baseTypes, seq, sink, durable)
}
