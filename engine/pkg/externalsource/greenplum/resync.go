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

package greenplum

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// SlotResync keeps the primary segments of ModeWAL to synchronize again
// from a new slot, by content, and whether their new slot was created.
type SlotResync interface {
	Load(ctx context.Context) (map[int]bool, error)
	Save(ctx context.Context, content int, created bool) error
	Done(ctx context.Context, contents []int) error
}

// ResyncStore keeps the segments to synchronize again in a table of the
// target, next to the checkpoint.
type ResyncStore struct {
	db      *sql.DB
	table   string
	applier string
}

// NewResyncStore creates the table of the segments to synchronize again
// when it is missing.
func NewResyncStore(ctx context.Context, db *sql.DB, schema, applier string) (*ResyncStore, error) {
	s := &ResyncStore{db: db, table: common.QuoteSchema(schema, "external_source_gp_resync"), applier: applier}
	if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+s.table+` (
  applier_name VARCHAR(128) NOT NULL,
  segment INT NOT NULL,
  slot_created BOOLEAN NOT NULL,
  PRIMARY KEY (applier_name, segment))`); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create the Greenplum resync table")
	}
	return s, nil
}

// Load returns the segments to synchronize again.
func (s *ResyncStore) Load(ctx context.Context) (map[int]bool, error) {
	wrap := func(err error) error {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load the Greenplum segments to synchronize again")
	}
	rows, err := s.db.QueryContext(ctx, "SELECT segment, slot_created FROM "+s.table+" WHERE applier_name = ?", s.applier)
	if err != nil {
		return nil, wrap(err)
	}
	defer rows.Close()
	segments := make(map[int]bool)
	for rows.Next() {
		var (
			content int
			created bool
		)
		if err := rows.Scan(&content, &created); err != nil {
			return nil, wrap(err)
		}
		segments[content] = created
	}
	if err := rows.Err(); err != nil {
		return nil, wrap(err)
	}
	return segments, nil
}

// Save records a segment to synchronize again.
func (s *ResyncStore) Save(ctx context.Context, content int, created bool) error {
	_, err := s.db.ExecContext(ctx, "REPLACE INTO "+s.table+" (applier_name, segment, slot_created) VALUES (?, ?, ?)",
		s.applier, content, created)
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save a Greenplum segment to synchronize again")
}

// Done removes segments synchronized again.
func (s *ResyncStore) Done(ctx context.Context, contents []int) error {
	for _, content := range contents {
		if _, err := s.db.ExecContext(ctx, "DELETE FROM "+s.table+" WHERE applier_name = ? AND segment = ?",
			s.applier, content); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "remove a Greenplum segment synchronized again")
		}
	}
	return nil
}

// Reset removes the segments of a previous capture.
func (s *ResyncStore) Reset(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM "+s.table+" WHERE applier_name = ?", s.applier)
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "reset the Greenplum segments to synchronize again")
}

// markLost records the segment of a lost slot to synchronize again, with
// every other segment whose slot cannot be decoded past the WAL it has now
// either: after a restart of the cluster, the first CREATE TABLE writes the
// nextRelfilenode record on every segment, and they are synchronized again
// together.
func markLost(ctx context.Context, cfg Config, lost *slotLostError) error {
	log.Warn("greenplum: a replication slot can stream no further; its segment is synchronized again from a new slot: "+
		"its rows are read again, on the segment, and the target rows whose keys Greenplum no longer has are deleted",
		zap.Stringer("segment", lost.segment), zap.String("reason", lost.reason), zap.Error(lost.err))
	if err := cfg.Resync.Save(ctx, lost.segment.Content, false); err != nil {
		return err
	}
	for _, s := range cfg.Segments {
		if s.Content == lost.segment.Content {
			continue
		}
		stuck, err := slotStuck(ctx, cfg.SegmentConns[s.Content], cfg.Slot)
		if err != nil {
			// it is found when it streams
			log.Warn("greenplum: cannot check the replication slot of a segment", zap.Stringer("segment", s), zap.Error(err))
			continue
		}
		if stuck {
			log.Warn("greenplum: the replication slot of another segment cannot be decoded further either; "+
				"it is synchronized again too", zap.Stringer("segment", s))
			if err := cfg.Resync.Save(ctx, s.Content, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// slotStuck tells whether the slot of a segment is missing, or cannot be
// decoded up to the current end of the WAL of the segment.
func slotStuck(ctx context.Context, cfg *pgconn.Config, slot string) (bool, error) {
	plugin, err := slotPlugin(ctx, cfg, slot)
	if err != nil || plugin == "" {
		return plugin == "", err
	}
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return false, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	current := "pg_current_xlog_location()"
	if serverVersionNum(conn) >= 100000 {
		current = "pg_current_wal_lsn()"
	}
	_, err = query(ctx, conn, "SELECT count(*) FROM pg_logical_slot_peek_changes($1, "+current+", NULL)", slot)
	if isNextRelfilenode(err) {
		return true, nil
	}
	return false, err
}

// resyncSegments synchronizes again the segments that SlotResync holds, and
// returns the last commit sequence it applied. For every segment it first
// creates a new slot, unless one was created for it before, then reads the
// rows of the tables on the segment, in utility mode, and those of the
// tables DISTRIBUTED REPLICATED when the segment is the one whose WAL they
// are decoded from, and applies them as upserts. Then it deletes the target
// rows of those tables whose keys Greenplum no longer has. No segment
// streams meanwhile, and every one streams afterwards from before the reads
// and the deletes: the changes since are applied after them, and the target
// converges. A restart goes on from the progress of the reads, as long as
// the new slot exists, and deletes again.
func resyncSegments(ctx context.Context, cfg Config, conn *pgconn.PgConn, baseTypes map[uint32]uint32, seq uint64,
	sink externalsource.TxnSink, durable persisted,
) (uint64, error) {
	pending, err := cfg.Resync.Load(ctx)
	if err != nil || len(pending) == 0 {
		return seq, err
	}
	start := time.Now()
	first := cfg.Segments[0].Content
	var (
		segments   []Segment
		contents   []int
		replicated bool
	)
	for content := range pending {
		contents = append(contents, content)
	}
	for _, s := range cfg.Segments {
		created, ok := pending[s.Content]
		if !ok {
			continue
		}
		if created {
			plugin, err := slotPlugin(ctx, cfg.SegmentConns[s.Content], cfg.Slot)
			if err != nil {
				return seq, err
			}
			created = plugin == outputPlugin
		}
		if !created {
			// rows read before the new slot may miss changes
			reset := make(map[SplitID]SplitState)
			for _, t := range cfg.Tables {
				switch {
				case !t.Replicated:
					reset[SplitID{Source: t.Source, Segment: s.Content}] = SplitState{}
				case s.Content == first:
					reset[SplitID{Source: t.Source, Segment: -1}] = SplitState{}
				}
			}
			if cfg.SnapshotProgress != nil {
				if err := cfg.SnapshotProgress.Save(ctx, reset); err != nil {
					return seq, err
				}
			}
			if _, err := PrepareSlot(ctx, cfg.SegmentConns[s.Content], s, cfg.Slot); err != nil {
				return seq, err
			}
			if err := cfg.Resync.Save(ctx, s.Content, true); err != nil {
				return seq, err
			}
		}
		segments = append(segments, s)
		replicated = replicated || s.Content == first
	}
	var tables []*Table
	for _, t := range cfg.Tables {
		if !t.Replicated || replicated {
			tables = append(tables, t)
		}
	}
	log.Info("greenplum synchronizes segments again", zap.Ints("segments", contents), zap.Int("tables", len(tables)))
	if len(segments) > 0 {
		rcfg := cfg
		rcfg.Mode, rcfg.SnapshotFromSegments, rcfg.Segments = ModeWAL, true, segments
		if seq, _, _, err = snapshot(ctx, rcfg, tables, baseTypes, seq, walPosition(seq), sink, durable); err != nil {
			return seq, err
		}
		if seq, err = deleteMissing(ctx, cfg, conn, tables, seq, sink); err != nil {
			return seq, err
		}
	}
	// segments that the cluster no longer has go too
	if err := cfg.Resync.Done(ctx, contents); err != nil {
		return seq, err
	}
	log.Info("greenplum synchronized segments again", zap.Ints("segments", contents),
		zap.Duration("duration", time.Since(start).Round(time.Second)))
	return seq, nil
}

// deleteMissing deletes the target rows of the tables whose keys Greenplum
// does not have, as the delete scan of ModeQuery finds them.
func deleteMissing(ctx context.Context, cfg Config, conn *pgconn.PgConn, tables []*Table, seq uint64,
	sink externalsource.TxnSink,
) (uint64, error) {
	if cfg.TargetKeys == nil {
		return seq, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the Greenplum source cannot read the target keys")
	}
	p := &poller{cfg: cfg, conn: conn}
	for _, t := range tables {
		var (
			after   []string
			checked int
			deleted int
		)
		for {
			keys, err := cfg.TargetKeys.Keys(ctx, t, after, cfg.SnapshotBatchRows)
			if err != nil {
				return seq, err
			}
			if len(keys) == 0 {
				break
			}
			missing, err := p.missingKeys(ctx, t, keys)
			if err != nil {
				return seq, err
			}
			if len(missing) > 0 {
				rows := make([]externalsource.RowChange, len(missing))
				for i, key := range missing {
					rows[i] = deleteRow(t, key)
				}
				seq++
				if _, err := sink.Apply(ctx, &externalsource.Txn{CommitSeq: seq, Position: walPosition(seq), Rows: rows}); err != nil {
					return seq, err
				}
				deleted += len(missing)
			}
			checked += len(keys)
			after = slices.Clone(keys[len(keys)-1])
		}
		log.Info("greenplum deleted the target rows of a table that Greenplum no longer has",
			zap.Stringer("table", t.Table), zap.Int("keysChecked", checked), zap.Int("rowsDeleted", deleted))
	}
	return seq, nil
}

// streamResyncing streams the segments, and synchronizes again the
// segments whose slots are lost, before and while it streams. Without
// SlotResync, a lost slot stops the capture.
func streamResyncing(ctx context.Context, cfg Config, conn *pgconn.PgConn, baseTypes map[uint32]uint32, seq uint64,
	sink externalsource.TxnSink, durable persisted,
) error {
	cat := newCatalog(conn, cfg.Version, cfg.Tables)
	for {
		var err error
		if cfg.Resync != nil {
			if seq, err = resyncSegments(ctx, cfg, conn, baseTypes, seq, sink, durable); err != nil {
				return err
			}
		}
		seq, err = streamWAL(ctx, cfg, cat, seq, sink, durable)
		var lost *slotLostError
		if !errors.As(err, &lost) {
			return err
		}
		if cfg.Resync == nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, fmt.Sprintf(
				"drop the slots, delete the checkpoint and take a new snapshot (%s)", lost.segment))
		}
		if err := markLost(ctx, cfg, lost); err != nil {
			return err
		}
	}
}
