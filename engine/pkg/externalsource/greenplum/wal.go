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
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// outputPlugin decodes the WAL of the segments. test_decoding comes with
// PostgreSQL 9.4, which Greenplum 6 is, and prints every change as text;
// pgoutput exists since PostgreSQL 10.
const outputPlugin = "test_decoding"

// pluginArgs make test_decoding print the transaction ID and commit time,
// and skip transactions without changes.
var pluginArgs = []string{`"include-xids" '1'`, `"include-timestamp" '1'`, `"skip-empty-xacts" '1'`}

// slotLostError is a segment whose slot can stream no further: its changes
// since the slot stopped are lost, and the segment is synchronized again
// from a new slot (resyncSegments).
type slotLostError struct {
	segment Segment
	reason  string
	err     error
}

func (e *slotLostError) Error() string {
	msg := fmt.Sprintf("the replication slot of %s can stream no further: %s", e.segment, e.reason)
	if e.err != nil {
		msg += ": " + e.err.Error()
	}
	return msg
}

func (e *slotLostError) Unwrap() error { return e.err }

// isNextRelfilenode tells an error of the decoder of Greenplum 6 at
// XLOG_NEXTRELFILENODE (0xB0), which Greenplum adds to the WAL and which the
// decoder does not know: no slot can be decoded past it.
func isNextRelfilenode(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && strings.Contains(pe.Message, "unexpected RM_XLOG_ID record type: 176")
}

// classifySegmentError explains the errors of a segment that Greenplum 6
// raises for logical decoding itself.
func classifySegmentError(segment Segment, err error) error {
	var pe *pgconn.PgError
	if err == nil || !errors.As(err, &pe) {
		return err
	}
	switch {
	case isNextRelfilenode(err):
		// A segment writes the record the first time it takes a relation
		// file after it started, and after every 8192 files: CREATE
		// TABLE, TRUNCATE, temporary tables.
		return &slotLostError{segment: segment, err: err, reason: "logical decoding of Greenplum 6 stops at the " +
			"nextRelfilenode record that the segment writes as relations take new files, the first time after it started " +
			"and after every 8192 (CREATE TABLE, TRUNCATE, temporary tables)"}
	case strings.Contains(pe.Message, outputPlugin) && (pe.Code == "58P01" || strings.Contains(pe.Message, "could not access file")):
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, fmt.Sprintf(
			"%s has no %s plugin: Greenplum 6 does not ship it; build contrib/test_decoding of its PostgreSQL version "+
				"and install it on every segment host", segment, outputPlugin))
	}
	return err
}

// SegmentConfigs configures the connections to the primary segments, in
// utility mode.
func SegmentConfigs(coordinator *pgconn.Config, version Version, segments []Segment) map[int]*pgconn.Config {
	cfgs := make(map[int]*pgconn.Config, len(segments))
	for _, s := range segments {
		cfgs[s.Content] = segmentConfig(coordinator, s.Host, s.Port, version.Major)
	}
	return cfgs
}

// CheckSegment checks that a segment can decode its WAL.
func CheckSegment(ctx context.Context, cfg *pgconn.Config, segment Segment) (err error) {
	defer func() { err = postgreslogical.ClassifyError(err) }()
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		// a segment that is down or restarting: the pipeline retries
		return errors.Annotate(err, "connect to "+segment.String()+" in utility mode")
	}
	defer conn.Close(context.WithoutCancel(ctx))
	rows, err := query(ctx, conn, "SELECT current_setting('wal_level'), current_setting('max_replication_slots')")
	if err != nil {
		return err
	}
	if rows[0][0] != "logical" {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"%s has wal_level %s; --gp-cdc-mode=wal decodes the WAL of every primary segment and needs wal_level = logical "+
				"and max_replication_slots on all of them; on a cluster that cannot decode its WAL, use --gp-cdc-mode=query",
			segment, rows[0][0]))
	}
	if n, _ := strconv.Atoi(rows[0][1]); n < 1 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"%s has max_replication_slots %s; the capture needs a slot on every primary segment", segment, rows[0][1]))
	}
	return nil
}

// PrepareSlot creates the slot of a new capture on a segment, as
// postgreslogical.PrepareSlot does: a slot of an earlier capture of the
// applier is dropped first. The slot keeps the WAL of the segment from its
// consistent point, which streaming starts at.
func PrepareSlot(ctx context.Context, cfg *pgconn.Config, segment Segment, slot string) (_ pglogrepl.LSN, err error) {
	defer func() { err = postgreslogical.ClassifyError(classifySegmentError(segment, err)) }()
	exists, err := slotPlugin(ctx, cfg, slot)
	if err != nil {
		return 0, err
	}
	conn, err := pgconn.ConnectConfig(ctx, replicationConfig(cfg))
	if err != nil {
		return 0, errors.Annotate(err, "replication connection to "+segment.String())
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if exists != "" {
		if exists != outputPlugin {
			return 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"replication slot %s on %s uses plugin %s, it is not a slot of this applier: choose another --gp-slot",
				slot, segment, exists))
		}
		if err := pglogrepl.DropReplicationSlot(ctx, conn, slot, pglogrepl.DropReplicationSlotOptions{}); err != nil {
			return 0, err
		}
		log.Warn("greenplum applier dropped the replication slot of an earlier capture to start a new one",
			zap.String("slot", slot), zap.Stringer("segment", segment))
	}
	// PostgreSQL 9.4 takes no snapshot action.
	res, err := pglogrepl.CreateReplicationSlot(ctx, conn, slot, outputPlugin, pglogrepl.CreateReplicationSlotOptions{
		Mode: pglogrepl.LogicalReplication,
	})
	if err != nil {
		return 0, err
	}
	lsn, err := pglogrepl.ParseLSN(res.ConsistentPoint)
	if err != nil {
		return 0, err
	}
	log.Info("greenplum created a replication slot", zap.String("slot", slot), zap.Stringer("segment", segment),
		zap.Stringer("consistentPoint", lsn))
	return lsn, nil
}

// slotPlugin returns the plugin of the slot in this database, empty when it
// does not exist; a slot of another database fails.
func slotPlugin(ctx context.Context, cfg *pgconn.Config, slot string) (string, error) {
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return "", err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	rows, err := query(ctx, conn, `SELECT COALESCE(plugin, ''), COALESCE(database, '') = current_database()
  FROM pg_replication_slots WHERE slot_name = $1`, slot)
	if err != nil || len(rows) == 0 {
		return "", err
	}
	if rows[0][1] != "t" {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"replication slot %s is not a logical slot of this database: choose another --gp-slot", slot))
	}
	return rows[0][0], nil
}

// segmentEvent is what a segment stream hands the merge: a transaction, or
// with no rows the position up to which the segment has nothing more.
type segmentEvent struct {
	segment int
	txn     *committed
}

// segmentStream streams the changes of one segment from its slot.
type segmentStream struct {
	segment Segment
	cfg     *pgconn.Config
	slot    string
	// replicated: this segment reads the tables DISTRIBUTED REPLICATED.
	replicated bool
	resolver   tableResolver
	// confirm is the position the applied transactions of the segment end
	// at, which the merge sets and the stream confirms.
	confirm        atomic.Uint64
	statusInterval time.Duration
	receiveTimeout time.Duration
	// heartbeat is how often an idle segment reports where it is, so that
	// its slot moves over WAL without captured changes.
	heartbeat time.Duration
}

// run streams until ctx is done or an error occurs. The slot starts at its
// confirmed position: every transaction after it is sent again, and
// applying it again converges, since its rows carry whole values.
func (s *segmentStream) run(ctx context.Context, events chan<- segmentEvent) (err error) {
	defer func() {
		if ctx.Err() != nil {
			// stopped, or another segment failed
			err = nil
		}
		var lost *slotLostError
		if !errors.As(err, &lost) {
			err = postgreslogical.ClassifyError(classifySegmentError(s.segment, err))
		}
	}()
	exists, err := slotPlugin(ctx, s.cfg, s.slot)
	if err != nil {
		return err
	}
	if exists == "" {
		return &slotLostError{segment: s.segment, reason: fmt.Sprintf("slot %s does not exist; it was dropped, "+
			"or the segment failed over to its mirror, which has no slot", s.slot)}
	}
	if exists != outputPlugin {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"replication slot %s on %s uses plugin %s, not %s", s.slot, s.segment, exists, outputPlugin))
	}
	conn, err := pgconn.ConnectConfig(ctx, replicationConfig(s.cfg))
	if err != nil {
		return errors.Annotate(err, "replication connection to "+s.segment.String())
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if err := pglogrepl.StartReplication(ctx, conn, s.slot, 0, pglogrepl.StartReplicationOptions{
		Mode: pglogrepl.LogicalReplication, PluginArgs: pluginArgs,
	}); err != nil {
		return err
	}
	log.Info("greenplum segment streaming started", zap.Stringer("segment", s.segment), zap.String("slot", s.slot))

	dec := newDecoder(s.segment.Content, s.resolver, s.replicated)
	var (
		// end is the end of the last transaction decoded, or the position
		// the server has sent everything up to; sent is the last end the
		// merge got.
		end, sent     pglogrepl.LSN
		nextStatus    time.Time
		lastReceive   = time.Now()
		lastHeartbeat = time.Now()
		transactions  int
	)
	defer func() {
		log.Info("greenplum segment streaming stopped", zap.Stringer("segment", s.segment),
			zap.Stringer("end", end), zap.Int("transactions", transactions))
	}()
	send := func(ev segmentEvent) error {
		select {
		case events <- ev:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	sendStatus := func(replyRequested bool) error {
		confirmed := pglogrepl.LSN(s.confirm.Load())
		nextStatus = time.Now().Add(s.statusInterval)
		return pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
			WALWritePosition: confirmed, WALFlushPosition: confirmed, WALApplyPosition: confirmed,
			ReplyRequested: replyRequested,
		})
	}
	if err := sendStatus(false); err != nil {
		return err
	}
	for {
		if !time.Now().Before(nextStatus) {
			if err := sendStatus(time.Since(lastReceive) >= s.statusInterval); err != nil {
				return err
			}
		}
		if !dec.open && end > sent && time.Since(lastHeartbeat) >= s.heartbeat {
			if err := send(segmentEvent{segment: s.segment.Content, txn: &committed{end: end}}); err != nil {
				return err
			}
			sent, lastHeartbeat = end, time.Now()
		}
		rctx, cancel := context.WithDeadline(ctx, nextStatus)
		raw, err := conn.ReceiveMessage(rctx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if pgconn.Timeout(err) {
				if time.Since(lastReceive) > s.receiveTimeout {
					// a hung connection: the pipeline reconnects
					return fmt.Errorf("no replication message from %s within %s", s.segment, s.receiveTimeout)
				}
				continue
			}
			return err
		}
		lastReceive = time.Now()
		var data []byte
		switch msg := raw.(type) {
		case *pgproto3.CopyData:
			data = msg.Data
		case *pgproto3.ErrorResponse:
			return pgconn.ErrorResponseToPgError(msg)
		default:
			continue
		}
		if len(data) == 0 {
			continue
		}
		switch data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(data[1:])
			if err != nil {
				return err
			}
			// The server has sent every transaction that ends at or before
			// the position it reports.
			if !dec.open && pkm.ServerWALEnd > end {
				end = pkm.ServerWALEnd
			}
			if pkm.ReplyRequested {
				if err := sendStatus(false); err != nil {
					return err
				}
			}
		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(data[1:])
			if err != nil {
				return err
			}
			txn, err := dec.add(ctx, string(xld.WALData), xld.WALStart)
			if err != nil {
				return err
			}
			if txn == nil {
				continue
			}
			end = txn.end
			if len(txn.rows) == 0 {
				// a transaction of other tables: the next heartbeat moves
				// the slot over it
				continue
			}
			transactions++
			if err := send(segmentEvent{segment: s.segment.Content, txn: txn}); err != nil {
				return err
			}
			sent = end
		}
	}
}

// pendingEnd is where a segment ends after the transaction of seq.
type pendingEnd struct {
	seq     uint64
	segment int
	end     pglogrepl.LSN
}

// streamWAL streams the segments in parallel and applies their
// transactions in the order they arrive. The changes of one key are on one
// segment (Resolve), in its commit order: the target converges to the
// source, although a distributed transaction is applied as one transaction
// per segment. A segment confirms to its slot the end of its transactions
// that the durable checkpoint covers. It returns the last commit sequence
// it applied.
func streamWAL(ctx context.Context, cfg Config, cat *catalog, seq uint64, sink externalsource.TxnSink, durable persisted,
) (uint64, error) {
	streams := make(map[int]*segmentStream, len(cfg.Segments))
	replicatedSegment := cfg.Segments[0].Content
	for _, s := range cfg.Segments {
		streams[s.Content] = &segmentStream{
			segment: s, cfg: cfg.SegmentConns[s.Content], slot: cfg.Slot, replicated: s.Content == replicatedSegment,
			resolver: cat, statusInterval: cfg.StatusInterval, receiveTimeout: cfg.ReceiveTimeout, heartbeat: cfg.StatusInterval,
		}
	}
	g, gctx := errgroup.WithContext(ctx)
	events := make(chan segmentEvent, 4*len(streams))
	for _, s := range streams {
		g.Go(func() error { return s.run(gctx, events) })
	}
	g.Go(func() error {
		var (
			pending   []pendingEnd
			ticker    = time.NewTicker(time.Second)
			nextCheck = time.Now().Add(tableCheckInterval)
			applied   uint64
		)
		defer ticker.Stop()
		defer func() {
			log.Info("greenplum streaming stopped", zap.Uint64("lastSeq", seq), zap.Uint64("transactions", applied))
		}()
		for {
			select {
			case <-gctx.Done():
				return nil
			case ev := <-events:
				seq++
				txn := &externalsource.Txn{CommitSeq: seq, Position: walPosition(seq)}
				if len(ev.txn.rows) > 0 {
					txn.Rows = ev.txn.rows
					txn.SourceCommitID = lsnString(ev.segment, ev.txn.end)
					txn.CommitTime = ev.txn.commitTime
					applied++
				}
				if _, err := sink.Apply(gctx, txn); err != nil {
					if gctx.Err() != nil {
						return nil
					}
					return err
				}
				pending = append(pending, pendingEnd{seq: seq, segment: ev.segment, end: ev.txn.end})
			case <-ticker.C:
				if !time.Now().Before(nextCheck) {
					if err := cat.check(gctx); err != nil {
						return err
					}
					nextCheck = time.Now().Add(tableCheckInterval)
				}
			}
			// Confirm what the durable checkpoint covers.
			if p := durable.Persisted(); p.Position.File == walPositionFile {
				i := 0
				for ; i < len(pending) && pending[i].seq <= p.CommitSeq; i++ {
					streams[pending[i].segment].confirm.Store(uint64(pending[i].end))
				}
				pending = pending[i:]
			}
		}
	})
	err := g.Wait()
	return seq, err
}

// tableCheckInterval is how often streaming checks the captured tables.
const tableCheckInterval = 30 * time.Second
