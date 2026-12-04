// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"sync"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Only the capture goroutine writes pending. Coverage and point become visible
// together after ALL transactions in a physical event have reached the spool.
// This is an ephemeral read barrier, never a downstream acknowledgement.
type readOnlySnapshotFrontier struct {
	queue   *snapshotQueue
	pending []string
	mu      sync.Mutex
	covered gomysql.GTIDSet
	point   ReadOnlyCheckpoint
	ready   chan struct{}
}

func newReadOnlySnapshotFrontier(queue *snapshotQueue, point ReadOnlyCheckpoint, server string) (*readOnlySnapshotFrontier, error) {
	if _, err := point.validate(server); err != nil {
		return nil, err
	}
	covered, err := parseWatermark(point.GTIDs)
	if err != nil {
		return nil, err
	}
	return &readOnlySnapshotFrontier{queue: queue, covered: covered, point: point, ready: make(chan struct{}, 1)}, nil
}

func (f *readOnlySnapshotFrontier) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	if txn.SourceCommitID != "" {
		if _, err := singleGTID(txn.SourceCommitID); err != nil {
			return false, err
		}
	}
	ok, err := f.queue.Apply(ctx, txn)
	if err == nil && txn.SourceCommitID != "" {
		f.pending = append(f.pending, txn.SourceCommitID)
	}
	return ok, err
}

func (f *readOnlySnapshotFrontier) Watermark() externalsource.Checkpoint { return f.queue.Watermark() }

func (f *readOnlySnapshotFrontier) advance(point externalsource.Position, previousGTIDs *replication.PreviousGTIDsEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, err := decodePosition(point)
	if err != nil {
		return err
	}
	if p.snapshot != nil || p.seal == "" || p.pos <= 4 {
		return errPositionLost("read-only capture frontier requires a sealed complete physical boundary")
	}
	previous, err := decodePosition(f.point.Position)
	if err != nil {
		return err
	}
	if err := checkCheckpointServer(previous.server, p.server); err != nil {
		return err
	}
	cmp, err := comparePhysicalFiles(previous.file, p.file)
	if err != nil {
		return err
	}
	if cmp > 0 || cmp == 0 && previous.pos > p.pos {
		return errPositionLost("read-only capture frontier moved backwards")
	}
	if cmp == 0 && previous.pos == p.pos {
		if previous.seal != p.seal || len(f.pending) != 0 {
			return errPositionLost("read-only capture frontier split or changed a physical event")
		}
		return nil
	}
	covered := f.covered.Clone()
	for _, gtid := range f.pending {
		one, err := singleGTID(gtid)
		if err != nil {
			return err
		}
		if covered.Contain(one) {
			return errPositionLost("read-only capture frontier repeated a committed GTID")
		}
		if err := covered.Update(gtid); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "extend physical read barrier coverage")
		}
	}
	if previousGTIDs != nil {
		previous, err := parseWatermark(previousGTIDs.GTIDSets)
		if err != nil {
			return err
		}
		if err := previous.Update(f.point.PurgedGTIDs); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "verify rotated read barrier coverage")
		}
		if previous.String() != covered.String() {
			return errPositionLost("rotated Binlog previous GTIDs differ from complete capture coverage and frozen purged GTIDs")
		}
	}
	f.covered, f.pending = covered, nil
	// GTIDs are serialized only when a reader freezes this barrier. Serializing
	// the entire historical set for every busy-source event is unnecessary.
	f.point.Position = point
	select {
	case f.ready <- struct{}{}:
	default:
	}
	return nil
}

func (f *readOnlySnapshotFrontier) wait(ctx context.Context, cut position) (ReadOnlyCheckpoint, error) {
	for {
		if err := ctx.Err(); err != nil {
			return ReadOnlyCheckpoint{}, err
		}
		f.mu.Lock()
		point := f.point
		p, err := decodePosition(point.Position)
		if err == nil {
			err = checkCheckpointServer(cut.server, p.server)
		}
		var cmp int
		if err == nil {
			cmp, err = comparePhysicalFiles(p.file, cut.file)
		}
		reached := err == nil && (cmp > 0 || cmp == 0 && p.pos >= cut.pos)
		if reached {
			point.GTIDs = f.covered.String()
		}
		f.mu.Unlock()
		if err != nil || reached {
			return point, err
		}
		select {
		case <-ctx.Done():
			return ReadOnlyCheckpoint{}, ctx.Err()
		case <-f.ready:
		}
	}
}

// The assembler may return several transactions from one compressed event.
// Never signal a barrier midway through that event, inside a transaction, or
// at the synthetic introduction/pos=4 of a newly rotated file.
func advanceReadOnlyFrontier(cfg *Config, asm *assembler, event *replication.BinlogEvent) error {
	if cfg.readOnlyFrontier == nil || asm.group != nil || asm.prefix == nil ||
		!asm.prefix.format || asm.endSeal == "" || asm.end != asm.prefix.offset {
		return nil
	}
	var previous *replication.PreviousGTIDsEvent
	if event != nil && event.Header.EventType == replication.PREVIOUS_GTIDS_EVENT {
		var ok bool
		previous, ok = event.Event.(*replication.PreviousGTIDsEvent)
		if !ok || previous == nil {
			return errPositionLost("rotated Binlog lacks decoded previous GTIDs")
		}
	}
	return cfg.readOnlyFrontier((position{server: asm.server, file: asm.file, pos: asm.end, seal: asm.endSeal}).encode(), previous)
}

// SQL's gtid_executed can lag rows already visible to a short RC read. Sample
// only the physical writer position AFTER that read, then derive high from
// the SAME verified capture stream. Wait for that fixed coverage to become
// executed before the next low/read or downstream publication. No source lock,
// write, extra dump connection, or per-chunk whole-file proof is needed.
func sampleReadOnlySnapshotHigh(ctx context.Context, cfg Config, frontier *readOnlySnapshotFrontier) (ReadOnlyCheckpoint, error) {
	ctx, cancel := context.WithTimeout(ctx, proofTimeout(cfg.ProofTimeout))
	defer cancel()
	conn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return ReadOnlyCheckpoint{}, errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	var server string
	err = conn.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&server)
	if err != nil {
		err = errors.WrapError(errors.ErrMySQLQueryError, err)
	} else {
		err = checkCheckpointServer(cfg.ServerUUID, server)
	}
	var file string
	var offset uint32
	if err == nil {
		file, offset, err = BinlogPosition(ctx, conn)
	}
	conn.Close() // Capture's runtime guard may need the same one-connection pool.
	if err != nil {
		return ReadOnlyCheckpoint{}, err
	}
	point, err := frontier.wait(ctx, position{server: cfg.ServerUUID, file: file, pos: offset})
	if err != nil {
		return ReadOnlyCheckpoint{}, err
	}
	conn, err = cfg.DB.Conn(ctx)
	if err != nil {
		return ReadOnlyCheckpoint{}, errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	defer conn.Close()
	if err := conn.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&server); err != nil {
		return ReadOnlyCheckpoint{}, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if err := checkCheckpointServer(cfg.ServerUUID, server); err != nil {
		return ReadOnlyCheckpoint{}, err
	}
	coverage, err := parseWatermark(point.GTIDs)
	if err != nil {
		return ReadOnlyCheckpoint{}, err
	}
	if err := waitReadOnlyGTIDVisibility(ctx, conn, coverage); err != nil {
		return ReadOnlyCheckpoint{}, err
	}
	return point, nil
}
