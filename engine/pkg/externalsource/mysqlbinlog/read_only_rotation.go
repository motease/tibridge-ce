// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"strconv"
	"strings"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// A crashed file may end at a complete transaction without a real ROTATE.
// The dump then introduces its successor with a synthetic ROTATE. Its bytes
// alone cannot prove either EOF or continuous transaction coverage.
type readOnlyRotation struct {
	covered          gomysql.GTIDSet
	purged           string
	awaitingPrevious bool
}

func newReadOnlyRotation(cfg *Config) (*readOnlyRotation, error) {
	if cfg.readOnlyPoint == nil {
		return nil, nil
	}
	covered, err := parseWatermark(cfg.readOnlyPoint.GTIDs)
	if err != nil {
		return nil, err
	}
	return &readOnlyRotation{covered: covered, purged: cfg.readOnlyPoint.PurgedGTIDs}, nil
}

// Called after wire decoding but before assembler mutation or target delivery.
// Keep binlogPrefix.add strict. The stream owner verifies physical EOF before
// accepting a synthetic cross-file transition.
func (r *readOnlyRotation) event(ctx context.Context, cfg *Config, asm *assembler, ev *replication.BinlogEvent) error {
	if r == nil {
		if cfg.OceanBaseBinlog != nil {
			return nil
		}
		return advanceSyntheticRotation(ctx, cfg, asm, ev)
	}
	if rotate, ok := ev.Event.(*replication.RotateEvent); ok {
		next := string(rotate.NextLogName)
		if !syntheticRotate(ev.Header) {
			if r.awaitingPrevious {
				return errPositionLost("Binlog rotated before establishing previous GTID coverage")
			}
			r.awaitingPrevious = true
			return nil // The assembler checks and hashes the real rotation.
		}
		if next == asm.file {
			return nil // Strict prefix.add permits only a new-file introduction.
		}
		if r.awaitingPrevious || !asm.completeGTIDs || asm.prefix == nil {
			return errPositionLost("synthetic Binlog rotation lacks a complete sealed boundary")
		}
		if cfg.readOnlyRuntime != nil {
			if _, err := cfg.readOnlyRuntime.check(ctx, true); err != nil {
				return err
			}
		}
		if err := advanceSyntheticRotation(ctx, cfg, asm, ev); err != nil {
			return err
		}
		r.awaitingPrevious = true
		return nil
	}
	if ev.Header.EventType == replication.PREVIOUS_GTIDS_EVENT {
		previous, ok := ev.Event.(*replication.PreviousGTIDsEvent)
		if !r.awaitingPrevious || !ok || previous == nil || asm.prefix == nil || !asm.prefix.format || asm.group != nil {
			return errPositionLost("rotated Binlog lacks ordered decoded previous GTIDs")
		}
		covered, err := parseWatermark(previous.GTIDSets)
		if err != nil {
			return err
		}
		if err := covered.Update(r.purged); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "verify rotated capture coverage")
		}
		if covered.String() != r.covered.String() {
			return errPositionLost("rotated Binlog previous GTIDs differ from complete capture coverage and frozen purged GTIDs")
		}
		r.awaitingPrevious = false
		return nil
	}
	if r.awaitingPrevious && ev.Header.EventType != replication.FORMAT_DESCRIPTION_EVENT &&
		ev.Header.EventType != replication.HEARTBEAT_EVENT && ev.Header.EventType != replication.HEARTBEAT_LOG_EVENT_V2 {
		return errPositionLost("rotated Binlog has events before previous GTID coverage")
	}
	return nil
}

func (r *readOnlyRotation) observe(txns []*externalsource.Txn) error {
	if r == nil {
		return nil
	}
	for _, txn := range txns {
		one, err := singleGTID(txn.SourceCommitID)
		if err != nil {
			return err
		}
		if r.covered.Contain(one) {
			return errPositionLost("Binlog capture repeated a complete GTID")
		}
		if err := r.covered.Update(txn.SourceCommitID); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "extend rotated capture coverage")
		}
	}
	return nil
}

func advanceSyntheticRotation(ctx context.Context, cfg *Config, asm *assembler, ev *replication.BinlogEvent) error {
	if asm.prefix == nil {
		return nil
	}
	rotate, ok := ev.Event.(*replication.RotateEvent)
	if !ok || !syntheticRotate(ev.Header) || string(rotate.NextLogName) == asm.file {
		return nil
	}
	if asm.group != nil || !asm.prefix.format || asm.file != asm.prefix.file ||
		asm.end != asm.prefix.offset || asm.endSeal == "" || asm.endSeal != asm.prefix.sum() ||
		rotate.Position != 4 || ev.Header.Timestamp != 0 || ev.Header.Flags&replication.LOG_EVENT_ARTIFICIAL_F == 0 {
		return errPositionLost("synthetic Binlog rotation lacks a complete sealed boundary")
	}
	next := string(rotate.NextLogName)
	if err := verifySyntheticRotation(ctx, cfg, asm.file, asm.end, next); err != nil {
		return err
	}
	prefix, err := newBinlogPrefix(asm.server, next)
	if err != nil {
		return err
	}
	asm.prefix, asm.file, asm.end, asm.endSeal = prefix, next, 4, ""
	return nil
}

func verifySyntheticRotation(ctx context.Context, cfg *Config, file string, end uint64, next string) error {
	order, err := comparePhysicalFiles(file, next)
	if err != nil {
		return err
	}
	x, err := strconv.ParseUint(file[strings.LastIndexByte(file, '.')+1:], 10, 64)
	if err != nil {
		return errPositionLost("synthetic Binlog rotation requires numbered files")
	}
	y, err := strconv.ParseUint(next[strings.LastIndexByte(next, '.')+1:], 10, 64)
	if err != nil || order >= 0 || y-x != 1 {
		return errPositionLost("synthetic Binlog rotation skipped its immediate successor")
	}
	ctx, cancel := context.WithTimeout(ctx, proofTimeout(cfg.ProofTimeout))
	defer cancel()
	conn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	defer conn.Close()
	var server string
	if err := conn.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&server); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if err := checkCheckpointServer(cfg.ServerUUID, server); err != nil {
		return err
	}
	logs, err := readOnlyStatus(ctx, conn, "SHOW BINARY LOGS")
	if err != nil {
		return err
	}
	oldIndex, nextIndex := -1, -1
	seen := make(map[string]bool, len(logs))
	for i, entry := range logs {
		name := entry["Log_name"]
		size, err := strconv.ParseUint(entry["File_size"], 10, 64)
		if name == "" || seen[name] || err != nil || size < 4 {
			return errPositionLost("synthetic Binlog rotation received invalid log index evidence")
		}
		seen[name] = true
		if (name == file || name == next) && entry["Encrypted"] != "No" {
			return errUnsupported("synthetic Binlog EOF proof requires explicitly unencrypted log files")
		}
		if name == file {
			oldIndex = i
			if size != end {
				return errPositionLost("synthetic Binlog rotation would leave unread source bytes")
			}
		}
		if name == next {
			nextIndex = i
		}
	}
	if oldIndex < 0 || nextIndex != oldIndex+1 {
		return errPositionLost("synthetic Binlog rotation lacks adjacent retained log files")
	}
	return nil
}
