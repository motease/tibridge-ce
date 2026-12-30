// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
)

var binlogStartFile = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]*$`)
var errNoEarlierCommit = errors.New("no retained binlog commit before requested time")

// ResolveIncrementalStart pins a file:offset on the same source connection as
// its UUID and high-water mark. The dump used for time resolution independently
// checks the UUID and never changes a durable cursor.
func ResolveIncrementalStart(ctx context.Context, db *sql.DB, sc replication.BinlogSyncerConfig, file string, pos uint64, at time.Time) (string, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		return "", "", err
	}
	defer conn.Close()
	var uuid string
	var now int64
	if err := conn.QueryRowContext(ctx, "SELECT @@server_uuid, CAST(UNIX_TIMESTAMP(NOW(6))*1000000 AS SIGNED)").Scan(&uuid, &now); err != nil {
		return "", "", err
	}
	if !at.IsZero() && at.UnixMicro() > now {
		return "", "", fmt.Errorf("requested time is later than the MySQL source clock")
	}
	last, high, err := BinlogPosition(ctx, conn)
	if err != nil {
		return "", "", err
	}
	if !at.IsZero() {
		logs, err := readOnlyStatus(ctx, conn, "SHOW BINARY LOGS")
		if err != nil {
			return "", "", err
		}
		// Try the file containing our pinned high water first. If its first
		// commit is already too late, start one file earlier. This avoids
		// streaming the whole retention period for a recent handoff.
		start := len(logs) - 1
		for start >= 0 && logs[start]["Log_name"] != last {
			start--
		}
		if start < 0 {
			return "", "", fmt.Errorf("current MySQL binlog is no longer retained")
		}
		sc.EventCacheCount = 8
		sc.RowsEventDecodeFunc = func(e *replication.RowsEvent, b []byte) error { _, err := e.DecodeHeader(b); return err }
		for ; start >= 0; start-- {
			var random [4]byte
			if _, err = rand.Read(random[:]); err != nil {
				return "", "", err
			}
			sc.ServerID = binary.LittleEndian.Uint32(random[:]) | 1<<31
			file = logs[start]["Log_name"]
			if file == "" {
				return "", "", fmt.Errorf("missing MySQL binlog file name")
			}
			reader, closeStream, errOpen := openBinlogStream(ctx, sc, uuid, file, 4)
			if errOpen != nil {
				return "", "", errOpen
			}
			file, pos, err = binlogTimeBoundary(ctx, reader, uuid, file, last, high, at)
			closeStream()
			if err == nil {
				break
			}
			if !errors.Is(err, errNoEarlierCommit) || start == 0 {
				return "", "", err
			}
		}
	} else if file == "" {
		file, pos = last, high
	}
	if !binlogStartFile.MatchString(file) || len(file)+len(uuid)+1 > maxPositionFile || pos < 4 || file == last && pos > high {
		return "", "", fmt.Errorf("invalid MySQL start position or position ahead of current binlog")
	}
	// A new incremental task has no prefix seal for a 64-bit restart.
	if pos > math.MaxUint32 {
		return "", "", fmt.Errorf("MySQL direct start offset exceeds 32 bits; choose a boundary in the next binlog")
	}
	if err := checkBinlogFile(ctx, conn, file, pos); err != nil {
		return "", "", err
	}
	if pos != 4 && (file != last || pos != high) {
		// SHOW accepts only literals here. file and pos have already passed a
		// strict ASCII allowlist and the server's own retained-file check.
		rows, err := readOnlyStatus(ctx, conn, fmt.Sprintf("SHOW BINLOG EVENTS IN '%s' FROM %d LIMIT 1", file, pos))
		if err != nil {
			return "", "", err
		}
		if len(rows) != 1 || rows[0]["Pos"] != fmt.Sprint(pos) || !transactionBoundaryEvent(rows[0]["Event_type"]) {
			return "", "", fmt.Errorf("binlog offset must point at the next complete transaction boundary")
		}
	}
	return uuid, fmt.Sprintf("%s:%d", file, pos), nil
}

func transactionBoundaryEvent(name string) bool {
	switch strings.ToLower(name) {
	case "gtid", "anonymous_gtid", "gtid_tagged", "previous_gtids", "rotate", "stop", "format_desc":
		return true
	}
	return false
}

// MySQL 8.0 records immediate_commit_timestamp in both named and anonymous
// GTIDs. Event-header times are statement timestamps and are unsafe for a
// long-running transaction. Never substitute them or silently seek to now.
func binlogTimeBoundary(ctx context.Context, reader BinlogEventReader, server, file, last string, high uint64, at time.Time) (string, uint64, error) {
	prefix, err := newBinlogPrefix(server, file)
	if err != nil {
		return "", 0, err
	}
	prior := false
	for {
		ev, err := reader.GetEvent(ctx)
		if err != nil {
			return "", 0, err
		}
		// LogPos wraps at 4 GiB. Track physical boundaries exactly as the
		// checkpoint verifier does, including artificial dump rotations.
		start := prefix.offset
		if err := prefix.add(ev); err != nil {
			return "", 0, err
		}
		var micros uint64
		switch x := ev.Event.(type) {
		case *replication.RotateEvent:
			if syntheticRotate(ev.Header) {
				continue
			}
			next := string(x.NextLogName)
			if order, err := comparePhysicalFiles(file, next); err != nil || order >= 0 || x.Position != 4 {
				return "", 0, fmt.Errorf("unexpected binlog rotation from %s to %s", file, next)
			}
			file = next
			prefix, err = newBinlogPrefix(server, file)
			if err != nil {
				return "", 0, err
			}
			continue
		case *replication.GTIDEvent:
			micros = x.ImmediateCommitTimestamp
		case *replication.GtidTaggedLogEvent:
			micros = x.ImmediateCommitTimestamp
		default:
			if file == last && prefix.offset >= high {
				if !prior {
					return "", 0, errNoEarlierCommit
				}
				return last, high, nil
			}
			continue
		}
		if micros == 0 {
			return "", 0, fmt.Errorf("MySQL binlog lacks trustworthy transaction commit timestamps; specify file:position")
		}
		if !time.UnixMicro(int64(micros)).Before(at) {
			if !prior {
				return "", 0, errNoEarlierCommit
			}
			return file, start, nil
		}
		prior = true
	}
}
