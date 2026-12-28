// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

type proofReaderFunc func(context.Context) (*replication.BinlogEvent, error)

func (f proofReaderFunc) GetEvent(ctx context.Context) (*replication.BinlogEvent, error) {
	return f(ctx)
}

func proofEvent(kind replication.EventType, start, size uint32) *replication.BinlogEvent {
	raw := make([]byte, size)
	raw[4] = byte(kind)
	binary.LittleEndian.PutUint32(raw[9:], size)
	binary.LittleEndian.PutUint32(raw[13:], start+size)
	e := &replication.BinlogEvent{
		Header:  &replication.EventHeader{EventType: kind, EventSize: size, LogPos: start + size},
		RawData: raw,
	}
	if kind == replication.FORMAT_DESCRIPTION_EVENT {
		e.Event = &replication.FormatDescriptionEvent{ChecksumAlgorithm: replication.BINLOG_CHECKSUM_ALG_OFF}
	}
	return e
}

func proofDigest(file string, events ...*replication.BinlogEvent) string {
	digest := sha256.New()
	fmt.Fprintf(digest, "ticdc-mysql-binlog-prefix-v1\x00server\x00%s\x00", file)
	for _, event := range events {
		digest.Write(event.RawData)
	}
	return fmt.Sprintf("%x", digest.Sum(nil))
}

type snapshotMarkerSink struct {
	marker externalsource.Position
	err    error
}

func (s *snapshotMarkerSink) Apply(_ context.Context, txn *externalsource.Txn) (bool, error) {
	s.marker = txn.Position
	return false, s.err
}

func (*snapshotMarkerSink) Watermark() externalsource.Checkpoint { return externalsource.Checkpoint{} }
func (*snapshotMarkerSink) Persisted() externalsource.Checkpoint { return externalsource.Checkpoint{} }

func TestConsistentSnapshotReadsBinlogBeforeLock(t *testing.T) {
	synctest.Test(t, testConsistentSnapshotReadsBinlogBeforeLock)
}

func testConsistentSnapshotReadsBinlogBeforeLock(t *testing.T) {
	locked := false
	match := sqlmock.QueryMatcherFunc(func(expected, actual string) error {
		if err := sqlmock.QueryMatcherRegexp.Match(expected, actual); err != nil {
			return err
		}
		if strings.HasPrefix(actual, "LOCK TABLES") {
			locked = true
		} else if actual == "UNLOCK TABLES" {
			locked = false
		}
		return nil
	})
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(match))
	require.NoError(t, err)
	defer db.Close()

	const file = "binlog.000013"
	format := proofEvent(replication.FORMAT_DESCRIPTION_EVENT, 4, 64)
	history := proofEvent(replication.QUERY_EVENT, format.Header.LogPos, 1<<20)
	catchup := proofEvent(replication.QUERY_EVENT, history.Header.LogPos, 64)
	suffix := proofEvent(replication.QUERY_EVENT, catchup.Header.LogPos, 32)
	events := []*replication.BinlogEvent{format, history, catchup, suffix}
	expectPosition := func(pos uint32) {
		mock.ExpectQuery("SHOW BINARY LOG STATUS").WillReturnRows(sqlmock.NewRows([]string{"File", "Position"}).AddRow(file, pos))
	}
	expectExec := func(query string) { mock.ExpectExec(query).WillReturnResult(sqlmock.NewResult(0, 0)) }
	expectPosition(history.Header.LogPos)
	expectPosition(catchup.Header.LogPos)
	expectExec("SET SESSION lock_wait_timeout")
	expectExec("LOCK TABLES")
	expectExec("SET TRANSACTION ISOLATION LEVEL")
	expectExec("START TRANSACTION WITH CONSISTENT SNAPSHOT")
	for range 2 {
		mock.ExpectQuery("SELECT @@server_uuid").WillReturnRows(sqlmock.NewRows([]string{"uuid"}).AddRow("server"))
	}
	mock.ExpectQuery("SELECT ENGINE").WillReturnRows(sqlmock.NewRows([]string{"ENGINE"}).AddRow("InnoDB"))
	mock.ExpectQuery("SELECT t.TABLE_SCHEMA").WillReturnRows(sqlmock.NewRows([]string{"schema", "table", "type", "rows", "charset"}).AddRow("db", "t", "BASE TABLE", 1, ""))
	mock.ExpectQuery("SELECT COLUMN_NAME").WillReturnRows(sqlmock.NewRows([]string{"name", "type", "fulltype", "nullable", "charset", "collation", "precision", "scale", "key", "generation"}).AddRow("v", "int", "int", "NO", "", "", 0, 0, "", ""))
	mock.ExpectQuery("SELECT INDEX_NAME").WillReturnRows(sqlmock.NewRows([]string{"index", "column", "partial"}))
	mock.ExpectQuery("SELECT 1 FROM").WillReturnRows(sqlmock.NewRows([]string{"1"}))
	expectPosition(suffix.Header.LogPos)
	expectExec("UNLOCK TABLES")
	expectExec("ROLLBACK")

	read, closed := 0, 0
	open := func(_ context.Context, name string) (BinlogEventReader, func(), error) {
		require.Equal(t, file, name)
		require.False(t, locked)
		return proofReaderFunc(func(readCtx context.Context) (*replication.BinlogEvent, error) {
			require.Less(t, read, len(events), "expected a single dump, continued from its prepared prefix")
			require.Equal(t, read == 3, locked, "only the final suffix should be read under LOCK TABLES")
			if locked {
				deadline, ok := readCtx.Deadline()
				require.True(t, ok, "snapshots must retain their total timeout while locked")
				require.Equal(t, 5*time.Second, time.Until(deadline))
			}
			if read < 2 {
				// Total prefix time exceeds both proof and snapshot-start limits;
				// every individual event arrives well within the idle limit.
				time.Sleep(20 * time.Second)
			}
			event := events[read]
			read++
			return event, nil
		}), func() { closed++ }, nil
	}
	cfg := &Config{
		DB:                   db,
		ServerUUID:           "server",
		SnapshotStartTimeout: 5 * time.Second,
		ProofTimeout:         30 * time.Second,
		Tables:               []*Table{{Schema: "db", Name: "t", Columns: []Column{{Name: "v", DataType: "int", ColumnType: "int"}}}},
		SealPosition: func(context.Context, externalsource.Position, externalsource.Position) (externalsource.Position, error) {
			t.Fatal("snapshot reopened a second dump inside the lock")
			return externalsource.Position{}, nil
		},
		PrepareSnapshotSeal: func(ctx context.Context, point, anchor externalsource.Position) (PreparedBinlogSeal, error) {
			return prepareBinlogSeal(ctx, "server", 30*time.Second, point, anchor, open)
		},
	}
	start := externalsource.Checkpoint{Position: PendingConsistentSnapshotPosition("server", cfg.Tables)}
	pos, err := decodePosition(start.Position)
	require.NoError(t, err)
	sink := &snapshotMarkerSink{err: errors.New("snapshot marker reached target")}
	err = runConsistentSnapshot(t.Context(), *cfg, start, pos, sink)
	require.ErrorIs(t, err, sink.err)
	marker, err := decodePosition(sink.marker)
	require.NoError(t, err)
	require.Equal(t, file, marker.file)
	require.Equal(t, uint64(suffix.Header.LogPos), marker.pos)
	require.Equal(t, proofDigest(file, events...), marker.seal)
	require.Equal(t, len(events), read)
	require.False(t, locked)
	require.Equal(t, 1, closed)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedBinlogSealChecksHistoryAcrossRotation(t *testing.T) {
	const old, next = "binlog.000013", "binlog.000014"
	oldFormat := proofEvent(replication.FORMAT_DESCRIPTION_EVENT, 4, 64)
	rotate := proofEvent(replication.ROTATE_EVENT, oldFormat.Header.LogPos, 64)
	rotate.Event = &replication.RotateEvent{Position: 4, NextLogName: []byte(next)}
	newFormat := proofEvent(replication.FORMAT_DESCRIPTION_EVENT, 4, 80)
	nextPoint := StreamPosition("server", next, uint64(newFormat.Header.LogPos))
	for _, tc := range []struct {
		name        string
		anchorSeal  string
		wantFailure bool
	}{
		{"matching durable anchor", proofDigest(old, oldFormat), false},
		{"changed durable anchor", strings.Repeat("0", 64), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			anchor, err := (position{server: "server", file: old, pos: uint64(oldFormat.Header.LogPos)}).withSeal(tc.anchorSeal)
			require.NoError(t, err)
			stream := replication.NewBinlogStreamer()
			for _, e := range []*replication.BinlogEvent{oldFormat, rotate, newFormat} {
				require.NoError(t, stream.AddEventToStreamer(e))
			}
			closed := 0
			session, err := prepareBinlogSeal(t.Context(), "server", time.Second, StreamPosition("server", old, uint64(oldFormat.Header.LogPos)), anchor, func(_ context.Context, file string) (BinlogEventReader, func(), error) {
				require.Equal(t, old, file)
				return stream, func() { closed++ }, nil
			})
			if tc.wantFailure {
				require.Error(t, err)
				require.Equal(t, externalsource.RepairRequired, externalsource.Classify(err))
				require.Equal(t, 1, closed)
				return
			}
			require.NoError(t, err)
			defer session.Close()
			got, err := session.Seal(t.Context(), nextPoint)
			require.NoError(t, err)
			expected, err := (position{server: "server", file: next, pos: uint64(newFormat.Header.LogPos)}).withSeal(proofDigest(next, newFormat))
			require.NoError(t, err)
			require.Equal(t, expected, got)
			_, err = session.Seal(t.Context(), anchor)
			require.Error(t, err)
			require.Equal(t, externalsource.RepairRequired, externalsource.Classify(err))
			session.Close()
			require.Equal(t, 1, closed)
		})
	}
}

func TestPrepareBinlogSealClosesInterruptedDump(t *testing.T) {
	for _, tc := range []string{"parent canceled", "stream stopped"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			closed := 0
			point := StreamPosition("server", "binlog.000013", 969224566)
			_, err := prepareBinlogSeal(ctx, "server", time.Second, point, externalsource.Position{}, func(context.Context, string) (BinlogEventReader, func(), error) {
				return proofReaderFunc(func(readCtx context.Context) (*replication.BinlogEvent, error) {
					if tc == "parent canceled" {
						cancel()
						<-readCtx.Done()
						return nil, readCtx.Err()
					}
					return nil, io.ErrUnexpectedEOF
				}), func() { closed++ }, nil
			})
			require.Error(t, err)
			require.Equal(t, 1, closed)
		})
	}
}

// Seed the byte counter just before the wrap so the tests need no multi-GiB fixture.
func TestBinlogPrefixPhysicalPosition(t *testing.T) {
	const file = "binlog.000016"
	for _, boundary := range []uint64{1 << 32, 1<<32 + 12, 2<<32 + 12} {
		t.Run(fmt.Sprint(boundary), func(t *testing.T) {
			p, err := newBinlogPrefix("server", file)
			require.NoError(t, err)
			p.format, p.offset = true, boundary-32
			a := newAssembler(&Config{ServerUUID: "server"}, file, p.offset, 10)
			a.prefix = p
			require.NoError(t, a.begin(p.offset, "", 0))
			a.group.rows = []externalsource.RowChange{{SourceTable: "db.t"}}
			xid := proofEvent(replication.XID_EVENT, uint32(p.offset), 32)
			xid.Event = &replication.XIDEvent{}
			txns, err := a.event(xid)
			require.NoError(t, err)
			require.Len(t, txns, 1)
			require.Equal(t, boundary, p.offset)
			require.Equal(t, boundary, a.tick().Position.Offset)
			require.Equal(t, boundary, txns[0].Position.Offset)
			decoded, err := decodePosition(txns[0].Position)
			require.NoError(t, err)
			require.Equal(t, boundary, decoded.pos)
			require.Equal(t, proofDigest(file, xid), decoded.seal)
			require.False(t, (gate{file: file, pos: 100}).covers(file, decoded.pos))

			// A target can be sampled before sealing, but must never be
			// truncated to a direct dump start when loaded as a checkpoint.
			point := StreamPosition("server", file, boundary)
			_, err = decodePosition(point)
			require.Error(t, err)
			session := &binlogProofSession{server: "server", prefix: p}
			sealed, err := session.Seal(t.Context(), point)
			require.NoError(t, err)
			require.Equal(t, txns[0].Position, sealed)

			stream := replication.NewBinlogStreamer()
			rotate := proofEvent(replication.ROTATE_EVENT, uint32(boundary), 44)
			rotate.Event = &replication.RotateEvent{Position: 4, NextLogName: []byte("binlog.000017")}
			format := proofEvent(replication.FORMAT_DESCRIPTION_EVENT, 4, 80)
			require.NoError(t, stream.AddEventToStreamer(rotate))
			require.NoError(t, stream.AddEventToStreamer(format))
			next, err := extendBinlogPrefix(t.Context(), stream, "server", p, "binlog.000017", 84)
			require.NoError(t, err)
			require.Equal(t, proofDigest("binlog.000017", format), next.sum())
		})
	}
}

func TestBinlogPrefixRejectsDiscontinuityAtWrap(t *testing.T) {
	const start = 1<<32 - 20
	p, err := newBinlogPrefix("server", "binlog.000016")
	require.NoError(t, err)
	p.format, p.offset = true, start
	before := p.sum()
	short := proofEvent(replication.XID_EVENT, start, 32)
	short.RawData = short.RawData[:31]
	for _, ev := range []*replication.BinlogEvent{
		proofEvent(replication.XID_EVENT, start+1, 32),
		proofEvent(replication.XID_EVENT, start-1, 32),
		proofEvent(replication.XID_EVENT, 0, 32),
		short,
	} {
		err := p.add(ev)
		require.ErrorContains(t, err, "binlog.000016:4294967276")
		require.Equal(t, externalsource.RepairRequired, externalsource.Classify(err))
		require.Equal(t, uint64(start), p.offset)
		require.Equal(t, before, p.sum())
	}
}

func TestBinlogPhysicalRotateEndingAtZero(t *testing.T) {
	const start = 1<<32 - 44
	p, err := newBinlogPrefix("server", "binlog.000016")
	require.NoError(t, err)
	p.format, p.offset = true, start
	a := newAssembler(&Config{ServerUUID: "server"}, p.file, start, 10)
	a.prefix = p
	rotate := proofEvent(replication.ROTATE_EVENT, start, 44)
	rotate.Event = &replication.RotateEvent{Position: 4, NextLogName: []byte("binlog.000017")}
	_, err = a.event(rotate)
	require.NoError(t, err)
	require.Equal(t, uint64(1<<32), p.offset)
	require.Equal(t, "binlog.000017", a.file)
	require.Equal(t, uint64(4), a.prefix.offset)
	rotate.Header.Flags = replication.LOG_EVENT_ARTIFICIAL_F
	_, err = a.event(rotate)
	require.NoError(t, err)
	require.Equal(t, uint64(4), a.prefix.offset)
}
