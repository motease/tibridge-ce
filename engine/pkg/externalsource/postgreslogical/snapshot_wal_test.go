// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package postgreslogical

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

func TestSnapshotWALFrames(t *testing.T) {
	w, err := newSnapshotWAL()
	require.NoError(t, err)
	defer w.close()
	frames := [][]byte{{1, 0xff, 0}, bytes.Repeat([]byte{3}, 300<<10), {4, 0}}
	for _, data := range frames {
		ok, err := w.appendFrame(data)
		require.NoError(t, err)
		require.True(t, ok)
	}
	info, err := w.file.Stat()
	require.NoError(t, err)
	require.Positive(t, info.Size(), "a transaction already spills before a commit or handoff")
	used := w.remaining
	w.remaining = snapshotSpoolLimit - 4
	ok, err := w.appendFrame([]byte{1})
	require.NoError(t, err)
	require.False(t, ok)
	w.remaining = used
	require.NoError(t, w.rewind())
	for _, want := range frames {
		msg, err := w.next()
		require.NoError(t, err)
		require.Equal(t, want, msg.(*pgproto3.CopyData).Data)
	}
	require.Zero(t, w.remaining)
	require.Nil(t, w.file)
}

type consistentTestSink struct {
	cp    externalsource.Checkpoint
	apply func(*externalsource.Txn) error
}

func (s *consistentTestSink) Apply(_ context.Context, tx *externalsource.Txn) (bool, error) {
	if err := s.apply(tx); err != nil {
		return false, err
	}
	s.cp = externalsource.Checkpoint{Position: tx.Position, CommitSeq: tx.CommitSeq}
	return true, nil
}
func (s *consistentTestSink) Watermark() externalsource.Checkpoint { return s.cp }
func (s *consistentTestSink) Persisted() externalsource.Checkpoint { return s.cp }

// The test controls delivery, acceptance and durability independently. A
// stopped process discards its transient spool and starts again at Persisted.
type snapshotHandoffTestSink struct {
	cp          atomic.Pointer[externalsource.Checkpoint]
	watermark   atomic.Pointer[externalsource.Checkpoint]
	copied      chan struct{}
	copyDone    chan struct{}
	boundary    chan externalsource.Checkpoint
	commits     chan *externalsource.Txn
	applyResult chan error
}

func (s *snapshotHandoffTestSink) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	if txn.Snapshot && len(txn.Rows) > 0 {
		close(s.copied)
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-s.copyDone:
		}
	}
	if !txn.Snapshot && len(txn.Rows) == 0 && s.Persisted().Position.File == consistentSnapshotFile {
		cp := externalsource.Checkpoint{CommitSeq: txn.CommitSeq, Position: txn.Position}
		s.watermark.Store(&cp)
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case s.boundary <- cp:
		}
		return true, nil
	}
	if len(txn.Rows) > 0 && !txn.Snapshot {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case s.commits <- txn:
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case err := <-s.applyResult:
			if err != nil {
				return false, err
			}
		}
	}
	cp := &externalsource.Checkpoint{CommitSeq: txn.CommitSeq, Position: txn.Position}
	s.watermark.Store(cp)
	s.cp.Store(cp)
	return true, nil
}

func (s *snapshotHandoffTestSink) Persisted() externalsource.Checkpoint {
	if cp := s.cp.Load(); cp != nil {
		return *cp
	}
	return externalsource.Checkpoint{}
}

func (s *snapshotHandoffTestSink) Watermark() externalsource.Checkpoint {
	if cp := s.watermark.Load(); cp != nil {
		return *cp
	}
	return externalsource.Checkpoint{}
}

func TestConsistentSnapshotLargeTransactionHandoff(t *testing.T) {
	dsn := os.Getenv("TICDC_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set TICDC_POSTGRES_TEST_DSN for logical replication integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	connCfg, err := pgconn.ParseConfig(dsn)
	require.NoError(t, err)
	admin, err := pgconn.ConnectConfig(ctx, connCfg)
	require.NoError(t, err)
	defer admin.Close(context.Background())
	name := "handoff_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	table := name + ".t"
	exec := func(sql string) { _, err := admin.Exec(ctx, sql).ReadAll(); require.NoError(t, err) }
	exec("CREATE SCHEMA " + name)
	defer func() {
		admin.Exec(context.Background(), "DROP PUBLICATION IF EXISTS "+name).ReadAll()
		admin.Exec(context.Background(), "SELECT pg_drop_replication_slot('"+name+"')").ReadAll()
		admin.Exec(context.Background(), "DROP SCHEMA "+name+" CASCADE").ReadAll()
	}()
	exec(fmt.Sprintf(`CREATE TABLE %[1]s (id int PRIMARY KEY, payload text);
		COMMENT ON TABLE %[1]s IS 'Source changes written across the snapshot handoff';
		COMMENT ON COLUMN %[1]s.id IS 'Sequence used to verify replay order';
		COMMENT ON COLUMN %[1]s.payload IS 'Decoded text used to exercise the transaction byte limit';
		ALTER TABLE %[1]s REPLICA IDENTITY FULL;
		INSERT INTO %[1]s VALUES (0, '')`, table))
	tables, err := SetupBaseTables(ctx, connCfg, name, []string{table}, true)
	require.NoError(t, err)
	lsn, err := PrepareSlot(ctx, connCfg, name)
	require.NoError(t, err)
	cfg := Config{
		Conn: connCfg, Database: connCfg.Database, Slot: name, Publication: name, Tables: tables,
		ConsistentSnapshot: true, StatusInterval: 50 * time.Millisecond,
	}
	sink := &snapshotHandoffTestSink{
		copied: make(chan struct{}), copyDone: make(chan struct{}),
		boundary: make(chan externalsource.Checkpoint, 1),
		commits:  make(chan *externalsource.Txn), applyResult: make(chan error),
	}
	done := make(chan error, 1)
	var joined chan struct{}
	start := func(cp externalsource.Checkpoint) {
		joined = make(chan struct{})
		go func() { defer close(joined); done <- Run(ctx, cfg, cp, sink) }()
	}
	defer func() { cancel(); <-joined }()
	start(externalsource.Checkpoint{Position: SnapshotPosition(lsn)})
	select {
	case <-sink.copied:
	case err := <-done:
		t.Fatalf("copy stopped: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	const narrowRows = 100001
	const wideRows, width = 8193, 8192 // More than 64 MiB of decoded values.
	insert := func(first, count, size int) {
		exec(fmt.Sprintf("INSERT INTO %s SELECT id, repeat('x',%d) FROM generate_series(%d,%d) AS id", table, size, first, first+count-1))
	}
	insert(1, narrowRows, 0)
	end, err := query(ctx, admin, "SELECT pg_current_wal_lsn()::text")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		r, err := query(ctx, admin, "SELECT sent_lsn >= $2::pg_lsn FROM pg_stat_replication r JOIN pg_replication_slots s ON s.active_pid=r.pid WHERE s.slot_name=$1", name, end[0][0])
		return err == nil && len(r) == 1 && r[0][0] == "t"
	}, 15*time.Second, 20*time.Millisecond, "large transaction transmitted during snapshot")
	close(sink.copyDone)
	var boundary externalsource.Checkpoint
	select {
	case boundary = <-sink.boundary:
	case err := <-done:
		t.Fatalf("boundary failed: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.Never(t, func() bool {
		select {
		case <-sink.commits:
			return true
		default:
			return false
		}
	}, 200*time.Millisecond, 10*time.Millisecond)
	sink.cp.Store(&boundary)
	next := func(first, rows, size int) *externalsource.Txn {
		select {
		case tx := <-sink.commits:
			require.Len(t, tx.Rows, rows)
			for i, r := range tx.Rows {
				if r.After[0].Value != strconv.Itoa(first+i) || len(r.After[1].Value) != size {
					t.Fatalf("out-of-order row %d", i)
				}
			}
			require.NotEmpty(t, tx.SourceCommitID)
			return tx
		case err := <-done:
			t.Fatalf("replication stopped: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return nil
	}
	first := next(1, narrowRows, 0)
	sink.applyResult <- nil
	require.Eventually(t, func() bool { return sink.Persisted().CommitSeq >= first.CommitSeq }, time.Second, time.Millisecond)
	insert(1+narrowRows, wideRows, width)
	second := next(1+narrowRows, wideRows, width)
	last := sink.Persisted()
	require.Less(t, last.CommitSeq, second.CommitSeq)
	r, err := query(ctx, admin, "SELECT confirmed_flush_lsn < $2::pg_lsn FROM pg_replication_slots WHERE slot_name=$1", name, pglogrepl.LSN(second.Position.Offset).String())
	require.NoError(t, err)
	require.Equal(t, "t", r[0][0])
	sink.applyResult <- fmt.Errorf("injected target commit failure")
	require.ErrorContains(t, <-done, "injected target commit failure")
	<-joined
	require.Equal(t, last, sink.Persisted())
	start(last)
	retry := next(1+narrowRows, wideRows, width)
	require.Equal(t, second.Position, retry.Position)
	require.Equal(t, second.SourceCommitID, retry.SourceCommitID)
	sink.applyResult <- nil
	require.Eventually(t, func() bool { return sink.Persisted().CommitSeq >= retry.CommitSeq }, time.Second, time.Millisecond)
}

func TestSnapshotWALCapacityResumesFromSlot(t *testing.T) {
	dsn := os.Getenv("TICDC_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set TICDC_POSTGRES_TEST_DSN for logical replication integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cfg, err := pgconn.ParseConfig(dsn)
	require.NoError(t, err)
	admin, err := pgconn.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer admin.Close(context.Background())
	name := "spool_limit_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	table := name + ".t"
	exec := func(sql string) { _, err := admin.Exec(ctx, sql).ReadAll(); require.NoError(t, err) }
	exec("CREATE SCHEMA " + name)
	defer func() {
		admin.Exec(context.Background(), "DROP PUBLICATION IF EXISTS "+name).ReadAll()
		admin.Exec(context.Background(), "SELECT pg_drop_replication_slot('"+name+"')").ReadAll()
		admin.Exec(context.Background(), "DROP SCHEMA "+name+" CASCADE").ReadAll()
	}()
	exec(fmt.Sprintf(`CREATE TABLE %[1]s (id int PRIMARY KEY);
		COMMENT ON TABLE %[1]s IS 'Source rows replayed after the local WAL spool fills';
		COMMENT ON COLUMN %[1]s.id IS 'Sequence checked after reconnecting to the slot';
		ALTER TABLE %[1]s REPLICA IDENTITY FULL`, table))
	tables, err := SetupBaseTables(ctx, cfg, name, []string{table}, true)
	require.NoError(t, err)
	lsn, err := PrepareSlot(ctx, cfg, name)
	require.NoError(t, err)
	w, err := newSnapshotWAL()
	require.NoError(t, err)
	defer w.close()
	w.remaining = snapshotSpoolLimit
	catalog, err := pgconn.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer catalog.Close(context.Background())
	result := make(chan []externalsource.RowChange, 1)
	sink := &consistentTestSink{apply: func(tx *externalsource.Txn) error {
		if len(tx.Rows) > 0 {
			result <- tx.Rows
		}
		return nil
	}}
	done := make(chan struct{})
	var streamErr error
	go func() {
		defer close(done)
		streamCfg := Config{
			Conn: cfg, Database: cfg.Database, Slot: name, Publication: name, Tables: tables,
			StatusInterval: 50 * time.Millisecond, ReceiveTimeout: 5 * time.Second,
		}
		streamErr = stream(ctx, streamCfg, catalog, nil, lsn, sink, sink, w)
	}()
	defer func() { cancel(); <-done }()
	waitSlot := func(active string) {
		require.Eventually(t, func() bool {
			r, err := query(ctx, admin, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", name)
			return err == nil && len(r) == 1 && r[0][0] == active
		}, 4*time.Second, 10*time.Millisecond)
	}
	waitSlot("t")
	exec("INSERT INTO " + table + " VALUES (1),(2)")
	waitSlot("f")
	require.Empty(t, result)
	close(w.ready)
	select {
	case rows := <-result:
		require.Len(t, rows, 2)
		require.Equal(t, "1", rows[0].After[0].Value)
		require.Equal(t, "2", rows[1].After[0].Value)
	case <-done:
		t.Fatalf("stream stopped before replay: %v", streamErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
