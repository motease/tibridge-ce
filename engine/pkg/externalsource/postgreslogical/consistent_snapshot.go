// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// TenSafe modified this file for TiBridge Community Edition.

package postgreslogical

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

const (
	consistentSnapshotFile = "snapshot-consistent"
	snapshotSpoolLimit     = 4 << 30
)

// snapshotQueue is a transient spool, not a durable acknowledgement. WAL stays
// in the permanent slot until the real sink persists its streaming checkpoint.
// Both disk space and individual decoded transactions are bounded.
type snapshotQueue struct {
	mu                 sync.Mutex
	file               *os.File
	read, write        int64
	durable, watermark externalsource.Checkpoint
	ready              chan struct{}
}

func (q *snapshotQueue) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	var buffer bytes.Buffer
	err := gob.NewEncoder(&buffer).Encode(txn)
	data := buffer.Bytes()
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "encode PostgreSQL snapshot spool")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.write+8+int64(len(data)) > snapshotSpoolLimit && q.read > 0 {
		if err := q.compact(); err != nil {
			return false, err
		}
	}
	if q.write+8+int64(len(data)) > snapshotSpoolLimit {
		return false, errUnsupported("PostgreSQL snapshot spool exceeds 4 GiB; reduce the backlog and resume from the durable checkpoint; an incomplete snapshot requires target and checkpoint reset")
	}
	var header [8]byte
	binary.BigEndian.PutUint64(header[:], uint64(len(data)))
	if _, err = q.file.WriteAt(header[:], q.write); err == nil {
		_, err = q.file.WriteAt(data, q.write+8)
	}
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "write PostgreSQL snapshot spool")
	}
	q.write += 8 + int64(len(data))
	select {
	case q.ready <- struct{}{}:
	default:
	}
	return true, nil
}

// compact reclaims consumed records without requiring the queue to become
// empty. The caller holds mu; forward copying safely handles overlapping ranges.
func (q *snapshotQueue) compact() error {
	unread := q.write - q.read
	buffer := make([]byte, 64<<10)
	for offset := int64(0); offset < unread; {
		n := min(int64(len(buffer)), unread-offset)
		if _, err := q.file.ReadAt(buffer[:n], q.read+offset); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "read PostgreSQL spool compaction")
		}
		if _, err := q.file.WriteAt(buffer[:n], offset); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "write PostgreSQL spool compaction")
		}
		offset += n
	}
	if err := q.file.Truncate(unread); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "truncate PostgreSQL spool compaction")
	}
	q.read, q.write = 0, unread
	return nil
}

func (q *snapshotQueue) Persisted() externalsource.Checkpoint {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.durable
}

func (q *snapshotQueue) Watermark() externalsource.Checkpoint {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.watermark
}

func (q *snapshotQueue) update(sink externalsource.TxnSink, durable persisted) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.watermark, q.durable = sink.Watermark(), durable.Persisted()
}

func (q *snapshotQueue) next() (*externalsource.Txn, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.read == q.write {
		return nil, nil
	}
	var header [8]byte
	if _, err := q.file.ReadAt(header[:], q.read); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read PostgreSQL spool header")
	}
	size := int64(binary.BigEndian.Uint64(header[:]))
	if size < 0 || size > q.write-q.read-8 {
		return nil, errUnsupported("invalid PostgreSQL spool record length")
	}
	data := make([]byte, int(size))
	if _, err := q.file.ReadAt(data, q.read+8); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read PostgreSQL spool")
	}
	var txn externalsource.Txn
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&txn); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode PostgreSQL spool")
	}
	q.read += 8 + size
	if q.read == q.write {
		if err := q.file.Truncate(0); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "truncate PostgreSQL spool")
		}
		q.read, q.write = 0, 0
	}
	return &txn, nil
}

func runConsistentSnapshot(ctx context.Context, cfg Config, conn *pgconn.PgConn, baseTypes map[uint32]uint32,
	start externalsource.Checkpoint, sink externalsource.TxnSink, durable persisted,
) (result error) {
	recovering := start.Position.File == consistentSnapshotFile
	if start.CommitSeq != 0 && !recovering {
		return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("cannot change an interrupted legacy snapshot to a consistent snapshot; reset target and checkpoint together"))
	}
	if cfg.Stream != nil {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("consistent snapshots currently require a dedicated PostgreSQL slot")
	}
	startCtx, stopStart := context.WithCancel(ctx)
	if cfg.SnapshotStartTimeout > 0 {
		stopStart()
		startCtx, stopStart = context.WithTimeout(ctx, cfg.SnapshotStartTimeout)
	}
	defer stopStart()
	parent, established, phase := ctx, false, "source DDL guard"
	defer func() {
		if result != nil && !established && parent.Err() == nil && startCtx.Err() == context.DeadlineExceeded {
			result = externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
				"[manual_recovery_required] PostgreSQL snapshot establishment exceeded --pg-snapshot-start-timeout during " + phase + "; no new snapshot marker was published"))
		}
	}()
	// Protect against non-MVCC-safe DDL (TRUNCATE/table rewrites) between
	// exporting the snapshot and acquiring locks in its importing transaction.
	guard, err := lockSnapshotObjects(startCtx, cfg)
	if err != nil {
		return err
	}
	defer guard.Close(context.WithoutCancel(ctx))
	phase = "snapshot export"
	snapshotID, boundary, release, err := ExportSnapshot(startCtx, cfg.Conn)
	if err != nil {
		return err
	}
	defer release()
	lsn, err := pglogrepl.ParseLSN(boundary)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "parse exported snapshot boundary")
	}
	// Check the permanent slot before any target writes. It retains WAL from
	// before the temporary slot's consistent point, including open transactions.
	if err := checkSlot(startCtx, conn, cfg.Slot, pglogrepl.LSN(start.Position.Offset)); err != nil {
		return err
	}
	if lsn < pglogrepl.LSN(start.Position.Offset) {
		return errPositionLost("exported snapshot precedes the retained WAL boundary")
	}
	phase = "snapshot import"
	if _, err := conn.Exec(startCtx, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT "+quoteLiteral(snapshotID)).ReadAll(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "import PostgreSQL consistent snapshot")
	}
	defer func() { _ = conn.Exec(context.WithoutCancel(ctx), "ROLLBACK").Close() }()
	// Hold relation locks until all objects have been read. Validate View
	// definitions before reading any rows from their common MVCC snapshot.
	for _, t := range cfg.Tables {
		if _, err := conn.Exec(startCtx, "LOCK TABLE "+t.quoted()+" IN ACCESS SHARE MODE").ReadAll(); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "lock snapshot table")
		}
	}
	if err := LockViews(startCtx, conn, cfg.Views); err != nil {
		return err
	}
	var readers []*pgconn.PgConn
	closeViewQueries := func() {}
	if !recovering && cfg.PrepareViewSnapshotQueries != nil {
		phase = "View snapshot query preparation"
		var closeQueries func()
		cfg.snapshotViewQueries, closeQueries, err = cfg.PrepareViewSnapshotQueries(startCtx, ctx, snapshotID)
		if closeQueries != nil {
			closeViewQueries = sync.OnceFunc(closeQueries)
		}
		defer closeViewQueries()
		if err != nil {
			return err
		}
		if closeQueries == nil {
			return errUnsupported("prepared View snapshot queries require a release function")
		}
		if err := validateSnapshotViewQueries(cfg); err != nil {
			return err
		}
	}
	phase = "snapshot reader planning and import"
	if !recovering {
		cfg.snapshotJobs, err = planSnapshotJobs(startCtx, conn, cfg, snapshotID)
		if err != nil {
			return err
		}
		readers, err = openSnapshotReaders(startCtx, cfg, snapshotID)
		if err != nil {
			return err
		}
		// Every worker imported the original snapshot. Recovery instead keeps
		// the export alive until the adapter finishes importing its readers.
		release()
	}
	defer closeSnapshotReaders(readers)
	if err := startCtx.Err(); err != nil {
		return err
	}
	established = true
	stopStart()
	_ = guard.Close(context.WithoutCancel(ctx))
	file, err := os.CreateTemp("", "ticdc-pg-snapshot-*")
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "create PostgreSQL snapshot spool")
	}
	defer os.Remove(file.Name())
	defer file.Close()
	q := &snapshotQueue{file: file, ready: make(chan struct{}, 1), durable: start, watermark: start}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	finished := make(chan error, 1)
	cfg.gates = &gates{m: map[string]pglogrepl.LSN{}}
	if cfg.CompleteTxnBytes == 0 {
		cfg.CompleteTxnBytes = 64 << 20
	}
	if cfg.MaxTxnRows == 0 {
		cfg.MaxTxnRows = 100000
	}
	cfg.consistentRead = true
	// Persist the new boundary before capture can confirm even its starting
	// LSN. A crash here must retain an explicit incomplete-snapshot marker.
	marker := externalsource.Position{File: consistentSnapshotFile, Offset: uint64(lsn)}
	markerSeq := start.CommitSeq + 1
	if markerSeq == 0 || markerSeq >= uint64(lsn) {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("PostgreSQL snapshot recovery sequence reaches its WAL boundary")
	}
	if _, err := sink.Apply(ctx, &externalsource.Txn{CommitSeq: markerSeq, Position: marker, Snapshot: true}); err != nil {
		return err
	}
	if err := waitSnapshotMarker(ctx, durable, marker, markerSeq); err != nil {
		return err
	}
	go func() {
		catalog, e := pgconn.ConnectConfig(ctx, cfg.Conn)
		if e == nil {
			e = stream(ctx, cfg, catalog, baseTypes, lsn, q, q)
			catalog.Close(context.WithoutCancel(ctx))
		}
		finished <- e
		cancel()
	}()
	defer func() {
		cancel()
		captureErr := <-finished
		if result != nil && errors.Is(result, context.Canceled) && captureErr != nil {
			result = captureErr
		}
	}()
	if recovering {
		err = cfg.ResumeSnapshot(ctx, snapshotID, marker, markerSeq)
	} else if len(readers) > 0 {
		err = parallelSnapshot(ctx, cfg, readers, baseTypes, lsn, sink)
	} else {
		err = snapshot(ctx, conn, cfg, baseTypes, 1, lsn, sink)
	}
	if err != nil {
		return err
	}
	release()
	closeSnapshotReaders(readers)
	closeViewQueries()
	if _, err := conn.Exec(ctx, "COMMIT").ReadAll(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "finish PostgreSQL consistent snapshot")
	}
	completion := lsnPosition(lsn)
	if _, err := sink.Apply(ctx, &externalsource.Txn{CommitSeq: uint64(lsn), Position: completion}); err != nil {
		return err
	}
	// The queued WAL can reach the target before the next checkpoint flush.
	// Make the snapshot completion durable before sending any of that WAL.
	if err := waitSnapshotMarker(ctx, durable, completion, uint64(lsn)); err != nil {
		return err
	}
	q.update(sink, durable)
	// Apply can return before the target checkpoint is durable. Keep the
	// capture's cached feedback current even when no more WAL wakes this queue.
	feedback := time.NewTicker(100 * time.Millisecond)
	defer feedback.Stop()
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		txn, err := q.next()
		if err != nil {
			return err
		}
		if txn == nil {
			select {
			case <-ctx.Done():
			case <-q.ready:
			case <-feedback.C:
				q.update(sink, durable)
			}
			continue
		}
		if _, err := sink.Apply(ctx, txn); err != nil {
			return err
		}
		q.update(sink, durable)
	}
}

// copyConsistent keeps the imported transaction open across all cursors;
// WITH HOLD/COMMIT would otherwise release the common snapshot after table 1.
func (c *snapshotCopy) copyConsistent(t Table, cols []Column) (err error) {
	from := t.quoted()
	if query, ok := c.cfg.snapshotViewQueries[t.OID]; ok {
		if query.Table != t || c.cfg.snapshotRange != nil || c.cfg.viewSnapshotRange != nil {
			return errUnsupported("prepared View snapshot query cannot use unproven ranges or a different relation")
		}
		restore, enterErr := query.Enter(c.ctx, c.conn)
		if restore != nil {
			defer func() {
				ctx, cancel := context.WithTimeout(context.WithoutCancel(c.ctx), 5*time.Second)
				defer cancel()
				if restoreErr := restore(ctx); err == nil {
					err = restoreErr
				}
			}()
		}
		if enterErr != nil {
			return enterErr
		}
		if restore == nil {
			return errUnsupported("prepared View snapshot reader must restore its session")
		}
		from = "(" + query.Query + ") AS ticdc_snapshot_view"
	} else if c.cfg.snapshotRange != nil {
		from = "ONLY " + from + " WHERE " + c.cfg.snapshotRange.predicate()
	} else if c.cfg.viewSnapshotRange != nil {
		from += " WHERE " + c.cfg.viewSnapshotRange.predicate()
	}
	if _, err := c.conn.Exec(c.ctx, "DECLARE ticdc_snapshot NO SCROLL CURSOR FOR SELECT "+c.selectList(cols)+" FROM "+from).ReadAll(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "declare consistent snapshot cursor")
	}
	defer func() { _ = c.conn.Exec(context.WithoutCancel(c.ctx), "CLOSE ticdc_snapshot").Close() }()
	n := c.firstChunk()
	for {
		fields, rows, size, err := readRows(c.conn.ExecParams(c.ctx, "FETCH FORWARD "+strconv.Itoa(n)+" FROM ticdc_snapshot", nil, nil, nil, []int16{0}))
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "read consistent snapshot cursor")
		}
		if err := c.emit(t, fields, rows); err != nil {
			return err
		}
		if len(rows) < n {
			return c.flush()
		}
		n = c.nextChunk(len(rows), size)
	}
}

// Apply may only enqueue work. The marker must survive a process crash before
// any snapshot row is submitted, or a restart could mix two MVCC snapshots.
func waitSnapshotMarker(ctx context.Context, durable persisted, marker externalsource.Position, markerSeq uint64) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		cp := durable.Persisted()
		if cp.Position == marker && cp.CommitSeq >= markerSeq {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Keep these locks on a separate session: SET TRANSACTION SNAPSHOT must be
// issued before the importing transaction performs any reads or locks.
func lockSnapshotObjects(ctx context.Context, cfg Config) (_ *pgconn.PgConn, result error) {
	conn, err := pgconn.ConnectConfig(ctx, cfg.Conn)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "connect PostgreSQL snapshot DDL guard")
	}
	defer func() {
		if result != nil {
			_ = conn.Close(context.WithoutCancel(ctx))
		}
	}()
	if err := conn.Exec(ctx, "BEGIN READ ONLY").Close(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "begin PostgreSQL snapshot DDL guard")
	}
	for _, t := range cfg.Tables {
		if err := conn.Exec(ctx, "LOCK TABLE "+t.quoted()+" IN ACCESS SHARE MODE").Close(); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "lock PostgreSQL snapshot object")
		}
		rows, err := query(ctx, conn, "SELECT $1::regclass::oid", t.quoted())
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "validate PostgreSQL snapshot object identity")
		}
		if len(rows) != 1 || rows[0][0] != strconv.FormatUint(uint64(t.OID), 10) {
			return nil, errSchema("PostgreSQL snapshot table was replaced: " + t.String())
		}
	}
	if err := LockViews(ctx, conn, cfg.Views); err != nil {
		return nil, err
	}
	return conn, nil
}
