// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"encoding/binary"
	"io"
	"os"
	"sync"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

const mysqlSnapshotSpoolLimit = 4 << 30

// This queue is transient, not a source checkpoint. Watermark frees only
// the capture goroutine's in-memory batches after spooling. MySQL binlog
// retention remains the server's policy; the real sink alone persists
// replay positions. A crash re-reads retained binlog, never this spool.
type snapshotQueue struct {
	mu          sync.Mutex
	file        *os.File
	read, write int64
	limit       int64
	watermark   externalsource.Checkpoint
	ready       chan struct{}
	// space is enabled for ordinary tables. An empty queue can accept a
	// single commit of any size; other writers wait for the reader to drain it.
	space chan struct{}
}

func (q *snapshotQueue) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	blocks, size, err := externalsource.EncodeBufferedTxn(txn)
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "encode MySQL snapshot spool")
	}
	if q.space == nil && size > 128<<20 {
		return false, errUnsupported("MySQL snapshot spool record exceeds 128 MiB")
	}
	for {
		q.mu.Lock()
		unread := q.write - q.read
		if unread+8+size <= q.limit || q.space != nil && unread == 0 {
			break
		}
		q.mu.Unlock()
		if q.space == nil {
			return false, errUnsupported("MySQL snapshot spool exceeds 4 GiB; reduce the backlog; resume from a completed durable checkpoint or reconcile an incomplete snapshot")
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-q.space:
		}
	}
	defer q.mu.Unlock()
	if q.write+8+size > q.limit && q.read > 0 {
		if err := q.compact(); err != nil {
			return false, err
		}
	}
	var header [8]byte
	binary.BigEndian.PutUint64(header[:], uint64(size))
	if _, err = q.file.WriteAt(header[:], q.write); err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "write MySQL snapshot spool")
	}
	offset := q.write + 8
	for _, block := range blocks {
		if _, err = q.file.WriteAt(block, offset); err != nil {
			return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "write MySQL snapshot spool")
		}
		offset += int64(len(block))
	}
	q.write = offset
	q.watermark = externalsource.Checkpoint{Position: txn.Position, CommitSeq: txn.CommitSeq}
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
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "read MySQL spool compaction")
		}
		if _, err := q.file.WriteAt(buffer[:n], offset); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "write MySQL spool compaction")
		}
		offset += n
	}
	if err := q.file.Truncate(unread); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "truncate MySQL spool compaction")
	}
	q.read, q.write = 0, unread
	return nil
}

func (q *snapshotQueue) Watermark() externalsource.Checkpoint {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.watermark
}

func (q *snapshotQueue) next() (*externalsource.Txn, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.read == q.write {
		return nil, nil
	}
	var header [8]byte
	if _, err := q.file.ReadAt(header[:], q.read); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read MySQL spool header")
	}
	size := int64(binary.BigEndian.Uint64(header[:]))
	if size <= 0 || q.space == nil && size > 128<<20 || size > q.write-q.read-8 {
		return nil, errUnsupported("invalid MySQL spool record length")
	}
	record := &io.LimitedReader{R: io.NewSectionReader(q.file, q.read+8, size), N: size}
	txn, err := externalsource.DecodeBufferedTxn(record)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode MySQL spool")
	}
	if record.N != 0 {
		return nil, errUnsupported("truncated MySQL spool record")
	}
	q.read += 8 + size
	if q.read == q.write {
		if err := q.file.Truncate(0); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "truncate MySQL spool")
		}
		q.read, q.write = 0, 0
	}
	select {
	case q.space <- struct{}{}:
	default:
	}
	return txn, nil
}
