// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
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
	watermark   externalsource.Checkpoint
	ready       chan struct{}
}

func (q *snapshotQueue) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	var buffer bytes.Buffer
	err := gob.NewEncoder(&buffer).Encode(txn)
	data := buffer.Bytes()
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "encode MySQL snapshot spool")
	}
	if len(data) > 128<<20 {
		return false, errUnsupported("MySQL snapshot spool record exceeds 128 MiB")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.write+8+int64(len(data)) > mysqlSnapshotSpoolLimit && q.read > 0 {
		if err := q.compact(); err != nil {
			return false, err
		}
	}
	if q.write+8+int64(len(data)) > mysqlSnapshotSpoolLimit {
		return false, errUnsupported("MySQL snapshot spool exceeds 4 GiB; reduce the backlog; resume from a completed durable checkpoint or reconcile an incomplete snapshot")
	}
	var header [8]byte
	binary.BigEndian.PutUint64(header[:], uint64(len(data)))
	if _, err = q.file.WriteAt(header[:], q.write); err == nil {
		_, err = q.file.WriteAt(data, q.write+8)
	}
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "write MySQL snapshot spool")
	}
	q.write += 8 + int64(len(data))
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
	if size < 0 || size > 128<<20 || size > q.write-q.read-8 {
		return nil, errUnsupported("invalid MySQL spool record length")
	}
	data := make([]byte, int(size))
	if _, err := q.file.ReadAt(data, q.read+8); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read MySQL spool")
	}
	var txn externalsource.Txn
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&txn); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode MySQL spool")
	}
	q.read += 8 + size
	if q.read == q.write {
		if err := q.file.Truncate(0); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "truncate MySQL spool")
		}
		q.read, q.write = 0, 0
	}
	return &txn, nil
}
