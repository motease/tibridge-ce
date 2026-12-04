// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package oraclelogminer

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.etcd.io/bbolt"
)

var (
	fusionMeta           = []byte("meta")
	fusionRecords        = []byte("records")
	fusionIdentity       = []byte("identity")
	fusionPosition       = []byte("position")
	fusionBytes          = []byte("bytes")
	fusionReclaimed      = []byte("reclaimed")
	fusionCollectorReset = []byte("collector-reset")
)

var errFusionBufferFull = errors.ErrExternalSourceCheckpoint.FastGenByArgs("fusion buffer is full")

const fusionBufferBytes = 512 << 20

// fusionBuffer owns the capture acknowledgement. The target acknowledgement
// alone reclaims records. Both survive a crash; handing a record to a View or
// sink is never enough to reclaim it. bbolt reuses reclaimed pages.
type fusionBuffer struct {
	db       *bbolt.DB
	last     atomic.Pointer[externalsource.Checkpoint]
	limit    uint64
	progress fusionProgress
	// Direct ordinary-table and origin-filtered capture defer empty native
	// commits to the next buffered transaction or window heartbeat.
	deferEmptyCommits bool
}

func (cfg *Config) openFusionBuffer(dir, identity string, initial externalsource.Checkpoint, creating bool) (*fusionBuffer, error) {
	path := filepath.Join(dir, "fusion-buffer.db")
	if !creating {
		if _, err := os.Stat(path); err != nil {
			return nil, externalsource.RecoveryRequired(errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "fusion buffer is missing; restore its persistent directory"))
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create fusion buffer directory")
	}
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "open fusion buffer")
	}
	q := &fusionBuffer{db: db, limit: fusionBufferBytes, deferEmptyCommits: cfg.BaseTablesOnly || cfg.OriginTable != ""}
	var observed *fusionBufferObservation
	err = db.Update(func(tx *bbolt.Tx) error {
		meta, err := tx.CreateBucketIfNotExists(fusionMeta)
		if err != nil {
			return err
		}
		if saved := meta.Get(fusionIdentity); saved != nil {
			if tx.Bucket(fusionRecords) == nil {
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fusion records are missing")
			}
			if string(saved) != identity {
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fusion buffer belongs to a different source or task")
			}
			var last externalsource.Checkpoint
			if err := json.Unmarshal(meta.Get(fusionPosition), &last); err != nil {
				return err
			}
			if last.CommitSeq < initial.CommitSeq {
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fusion buffer is behind its snapshot boundary")
			}
			q.last.Store(&last)
			observed = observeFusionBuffer(tx)
			return nil
		}
		if !creating {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fusion buffer metadata is missing")
		}
		if _, err = tx.CreateBucketIfNotExists(fusionRecords); err != nil {
			return err
		}
		if err := meta.Put(fusionIdentity, []byte(identity)); err != nil {
			return err
		}
		// Rebuilding a lost buffer invalidates its old collector journal.
		// Persist the intent with the buffer, so another crash cannot make
		// the old journal look usable before prepareCollector clears it.
		if err := meta.Put(fusionCollectorReset, []byte{1}); err != nil {
			return err
		}
		data, err := json.Marshal(initial)
		if err != nil {
			return err
		}
		if err := meta.Put(fusionPosition, data); err != nil {
			return err
		}
		q.last.Store(&initial)
		observed = observeFusionBuffer(tx)
		return nil
	})
	if err != nil {
		db.Close()
		return nil, externalsource.RecoveryRequired(errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "validate fusion buffer"))
	}
	q.progress.publish(observed)
	return q, nil
}

// prepareCollector runs before either capture or snapshot writes start. A
// pending reset survives reopening the buffer. Clear the journal durably first,
// then retire the intent; repeating the clear after a crash is safe because no
// collector can run until both steps finish.
func (q *fusionBuffer) prepareCollector(dir string) error {
	var reset bool
	if err := q.db.View(func(tx *bbolt.Tx) error {
		reset = tx.Bucket(fusionMeta).Get(fusionCollectorReset) != nil
		return nil
	}); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read fusion collector reset intent")
	}
	if !reset {
		return nil
	}
	j, err := openJournal(dir)
	if err != nil {
		return err
	}
	err = j.clear()
	closeErr := j.close()
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "reset fusion collector for rebuilt buffer")
	}
	if closeErr != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, closeErr, "close reset fusion collector")
	}
	if err := q.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(fusionMeta).Delete(fusionCollectorReset)
	}); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "complete fusion collector reset")
	}
	return nil
}

func (q *fusionBuffer) Watermark() externalsource.Checkpoint { return *q.last.Load() }
func (q *fusionBuffer) Persisted() externalsource.Checkpoint { return q.Watermark() }

func (q *fusionBuffer) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	if txn.CommitSeq <= q.Watermark().CommitSeq {
		return false, nil
	}
	if q.deferEmptyCommits && txn.SourceCommitID != "" && len(txn.Rows) == 0 && len(txn.Undecoded) == 0 &&
		!txn.Snapshot && !txn.InitialSnapshot && !txn.RetainRowKeysAtCheckpoint && txn.Checkpoint == nil {
		// No image needs buffering. Do not acknowledge or advance the capture
		// position: until a business transaction or window heartbeat is durable,
		// reopening must retain the previous safe restart point. The heartbeat
		// still carries the assembler's oldest open transaction position.
		return false, nil
	}
	encoded := q.progress.encode.start()
	data, err := marshalFusionTxn(txn)
	encoded()
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode fusion transaction")
	}
	if uint64(len(data)) > q.limit {
		return false, errUnsupported("one transaction exceeds the fusion buffer budget")
	}
	last := externalsource.Checkpoint{Position: txn.Position, CommitSeq: txn.CommitSeq, SourceCommitID: txn.SourceCommitID, CommitTime: txn.CommitTime}
	position, err := json.Marshal(last)
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode fusion capture position")
	}
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var observed *fusionBufferObservation
		updated := q.progress.update.start()
		err = q.db.Update(func(tx *bbolt.Tx) error {
			meta := tx.Bucket(fusionMeta)
			size := decodeUint64(meta.Get(fusionBytes))
			if size+uint64(len(data)) > q.limit {
				// Roll back the read-only attempt. Returning nil would commit
				// metadata and fsync every 100 ms while the target is stalled.
				return errFusionBufferFull
			}
			if err := tx.Bucket(fusionRecords).Put(encodeUint64(txn.CommitSeq), data); err != nil {
				return err
			}
			if err := meta.Put(fusionBytes, encodeUint64(size+uint64(len(data)))); err != nil {
				return err
			}
			if err := meta.Put(fusionPosition, position); err != nil {
				return err
			}
			observed = observeFusionBuffer(tx)
			return nil
		})
		updated()
		if err != nil && err != errFusionBufferFull {
			return false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "persist fusion transaction")
		}
		if err == nil {
			q.last.Store(&last)
			q.progress.publish(observed)
			return true, nil
		}
		waited := q.progress.capacityWait.start()
		err = sleep(ctx, 100*time.Millisecond)
		waited()
		if err != nil {
			return false, err
		}
	}
}

func (q *fusionBuffer) next(after uint64) (*externalsource.Txn, error) {
	read := q.progress.read.start()
	defer read()
	var out *externalsource.Txn
	err := q.db.View(func(tx *bbolt.Tx) error {
		c := tx.Bucket(fusionRecords).Cursor()
		k, v := c.Seek(encodeUint64(after))
		if k != nil && decodeUint64(k) == after {
			k, v = c.Next()
		}
		if k == nil {
			return nil
		}
		var err error
		out, err = unmarshalFusionTxn(v)
		return err
	})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read fusion buffer")
	}
	return out, nil
}

func (q *fusionBuffer) reclaim(ack uint64) error {
	reclaimed := q.progress.reclaim.start()
	defer reclaimed()
	var observed *fusionBufferObservation
	err := q.db.Update(func(tx *bbolt.Tx) error {
		meta := tx.Bucket(fusionMeta)
		if ack < decodeUint64(meta.Get(fusionReclaimed)) {
			return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fusion target checkpoint is behind reclaimed records; restore matching target and buffer state"))
		}
		size := decodeUint64(meta.Get(fusionBytes))
		c := tx.Bucket(fusionRecords).Cursor()
		for k, v := c.First(); k != nil && decodeUint64(k) <= ack; k, v = c.Next() {
			if uint64(len(v)) > size {
				return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("fusion buffer byte count is corrupt"))
			}
			size -= uint64(len(v))
			if err := c.Delete(); err != nil {
				return err
			}
		}
		if err := meta.Put(fusionBytes, encodeUint64(size)); err != nil {
			return err
		}
		if err := meta.Put(fusionReclaimed, encodeUint64(ack)); err != nil {
			return err
		}
		observed = observeFusionBuffer(tx)
		return nil
	})
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "reclaim acknowledged fusion transactions")
	}
	q.progress.publish(observed)
	return nil
}

// Raw BLOB columns contain arbitrary bytes in a Go string. JSON would replace
// invalid UTF-8, so the buffer uses a lossless typed encoding for every image.
func marshalFusionTxn(txn *externalsource.Txn) ([]byte, error) {
	var b bytes.Buffer
	err := gob.NewEncoder(&b).Encode(txn)
	return b.Bytes(), err
}

func unmarshalFusionTxn(data []byte) (*externalsource.Txn, error) {
	var txn externalsource.Txn
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&txn); err != nil {
		return nil, err
	}
	return &txn, nil
}
