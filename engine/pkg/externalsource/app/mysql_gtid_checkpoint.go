// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	bolt "go.etcd.io/bbolt"
)

var mysqlGTIDReceipts = []byte("mysql-gtid-checkpoints-v1")

// GTID sets can exceed every portable target's checkpoint column widths.
// Publish their receipts to durable task storage before the target checkpoint
// can reference them. Only the exact target-acknowledged receipt may seed replay.
type mysqlGTIDCheckpointStore struct {
	externalsource.TargetCheckpointStore
	receipts *bolt.DB
}

func openMySQLGTIDCheckpointStore(dir string, target externalsource.TargetCheckpointStore) (*mysqlGTIDCheckpointStore, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create MySQL GTID task state directory")
	}
	db, err := bolt.Open(filepath.Join(dir, "coverage.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "open MySQL GTID checkpoint receipts")
	}
	return &mysqlGTIDCheckpointStore{TargetCheckpointStore: target, receipts: db}, nil
}

func mysqlGTIDReceiptKey(checkpoint externalsource.Checkpoint) []byte {
	checkpoint.GTIDCoverage = ""
	key, _ := json.Marshal(checkpoint)
	return key
}

func (s *mysqlGTIDCheckpointStore) Load(ctx context.Context) (externalsource.Checkpoint, bool, error) {
	checkpoint, found, err := s.TargetCheckpointStore.Load(ctx)
	if err != nil || !found {
		return checkpoint, found, err
	}
	err = s.receipts.View(func(tx *bolt.Tx) error {
		if b := tx.Bucket(mysqlGTIDReceipts); b != nil {
			checkpoint.GTIDCoverage = string(b.Get(mysqlGTIDReceiptKey(checkpoint)))
		}
		return nil
	})
	return checkpoint, found, err
}

func (s *mysqlGTIDCheckpointStore) Save(ctx context.Context, checkpoint externalsource.Checkpoint) error {
	if checkpoint.GTIDCoverage == "" {
		return s.TargetCheckpointStore.Save(ctx, checkpoint)
	}
	previous, found, err := s.TargetCheckpointStore.Load(ctx)
	if err != nil {
		return err
	}
	if found && previous.CommitSeq > checkpoint.CommitSeq {
		return nil
	}
	oldKey, newKey := mysqlGTIDReceiptKey(previous), mysqlGTIDReceiptKey(checkpoint)
	err = s.receipts.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(mysqlGTIDReceipts)
		if err != nil {
			return err
		}
		// Retain both sides of an uncertain target commit. The next save
		// consults the target before removing a candidate receipt.
		oldCoverage := append([]byte(nil), b.Get(oldKey)...)
		if err := tx.DeleteBucket(mysqlGTIDReceipts); err != nil {
			return err
		}
		b, err = tx.CreateBucket(mysqlGTIDReceipts)
		if err != nil {
			return err
		}
		if len(oldCoverage) > 0 {
			if err := b.Put(oldKey, oldCoverage); err != nil {
				return err
			}
		}
		return b.Put(newKey, []byte(checkpoint.GTIDCoverage))
	})
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "persist MySQL GTID checkpoint receipt")
	}
	checkpoint.GTIDCoverage = ""
	return s.TargetCheckpointStore.Save(ctx, checkpoint)
}

func (s *mysqlGTIDCheckpointStore) Delete(ctx context.Context) error {
	if err := s.TargetCheckpointStore.Delete(ctx); err != nil {
		return err
	}
	return s.receipts.Update(func(tx *bolt.Tx) error {
		if tx.Bucket(mysqlGTIDReceipts) == nil {
			return nil
		}
		return tx.DeleteBucket(mysqlGTIDReceipts)
	})
}
