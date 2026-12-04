// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgreslogical

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.etcd.io/bbolt"
)

var commonMeta = []byte("meta")
var commonBatches = []byte("batches")

func commonKey(n uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, n)
	return b
}

func openCommonSnapshot(dir, binding string) (*bbolt.DB, error) {
	if !filepath.IsAbs(dir) || binding == "" {
		return nil, errUnsupported("common PostgreSQL snapshot requires an absolute directory and immutable binding")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "create PostgreSQL snapshot state")
	}
	db, err := bbolt.Open(filepath.Join(dir, "snapshot.db"), 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "lock PostgreSQL snapshot state")
	}
	err = db.Update(func(tx *bbolt.Tx) error {
		m, err := tx.CreateBucketIfNotExists(commonMeta)
		if err != nil {
			return err
		}
		if old := m.Get([]byte("binding")); old != nil && string(old) != binding {
			return errUnsupported("PostgreSQL snapshot binding changed")
		}
		if err := m.Put([]byte("binding"), []byte(binding)); err != nil {
			return err
		}
		_, err = tx.CreateBucketIfNotExists(commonBatches)
		return err
	})
	if err != nil {
		db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "bind PostgreSQL snapshot state")
	}
	return db, nil
}

// PrepareCommonSnapshot creates only a NEW dedicated slot. The exported view
// and WAL consistent point come from the SAME slot creation. All snapshot rows
// are synced before any public bootstrap is initialized. On a pre-ready crash,
// stop for explicit cleanup of the owned slot/state; never drop/adopt a slot.
func PrepareCommonSnapshot(ctx context.Context, cfg Config, full bool, maxBytes int64) (externalsource.Checkpoint, error) {
	var start externalsource.Checkpoint
	if cfg.CommonRelations == nil || maxBytes <= 0 || cfg.SnapshotBatchRows <= 0 || !ValidName(cfg.Slot) {
		return start, errUnsupported("invalid bounded PostgreSQL common snapshot configuration")
	}
	db, err := openCommonSnapshot(cfg.ConsistentSnapshotDir, cfg.ConsistentSnapshotBinding)
	if err != nil {
		return start, err
	}
	defer db.Close()
	if err := checkCommonSnapshotSize(db, maxBytes); err != nil {
		return start, err
	}
	ready, begun := false, false
	err = db.View(func(tx *bbolt.Tx) error {
		m := tx.Bucket(commonMeta)
		begun = m.Get([]byte("started")) != nil
		if p := m.Get([]byte("ready")); p != nil {
			ready = true
			return json.Unmarshal(p, &start)
		}
		return nil
	})
	if err != nil {
		return start, errors.WrapError(errors.ErrExternalSourceFeed, err, "read PostgreSQL snapshot readiness")
	}
	if ready {
		return start, nil
	}
	if begun {
		return start, errUnsupported("PostgreSQL snapshot materialization was interrupted before ready; explicitly verify and clean the dedicated slot/state before a new unpublished bootstrap")
	}
	if err := db.Update(func(tx *bbolt.Tx) error { return tx.Bucket(commonMeta).Put([]byte("started"), []byte("1")) }); err != nil {
		return start, errors.WrapError(errors.ErrExternalSourceFeed, err, "persist PostgreSQL slot creation intent")
	}
	repl := cfg.Conn.Copy()
	repl.RuntimeParams["replication"] = "database"
	conn, err := pgconn.ConnectConfig(ctx, repl)
	if err != nil {
		return start, errors.WrapError(errors.ErrExternalSourceFeed, err, "open PostgreSQL snapshot replication connection")
	}
	defer conn.Close(context.WithoutCancel(ctx))
	created, err := pglogrepl.CreateReplicationSlot(ctx, conn, cfg.Slot, "pgoutput", pglogrepl.CreateReplicationSlotOptions{Mode: pglogrepl.LogicalReplication, SnapshotAction: "EXPORT_SNAPSHOT"})
	if err != nil {
		return start, errors.WrapError(errors.ErrExternalSourceFeed, err, "create dedicated PostgreSQL slot; existing slots are never dropped")
	}
	lsn, err := pglogrepl.ParseLSN(created.ConsistentPoint)
	if err != nil || lsn == 0 {
		return start, errUnsupported("invalid PostgreSQL slot consistent point")
	}
	start.Position, start.CommitSeq = StreamPosition(lsn), uint64(lsn)
	if full {
		start.Position, start.CommitSeq = SnapshotPosition(lsn), 0
		if created.SnapshotName == "" {
			return start, errUnsupported("PostgreSQL slot did not export a snapshot")
		}
		if err := materializeCommonSnapshot(ctx, cfg, db, created.SnapshotName, uint64(lsn), maxBytes); err != nil {
			return start, err
		}
	}
	b, err := json.Marshal(start)
	if err != nil {
		return start, errors.WrapError(errors.ErrExternalSourceFeed, err, "encode PostgreSQL full boundary")
	}
	if err := db.Update(func(tx *bbolt.Tx) error { return tx.Bucket(commonMeta).Put([]byte("ready"), b) }); err != nil {
		return start, errors.WrapError(errors.ErrExternalSourceFeed, err, "persist PostgreSQL full readiness")
	}
	if err := checkCommonSnapshotSize(db, maxBytes); err != nil {
		return start, err
	}
	return start, nil
}

func checkCommonSnapshotSize(db *bbolt.DB, limit int64) error {
	info, err := os.Stat(db.Path())
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "stat PostgreSQL snapshot artifact")
	}
	if info.Size() > limit {
		return errUnsupported("PostgreSQL snapshot artifact exceeds physical byte budget")
	}
	return nil
}

func materializeCommonSnapshot(ctx context.Context, cfg Config, artifact *bbolt.DB, snapshot string, boundary uint64, maxBytes int64) error {
	conn, err := pgconn.ConnectConfig(ctx, cfg.Conn)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "open imported PostgreSQL snapshot")
	}
	defer conn.Close(context.WithoutCancel(ctx))
	for _, sql := range []string{"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", "SET TRANSACTION SNAPSHOT " + quoteLiteral(snapshot)} {
		if err := conn.Exec(ctx, sql).Close(); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "import PostgreSQL slot snapshot")
		}
	}
	// Lock every business/marker relation before validation or row queries.
	names := make([]string, len(cfg.Tables))
	for i, t := range cfg.Tables {
		names[i] = t.quoted()
	}
	if err := conn.Exec(ctx, "LOCK TABLE "+strings.Join(names, ",")+" IN ACCESS SHARE MODE").Close(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "lock PostgreSQL snapshot layouts")
	}
	var seq uint64
	var size int64
	for _, t := range cfg.Snapshot {
		cols, keys, err := Describe(ctx, conn, t)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "describe imported PostgreSQL snapshot")
		}
		if !reflect.DeepEqual(cols, cfg.CommonRelations[t.OID]) || len(keys) == 0 {
			return errSchema("PostgreSQL snapshot layout changed before locking")
		}
		selects := make([]string, len(cols))
		for i, c := range cols {
			selects[i] = quoteIdent(c.Name)
		}
		for i, k := range keys {
			keys[i] = quoteIdent(k)
		}
		if err := conn.Exec(ctx, "DECLARE relay_copy NO SCROLL CURSOR FOR SELECT "+strings.Join(selects, ",")+" FROM "+t.quoted()+" ORDER BY "+strings.Join(keys, ",")).Close(); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "open PostgreSQL materialization cursor")
		}
		for {
			results, err := conn.Exec(ctx, fmt.Sprintf("FETCH FORWARD %d FROM relay_copy", cfg.SnapshotBatchRows)).ReadAll()
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceFeed, err, "fetch PostgreSQL snapshot batch")
			}
			if len(results) != 1 {
				return errUnsupported("unexpected PostgreSQL snapshot result count")
			}
			if len(results[0].Rows) == 0 {
				break
			}
			seq++
			if seq >= boundary {
				return errUnsupported("PostgreSQL snapshot exhausted source sequence reservation")
			}
			txn := externalsource.Txn{Snapshot: true, CommitSeq: seq, Position: SnapshotPosition(pglogrepl.LSN(boundary))}
			for _, values := range results[0].Rows {
				row := externalsource.RowChange{SourceTable: t.String(), Op: externalsource.OpInsert}
				if len(values) != len(cols) {
					return errUnsupported("incomplete PostgreSQL snapshot tuple")
				}
				for i, v := range values {
					c := externalsource.Column{Name: cols[i].Name, Null: v == nil}
					if v != nil {
						c.Value, err = Normalize(cols[i].OID, string(v))
						if err != nil {
							return errors.WrapError(errors.ErrExternalSourceFeed, err, "normalize PostgreSQL snapshot scalar")
						}
					}
					row.After = append(row.After, c)
				}
				txn.Rows = append(txn.Rows, row)
			}
			b, err := json.Marshal(txn)
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceFeed, err, "encode PostgreSQL snapshot batch")
			}
			size += int64(len(b))
			if size > maxBytes || int64(len(b)) > cfg.MaxTxnBytes {
				return errUnsupported("PostgreSQL snapshot exceeds durable/whole-batch budget")
			}
			if err := artifact.Update(func(tx *bbolt.Tx) error {
				h := sha256.Sum256(b)
				return tx.Bucket(commonBatches).Put(commonKey(seq), append(h[:], b...))
			}); err != nil {
				return errors.WrapError(errors.ErrExternalSourceFeed, err, "persist PostgreSQL snapshot batch")
			}
			if err := checkCommonSnapshotSize(artifact, maxBytes); err != nil {
				return err
			}
		}
		if err := conn.Exec(ctx, "CLOSE relay_copy").Close(); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "close PostgreSQL snapshot cursor")
		}
	}
	if err := conn.Exec(ctx, "COMMIT").Close(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "finish PostgreSQL imported snapshot")
	}
	if err := artifact.Update(func(tx *bbolt.Tx) error { return tx.Bucket(commonMeta).Put([]byte("batch-count"), commonKey(seq)) }); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "persist PostgreSQL snapshot batch count")
	}
	return nil
}

func replayCommonSnapshot(ctx context.Context, cfg Config, start externalsource.Checkpoint, sink externalsource.TxnSink) error {
	db, err := openCommonSnapshot(cfg.ConsistentSnapshotDir, cfg.ConsistentSnapshotBinding)
	if err != nil {
		return err
	}
	defer db.Close()
	if cfg.ConsistentSnapshotMaxBytes > 0 {
		if err := checkCommonSnapshotSize(db, cfg.ConsistentSnapshotMaxBytes); err != nil {
			return err
		}
	}
	err = db.View(func(tx *bbolt.Tx) error {
		var initial externalsource.Checkpoint
		if err := json.Unmarshal(tx.Bucket(commonMeta).Get([]byte("ready")), &initial); err != nil {
			return err
		}
		if initial.Position != start.Position {
			return errUnsupported("PostgreSQL durable snapshot boundary differs from capture")
		}
		var expected uint64 = 1
		count := tx.Bucket(commonMeta).Get([]byte("batch-count"))
		if len(count) != 8 {
			return errUnsupported("missing PostgreSQL snapshot batch count")
		}
		err := tx.Bucket(commonBatches).ForEach(func(k, b []byte) error {
			if len(k) != 8 || binary.BigEndian.Uint64(k) != expected {
				return errUnsupported("PostgreSQL snapshot batch sequence gap")
			}
			var txn externalsource.Txn
			if len(b) < 32 {
				return errUnsupported("truncated PostgreSQL snapshot batch")
			}
			h := sha256.Sum256(b[32:])
			if !reflect.DeepEqual(h[:], b[:32]) {
				return errUnsupported("PostgreSQL snapshot batch digest mismatch")
			}
			b = b[32:]
			if err := json.Unmarshal(b, &txn); err != nil {
				return err
			}
			if txn.CommitSeq != expected || txn.Position != initial.Position || !txn.Snapshot {
				return errUnsupported("invalid PostgreSQL materialized batch")
			}
			expected++
			if txn.CommitSeq <= start.CommitSeq {
				return nil
			}
			if _, err := sink.Apply(ctx, &txn); err != nil {
				return err
			}
			return cfg.SnapshotPacer.AfterBatch(ctx)
		})
		if err != nil {
			return err
		}
		if expected-1 != binary.BigEndian.Uint64(count) {
			return errUnsupported("PostgreSQL snapshot batch tail missing")
		}
		return nil
	})
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "replay durable PostgreSQL snapshot")
	}
	return nil
}
