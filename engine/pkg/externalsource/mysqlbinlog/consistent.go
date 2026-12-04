// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.etcd.io/bbolt"
)

var consistentMeta = []byte("meta")
var consistentRows = []byte("batches")

func consistentKey(n uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, n)
	return b
}

func openConsistent(dir, binding string) (*bbolt.DB, error) {
	if dir == "" || binding == "" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("consistent snapshot requires an exclusive state directory and binding")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "create consistent snapshot directory")
	}
	db, err := bbolt.Open(filepath.Join(dir, "snapshot.db"), 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "lock consistent snapshot artifact")
	}
	err = db.Update(func(tx *bbolt.Tx) error {
		m, err := tx.CreateBucketIfNotExists(consistentMeta)
		if err != nil {
			return err
		}
		if old := m.Get([]byte("binding")); old != nil && string(old) != binding {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("consistent snapshot binding changed")
		}
		if err := m.Put([]byte("binding"), []byte(binding)); err != nil {
			return err
		}
		_, err = tx.CreateBucketIfNotExists(consistentRows)
		return err
	})
	if err != nil {
		db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "bind consistent snapshot artifact")
	}
	return db, nil
}

func consistentReady(db *bbolt.DB) (externalsource.Position, bool, error) {
	var p externalsource.Position
	ready := false
	err := db.View(func(tx *bbolt.Tx) error {
		m := tx.Bucket(consistentMeta)
		if string(m.Get([]byte("ready"))) != "1" {
			return nil
		}
		ready = true
		return json.Unmarshal(m.Get([]byte("position")), &p)
	})
	if err != nil {
		return p, false, errors.WrapError(errors.ErrExternalSourceFeed, err, "read consistent snapshot manifest")
	}
	return p, ready, nil
}

// PrepareConsistentSnapshot materializes a complete MVCC view before the first
// target checkpoint or business write. A brief global read lock pins its binlog
// boundary and read view. The lock is released before copying any rows; the
// read-only transaction retains table metadata locks until materialization ends.
// A crash before ready can safely take a new view; after ready all replay uses
// this exact durable artifact, including after source rows have changed.
type consistentCatalog struct {
	Tables     []*Table
	Descriptor []byte
	Load       func(context.Context) ([]*Table, []byte, error) `json:"-"`
}

// PrepareSchemaSnapshot discovers the complete selected catalog while holding
// the same brief global read lock that fixes the MVCC/binlog boundary. Its
// immutable descriptor and native table definitions become ready atomically
// with the materialized rows, so a crash never rebuilds from a newer catalog.
func PrepareSchemaSnapshot(ctx context.Context, source *sql.DB, server, dir, binding string, maxBytes int64, chunkRows int, lockWait time.Duration, load func(context.Context) ([]*Table, []byte, error)) (externalsource.Checkpoint, []*Table, []byte, error) {
	catalog := &consistentCatalog{Load: load}
	cp, err := prepareConsistentSnapshot(ctx, source, server, nil, dir, binding, maxBytes, chunkRows, lockWait, catalog, nil)
	return cp, catalog.Tables, catalog.Descriptor, err
}

func PrepareConsistentSnapshot(ctx context.Context, source *sql.DB, server string, tables []*Table, dir, binding string, maxBytes int64, chunkRows int, lockWait time.Duration) (externalsource.Checkpoint, error) {
	return prepareConsistentSnapshot(ctx, source, server, tables, dir, binding, maxBytes, chunkRows, lockWait, nil, nil)
}

type snapshotBoundary func(context.Context) (string, uint32, error)

func PrepareOceanBaseSnapshot(ctx context.Context, source *sql.DB, server string, tables []*Table, dir, binding string, maxBytes int64, chunkRows int, setupTimeout time.Duration, boundary snapshotBoundary) (externalsource.Checkpoint, error) {
	if boundary == nil {
		return externalsource.Checkpoint{}, errUnsupported("OceanBase snapshot requires a verified externally quiesced Binlog boundary")
	}
	return prepareConsistentSnapshot(ctx, source, server, tables, dir, binding, maxBytes, chunkRows, setupTimeout, nil, boundary)
}

func prepareConsistentSnapshot(ctx context.Context, source *sql.DB, server string, tables []*Table, dir, binding string, maxBytes int64, chunkRows int, lockWait time.Duration, catalog *consistentCatalog, fixed snapshotBoundary) (externalsource.Checkpoint, error) {
	fail := func(err error) (externalsource.Checkpoint, error) { return externalsource.Checkpoint{}, err }
	if maxBytes <= 0 || chunkRows <= 0 || len(tables) == 0 && catalog == nil {
		return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("consistent snapshot requires positive budgets and business tables"))
	}
	artifact, err := openConsistent(dir, binding)
	if err != nil {
		return fail(err)
	}
	defer artifact.Close()
	p, ready, err := consistentReady(artifact)
	if err != nil {
		return fail(err)
	}
	if ready {
		if catalog != nil {
			err := artifact.View(func(tx *bbolt.Tx) error {
				m := tx.Bucket(consistentMeta)
				data := m.Get([]byte("catalog"))
				sum := sha256.Sum256(data)
				if len(data) == 0 || len(data) > 8<<20 || string(m.Get([]byte("catalog-hash"))) != hex.EncodeToString(sum[:]) {
					return errors.ErrExternalSourceFeed.GenWithStackByArgs("snapshot catalog missing or checksum differs")
				}
				return json.Unmarshal(data, catalog)
			})
			if err != nil {
				return fail(errors.WrapError(errors.ErrExternalSourceFeed, err, "load immutable snapshot catalog"))
			}
		}
		return externalsource.Checkpoint{Position: p}, nil
	}
	// An incomplete artifact has never authorized target delivery. Drop its
	// partial batches before opening a new source read view.
	if err := artifact.Update(func(tx *bbolt.Tx) error {
		if err := tx.DeleteBucket(consistentRows); err != nil {
			return err
		}
		_, err := tx.CreateBucket(consistentRows)
		return err
	}); err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceFeed, err, "reset incomplete consistent snapshot"))
	}
	var lock *sql.Conn
	unlock := func() error {
		u, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := lock.ExecContext(u, "UNLOCK TABLES")
		if err != nil {
			_ = lock.Raw(func(any) error { return driver.ErrBadConn })
			return errors.WrapError(errors.ErrMySQLQueryError, err, "unlock consistent snapshot boundary")
		}
		return nil
	}
	locked := false
	boundary, cancel := context.WithTimeout(ctx, max(lockWait, time.Second))
	defer cancel()
	if fixed == nil {
		lock, err = source.Conn(boundary)
		if err != nil {
			return fail(errors.WrapError(errors.ErrMySQLConnectionError, err))
		}
		defer lock.Close()
		if _, err := lock.ExecContext(boundary, "FLUSH TABLES WITH READ LOCK"); err != nil {
			return fail(errors.WrapError(errors.ErrMySQLQueryError, err, "consistent snapshot requires a brief global read lock (RELOAD/FLUSH_TABLES privilege)"))
		}
		locked = true
		defer func() {
			if locked {
				_ = unlock()
			}
		}()
	}
	var catalogBytes []byte
	if catalog != nil {
		if catalog.Load == nil {
			return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("schema snapshot requires a catalog loader"))
		}
		catalog.Tables, catalog.Descriptor, err = catalog.Load(boundary)
		if err != nil {
			return fail(err)
		}
		tables = catalog.Tables
		catalogBytes, err = json.Marshal(catalog)
		if err != nil {
			return fail(errors.WrapError(errors.ErrExternalSourceFeed, err, "encode snapshot catalog"))
		}
		if len(catalogBytes) > 8<<20 {
			return fail(errors.ErrExternalSourceFeed.GenWithStackByArgs("snapshot catalog exceeds byte budget"))
		}
	}
	position := fixed
	if position == nil {
		position = func(ctx context.Context) (string, uint32, error) { return BinlogPosition(ctx, lock) }
	}
	file, offset, err := position(boundary)
	if err != nil {
		return fail(err)
	}
	view, err := source.Conn(boundary)
	if err != nil {
		return fail(errors.WrapError(errors.ErrMySQLConnectionError, err))
	}
	defer view.Close()
	defer func() {
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := view.ExecContext(rctx, "ROLLBACK"); err != nil {
			_ = view.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()
	begin := "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"
	if fixed != nil {
		begin = "START TRANSACTION READ ONLY"
	}
	for _, statement := range []string{"SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ", begin} {
		if _, err := view.ExecContext(boundary, statement); err != nil {
			return fail(errors.WrapError(errors.ErrMySQLQueryError, err, "open consistent snapshot read view"))
		}
	}
	ordered := append([]*Table(nil), tables...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].String() < ordered[j].String() })
	// Pin every selected table's definition before releasing the global lock.
	for _, table := range ordered {
		rows, err := view.QueryContext(boundary, "SELECT * FROM "+table.quoted()+" LIMIT 0")
		if err != nil {
			return fail(errors.WrapError(errors.ErrMySQLQueryError, err, "pin snapshot table metadata"))
		}
		rows.Close()
		described, err := DescribeTable(boundary, source, table.String())
		if err != nil {
			return fail(err)
		}
		if described == nil || !reflect.DeepEqual(table.Columns, described.Columns) || !reflect.DeepEqual(table.Key, described.Key) {
			return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("snapshot table definition changed before read view"))
		}
	}
	if locked {
		if err := unlock(); err != nil {
			return fail(err)
		}
		locked = false
	}
	cancel()
	var n uint64
	var total int64
	for _, table := range ordered {
		names := make([]string, len(table.Columns))
		for i, c := range table.Columns {
			names[i] = quoteIdent(c.Name)
		}
		keys := make([]string, len(table.Key))
		for i, k := range table.Key {
			keys[i] = quoteIdent(table.Columns[k].Name)
		}
		if len(keys) == 0 {
			return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("consistent bidirectional snapshot requires primary keys"))
		}
		rows, err := view.QueryContext(ctx, "SELECT "+strings.Join(names, ", ")+" FROM "+table.quoted()+" ORDER BY "+strings.Join(keys, ", "))
		if err != nil {
			return fail(errors.WrapError(errors.ErrMySQLQueryError, err, "read consistent snapshot"))
		}
		c := copier{cfg: &Config{Location: time.UTC}, table: table}
		for {
			batch, _, _, more, err := c.readRows(rows, chunkRows)
			if err != nil {
				rows.Close()
				return fail(err)
			}
			if len(batch) > 0 {
				var payload bytes.Buffer
				// gob retains arbitrary raw byte strings; JSON would replace
				// invalid UTF-8 bytes before they ever reach the atomic writer.
				if err := gob.NewEncoder(&payload).Encode(batch); err != nil {
					rows.Close()
					return fail(errors.WrapError(errors.ErrExternalSourceFeed, err, "encode consistent snapshot batch"))
				}
				total += int64(payload.Len())
				if total > maxBytes {
					rows.Close()
					return fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("consistent snapshot payload budget exceeded before any target delivery"))
				}
				n++
				hash := sha256.Sum256(payload.Bytes())
				encoded := append(hash[:], payload.Bytes()...)
				if err := artifact.Update(func(tx *bbolt.Tx) error { return tx.Bucket(consistentRows).Put(consistentKey(n), encoded) }); err != nil {
					rows.Close()
					return fail(errors.WrapError(errors.ErrExternalSourceFeed, err, "persist consistent snapshot batch"))
				}
			}
			if !more {
				break
			}
		}
		rows.Close()
	}
	if fixed != nil {
		endFile, endOffset, err := fixed(ctx)
		if err != nil {
			return fail(err)
		}
		if file != endFile || offset != endOffset {
			return fail(errPositionLost("OceanBase Binlog advanced during the quiesced snapshot; no snapshot was published"))
		}
	}
	p = SnapshotPosition(server, file, offset, ordered)
	b, err := json.Marshal(p)
	if err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceFeed, err, "encode consistent snapshot position"))
	}
	if err := artifact.Update(func(tx *bbolt.Tx) error {
		m := tx.Bucket(consistentMeta)
		if catalog != nil {
			if err := m.Put([]byte("catalog"), catalogBytes); err != nil {
				return err
			}
			hash := sha256.Sum256(catalogBytes)
			if err := m.Put([]byte("catalog-hash"), []byte(hex.EncodeToString(hash[:]))); err != nil {
				return err
			}
		}
		if err := m.Put([]byte("position"), b); err != nil {
			return err
		}
		if err := m.Put([]byte("count"), consistentKey(n)); err != nil {
			return err
		}
		return m.Put([]byte("ready"), []byte("1"))
	}); err != nil {
		return fail(errors.WrapError(errors.ErrExternalSourceFeed, err, "publish complete consistent snapshot"))
	}
	return externalsource.Checkpoint{Position: p}, nil
}

func replayConsistentSnapshot(ctx context.Context, cfg *Config, pos position, seq uint64, f *flow) (uint64, error) {
	artifact, err := openConsistent(cfg.ConsistentSnapshotDir, cfg.ConsistentSnapshotBinding)
	if err != nil {
		return seq, err
	}
	defer artifact.Close()
	initial, ready, err := consistentReady(artifact)
	if err != nil {
		return seq, err
	}
	base := pos
	base.snapshot = &snapshotProgress{tables: pos.snapshot.tables}
	if !ready || initial != base.encode() {
		return seq, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("durable consistent snapshot missing or boundary changed; never rebuild under a target checkpoint")
	}
	var ordinal uint64
	if pos.snapshot.key != "" {
		if !strings.HasPrefix(pos.snapshot.key, "consistent:") {
			return seq, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("checkpoint is not from a consistent snapshot artifact")
		}
		ordinal, err = strconv.ParseUint(strings.TrimPrefix(pos.snapshot.key, "consistent:"), 10, 64)
		if err != nil || ordinal != seq {
			return seq, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid consistent snapshot checkpoint sequence")
		}
	}
	var count uint64
	if err := artifact.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(consistentMeta).Get([]byte("count"))
		if len(b) != 8 {
			return errors.ErrExternalSourceFeed.GenWithStackByArgs("consistent snapshot has no batch count")
		}
		count = binary.BigEndian.Uint64(b)
		return nil
	}); err != nil {
		return seq, errors.WrapError(errors.ErrExternalSourceFeed, err, "validate consistent snapshot manifest")
	}
	if ordinal > count {
		return seq, errors.ErrExternalSourceFeed.GenWithStackByArgs("snapshot checkpoint exceeds durable batches")
	}
	for ordinal < count {
		var batch []externalsource.RowChange
		err := artifact.View(func(tx *bbolt.Tx) error {
			payload := tx.Bucket(consistentRows).Get(consistentKey(ordinal + 1))
			if payload == nil {
				return errors.ErrExternalSourceFeed.GenWithStackByArgs("consistent snapshot batch missing")
			}
			if len(payload) < sha256.Size {
				return errors.ErrExternalSourceFeed.GenWithStackByArgs("consistent snapshot batch truncated")
			}
			hash := sha256.Sum256(payload[sha256.Size:])
			if !bytes.Equal(hash[:], payload[:sha256.Size]) {
				return errors.ErrExternalSourceFeed.GenWithStackByArgs("consistent snapshot batch checksum changed")
			}
			return gob.NewDecoder(bytes.NewReader(payload[sha256.Size:])).Decode(&batch)
		})
		if err != nil {
			return seq, errors.WrapError(errors.ErrExternalSourceFeed, err, "read consistent snapshot batch")
		}
		if len(batch) == 0 {
			return seq, errors.ErrExternalSourceFeed.GenWithStackByArgs("empty consistent snapshot batch")
		}
		ordinal++
		seq++
		p := base
		p.snapshot = &snapshotProgress{tables: pos.snapshot.tables, key: fmt.Sprintf("consistent:%d", ordinal)}
		if err := f.apply(ctx, &externalsource.Txn{CommitSeq: seq, Position: p.encode(), Rows: batch, Snapshot: true}, txnSize(&externalsource.Txn{Rows: batch})); err != nil {
			return seq, err
		}
		if err := cfg.SnapshotPacer.AfterBatch(ctx); err != nil {
			return seq, err
		}
	}
	return seq, nil
}
