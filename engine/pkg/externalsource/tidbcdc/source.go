// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbcdc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"go.etcd.io/bbolt"
)

// Config consumes one retained local file:// feed with the v1 storage layout.
// Its directory must be shared with the producer; asynchronous copies without
// an atomic publication barrier are not supported. Only this consumer may use
// StateDir. Files must be retained until an explicit, coordinated retirement.
type Config struct {
	// DDLNamespaces enables ordered storage DDL for complete business schemas.
	// ApplyDDL must durably publish the barrier before returning successfully.
	DDLNamespaces []string
	ApplyDDL      func(context.Context, *externalsource.Txn, SchemaEvent) error

	Dir, StateDir, ClusterID, FeedID, Binding string
	StartTS                                   uint64
	// InitialSeq reserves the durable full-copy batches and completion barrier.
	// Zero preserves the legacy incremental-only producer/checkpoint contract.
	InitialSeq            uint64
	Tables                []Table
	OriginTable, PeerSite string
	// OriginSites allows several original physical sources in the common
	// protocol. It is mutually exclusive with the legacy fixed PeerSite.
	OriginSites                []string
	PollInterval               time.Duration
	MaxTxnBytes, MaxSpoolBytes int64
	// Verify checks live producer identity/configuration before each scan. It
	// must reject feed recreation, changed filters, or a different upstream.
	Verify func(context.Context) error
	// Persisted returns only a checkpoint durably saved by the sink (a target
	// checkpoint or the common file publication), never an in-memory delivery.
	// An in-memory delivery watermark must never authorize spool retirement.
	Persisted func() externalsource.Checkpoint
}

var (
	rowBucket          = []byte("rows")
	fileBucket         = []byte("files")
	metaBucket         = []byte("meta")
	filePattern        = regexp.MustCompile(`^CDC([0-9]{20})\.json$`)
	schemaPattern      = regexp.MustCompile(`^schema_([0-9]+)_[0-9]+\.json$`)
	storageTempPattern = regexp.MustCompile(`^(.+)\.tmp\.[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
)

const maxFileBytes = 64 << 20

type reader struct {
	pendingDDL *SchemaEvent

	cfg                                      Config
	db                                       *bbolt.DB
	tables                                   map[string]Table
	safe                                     uint64
	last                                     uint64
	floor                                    uint64
	lastStart, floorStart, lastSeq, floorSeq uint64
}

func uintKey(ts uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, ts)
	return b
}

func txnKey(commit, start uint64) []byte { return append(uintKey(commit), uintKey(start)...) }

func open(cfg Config, start externalsource.Checkpoint) (*reader, error) {
	if cfg.Dir == "" || cfg.StateDir == "" || cfg.ClusterID == "" || cfg.FeedID == "" || cfg.Binding == "" || cfg.StartTS == 0 || cfg.Verify == nil || len(cfg.Tables) == 0 {
		return nil, invalid("directory, persistent state, producer binding, start-ts and verification are required")
	}
	if (cfg.ApplyDDL == nil) != (len(cfg.DDLNamespaces) == 0) {
		return nil, invalid("ordered DDL requires both namespace selection and a durable handler")
	}
	for i, namespace := range cfg.DDLNamespaces {
		if !oraclebidir.CommonIdentifier(namespace) || slices.Contains(cfg.DDLNamespaces[:i], namespace) || strings.Split(cfg.OriginTable, ".")[0] == namespace {
			return nil, invalid("DDL namespaces must be distinct business schemas outside the origin ledger")
		}
	}
	if _, err := oraclebidir.Table(cfg.OriginTable); err != nil {
		return nil, err
	}
	if err := cfg.validateOrigins(); err != nil {
		return nil, err
	}
	cfg.DDLNamespaces = slices.Clone(cfg.DDLNamespaces)
	slices.Sort(cfg.DDLNamespaces)
	cfg.OriginSites = slices.Clone(cfg.OriginSites)
	slices.Sort(cfg.OriginSites)
	if cfg.MaxTxnBytes <= 0 {
		cfg.MaxTxnBytes = 32 << 20
	}
	if cfg.MaxSpoolBytes <= 0 {
		cfg.MaxSpoolBytes = 1 << 30
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	position := "tidb:" + cfg.ClusterID + ":" + cfg.FeedID
	last := cfg.StartTS
	lastStart := ^uint64(0)
	if cfg.InitialSeq > 0 && (start.Position.IsZero() || start.CommitSeq < cfg.InitialSeq) {
		return nil, invalid("incremental capture requires the durable full-copy completion checkpoint")
	}
	if !start.Position.IsZero() {
		if start.Position.Offset < cfg.StartTS {
			return nil, invalid("checkpoint does not belong to the configured producer")
		}
		if start.Position.File != position {
			if !strings.HasPrefix(start.Position.File, position+":") {
				return nil, invalid("checkpoint producer identity changed")
			}
			var e error
			lastStart, e = strconv.ParseUint(strings.TrimPrefix(start.Position.File, position+":"), 10, 64)
			if e != nil || lastStart == 0 && cfg.ApplyDDL == nil || lastStart >= start.Position.Offset {
				return nil, invalid("invalid checkpoint transaction startTs")
			}
		} else if start.Position.Offset != cfg.StartTS || start.CommitSeq != cfg.InitialSeq {
			return nil, invalid("checkpoint without startTs is valid only at the initial feed boundary")
		}
		last = start.Position.Offset
	}
	tables := make(map[string]Table, len(cfg.Tables))
	for _, t := range cfg.Tables {
		if _, err := oraclebidir.Table(t.Name); err != nil {
			return nil, err
		}
		if _, exists := tables[t.Name]; exists || len(t.Columns) == 0 {
			return nil, invalid("duplicate or empty table specification")
		}
		tables[t.Name] = t
	}
	if _, exists := tables[cfg.OriginTable]; !exists {
		return nil, invalid("producer must capture the origin ledger")
	}
	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "create TiDB CDC state directory")
	}
	db, err := bbolt.Open(filepath.Join(cfg.StateDir, "tidb-cdc.db"), 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "lock TiDB CDC spool")
	}
	r := &reader{cfg: cfg, db: db, tables: tables, last: last, floor: last, lastStart: lastStart, floorStart: lastStart, lastSeq: start.CommitSeq, floorSeq: start.CommitSeq}
	// Bind the spool itself, as well as the target checkpoint. A new state
	// directory may rebuild from retained files; an old one cannot be adopted.
	binding, err := json.Marshal(struct {
		Dir, Cluster, Feed, Binding, Origin, Peer, Format string
		Start                                             uint64
		Tables                                            []Table
		Sites                                             []string `json:",omitempty"`
		InitialSeq                                        uint64   `json:",omitempty"`
		DDLNamespaces                                     []string `json:",omitempty"`
	}{filepath.Clean(cfg.Dir), cfg.ClusterID, cfg.FeedID, cfg.Binding, cfg.OriginTable, cfg.PeerSite, "startTs-v1", cfg.StartTS, cfg.Tables, cfg.OriginSites, cfg.InitialSeq, cfg.DDLNamespaces})
	if err == nil {
		err = db.Update(func(tx *bbolt.Tx) error {
			for _, bucket := range [][]byte{rowBucket, fileBucket, metaBucket} {
				if _, e := tx.CreateBucketIfNotExists(bucket); e != nil {
					return e
				}
			}
			meta := tx.Bucket(metaBucket)
			if old := meta.Get([]byte("binding")); old != nil && !bytes.Equal(old, binding) {
				return invalid("spool binding changed")
			}
			if floor := meta.Get([]byte("floor")); len(floor) == 16 && bytes.Compare(txnKey(last, lastStart), floor) < 0 {
				return invalid("target checkpoint is older than retired spool state")
			}
			if e := meta.Put([]byte("binding"), binding); e != nil {
				return e
			}
			// Only a durable target checkpoint authorizes deleting spool rows.
			cursor := tx.Bucket(rowBucket).Cursor()
			for k, _ := cursor.First(); k != nil && bytes.Compare(k[:16], txnKey(last, lastStart)) <= 0; k, _ = cursor.Next() {
				if e := cursor.Delete(); e != nil {
					return e
				}
			}
			return meta.Put([]byte("floor"), txnKey(last, lastStart))
		})
	}
	if err != nil {
		db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "bind TiDB CDC spool")
	}
	return r, nil
}

// retire removes acknowledged payloads while retaining immutable file hashes
// and transaction identities. The database reuses freed pages for later rows;
// retained source files still require coordinated producer/consumer GC.
func (r *reader) retire() error {
	if r.cfg.Persisted == nil {
		return nil
	}
	cp := r.cfg.Persisted()
	position := "tidb:" + r.cfg.ClusterID + ":" + r.cfg.FeedID
	start := ^uint64(0)
	if cp.Position.File != position {
		if !strings.HasPrefix(cp.Position.File, position+":") {
			return invalid("durable checkpoint producer identity changed")
		}
		var err error
		start, err = strconv.ParseUint(strings.TrimPrefix(cp.Position.File, position+":"), 10, 64)
		if err != nil || start == 0 && r.cfg.ApplyDDL == nil || start >= cp.Position.Offset {
			return invalid("invalid durable checkpoint startTs")
		}
	} else if cp.Position.Offset != r.cfg.StartTS || cp.CommitSeq != r.cfg.InitialSeq {
		return invalid("invalid initial durable checkpoint")
	}
	key := txnKey(cp.Position.Offset, start)
	cmp := bytes.Compare(key, txnKey(r.floor, r.floorStart))
	if cmp < 0 || cp.CommitSeq < r.floorSeq || cp.CommitSeq > r.lastSeq || bytes.Compare(key, txnKey(r.last, r.lastStart)) > 0 {
		return invalid("durable checkpoint regressed or exceeds delivered transactions")
	}
	if cmp == 0 {
		if cp.CommitSeq != r.floorSeq {
			return invalid("durable checkpoint sequence differs at the same transaction")
		}
		return nil
	}
	if cp.CommitSeq == r.floorSeq {
		return invalid("durable checkpoint advanced without a transaction sequence")
	}
	if err := r.db.Update(func(tx *bbolt.Tx) error {
		cursor := tx.Bucket(rowBucket).Cursor()
		for k, _ := cursor.First(); k != nil && bytes.Compare(k[:16], key) <= 0; k, _ = cursor.Next() {
			if err := cursor.Delete(); err != nil {
				return err
			}
		}
		return tx.Bucket(metaBucket).Put([]byte("floor"), key)
	}); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "retire acknowledged TiDB spool rows")
	}
	r.floor, r.floorStart, r.floorSeq = cp.Position.Offset, start, cp.CommitSeq
	return nil
}

// Run replays complete cross-table transactions in commit order. Apply may
// acknowledge asynchronously: only Persisted or the checkpoint loaded at open
// authorizes retirement, never a transaction merely handed to the sink.
func Run(ctx context.Context, cfg Config, start externalsource.Checkpoint, sink externalsource.TxnSink) error {
	if cfg.ApplyDDL != nil && cfg.Persisted == nil {
		return invalid("ordered DDL requires a durable publication checkpoint")
	}
	r, err := open(cfg, start)
	if err != nil {
		return err
	}
	defer r.db.Close()
	for {
		if err := r.retire(); err != nil {
			return err
		}
		if err := cfg.Verify(ctx); err != nil {
			return err
		}
		ready, err := r.scan(ctx)
		if err != nil {
			return err
		}
		if ready {
			for {
				txn, err := r.next()
				if err != nil {
					return err
				}
				if txn == nil {
					break
				}
				if r.pendingDDL != nil {
					if err := cfg.ApplyDDL(ctx, txn, *r.pendingDDL); err != nil {
						return err
					}
					if durable := cfg.Persisted(); durable.CommitSeq != txn.CommitSeq || durable.Position != txn.Position {
						return invalid("DDL handler returned without durable barrier publication")
					}
				} else if _, err := sink.Apply(ctx, txn); err != nil {
					return err
				}
				r.last = txn.Position.Offset
				r.lastStart, _ = strconv.ParseUint(txn.Position.File[strings.LastIndexByte(txn.Position.File, ':')+1:], 10, 64)
				r.lastSeq = txn.CommitSeq
				if err := r.retire(); err != nil {
					return err
				}
			}
		}
		timer := time.NewTimer(r.cfg.PollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func readFile(path string, limit int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "stat TiDB CDC file")
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, invalid("nonregular or oversized storage file: " + path)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read TiDB CDC file")
	}
	if int64(len(b)) > limit {
		return nil, invalid("storage file exceeds size limit")
	}
	return b, nil
}

// scan reads the global checkpoint first, then all table indexes. The producer
// publishes data before its index and advances the checkpoint after both.
// Unindexed data beyond that checkpoint and an absent/incomplete last indexed
// file stall the scan. Covered gaps and immutable file changes fail closed.
func (r *reader) scan(ctx context.Context) (bool, error) {
	if _, err := os.Lstat(filepath.Join(r.cfg.Dir, "metadata")); os.IsNotExist(err) {
		// A new producer has not published its first storage checkpoint yet.
		return false, nil
	}
	data, err := readFile(filepath.Join(r.cfg.Dir, "metadata"), 4096)
	if err != nil {
		return false, err
	}
	var metadata struct {
		Checkpoint uint64 `json:"checkpoint-ts"`
	}
	if err := json.Unmarshal(data, &metadata); err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode TiDB CDC checkpoint")
	}
	if metadata.Checkpoint < r.safe || metadata.Checkpoint < r.cfg.StartTS {
		return false, invalid("global checkpoint regressed")
	}
	var indexes, schemas, dataFiles []string
	err = filepath.WalkDir(r.cfg.Dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type()&os.ModeSymlink != 0 {
			return invalid("symlinks are not allowed in the feed")
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(r.cfg.Dir, path)
		if err != nil {
			return err
		}
		// LocalStorage.WriteFile uses this exact suffix before atomic rename.
		// Validate the eventual path, but never consume unpublished bytes.
		temporary := false
		if match := storageTempPattern.FindStringSubmatch(filepath.ToSlash(rel)); match != nil {
			rel, temporary = filepath.FromSlash(match[1]), true
		}
		parts := strings.Split(filepath.ToSlash(rel), "/")
		if len(parts) == 1 && parts[0] == "metadata" {
			return nil
		}
		if len(parts) < 3 {
			return invalid("unexpected storage file path")
		}
		if !r.managedTable(parts[0] + "." + parts[1]) {
			return invalid("storage contains an uncaptured table")
		}
		switch {
		case len(parts) == 4 && parts[2] == "meta" && schemaPattern.MatchString(parts[3]):
			if !temporary {
				schemas = append(schemas, rel)
			}
		case len(parts) == 6 && parts[4] == "meta" && parts[5] == "CDC.index":
			if !temporary {
				indexes = append(indexes, rel)
			}
		case len(parts) == 5 && filePattern.MatchString(parts[4]):
			// Imported only through the table index below.
			if !temporary {
				dataFiles = append(dataFiles, rel)
			}
		default:
			return invalid("unsupported storage layout (requires v1 unpartitioned canal-json)")
		}
		return nil
	})
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "enumerate TiDB CDC storage")
	}
	sort.Strings(schemas)
	if r.cfg.ApplyDDL != nil {
		if err := r.importOrderedSchemas(schemas); err != nil {
			return false, err
		}
	} else {
		for _, path := range schemas {
			if err := r.schema(path); err != nil {
				return false, err
			}
		}
	}
	sort.Strings(indexes)
	for _, index := range indexes {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		b, err := readFile(filepath.Join(r.cfg.Dir, index), 1024)
		if err != nil {
			return false, err
		}
		match := filePattern.FindStringSubmatch(strings.TrimSpace(string(b)))
		if match == nil {
			return false, invalid("invalid CDC.index")
		}
		n, err := strconv.ParseUint(match[1], 10, 64)
		if err != nil || n == 0 || n > 10000000 {
			return false, invalid("invalid storage sequence")
		}
		base := filepath.Dir(filepath.Dir(index))
		var old uint64
		if err := r.db.View(func(tx *bbolt.Tx) error {
			if v := tx.Bucket(metaBucket).Get([]byte("index:" + index)); len(v) == 8 {
				old = binary.BigEndian.Uint64(v)
			}
			return nil
		}); err != nil {
			return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "read spool index")
		}
		if n < old {
			return false, invalid("storage index regressed")
		}
		for seq := uint64(1); seq <= n; seq++ {
			path := filepath.Join(base, fmt.Sprintf("CDC%020d.json", seq))
			if _, e := os.Lstat(filepath.Join(r.cfg.Dir, path)); os.IsNotExist(e) && seq == n {
				return false, nil
			}
			complete, err := r.importFile(path, seq == n)
			if err != nil {
				return false, err
			}
			if !complete {
				return false, nil
			}
		}
		if err := r.db.Update(func(tx *bbolt.Tx) error { return tx.Bucket(metaBucket).Put([]byte("index:"+index), uintKey(n)) }); err != nil {
			return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "save spool index")
		}
	}
	// Verify previously imported files have not disappeared, including entire
	// directories/indexes. A retained-file consumer cannot silently accept GC.
	err = r.db.View(func(tx *bbolt.Tx) error {
		return tx.Bucket(fileBucket).ForEach(func(k, v []byte) error {
			_, err := os.Lstat(filepath.Join(r.cfg.Dir, string(k)))
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceFeed, err, "retained storage file disappeared")
			}
			return nil
		})
	})
	if err != nil {
		return false, err
	}
	// An index can still be in flight for data newer than the checkpoint read
	// above. Wait without advancing the safe boundary. A missing index for
	// covered rows remains a publication failure, never an empty transaction.
	pendingIndex := false
	err = r.db.View(func(tx *bbolt.Tx) error {
		for _, path := range dataFiles {
			if tx.Bucket(fileBucket).Get([]byte(path)) == nil {
				b, err := readFile(filepath.Join(r.cfg.Dir, path), maxFileBytes)
				if err != nil {
					return err
				}
				if len(b) == 0 || b[len(b)-1] != '\n' {
					return invalid("incomplete unindexed storage file")
				}
				scanner := bufio.NewScanner(bytes.NewReader(b))
				scanner.Buffer(make([]byte, 4096), maxFileBytes)
				for scanner.Scan() {
					m, err := parseMessage(scanner.Bytes())
					if err != nil {
						return err
					}
					if m.TiDB.CommitTS <= metadata.Checkpoint {
						return invalid("unindexed storage file; repair producer index before resuming")
					}
				}
				if err := scanner.Err(); err != nil {
					return errors.WrapError(errors.ErrExternalSourceFeed, err, "read unindexed canal-json line")
				}
				pendingIndex = true
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if pendingIndex {
		return false, nil
	}
	info, err := os.Stat(r.db.Path())
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "stat spool")
	}
	if info.Size() > r.cfg.MaxSpoolBytes {
		return false, invalid("spool disk budget exceeded; no source checkpoint advanced")
	}
	r.safe = metadata.Checkpoint
	return true, nil
}

func (r *reader) schema(path string) error {
	b, err := readFile(filepath.Join(r.cfg.Dir, path), 1<<20)
	if err != nil {
		return err
	}
	var schema struct {
		Schema, Table, Query string
		Type                 int
		TableVersion         uint64
		TableColumns         []struct{ ColumnName, ColumnType, ColumnPrecision, ColumnScale, ColumnNullable, ColumnIsPk string }
	}
	if err := json.Unmarshal(b, &schema); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "decode TiDB schema")
	}
	table, ok := r.tables[schema.Schema+"."+schema.Table]
	parts := strings.Split(filepath.ToSlash(path), "/")
	if schema.Schema != parts[0] || schema.Table != parts[1] || schemaPattern.FindStringSubmatch(parts[3])[1] != strconv.FormatUint(schema.TableVersion, 10) {
		return invalid("schema identity differs from its storage path")
	}
	if !ok || schema.Type != 0 || schema.Query != "" || schema.TableVersion == 0 || len(schema.TableColumns) != len(table.Columns) {
		return invalid("DDL/schema barrier: restart requires a coordinated schema migration")
	}
	for i, c := range table.Columns {
		d := schema.TableColumns[i]
		storedScale := d.ColumnScale
		if strings.EqualFold(c.Type, "datetime") && storedScale == "" && c.Scale == "0" {
			storedScale = "0"
		}
		if d.ColumnName != c.Name || !strings.EqualFold(d.ColumnType, c.Type) || d.ColumnPrecision != c.Precision || storedScale != c.Scale || (d.ColumnNullable != "false") != c.Nullable || (d.ColumnIsPk == "true") != c.Key {
			return invalid("storage schema differs from preflight")
		}
	}
	err = r.db.Update(func(tx *bbolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		key := []byte("schema:" + table.Name)
		if old := meta.Get(key); old != nil && !bytes.Equal(old, b) {
			return invalid("storage schema version changed")
		}
		if err := meta.Put([]byte("version:"+table.Name), uintKey(schema.TableVersion)); err != nil {
			return err
		}
		return meta.Put(key, b)
	})
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "bind storage schema")
	}
	return nil
}

func (r *reader) importFile(path string, latest bool) (bool, error) {
	b, err := readFile(filepath.Join(r.cfg.Dir, path), maxFileBytes)
	if err != nil {
		return false, err
	}
	if len(b) == 0 || b[len(b)-1] != '\n' {
		if latest {
			return false, nil
		}
		return false, invalid("incomplete immutable storage file")
	}
	hash := sha256.Sum256(b)
	parts := strings.Split(filepath.ToSlash(path), "/")
	table := r.tables[parts[0]+"."+parts[1]]
	err = r.db.Update(func(tx *bbolt.Tx) error {
		files := tx.Bucket(fileBucket)
		if old := files.Get([]byte(path)); old != nil {
			if !bytes.Equal(old, hash[:]) {
				return invalid("immutable storage file changed")
			}
			return nil
		}
		meta := tx.Bucket(metaBucket)
		if r.cfg.ApplyDDL != nil {
			var err error
			table, err = r.versionTable(tx, parts[0]+"."+parts[1], parts[2])
			if err != nil {
				return err
			}
		} else {
			if meta.Get([]byte("schema:"+table.Name)) == nil {
				return invalid("data file precedes its schema")
			}
			version := meta.Get([]byte("version:" + table.Name))
			if len(version) != 8 || parts[2] != strconv.FormatUint(binary.BigEndian.Uint64(version), 10) {
				return invalid("data file schema version differs from its schema file")
			}
		}
		rows := tx.Bucket(rowBucket)
		scanner := bufio.NewScanner(bytes.NewReader(b))
		scanner.Buffer(make([]byte, 4096), maxFileBytes)
		line := 0
		for scanner.Scan() {
			line++
			m, err := parseMessage(scanner.Bytes())
			if err != nil {
				return err
			}
			if _, err = decode(m, table); err != nil {
				return err
			}
			if r.cfg.ApplyDDL != nil {
				version, err := strconv.ParseUint(parts[2], 10, 64)
				if err != nil || m.TiDB.CommitTS <= version {
					return invalid("data commit does not follow its DDL version")
				}
			}
			if m.TiDB.CommitTS <= r.cfg.StartTS {
				return invalid("storage record predates producer start-ts")
			}
			identityKey := []byte("txn:" + strconv.FormatUint(m.TiDB.StartTS, 10))
			if old := meta.Get(identityKey); old != nil && !bytes.Equal(old, uintKey(m.TiDB.CommitTS)) {
				return invalid("one startTs has multiple commit timestamps")
			}
			if err := meta.Put(identityKey, uintKey(m.TiDB.CommitTS)); err != nil {
				return err
			}
			if bytes.Compare(txnKey(m.TiDB.CommitTS, m.TiDB.StartTS), txnKey(r.last, r.lastStart)) <= 0 {
				if bytes.Compare(txnKey(m.TiDB.CommitTS, m.TiDB.StartTS), txnKey(r.floor, r.floorStart)) > 0 {
					return invalid("late file contains a transaction already delivered; global publication contract violated")
				}
				continue
			}
			key := append(txnKey(m.TiDB.CommitTS, m.TiDB.StartTS), []byte(fmt.Sprintf("%s:%020d", path, line))...)
			// bbolt retains values until commit; Scanner reuses its backing
			// buffer on later Scan calls inside this same transaction.
			if err := rows.Put(key, bytes.Clone(scanner.Bytes())); err != nil {
				return err
			}
		}
		if err := scanner.Err(); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "read canal-json line")
		}
		return files.Put([]byte(path), hash[:])
	})
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "import TiDB CDC file")
	}
	return true, nil
}

func (r *reader) next() (*externalsource.Txn, error) {
	r.pendingDDL = nil
	var txn *externalsource.Txn
	err := r.db.View(func(tx *bbolt.Tx) error {
		cursor := tx.Bucket(rowBucket).Cursor()
		lastKey := txnKey(r.last, r.lastStart)
		k, v := cursor.Seek(lastKey)
		for k != nil && bytes.Compare(k[:16], lastKey) <= 0 {
			k, v = cursor.Next()
		}
		if k == nil {
			return nil
		}
		ts := binary.BigEndian.Uint64(k[:8])
		if ts > r.safe {
			return nil
		}
		startTS := binary.BigEndian.Uint64(k[8:16])
		if startTS == 0 {
			var err error
			txn, r.pendingDDL, err = r.assembleDDL(cursor, k, v)
			return err
		}
		groupKey := txnKey(ts, startTS)
		id := "tidb:" + r.cfg.ClusterID + ":" + strconv.FormatUint(startTS, 10)
		txn = &externalsource.Txn{ID: id, CommitSeq: r.lastSeq + 1, SourceCommitID: strconv.FormatUint(ts, 10), Position: externalsource.Position{File: "tidb:" + r.cfg.ClusterID + ":" + r.cfg.FeedID + ":" + strconv.FormatUint(startTS, 10), Offset: ts}}
		var size int64
		origin := false
		for ; k != nil && bytes.Equal(k[:16], groupKey); k, v = cursor.Next() {
			size += int64(len(v)) + 1024
			if size > r.cfg.MaxTxnBytes {
				return invalid("transaction exceeds atomic replay budget; retained on disk without partial apply")
			}
			m, err := parseMessage(v)
			if err != nil {
				return err
			}
			table := r.tables[m.Database+"."+m.Table]
			if r.cfg.ApplyDDL != nil {
				parts := strings.Split(string(k[16:]), "/")
				if len(parts) != 5 {
					return invalid("invalid spooled data path")
				}
				table, err = r.versionTable(tx, m.Database+"."+m.Table, parts[2])
				if err != nil {
					return err
				}
			}
			rows, err := decode(m, table)
			if err != nil {
				return err
			}
			for _, row := range rows {
				if row.SourceTable == r.cfg.OriginTable {
					if err := oraclebidir.Marker(row); err != nil {
						return err
					}
					if origin {
						return invalid("multiple origin markers in one transaction")
					}
					for _, c := range row.After {
						if c.Name == "ORIGIN_SITE" && c.Value != r.cfg.PeerSite && !slices.Contains(r.cfg.OriginSites, c.Value) {
							return invalid("origin marker belongs to an unexpected peer")
						}
					}
					origin = true
				} else {
					txn.Rows = append(txn.Rows, row)
				}
			}
		}
		if origin {
			txn.Rows = nil
		} else {
			// TiCDC exposes final key mutations, not SQL statement order.
			// Preflight forbids secondary unique keys and FKs. Delete first
			// permits primary-key replacements without transient conflicts.
			rank := func(op externalsource.OpType) int {
				if op == externalsource.OpDelete {
					return 0
				}
				if op == externalsource.OpUpdate {
					return 1
				}
				return 2
			}
			sort.SliceStable(txn.Rows, func(i, j int) bool { return rank(txn.Rows[i].Op) < rank(txn.Rows[j].Op) })
		}
		return nil
	})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "assemble TiDB transaction")
	}
	return txn, nil
}

func (cfg Config) validateOrigins() error {
	if cfg.PeerSite != "" && len(cfg.OriginSites) != 0 || cfg.PeerSite == "" && len(cfg.OriginSites) == 0 {
		return invalid("configure one peer site or authorized origin sites")
	}
	if cfg.PeerSite != "" && !oraclebidir.Site(cfg.PeerSite) {
		return invalid("invalid peer site")
	}
	seen := map[string]bool{}
	for _, site := range cfg.OriginSites {
		if !oraclebidir.Site(site) || seen[site] {
			return invalid("invalid or duplicate authorized origin site")
		}
		seen[site] = true
	}
	return nil
}

// Binding hashes the exact immutable producer configuration for checkpoint and
// spool binding. Credentials are excluded by the caller.
func Binding(value []byte) string { sum := sha256.Sum256(value); return hex.EncodeToString(sum[:]) }
