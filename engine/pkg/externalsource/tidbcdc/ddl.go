// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbcdc

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.etcd.io/bbolt"
)

// SchemaEvent is the immutable source DDL at TableVersion (the finished TSO).
// Its SQL is interpreted by the common publisher against its prior catalog,
// never against the current online source catalog.
type SchemaEvent struct {
	// Related retains all other table artifacts for one multi-table DDL.
	Related []SchemaEvent `json:"-"`

	Schema, Table, Query string
	Type                 int
	TableVersion         uint64
	TableColumns         []StorageColumn
}

// StorageColumn is the producer's column description for one table version.
type StorageColumn struct {
	ColumnName, ColumnType, ColumnPrecision, ColumnScale, ColumnNullable, ColumnIsPk string
}

func (e SchemaEvent) nativeTable() (Table, error) {
	t := Table{Name: e.Schema + "." + e.Table}
	seen := map[string]bool{}
	for _, c := range e.TableColumns {
		if c.ColumnName == "" || c.ColumnType == "" || seen[c.ColumnName] {
			return t, invalid("invalid versioned column definition")
		}
		seen[c.ColumnName] = true
		t.Columns = append(t.Columns, Column{Name: c.ColumnName, Type: strings.ToLower(c.ColumnType), Precision: c.ColumnPrecision, Scale: c.ColumnScale, Nullable: c.ColumnNullable != "false", Key: c.ColumnIsPk == "true"})
	}
	return t, nil
}

func (r *reader) managedTable(name string) bool {
	if r.cfg.ApplyDDL == nil {
		_, ok := r.tables[name]
		return ok
	}
	parts := strings.Split(name, ".")
	return name == r.cfg.OriginTable || len(parts) == 2 && slices.Contains(r.cfg.DDLNamespaces, parts[0])
}

func (r *reader) importOrderedSchemas(paths []string) error {
	// A DML writer may also publish a plain schema at the same version.
	// Import DDL intents first. Read only one bounded artifact at a time;
	// ordering delivery belongs to the durable TSO-sorted spool below.
	for _, ddl := range []bool{true, false} {
		for _, path := range paths {
			raw, err := readFile(filepath.Join(r.cfg.Dir, path), 1<<20)
			if err != nil {
				return err
			}
			var e SchemaEvent
			if err := json.Unmarshal(raw, &e); err != nil {
				return errors.WrapError(errors.ErrExternalSourceFeed, err, "decode ordered TiDB schema")
			}
			parts := strings.Split(filepath.ToSlash(path), "/")
			if len(parts) != 4 || e.Schema != parts[0] || e.Table != parts[1] || e.TableVersion == 0 || schemaPattern.FindStringSubmatch(parts[3])[1] != strconv.FormatUint(e.TableVersion, 10) {
				return invalid("ordered schema identity differs from storage path")
			}
			if (e.Type == 0) != (e.Query == "") {
				return invalid("ordered schema has incomplete DDL intent")
			}
			if (e.Query != "") != ddl {
				continue
			}
			if err := r.importSchemaEvent(path, raw, e); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *reader) importSchemaEvent(path string, raw []byte, event SchemaEvent) error {
	name := event.Schema + "." + event.Table
	if !r.managedTable(name) {
		return invalid("DDL schema is outside the bound source selection")
	}
	table, err := event.nativeTable()
	if err != nil {
		return err
	}
	if name == r.cfg.OriginTable && (event.Query != "" || !reflect.DeepEqual(table, r.tables[name])) {
		return invalid("origin ledger schema changed")
	}
	hash := sha256.Sum256(raw)
	err = r.db.Update(func(tx *bbolt.Tx) error {
		files, meta := tx.Bucket(fileBucket), tx.Bucket(metaBucket)
		if old := files.Get([]byte(path)); old != nil {
			if !bytes.Equal(old, hash[:]) {
				return invalid("immutable ordered schema file changed")
			}
			return nil
		}
		version := strconv.FormatUint(event.TableVersion, 10)
		key := []byte("layout:" + name + ":" + version)
		layout, err := json.Marshal(table)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "encode versioned TiDB layout")
		}
		if old := meta.Get(key); old != nil && !bytes.Equal(old, layout) {
			return invalid("one table version has conflicting column layouts")
		}
		if event.TableVersion <= r.cfg.StartTS {
			if expected, ok := r.tables[name]; !ok || !reflect.DeepEqual(expected, table) {
				return invalid("bootstrap schema differs from retained producer history")
			}
		} else if event.Query != "" {
			if bytes.Compare(txnKey(event.TableVersion, 0), txnKey(r.last, r.lastStart)) <= 0 && bytes.Compare(txnKey(event.TableVersion, 0), txnKey(r.floor, r.floorStart)) > 0 {
				return invalid("late DDL appeared behind the delivered checkpoint")
			}
			ddlKey := []byte("ddl-version:" + version)
			if old := meta.Get(ddlKey); old != nil && !bytes.Equal(old, []byte(event.Query)) {
				return invalid("one DDL timestamp has conflicting statements")
			}
			if err := meta.Put(ddlKey, []byte(event.Query)); err != nil {
				return err
			}
			if bytes.Compare(txnKey(event.TableVersion, 0), txnKey(r.floor, r.floorStart)) > 0 {
				if err := tx.Bucket(rowBucket).Put(append(txnKey(event.TableVersion, 0), []byte(path)...), raw); err != nil {
					return err
				}
			}
		} else if meta.Get([]byte("ddl-version:"+version)) == nil {
			return invalid("new table version has no retained DDL barrier")
		}
		if err := meta.Put(key, layout); err != nil {
			return err
		}
		return files.Put([]byte(path), hash[:])
	})
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "retain ordered TiDB schema")
	}
	return nil
}

func (r *reader) versionTable(tx *bbolt.Tx, name, version string) (Table, error) {
	var table Table
	b := tx.Bucket(metaBucket).Get([]byte("layout:" + name + ":" + version))
	if b == nil {
		return table, invalid("data file has no immutable versioned schema")
	}
	if err := json.Unmarshal(b, &table); err != nil {
		return table, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode retained TiDB layout")
	}
	if len(table.Columns) == 0 {
		return table, invalid("data file uses a dropped or empty table")
	}
	return table, nil
}

func (r *reader) assembleDDL(cursor *bbolt.Cursor, k, v []byte) (*externalsource.Txn, *SchemaEvent, error) {
	if r.cfg.ApplyDDL == nil {
		return nil, nil, invalid("DDL in a fixed schema spool")
	}
	group := bytes.Clone(k[:16])
	ts := binary.BigEndian.Uint64(k[:8])
	var event SchemaEvent
	if err := json.Unmarshal(v, &event); err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode retained TiDB DDL")
	}
	size := 0
	first := true
	for ; k != nil && bytes.Equal(k[:16], group); k, v = cursor.Next() {
		size += len(v)
		if int64(size) > r.cfg.MaxTxnBytes {
			return nil, nil, invalid("DDL exceeds atomic publication budget")
		}
		var other SchemaEvent
		if err := json.Unmarshal(v, &other); err != nil {
			return nil, nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode grouped TiDB DDL")
		}
		if other.TableVersion != ts || other.Query == "" || other.Query != event.Query {
			return nil, nil, invalid("inconsistent DDL transaction group")
		}
		if first {
			first = false
		} else {
			event.Related = append(event.Related, other)
		}
	}
	txn := &externalsource.Txn{ID: "tidb:" + r.cfg.ClusterID + ":ddl:" + strconv.FormatUint(ts, 10), CommitSeq: r.lastSeq + 1, SourceCommitID: strconv.FormatUint(ts, 10), Position: externalsource.Position{File: "tidb:" + r.cfg.ClusterID + ":" + r.cfg.FeedID + ":0", Offset: ts}}
	return txn, &event, nil
}
