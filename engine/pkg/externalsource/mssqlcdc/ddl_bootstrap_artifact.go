// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
package mssqlcdc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
	"go.etcd.io/bbolt"
)

var ddlBootstrapMeta = []byte("ordered-full-v1")
var ddlBootstrapFrames = []byte("frames")

type ddlBootstrapHeader struct {
	Version  int
	Config   string
	Identity ddlJournalIdentity
	Schema   txnfile.Schema
	Catalogs map[int64]ddlTableCatalog
	Fence    ddlCaptureIdentity
	Start    txnfile.CaptureStart
	Cursor   txnfile.Cursor
	Bytes    int64
}
type ddlBootstrapArtifact struct {
	db     *bbolt.DB
	cfg    DDLCaptureConfig
	config string
	codec  *txnfile.Codec
	header ddlBootstrapHeader
}

func ddlBootstrapError(err error) error {
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SQL Server frozen DDL bootstrap")
}
func ddlBootstrapHash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
func ddlBootstrapKey(sequence uint64) []byte {
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], sequence)
	return key[:]
}
func openDDLBootstrap(cfg DDLCaptureConfig) (*ddlBootstrapArtifact, error) {
	codec, err := cfg.codec()
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(struct {
		Source, Binding, Stream, Producer, Control, Fence, FenceInstance string
		Tables                                                           map[string]string
		Snapshot                                                         bool
		Chunk                                                            int
	}{cfg.SourceID, cfg.Binding, cfg.StreamID, cfg.Producer, cfg.ControlInstance, cfg.FenceTable, cfg.FenceInstance, cfg.Tables, cfg.Snapshot, cfg.SnapshotChunkRows})
	if err != nil {
		return nil, ddlBootstrapError(err)
	}
	frozen := make(map[string]string, len(cfg.Tables))
	for name, instance := range cfg.Tables {
		frozen[name] = instance
	}
	cfg.Tables = frozen
	a := &ddlBootstrapArtifact{cfg: cfg, config: ddlBootstrapHash(raw), codec: codec}
	dir := filepath.Join(cfg.StateDir, "bootstrap")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, ddlBootstrapError(err)
	}
	file := filepath.Join(dir, "frozen.db")
	_, err = os.Stat(file)
	existing := err == nil
	if err != nil && !os.IsNotExist(err) {
		return nil, ddlBootstrapError(err)
	}
	a.db, err = bbolt.Open(file, 0600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, ddlBootstrapError(err)
	}
	err = a.update(func(tx *bbolt.Tx) error {
		meta := tx.Bucket(ddlBootstrapMeta)
		if existing && (meta == nil || meta.Get([]byte("config")) == nil || tx.Bucket(ddlBootstrapFrames) == nil) {
			return errSchema("existing SQL Server bootstrap has no original binding")
		}
		if meta == nil {
			var err error
			meta, err = tx.CreateBucket(ddlBootstrapMeta)
			if err != nil {
				return ddlBootstrapError(err)
			}
		}
		if old := meta.Get([]byte("config")); old != nil && string(old) != a.config {
			return errSchema("SQL Server frozen bootstrap configuration changed")
		}
		if old := meta.Get([]byte("config")); old != nil {
			return nil
		}
		if err := meta.Put([]byte("config"), []byte(a.config)); err != nil {
			return ddlBootstrapError(err)
		}
		_, err := tx.CreateBucketIfNotExists(ddlBootstrapFrames)
		if err != nil {
			return ddlBootstrapError(err)
		}
		return nil
	})
	if err == nil {
		err = a.room()
	}
	if err == nil {
		f, e := os.Open(dir)
		if e != nil {
			err = ddlBootstrapError(e)
		} else {
			if e = f.Sync(); e != nil {
				err = ddlBootstrapError(e)
			}
			f.Close()
		}
	}
	if err != nil {
		a.db.Close()
		return nil, err
	}
	return a, nil
}
func (a *ddlBootstrapArtifact) update(action func(*bbolt.Tx) error) error {
	var callbackErr error
	err := a.db.Update(func(tx *bbolt.Tx) error { callbackErr = action(tx); return callbackErr })
	if callbackErr != nil {
		return callbackErr
	}
	if err != nil {
		return ddlBootstrapError(err)
	}
	return nil
}
func (a *ddlBootstrapArtifact) view(action func(*bbolt.Tx) error) error {
	var callbackErr error
	err := a.db.View(func(tx *bbolt.Tx) error { callbackErr = action(tx); return callbackErr })
	if callbackErr != nil {
		return callbackErr
	}
	if err != nil {
		return ddlBootstrapError(err)
	}
	return nil
}
func (a *ddlBootstrapArtifact) close() error {
	if err := a.db.Close(); err != nil {
		return ddlBootstrapError(err)
	}
	return nil
}
func (a *ddlBootstrapArtifact) room() error {
	s, err := os.Stat(a.db.Path())
	if err != nil {
		return ddlBootstrapError(err)
	}
	if s.Size() > a.cfg.SnapshotMaxBytes {
		return errSchema("SQL Server physical frozen bootstrap exceeds its byte budget")
	}
	return nil
}
func (a *ddlBootstrapArtifact) begin(h ddlBootstrapHeader) error {
	err := a.update(func(tx *bbolt.Tx) error {
		if tx.Bucket(ddlBootstrapMeta).Get([]byte("ready")) != nil {
			return errSchema("SQL Server completed frozen bootstrap is immutable")
		}
		if err := tx.DeleteBucket(ddlBootstrapFrames); err != nil {
			return ddlBootstrapError(err)
		}
		_, err := tx.CreateBucket(ddlBootstrapFrames)
		if err != nil {
			return ddlBootstrapError(err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	a.header = h
	return a.room()
}
func (a *ddlBootstrapArtifact) append(txn externalsource.Txn) error {
	seq := a.header.Cursor.Sequence + 1
	txn.CommitSeq = seq
	record := txnfile.Record{Schema: a.header.Start.Schema, Txn: txn, Origin: txnfile.Origin{Instance: a.cfg.SourceID}}
	if txn.Snapshot {
		txn.ID = "snapshot:" + a.header.Start.SnapshotID + ":" + txn.Position.String() + ":" + strconv.FormatUint(seq, 10)
		record.SnapshotID = a.header.Start.SnapshotID
	} else {
		txn.ID = "checkpoint:" + txn.Position.String() + ":" + strconv.FormatUint(seq, 10)
		record.SnapshotEnd = a.header.Start.SnapshotID
	}
	record.Txn = txn
	record.Origin.Transaction = txn.ID
	frame, next, err := a.codec.Encode(a.header.Cursor, record)
	if err != nil {
		return err
	}
	if int64(len(frame)) > a.cfg.SnapshotMaxBytes-a.header.Bytes || seq > 1000000 {
		return errSchema("SQL Server frozen bootstrap exceeds its aggregate frame budget")
	}
	if err := a.update(func(tx *bbolt.Tx) error {
		if tx.Bucket(ddlBootstrapMeta).Get([]byte("ready")) != nil {
			return errSchema("SQL Server completed frozen bootstrap is immutable")
		}
		if err := tx.Bucket(ddlBootstrapFrames).Put(ddlBootstrapKey(seq), frame); err != nil {
			return ddlBootstrapError(err)
		}
		return nil
	}); err != nil {
		return err
	}
	a.header.Cursor = next
	a.header.Bytes += int64(len(frame))
	return a.room()
}
func (a *ddlBootstrapArtifact) ready(ctx context.Context) error {
	if err := a.validate(ctx, a.header, nil); err != nil {
		return err
	}
	raw, err := json.Marshal(a.header)
	if err != nil {
		return ddlBootstrapError(err)
	}
	if int64(len(raw))+a.header.Bytes > a.cfg.SnapshotMaxBytes {
		return errSchema("SQL Server frozen bootstrap metadata exceeds its aggregate budget")
	}
	sum := sha256.Sum256(raw)
	data := append(sum[:], raw...)
	if err := a.update(func(tx *bbolt.Tx) error {
		meta := tx.Bucket(ddlBootstrapMeta)
		if old := meta.Get([]byte("ready")); old != nil && !bytes.Equal(old, data) {
			return errSchema("SQL Server frozen ready boundary is immutable")
		}
		if err := meta.Put([]byte("ready"), data); err != nil {
			return ddlBootstrapError(err)
		}
		return nil
	}); err != nil {
		return err
	}
	return a.room()
}
func (a *ddlBootstrapArtifact) load(ctx context.Context) (bool, error) {
	if err := a.room(); err != nil {
		return false, err
	}
	var raw []byte
	if err := a.view(func(tx *bbolt.Tx) error {
		raw = append(raw, tx.Bucket(ddlBootstrapMeta).Get([]byte("ready"))...)
		return nil
	}); err != nil {
		return false, err
	}
	if len(raw) == 0 {
		return false, nil
	}
	if len(raw) < 32 || int64(len(raw)) > a.cfg.SnapshotMaxBytes {
		return false, errSchema("SQL Server frozen bootstrap metadata is incomplete")
	}
	sum := sha256.Sum256(raw[32:])
	if !bytes.Equal(sum[:], raw[:32]) {
		return false, errSchema("SQL Server frozen bootstrap metadata checksum differs")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw[32:]))
	decoder.DisallowUnknownFields()
	var h ddlBootstrapHeader
	if err := decoder.Decode(&h); err != nil {
		return false, ddlBootstrapError(err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return false, errSchema("SQL Server bootstrap metadata has trailing data")
	}
	if err := a.validate(ctx, h, nil); err != nil {
		return false, err
	}
	a.header = h
	return true, nil
}
func (a *ddlBootstrapArtifact) validate(ctx context.Context, h ddlBootstrapHeader, visit func(txnfile.Record, txnfile.Cursor) error) error {
	source := strings.Split(a.cfg.SourceID, ":")
	if err := ctx.Err(); err != nil {
		return err
	}
	schemaBytes, err := txnfile.EncodeSchema(h.Schema)
	if err != nil {
		return err
	}
	if h.Version != 1 || h.Config != a.config || h.Identity.SourceID != a.cfg.SourceID || h.Identity.Binding != a.cfg.Binding || h.Identity.Start.IsZero() || h.Identity.ControlInstance != a.cfg.ControlInstance || h.Identity.Producer == nil || h.Identity.Producer.Name != a.cfg.Producer || h.Schema.SourceID != a.cfg.SourceID || h.Schema.SourceKind != "mssql" || h.Schema.Version != 2 || h.Start.Schema != ddlBootstrapHash(schemaBytes) || h.Start.Checkpoint != (externalsource.Checkpoint{Position: StreamPosition(source[2], h.Identity.Start)}) || h.Bytes < 0 || h.Bytes > a.cfg.SnapshotMaxBytes {
		return errSchema("SQL Server frozen bootstrap original source or native boundary differs")
	}
	if err := validateDDLCaptures(h.Identity, h.Identity.Instances, h.Identity.Captures); err != nil {
		return err
	}
	if err := validateDDLCatalogs(h.Schema, h.Catalogs, h.Identity.Instances); err != nil {
		return err
	}
	if len(h.Catalogs) != len(a.cfg.Tables) || !h.Fence.valid() || h.Fence.Name != a.cfg.FenceInstance || h.Fence.Start.Compare(h.Identity.Start) > 0 || h.Identity.Instances[h.Fence.TableID] != "" || h.Identity.Captures[h.Identity.ControlInstance].TableID == h.Fence.TableID {
		return errSchema("SQL Server bootstrap original capture set differs")
	}
	for id, catalog := range h.Catalogs {
		if a.cfg.Tables[catalog.SchemaName+"."+catalog.TableName] != h.Identity.Instances[id] {
			return errSchema("SQL Server bootstrap table selection changed")
		}
	}
	generation, err := ddlBootstrapGeneration(h)
	if err != nil {
		return err
	}
	if a.cfg.Snapshot && h.Start.SnapshotID != generation || !a.cfg.Snapshot && (h.Start.SnapshotID != "" || h.Cursor.Sequence != 0 || h.Bytes != 0) {
		return errSchema("SQL Server frozen snapshot generation changed")
	}
	var cursor txnfile.Cursor
	var size int64
	ended := false
	err = a.view(func(tx *bbolt.Tx) error {
		return tx.Bucket(ddlBootstrapFrames).ForEach(func(key, frame []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if ended || !bytes.Equal(key, ddlBootstrapKey(cursor.Sequence+1)) || int64(len(frame)) > a.cfg.SnapshotMaxBytes-size {
				return errSchema("SQL Server frozen frames changed order or exceed their budget")
			}
			record, next, err := a.codec.Decode(cursor, frame)
			if err != nil {
				return err
			}
			txn := record.Txn
			if record.DDL != nil || record.Schema != h.Start.Schema || record.Origin.Instance != a.cfg.SourceID || record.Origin.Transaction != txn.ID || txn.CommitSeq != next.Sequence || txn.SourceCommitID != "" || txn.SourceXID != 0 || txn.CommitTime != "" {
				return errSchema("SQL Server frozen frame escaped its original schema or identity")
			}
			if txn.Snapshot {
				want := externalsource.Position{File: "mssql-full:" + generation + "/" + strconv.FormatUint(next.Sequence, 10)}
				if record.SnapshotID != generation || record.SnapshotEnd != "" || txn.Position != want || txn.Checkpoint == nil || *txn.Checkpoint != h.Start.Checkpoint || len(txn.Rows) == 0 || txn.ID != "snapshot:"+generation+":"+want.String()+":"+strconv.FormatUint(next.Sequence, 10) {
					return errSchema("SQL Server frozen row frame has a different native boundary")
				}
				for _, row := range txn.Rows {
					if err := validateDDLBootstrapRow(row, h.Schema); err != nil {
						return err
					}
				}
			} else {
				if record.SnapshotID != "" || record.SnapshotEnd != generation || len(txn.Rows) != 0 || txn.Checkpoint != nil || txn.Position != h.Start.Checkpoint.Position || txn.ID != "checkpoint:"+txn.Position.String()+":"+strconv.FormatUint(next.Sequence, 10) {
					return errSchema("SQL Server frozen completion barrier differs")
				}
				ended = true
			}
			if visit != nil {
				if err := visit(record, next); err != nil {
					return err
				}
			}
			cursor = next
			size += int64(len(frame))
			return nil
		})
	})
	if err != nil {
		return err
	}
	if cursor != h.Cursor || size != h.Bytes || a.cfg.Snapshot && !ended {
		return errSchema("SQL Server frozen complete frame chain is truncated")
	}
	return nil
}
func ddlBootstrapGeneration(h ddlBootstrapHeader) (string, error) {
	raw, err := json.Marshal(struct {
		Identity ddlJournalIdentity
		Schema   txnfile.Schema
	}{h.Identity, h.Schema})
	if err != nil {
		return "", ddlBootstrapError(err)
	}
	return ddlBootstrapHash(raw), nil
}
func validateDDLBootstrapRow(row externalsource.RowChange, schema txnfile.Schema) error {
	if row.Op != externalsource.OpInsert || len(row.Before) != 0 || len(row.LOBs) != 0 || row.RowKeyGroup {
		return errSchema("SQL Server frozen row is not a complete scalar insert")
	}
	var table *txnfile.TableSchema
	for i := range schema.Tables {
		if schema.Tables[i].Name == row.SourceTable {
			table = &schema.Tables[i]
			break
		}
	}
	if table == nil || len(row.After) != len(table.Columns) {
		return errSchema("SQL Server frozen row has a different table layout")
	}
	values := map[string]any{}
	for i, col := range row.After {
		if col.Name != table.Columns[i].Name || col.Bits {
			return errSchema("SQL Server frozen columns changed order")
		}
		if col.Null {
			values[col.Name] = nil
		} else if table.Columns[i].Kind == "binary" {
			values[col.Name] = []byte(col.Value)
		} else {
			values[col.Name] = col.Value
		}
	}
	raw, err := json.Marshal(values)
	if err != nil {
		return ddlBootstrapError(err)
	}
	expected, err := decodeDDLImage(raw, *table)
	if err != nil {
		return err
	}
	if !ddlEqual(expected, row.After) {
		return errSchema("SQL Server frozen scalar values or key flags changed")
	}
	return nil
}

// Validate the whole private chain, then require an exact actual publication
// prefix. Stable sequence numbers alone must not deduplicate unrelated bytes.
func (a *ddlBootstrapArtifact) publish(ctx context.Context, p *txnfile.LocalPublisher) error {
	found, err := a.load(ctx)
	if err != nil {
		return err
	}
	if !found {
		return errSchema("SQL Server bootstrap is not complete")
	}
	h := a.header
	raw, err := txnfile.EncodeSchema(h.Schema)
	if err != nil {
		return err
	}
	ref, err := p.PublishSchema(ctx, raw)
	if err != nil {
		return err
	}
	if ref != h.Start.Schema {
		return errSchema("SQL Server bootstrap schema checksum changed")
	}
	if err := p.InitializeCapture(ctx, h.Start); err != nil {
		return err
	}
	_, actual, _, err := p.Tail(ctx)
	if err != nil {
		return err
	}
	var observed txnfile.Cursor
	if err := a.validate(ctx, h, func(_ txnfile.Record, next txnfile.Cursor) error {
		if next.Sequence > actual.Sequence {
			return nil
		}
		_, cursor, ok, err := p.Next(ctx, observed)
		if err != nil {
			return err
		}
		if !ok || cursor != next {
			return errSchema("SQL Server actual snapshot publication is not an exact frozen prefix")
		}
		observed = cursor
		return nil
	}); err != nil {
		return err
	}
	if actual.Sequence >= h.Cursor.Sequence {
		return nil
	}
	sink, _, err := txnfile.NewCaptureSink(ctx, p)
	if err != nil {
		return err
	}
	return a.validate(ctx, h, func(record txnfile.Record, next txnfile.Cursor) error {
		if next.Sequence <= actual.Sequence {
			return nil
		}
		accepted, err := sink.Apply(ctx, &record.Txn)
		if err != nil {
			return err
		}
		_, tail, _, err := p.Tail(ctx)
		if err != nil {
			return err
		}
		if !accepted || tail != next {
			return errSchema("SQL Server bootstrap publisher did not confirm exact frozen bytes")
		}
		if record.Txn.Snapshot && a.cfg.SnapshotPause > 0 {
			return externalsource.Wait(ctx, a.cfg.SnapshotPause)
		}
		return nil
	})
}
